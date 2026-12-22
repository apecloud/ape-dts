use std::sync::Arc;

use anyhow::bail;
use async_trait::async_trait;
use dt_common::utils::limit_queue::LimitedQueue;
use redis::Connection;
use redis::ConnectionLike;
use redis::Value;
use tokio::{sync::RwLock, time::Instant};

use dt_common::error::Error;
use dt_common::log_debug;
use dt_common::meta::col_value::ColValue;
use dt_common::meta::dt_data::DtData;
use dt_common::meta::dt_data::DtItem;
use dt_common::meta::rdb_meta_manager::RdbMetaManager;
use dt_common::meta::redis::cluster_node::ClusterNode;
use dt_common::meta::redis::command::cmd_encoder::CmdEncoder;
use dt_common::meta::redis::command::key_parser::KeyParser;
use dt_common::meta::redis::rdb_value::RdbValue;
use dt_common::meta::redis::redis_object::RedisCmd;
use dt_common::meta::row_data::RowData;
use dt_common::meta::row_type::RowType;

use super::{cmd_expiration::CmdExpiration, entry_rewriter::EntryRewriter};
use crate::{
    call_batch_fn, data_marker::DataMarker, rdb_router::RdbRouter, sinker::base_sinker::BaseSinker,
    Sinker,
};

pub struct RedisSinker {
    pub version: Option<f32>,
    pub cluster_node: Option<ClusterNode>,
    pub batch_size: usize,
    pub conn: Connection,
    pub now_db_id: i64,
    pub cmd_expiration: CmdExpiration,
    pub meta_manager: Option<RdbMetaManager>,
    pub base_sinker: BaseSinker,
    pub data_marker: Option<Arc<RwLock<DataMarker>>>,
    pub key_parser: KeyParser,
    pub router: Option<RdbRouter>,
}

#[async_trait]
impl Sinker for RedisSinker {
    async fn sink_raw(&mut self, data: Vec<DtItem>, _batch: bool) -> anyhow::Result<()> {
        if data.is_empty() {
            return Ok(());
        }

        let mut pending = Vec::new();
        let limit = if self.cluster_node.is_some() && self.data_marker.is_some() {
            1
        } else {
            self.batch_size
        };
        let mut entries = 0;
        let mut data_size = 0;
        let mut count = 0;
        for item in data {
            let DtData::Redis { mut entry } = item.dt_data else {
                continue;
            };
            if matches!(entry.rdb_value, Some(RdbValue::Metadata(_))) {
                continue;
            }
            entries += 1;
            data_size += entry.get_data_malloc_size() as u64;
            let reset = matches!(entry.rdb_value, Some(RdbValue::Del));
            if let Some(version) = self.version {
                EntryRewriter::rewrite(&mut entry, version)?;
            }
            if entry.cmd.args.is_empty() {
                bail!(Error::RedisCmdError(
                    "missing Redis write command".to_string()
                ));
            }
            if self.cmd_expiration.should_skip(&entry) {
                continue;
            }
            // Confirm SELECT and the initial DEL before sending dependent commands.
            if let Some(select) = self.select_db(entry.db_id)? {
                pending.push(select);
                count += self.flush(&mut pending).await?;
            }
            pending.push(entry.cmd);
            if reset || pending.len() == limit {
                count += self.flush(&mut pending).await?;
            }
        }
        count += self.flush(&mut pending).await?;
        if limit == 1 {
            self.base_sinker
                .update_serial_monitor(entries, data_size)
                .await?;
        } else {
            self.base_sinker
                .update_batch_monitor(count, data_size)
                .await?;
        }
        Ok(())
    }

    async fn sink_dml(&mut self, mut data: Vec<RowData>, _batch: bool) -> anyhow::Result<()> {
        if data.is_empty() {
            return Ok(());
        }

        if self.batch_size > 1 {
            call_batch_fn!(self, data, Self::batch_sink_dml);
        } else {
            self.serial_sink_dml(&mut data).await?;
        }
        Ok(())
    }

    fn get_id(&self) -> String {
        if let Some(node) = &self.cluster_node {
            node.address.clone()
        } else {
            String::new()
        }
    }
}

/// sink raw
impl RedisSinker {
    async fn flush(&mut self, pending: &mut Vec<RedisCmd>) -> anyhow::Result<u64> {
        self.batch_sink(pending).await?;
        let count = pending.len();
        pending.clear();
        Ok(count as u64)
    }

    fn select_db(&mut self, db_id: i64) -> anyhow::Result<Option<RedisCmd>> {
        let dst_db_id = if let Some(router) = &self.router {
            router.route_redis_db_id(db_id)?
        } else {
            db_id
        };

        if dst_db_id == self.now_db_id {
            return Ok(None);
        }
        self.now_db_id = dst_db_id;
        Ok(Some(RedisCmd::from_str_args(&[
            "SELECT",
            &dst_db_id.to_string(),
        ])))
    }
}

/// sink dml
impl RedisSinker {
    async fn batch_sink_dml(
        &mut self,
        data: &mut [RowData],
        start_index: usize,
        batch_size: usize,
    ) -> anyhow::Result<()> {
        let task_id = self
            .base_sinker
            .task_id_for_rows(&data[start_index..start_index + batch_size]);
        self.base_sinker.ensure_monitor_for(&task_id);
        let mut data_size = 0;

        let mut cmds = Vec::new();
        for row_data in data.iter().skip(start_index).take(batch_size) {
            data_size += row_data.get_data_size();
            if let Some(cmd) = self.dml_to_redis_cmd(row_data).await? {
                cmds.push(cmd);
            }
        }
        self.batch_sink(&mut cmds).await?;

        self.base_sinker
            .update_batch_monitor_for(&task_id, cmds.len() as u64, data_size)
            .await
    }

    async fn serial_sink_dml(&mut self, data: &mut [RowData]) -> anyhow::Result<()> {
        let task_id = self.base_sinker.task_id_for_rows(data);
        self.base_sinker.ensure_monitor_for(&task_id);
        let mut data_size = 0;

        for row_data in data.iter() {
            data_size += row_data.get_data_size();
            if let Some(mut cmd) = self.dml_to_redis_cmd(row_data).await? {
                self.batch_sink(std::slice::from_mut(&mut cmd)).await?
            }
        }

        self.base_sinker
            .update_serial_monitor_for(&task_id, data.len() as u64, data_size)
            .await
    }

    async fn dml_to_redis_cmd(&mut self, row_data: &RowData) -> anyhow::Result<Option<RedisCmd>> {
        if self.meta_manager.is_none() {
            return Ok(None);
        }

        let tb_meta = self
            .meta_manager
            .as_mut()
            .unwrap()
            .get_tb_meta(&row_data.schema, &row_data.tb)
            .await?;

        // no single primary / unique key exists, do not sink to redis
        if tb_meta.order_cols.is_empty() {
            return Ok(None);
        }

        let key = if let Some(col) = tb_meta.order_cols.first() {
            match row_data.row_type {
                RowType::Insert | RowType::Update => row_data
                    .require_after()?
                    .get(col)
                    .and_then(Self::redis_col_value_string),
                RowType::Delete => row_data
                    .require_before()?
                    .get(col)
                    .and_then(Self::redis_col_value_string),
            }
        } else {
            None
        };

        let key = if let Some(v) = key {
            format!("{}.{}.{}", row_data.schema, row_data.tb, v)
        } else {
            return Ok(None);
        };

        let mut cmd = RedisCmd::new();
        match row_data.row_type {
            RowType::Insert | RowType::Update => {
                cmd.add_str_arg("hset");
                cmd.add_str_arg(&key);
                for (col, col_value) in row_data.require_after()? {
                    cmd.add_str_arg(col);
                    if let Some(v) = Self::redis_col_value_string(col_value) {
                        cmd.add_str_arg(&v);
                    } else {
                        cmd.add_str_arg("");
                    }
                }
            }
            RowType::Delete => {
                cmd.add_str_arg("del");
                cmd.add_str_arg(&key);
            }
        }
        Ok(Some(cmd))
    }

    fn redis_col_value_string(col_value: &ColValue) -> Option<String> {
        match col_value {
            ColValue::RawString(_) => col_value.to_utf8_or_hex_string(),
            _ => col_value.to_option_string(),
        }
    }
}

impl RedisSinker {
    async fn batch_sink(&mut self, cmds: &mut [RedisCmd]) -> anyhow::Result<()> {
        if cmds.is_empty() {
            return Ok(());
        }

        let transaction = self.get_data_marker_cmd(&mut cmds[0]).await?.map(|marker| {
            [
                RedisCmd::from_str_args(&["MULTI"]),
                marker,
                RedisCmd::from_str_args(&["EXEC"]),
            ]
        });
        let active = Self::prepare_batch(cmds, transaction.as_ref())?;
        if active.is_empty() {
            return Ok(());
        }

        let mut packed_cmds = Vec::new();
        for cmd in &active {
            CmdEncoder::encode_into(cmd, &mut packed_cmds);
        }

        let mut rts = LimitedQueue::new(1);
        let start_time = Instant::now();
        let result = self.conn.req_packed_commands(&packed_cmds, 0, active.len());
        rts.push((start_time.elapsed().as_millis() as u64, 1));
        self.base_sinker.update_monitor_rt(&rts).await?;

        for (cmd, value) in active.into_iter().zip(result?) {
            // EXEC can report a command failure inside an otherwise successful reply.
            let value = value.extract_error().map_err(|error| {
                Error::SinkerError(format!(
                    "sink failed, server error: [{error}], cmd: [{}]",
                    cmd.get_name()
                ))
            })?;
            if value != Value::Okay {
                log_debug!("sink result: [{:?}], cmd: [{}]", value, cmd.get_name());
            }
        }
        Ok(())
    }

    fn prepare_batch<'a>(
        cmds: &'a mut [RedisCmd],
        transaction: Option<&'a [RedisCmd; 3]>,
    ) -> anyhow::Result<Vec<&'a RedisCmd>> {
        let mut active = Vec::with_capacity(cmds.len() + transaction.map_or(0, |tx| tx.len()));
        for cmd in cmds {
            if !CmdExpiration::prepare_restore_ttl(cmd)? {
                continue;
            }
            if active.is_empty() {
                if let Some([multi, marker, _]) = transaction {
                    active.extend([multi, marker]);
                }
            }
            active.push(&*cmd);
        }
        if let Some([_, _, exec]) = transaction {
            if !active.is_empty() {
                active.push(exec);
            }
        }
        Ok(active)
    }

    async fn get_data_marker_cmd(&self, cmd: &mut RedisCmd) -> anyhow::Result<Option<RedisCmd>> {
        let Some(data_marker) = &self.data_marker else {
            return Ok(None);
        };
        // The marker must hash to the same slot as the command in MULTI.
        let hash_tag = if let Some(node) = &self.cluster_node {
            if cmd.keys.is_empty() {
                cmd.parse_keys(&self.key_parser)?;
            }
            let hash_tag = match cmd.keys.first() {
                Some(key) => node
                    .slot_hash_tag_map
                    .get(&KeyParser::calc_slot(key.as_bytes())),
                None => node.slot_hash_tag_map.values().next(),
            };
            Some(hash_tag.ok_or_else(|| {
                Error::SinkerError(
                    "A required Redis cluster slot has no master owner in the loaded topology"
                        .to_string(),
                )
            })?)
        } else {
            None
        };
        let data_marker = data_marker.read().await;
        let key = match hash_tag {
            Some(tag) => &format!("{}{{{}}}", data_marker.marker, tag),
            None => &data_marker.marker,
        };
        let marker = RedisCmd::from_str_args(&["SET", key, &data_marker.data_origin_node]);
        log_debug!("data_marker_cmd: [{}] by cmd: [{}]", marker, cmd.get_name());
        Ok(Some(marker))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expired_restores_leave_no_command_or_empty_transaction() {
        let transaction = [
            RedisCmd::from_str_args(&["MULTI"]),
            RedisCmd::from_str_args(&["SET", "marker", "node"]),
            RedisCmd::from_str_args(&["EXEC"]),
        ];
        for (wrapper, expected) in [
            (None, &["RPUSH"][..]),
            (Some(&transaction), &["MULTI", "SET", "RPUSH", "EXEC"][..]),
        ] {
            let mut expired = RedisCmd::from_str_args(&["restore", "k", "0", "data"]);
            expired.restore_expire_at_ms = Some(0);
            let mut cmds = [expired, RedisCmd::from_str_args(&["RPUSH", "list", "v"])];
            let batch = RedisSinker::prepare_batch(&mut cmds, wrapper).unwrap();
            assert_eq!(
                batch.iter().map(|cmd| cmd.get_name()).collect::<Vec<_>>(),
                expected
            );
            assert!(RedisSinker::prepare_batch(&mut cmds[..1], wrapper)
                .unwrap()
                .is_empty());
        }
    }
}
