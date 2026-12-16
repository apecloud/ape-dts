use std::{collections::HashSet, sync::Arc};

use anyhow::{bail, Context};
use async_trait::async_trait;
use dt_common::rid;
use dt_common::router::DtRouter;
use dt_common::{
    error::{DtError, DtOptionExt},
    log_debug, log_info,
    meta::{
        col_value::ColValue,
        dt_data::{DtData, DtItem},
        rdb_meta_manager::RdbMetaManager,
        redis::{
            cluster_node::ClusterNode,
            command::{cmd_encoder::CmdEncoder, key_parser::KeyParser},
            redis_object::{RedisCmd, RedisString},
        },
        row_data::RowData,
        row_type::RowType,
    },
    utils::limit_queue::LimitedQueue,
};
use redis::{Connection, ConnectionLike, Value};
use tokio::{sync::RwLock, time::Instant};

use crate::{call_batch_fn, data_marker::DataMarker, sinker::base_sinker::BaseSinker, Sinker};

pub struct RedisSinker {
    pub cluster_node: Option<ClusterNode>,
    pub batch_size: usize,
    pub conn: Connection,
    pub now_db_id: i64,
    pub skipped_keys: HashSet<(i64, RedisString)>,
    pub meta_manager: Option<RdbMetaManager>,
    pub base_sinker: BaseSinker,
    pub data_marker: Option<Arc<RwLock<DataMarker>>>,
    pub key_parser: KeyParser,
    pub router: Option<DtRouter>,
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
            self.batch_size.max(1)
        };
        let entries = data.len();
        let mut data_size = 0;
        let mut count = 0;
        for item in data {
            data_size += item.dt_data.get_data_size();
            let DtData::Redis { entry } = item.dt_data else {
                continue;
            };
            let Some(name) = entry.cmd.args.first() else {
                bail!(DtError::RedisCmdError(
                    "missing Redis write command".to_string()
                ));
            };
            if let Some(deadline) = entry.expire_at_ms {
                if Self::skip_expired_rewrite(
                    &mut self.skipped_keys,
                    (entry.db_id, entry.key),
                    name,
                    deadline,
                ) {
                    continue;
                }
            }
            // Confirm SELECT and the initial DEL before sending dependent commands.
            if let Some(select) = self.select_db(entry.db_id)? {
                pending.push(select);
                count += self.flush(&mut pending).await?;
            }
            let reset = entry.is_base && name == b"DEL";
            pending.push(entry.cmd);
            if reset || pending.len() == limit {
                count += self.flush(&mut pending).await?;
            }
        }
        count += self.flush(&mut pending).await?;
        if limit == 1 {
            self.base_sinker
                .update_serial_monitor(entries as u64, data_size)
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
            router
                .forward::<String>(rid!(&db_id.to_string()))?
                .parse::<i64>()?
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

    // A snapshot may expire in the queue. Skip the entire rewrite only if it
    // hasn't started, even when other keys are interleaved across batches.
    fn skip_expired_rewrite(
        skipped: &mut HashSet<(i64, RedisString)>,
        key: (i64, RedisString),
        command: &[u8],
        deadline: i64,
    ) -> bool {
        match command {
            b"DEL" | b"set" if deadline <= chrono::Utc::now().timestamp_millis() => {
                skipped.insert(key);
                true
            }
            b"PEXPIREAT" => skipped.remove(&key),
            _ => skipped.contains(&key),
        }
    }

    /// Resolve only RDB RESTORE deadlines; incrementally replicated commands stay unchanged.
    fn prepare_restore_ttl(cmd: &mut RedisCmd) -> anyhow::Result<bool> {
        let Some(deadline) = cmd.restore_expire_at_ms else {
            return Ok(true);
        };
        let now_ms = chrono::Utc::now().timestamp_millis();
        let remaining = deadline.saturating_sub(now_ms);
        if remaining <= 0 {
            let key = cmd
                .args
                .get(1)
                .context("Redis RESTORE command has no key")?;
            log_info!(
                "skip expired Redis RESTORE: key_hex={}, expire_at_ms={}, now_ms={}",
                hex::encode(key),
                deadline,
                now_ms
            );
            return Ok(false);
        }
        *cmd.args
            .get_mut(2)
            .context("Redis RESTORE command has no TTL")? = remaining.to_string().into_bytes();
        Ok(true)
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
        let Some(meta_manager) = self.meta_manager.as_mut() else {
            return Ok(None);
        };

        let tb_meta = meta_manager
            .get_tb_meta(&row_data.db, &row_data.schema, &row_data.tb)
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
                DtError::RedisResultError(format!(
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
            if !Self::prepare_restore_ttl(cmd)? {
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
            Some(
                hash_tag.or_dt_error(DtError::RedisTopology(
                    "A required Redis cluster slot has no master owner in the loaded topology"
                        .to_string(),
                ))?,
            )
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
    fn rewrite_expiration_is_decided_once_per_key() {
        let mut skipped = HashSet::new();
        for (db, cmd, deadline, skip) in [
            (0, "DEL", 0, true),
            (1, "DEL", i64::MAX, false),
            (0, "rpush", 0, true),
            (1, "rpush", 0, false),
            (1, "PEXPIREAT", 0, false),
            (0, "PEXPIREAT", 0, true),
            (0, "set", 0, true),
            (0, "PEXPIREAT", 0, true),
        ] {
            let key = (db, RedisString::from(String::from("k")));
            assert_eq!(
                RedisSinker::skip_expired_rewrite(&mut skipped, key, cmd.as_bytes(), deadline),
                skip,
                "{db} {cmd}"
            );
        }
        assert!(skipped.is_empty());
    }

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

    #[test]
    fn only_snapshot_restore_uses_remaining_ttl_at_flush() {
        let mut cmd = RedisCmd::from_str_args(&["restore", "k", "0", "data"]);
        assert!(RedisSinker::prepare_restore_ttl(&mut cmd).unwrap());
        assert_eq!(cmd.args[2], b"0");
        let deadline = chrono::Utc::now().timestamp_millis() + 60_000;
        cmd.restore_expire_at_ms = Some(deadline);
        assert!(RedisSinker::prepare_restore_ttl(&mut cmd).unwrap());
        let remaining = cmd.get_str_arg(2).parse::<i64>().unwrap();
        assert!((deadline - chrono::Utc::now().timestamp_millis()..=60_000).contains(&remaining));
        cmd.restore_expire_at_ms = Some(0);
        assert!(!RedisSinker::prepare_restore_ttl(&mut cmd).unwrap());
    }
}
