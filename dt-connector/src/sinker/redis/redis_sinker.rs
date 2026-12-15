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
            redis_entry::RedisEntry,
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
            if entry.cmd.args.is_empty() {
                bail!(DtError::RedisCmdError(
                    "missing Redis write command".to_string()
                ));
            }
            if Self::skip_expired_rewrite(&mut self.skipped_keys, &entry, || {
                chrono::Utc::now().timestamp_millis()
            }) {
                continue;
            }
            // Confirm SELECT and the initial DEL before sending dependent commands.
            if let Some(select) = self.select_db(&entry)? {
                pending.push(select);
                count += self.flush(&mut pending).await?;
            }
            let reset = entry.is_base && entry.cmd.args[0] == b"DEL";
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

    fn select_db(&mut self, entry: &RedisEntry) -> anyhow::Result<Option<RedisCmd>> {
        let dst_db_id = if let Some(router) = &self.router {
            router
                .forward::<String>(rid!(&entry.db_id.to_string()))?
                .parse::<i64>()?
        } else {
            entry.db_id
        };

        if dst_db_id != self.now_db_id {
            let db_id = &dst_db_id.to_string();
            let args = vec!["SELECT", db_id];
            let cmd = RedisCmd::from_str_args(&args);
            self.now_db_id = dst_db_id;
            return Ok(Some(cmd));
        }
        Ok(None)
    }

    // A snapshot may expire in the queue. Skip the entire rewrite only if it
    // hasn't started, even when other keys are interleaved across batches.
    fn skip_expired_rewrite(
        skipped: &mut HashSet<(i64, RedisString)>,
        entry: &RedisEntry,
        now_ms: impl Fn() -> i64,
    ) -> bool {
        let Some(deadline) = entry.expire_at_ms else {
            return false;
        };
        let key = || (entry.db_id, entry.key.clone());
        match entry.cmd.args[0].as_slice() {
            b"DEL" | b"set" if deadline <= now_ms() => {
                skipped.insert(key());
                true
            }
            _ if skipped.is_empty() => false,
            b"PEXPIREAT" => skipped.remove(&key()),
            _ => skipped.contains(&key()),
        }
    }

    /// Resolve only RDB RESTORE deadlines; incrementally replicated commands stay unchanged.
    fn prepare_restore_ttl(cmd: &mut RedisCmd, now_ms: i64) -> anyhow::Result<bool> {
        let Some(deadline) = cmd.restore_expire_at_ms else {
            return Ok(true);
        };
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

        let mut packed_cmds = Vec::new();
        let mut is_tx = false;
        let mut tx_wrapper_cmds = Vec::new();
        if let Some(data_marker_cmd) = self.get_data_marker_cmd(&cmds[0]).await? {
            let multi_cmd = RedisCmd::from_str_args(&["MULTI"]);
            packed_cmds.extend_from_slice(&CmdEncoder::encode(&multi_cmd));
            packed_cmds.extend_from_slice(&CmdEncoder::encode(&data_marker_cmd));
            tx_wrapper_cmds.push(multi_cmd);
            tx_wrapper_cmds.push(data_marker_cmd);
            is_tx = true;
        }

        let mut active_indices = Vec::with_capacity(cmds.len());
        for (index, cmd) in cmds.iter_mut().enumerate() {
            if cmd.restore_expire_at_ms.is_some()
                && !Self::prepare_restore_ttl(cmd, chrono::Utc::now().timestamp_millis())?
            {
                continue;
            }
            packed_cmds.extend_from_slice(&CmdEncoder::encode(cmd));
            active_indices.push(index);
        }
        if active_indices.is_empty() {
            return Ok(());
        }

        if is_tx {
            let exec_cmd = RedisCmd::from_str_args(&["EXEC"]);
            packed_cmds.extend_from_slice(&CmdEncoder::encode(&exec_cmd));
            tx_wrapper_cmds.push(exec_cmd);
        }

        let count = active_indices.len() + if is_tx { 3 } else { 0 };
        let mut rts = LimitedQueue::new(1);
        let start_time = Instant::now();
        let result = self.conn.req_packed_commands(&packed_cmds, 0, count);
        rts.push((start_time.elapsed().as_millis() as u64, 1));
        self.base_sinker.update_monitor_rt(&rts).await?;

        match result {
            Err(error) => {
                bail!(error)
            }

            Ok(values) => {
                for (i, v) in values.iter().enumerate() {
                    if *v == Value::Okay {
                        continue;
                    }

                    let cmd = if is_tx {
                        match i {
                            0 => &tx_wrapper_cmds[0],
                            1 => &tx_wrapper_cmds[1],
                            n if n == values.len() - 1 => &tx_wrapper_cmds[2],
                            n => &cmds[active_indices[n - 2]],
                        }
                    } else {
                        &cmds[active_indices[i]]
                    };

                    if is_tx && i == values.len() - 1 {
                        if let Value::Array(replies) = v {
                            for reply in replies {
                                if let Value::ServerError(error) = reply {
                                    bail!(DtError::RedisResultError(format!(
                                        "Redis transaction failed: {error:?}"
                                    )));
                                }
                            }
                        }
                    }
                    match v {
                        Value::ServerError(e) => {
                            bail!(DtError::RedisResultError(format!(
                                "sink failed, server error: [{:?}], result: [{:?}], cmd: [{}]",
                                e, v, cmd
                            )))
                        }
                        _ => {
                            log_debug!("sink result: [{:?}], cmd: [{}]", v, cmd)
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn get_data_marker_cmd(&self, cmd: &RedisCmd) -> anyhow::Result<Option<RedisCmd>> {
        if let Some(data_marker) = &self.data_marker {
            let data_marker = data_marker.read().await;
            let key = if let Some(node) = &self.cluster_node {
                // the target Redis is a cluster node.
                let mut cmd = cmd.clone();
                cmd.parse_keys(&self.key_parser)?;
                let hash_tag = if !cmd.keys.is_empty() {
                    // find the hash_tag for the slot which cmd.keys[0] belongs to,
                    // otherwise we may get: (error) CROSSSLOT Keys in request don't hash to the same slot
                    let slot = KeyParser::calc_slot(cmd.keys[0].as_bytes());
                    let missing_slot_error = DtError::RedisTopology(
                        "A required Redis cluster slot has no master owner in the loaded topology"
                            .to_string(),
                    );
                    node.slot_hash_tag_map
                        .get(&slot)
                        .or_dt_error(missing_slot_error)?
                } else {
                    // if the redis cmd has no key, find a hash_tag for any slot in current node
                    let missing_slot_error = DtError::RedisTopology(
                        "A required Redis cluster slot has no master owner in the loaded topology"
                            .to_string(),
                    );
                    let (_, hash_tag) = node
                        .slot_hash_tag_map
                        .iter()
                        .next()
                        .or_dt_error(missing_slot_error)?;
                    hash_tag
                };
                &format!("{}{{{}}}", data_marker.marker, hash_tag)
            } else {
                &data_marker.marker
            };

            let data_marker_cmd =
                RedisCmd::from_str_args(&["SET", key, &data_marker.data_origin_node]);
            log_debug!("data_marker_cmd: [{}] by cmd: [{}]", data_marker_cmd, cmd);
            return Ok(Some(data_marker_cmd));
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrite_expiration_is_decided_once_per_key() {
        let mut skipped = HashSet::new();
        for (db, cmd, now, skip) in [
            (0, "DEL", 10, true),
            (1, "DEL", 10, false),
            (0, "rpush", 11, true),
            (1, "rpush", 21, false),
            (1, "PEXPIREAT", 21, false),
            (0, "PEXPIREAT", 22, true),
            (0, "set", 22, true),
            (0, "PEXPIREAT", 22, true),
        ] {
            let mut entry = RedisEntry::new();
            entry.db_id = db;
            entry.key = String::from("k").into();
            entry.expire_at_ms = Some(if db == 0 { 10 } else { 20 });
            entry.cmd = RedisCmd::from_str_args(&[cmd, "k"]);
            assert_eq!(
                RedisSinker::skip_expired_rewrite(&mut skipped, &entry, || now),
                skip
            );
        }
        assert!(skipped.is_empty());
    }

    #[test]
    fn only_snapshot_restore_uses_remaining_ttl_at_flush() {
        let mut cmd = RedisCmd::from_str_args(&["restore", "k", "0", "data"]);
        assert!(RedisSinker::prepare_restore_ttl(&mut cmd, 100).unwrap());
        assert_eq!(cmd.args[2], b"0");
        cmd.restore_expire_at_ms = Some(120);
        assert!(RedisSinker::prepare_restore_ttl(&mut cmd, 100).unwrap());
        assert_eq!(cmd.args[2], b"20");
        assert!(!RedisSinker::prepare_restore_ttl(&mut cmd, 120).unwrap());
    }
}
