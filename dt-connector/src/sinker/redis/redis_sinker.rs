use std::sync::Arc;

use anyhow::bail;
use async_trait::async_trait;
use dt_common::rid;
use dt_common::router::DtRouter;
use dt_common::{
    error::{DtError, DtOptionExt},
    log_debug,
    meta::{
        col_value::ColValue,
        dt_data::{DtData, DtItem},
        rdb_meta_manager::RdbMetaManager,
        redis::{
            cluster_node::ClusterNode,
            command::{cmd_encoder::CmdEncoder, key_parser::KeyParser},
            redis_entry::RedisEntry,
            redis_object::{RedisCmd, RedisObject},
            redis_write_method::RedisWriteMethod,
        },
        row_data::RowData,
        row_type::RowType,
    },
    utils::limit_queue::LimitedQueue,
};
use redis::{Connection, ConnectionLike, Value};
use tokio::{sync::RwLock, time::Instant};

use super::entry_rewriter::EntryRewriter;
use crate::{call_batch_fn, data_marker::DataMarker, sinker::base_sinker::BaseSinker, Sinker};

pub struct RedisSinker {
    pub cluster_node: Option<ClusterNode>,
    pub batch_size: usize,
    pub rewrite_threshold_mib: u64,
    pub conn: Connection,
    pub now_db_id: i64,
    pub version: f32,
    pub method: RedisWriteMethod,
    pub meta_manager: Option<RdbMetaManager>,
    pub base_sinker: BaseSinker,
    pub data_marker: Option<Arc<RwLock<DataMarker>>>,
    pub key_parser: KeyParser,
    pub router: Option<DtRouter>,
}

#[async_trait]
impl Sinker for RedisSinker {
    async fn sink_raw(&mut self, mut data: Vec<DtItem>, _batch: bool) -> anyhow::Result<()> {
        if data.is_empty() {
            return Ok(());
        }

        let mut pending = Vec::new();
        let limit = if self.cluster_node.is_some() && self.data_marker.is_some() {
            1
        } else {
            self.batch_size.max(1)
        };
        let mut data_size = 0;
        let mut count = 0;
        for item in &mut data {
            data_size += item.dt_data.get_data_size();
            let DtData::Redis { entry } = &mut item.dt_data else {
                continue;
            };
            if let Some(cmd) = self.select_db(entry)? {
                pending.push(cmd);
                count += 1;
                if pending.len() == limit {
                    self.batch_sink(&mut pending).await?;
                    pending.clear();
                }
            }
            if Self::should_rewrite_restore(
                entry,
                &self.method,
                self.rewrite_threshold_mib,
                self.version,
            ) {
                self.batch_sink(&mut pending).await?;
                pending.clear();
                count += self.sink_large_key(entry, limit).await?;
                continue;
            }
            for cmd in self.entry_commands(entry)? {
                pending.push(cmd);
                count += 1;
                if pending.len() == limit {
                    self.batch_sink(&mut pending).await?;
                    pending.clear();
                }
            }
        }
        self.batch_sink(&mut pending).await?;
        if limit == 1 {
            self.base_sinker
                .update_serial_monitor(data.len() as u64, data_size)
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

    fn entry_commands(
        &self,
        entry: &mut RedisEntry,
    ) -> anyhow::Result<Box<dyn Iterator<Item = RedisCmd> + Send>> {
        if matches!(self.method, RedisWriteMethod::Rewrite)
            && !matches!(entry.value, RedisObject::Module(_))
        {
            let expire = EntryRewriter::rewrite_expire(entry)?;
            let value = std::mem::replace(&mut entry.value, RedisObject::Unknown);
            return Ok(Box::new(
                EntryRewriter::rewrite_object(value)?.chain(expire),
            ));
        }
        let cmd = if entry.is_raw() {
            EntryRewriter::rewrite_as_restore(entry, self.version)?
        } else {
            std::mem::take(&mut entry.cmd)
        };
        Ok(Box::new(std::iter::once(cmd)))
    }

    fn should_rewrite_restore(
        entry: &RedisEntry,
        method: &RedisWriteMethod,
        threshold_mib: u64,
        target_version: f32,
    ) -> bool {
        if target_version < 3.0
            || threshold_mib == 0
            || !matches!(method, RedisWriteMethod::Restore)
            || !entry.is_raw()
        {
            return false;
        }
        // DUMP includes the type byte, two-byte version and eight-byte checksum.
        let dump_size = entry.raw_bytes.len() as u64 + 11;
        dump_size > threshold_mib.saturating_mul(1 << 20)
            && match &entry.value {
                RedisObject::Stream(stream) => {
                    target_version >= 5.0 && stream.can_rewrite_losslessly
                }
                // Preserve module data and hash field expiry metadata verbatim.
                RedisObject::Module(_) | RedisObject::Unknown => false,
                RedisObject::Hash(hash) => hash.value.values().all(|(_, ttl)| ttl.is_none()),
                _ => true,
            }
    }

    async fn sink_large_key(
        &mut self,
        entry: &mut RedisEntry,
        limit: usize,
    ) -> anyhow::Result<u64> {
        if entry
            .expire_at_ms
            .is_some_and(|at| at <= chrono::Utc::now().timestamp_millis())
        {
            return Ok(0);
        }
        let value = std::mem::replace(&mut entry.value, RedisObject::Unknown);
        let commands = EntryRewriter::rewrite_object(value)?;
        let mut del = RedisCmd::from_str_args(&["DEL"]);
        del.add_redis_arg(&entry.key);
        self.batch_sink(std::slice::from_mut(&mut del)).await?;

        let mut count = 1;
        for mut batch in Self::rewrite_batches(commands, limit) {
            self.batch_sink(&mut batch).await?;
            count += batch.len() as u64;
        }
        if let Some(deadline) = entry.expire_at_ms {
            let mut expire = RedisCmd::from_str_args(&["PEXPIREAT"]);
            expire.add_redis_arg(&entry.key);
            expire.add_str_arg(&deadline.to_string());
            self.batch_sink(std::slice::from_mut(&mut expire)).await?;
            count += 1;
        }
        Ok(count)
    }

    fn rewrite_batches(
        mut commands: impl Iterator<Item = RedisCmd>,
        limit: usize,
    ) -> impl Iterator<Item = Vec<RedisCmd>> {
        std::iter::from_fn(move || {
            let batch: Vec<_> = commands.by_ref().take(limit).collect();
            (!batch.is_empty()).then_some(batch)
        })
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
                && !EntryRewriter::prepare_restore_ttl(cmd, chrono::Utc::now().timestamp_millis())?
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
    use dt_common::meta::redis::redis_object::ListObject;

    use super::*;

    #[test]
    fn large_key_restore_threshold_uses_dump_size() {
        let mut entry = RedisEntry::new();
        entry.is_base = true;
        entry.value = RedisObject::new("list");
        let restore = RedisWriteMethod::Restore;
        for (dump_size, expected) in [(1 << 20, false), ((1 << 20) + 1, true)] {
            entry.raw_bytes.resize(dump_size - 11, 0);
            assert_eq!(
                RedisSinker::should_rewrite_restore(&entry, &restore, 1, 3.0),
                expected
            );
        }
        assert!(!RedisSinker::should_rewrite_restore(
            &entry, &restore, 0, 3.0
        ));
        assert!(!RedisSinker::should_rewrite_restore(
            &entry,
            &RedisWriteMethod::Rewrite,
            1,
            3.0
        ));
        assert!(!RedisSinker::should_rewrite_restore(
            &entry, &restore, 1, 2.8
        ));
        entry.is_base = false;
        assert!(!RedisSinker::should_rewrite_restore(
            &entry, &restore, 1, 3.0
        ));
    }

    #[test]
    fn large_key_list_rewrite_batches_preserve_order() {
        let list = ListObject {
            key: String::from("list").into(),
            elements: (0..5).map(|n| n.to_string().into()).collect(),
        };
        let commands = EntryRewriter::rewrite_object(RedisObject::List(list)).unwrap();
        let mut batches = RedisSinker::rewrite_batches(commands, 2);
        for values in [&["0", "1"][..], &["2", "3"], &["4"]] {
            let batch = batches.next().unwrap();
            assert_eq!(batch.len(), values.len());
            for (cmd, value) in batch.iter().zip(values) {
                assert_eq!(cmd.args, [b"rpush".as_slice(), b"list", value.as_bytes()]);
            }
        }
        assert!(batches.next().is_none());
    }
}
