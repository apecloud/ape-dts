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
            redis_object::RedisCmd,
            redis_write_method::RedisWriteMethod,
        },
        row_data::RowData,
        row_type::RowType,
    },
    utils::limit_queue::LimitedQueue,
};
use redis::{Connection, ConnectionLike, Value};
use tokio::{sync::RwLock, time::Instant};

use super::entry_rewriter::{EntryCommands, EntryRewriter};
use crate::{call_batch_fn, data_marker::DataMarker, sinker::base_sinker::BaseSinker, Sinker};

pub struct RedisSinker {
    pub cluster_node: Option<ClusterNode>,
    pub batch_size: usize,
    pub force_rewrite_threshold_mb: u64,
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
            let select = self.select_db(&entry)?;
            let mut commands = Self::entry_commands(
                entry,
                &self.method,
                self.force_rewrite_threshold_mb,
                self.version,
            )?;
            // Confirm SELECT and DEL before sending any commands that depend on them.
            for cmd in select.into_iter().chain(commands.reset.take()) {
                pending.push(cmd);
                count += self.flush(&mut pending).await?;
            }
            loop {
                commands.fill_batch(&mut pending, limit);
                if pending.len() < limit {
                    break;
                }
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

    fn entry_commands(
        entry: RedisEntry,
        method: &RedisWriteMethod,
        force_rewrite_threshold_mb: u64,
        target_version: f32,
    ) -> anyhow::Result<EntryCommands> {
        if !entry.cmd.args.is_empty() {
            return Ok(EntryCommands::single(entry.cmd));
        }

        let rewrite = match method {
            RedisWriteMethod::Restore => {
                force_rewrite_threshold_mb > 0
                    && EntryRewriter::dump_size(&entry.raw_bytes) as u64
                        >= force_rewrite_threshold_mb.saturating_mul(1_000_000)
            }
            RedisWriteMethod::Rewrite => true,
        };
        if rewrite && EntryRewriter::can_rewrite(&entry.value, target_version) {
            EntryRewriter::rewrite(entry)
        } else {
            EntryRewriter::restore(entry, target_version)
        }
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
    use dt_common::meta::redis::redis_object::{
        HashObject, ListObject, RedisObject, StreamObject, StringObject,
    };

    use super::*;

    fn snapshot(value: RedisObject) -> RedisEntry {
        let mut entry = RedisEntry::new();
        entry.key = String::from("k").into();
        entry.is_base = true;
        entry.value = value;
        entry.raw_bytes = vec![1, b'v'];
        entry
    }

    #[test]
    fn restore_forces_rewrite_at_the_configured_dump_size() {
        const MB: usize = 1_000_000;
        for (method, threshold, dump_size, expected) in [
            ("", 512, 13, "restore"),
            ("", 1, MB, "set"),
            ("restore", 0, MB + 1, "restore"),
            ("restore", 1, MB - 1, "restore"),
            ("restore", 1, MB, "set"),
            ("restore", 1, MB + 1, "set"),
            ("restore", u64::MAX, 13, "restore"),
            ("rewrite", 0, 13, "set"),
            ("rewrite", 1, 13, "set"),
        ] {
            let mut entry = snapshot(RedisObject::String(StringObject {
                key: String::from("k").into(),
                value: vec![0, 255].into(),
            }));
            entry.raw_bytes.resize(dump_size - 11, 0);
            let mut commands =
                RedisSinker::entry_commands(entry, &method.parse().unwrap(), threshold, 2.8)
                    .unwrap();
            assert!(commands.reset.is_none());
            let mut batch = vec![];
            commands.fill_batch(&mut batch, 2);
            assert_eq!(batch.len(), 1);
            assert_eq!(
                batch[0].get_name(),
                expected,
                "{method} {threshold} {dump_size}"
            );
            if expected == "set" {
                assert_eq!(batch[0].args[2], [0, 255]);
            } else {
                assert_eq!(batch[0].args[3].len(), dump_size);
            }
        }
    }

    #[test]
    fn key_writes_depend_on_the_payload_and_method() {
        for is_base in [false, true] {
            for (method, expected) in [
                (RedisWriteMethod::Restore, "restore"),
                (RedisWriteMethod::Rewrite, "set"),
            ] {
                let mut entry = snapshot(RedisObject::String(StringObject {
                    key: String::from("k").into(),
                    value: String::from("v").into(),
                }));
                entry.is_base = is_base;
                let mut commands = RedisSinker::entry_commands(entry, &method, 0, 7.0).unwrap();
                let mut batch = vec![];
                commands.fill_batch(&mut batch, 2);
                assert_eq!(batch.len(), 1);
                assert_eq!(batch[0].get_name(), expected);
                assert_eq!(batch[0].args[1], b"k");
            }
        }
    }

    #[test]
    fn restore_rejects_missing_encoded_values() {
        for method in [RedisWriteMethod::Restore, RedisWriteMethod::Rewrite] {
            let entry = RedisEntry::new();
            assert!(RedisSinker::entry_commands(entry, &method, 0, 7.0).is_err());
        }
    }

    #[test]
    fn snapshot_commands_and_cdc_pass_through() {
        for method in [RedisWriteMethod::Restore, RedisWriteMethod::Rewrite] {
            for (is_base, args) in [
                (true, ["SCRIPT", "LOAD", "return 1"]),
                (false, ["RPUSH", "k", "v"]),
            ] {
                let mut entry = RedisEntry::new();
                entry.is_base = is_base;
                entry.cmd = RedisCmd::from_str_args(&args);
                let mut commands = RedisSinker::entry_commands(entry, &method, 0, 7.0).unwrap();
                assert!(commands.reset.is_none());
                let mut batch = vec![];
                commands.fill_batch(&mut batch, 2);
                assert_eq!(batch.len(), 1);
                assert_eq!(batch[0].args_to_string(), args);
            }
        }
    }

    #[test]
    fn list_rewrite_resets_once_and_batches_in_order() {
        let entry = snapshot(RedisObject::List(ListObject {
            key: String::from("k").into(),
            elements: (0..5).map(|n| n.to_string().into()).collect(),
        }));
        let mut commands =
            RedisSinker::entry_commands(entry, &RedisWriteMethod::Rewrite, 0, 7.0).unwrap();
        assert_eq!(
            commands.reset.take().unwrap().args_to_string(),
            ["DEL", "k"]
        );
        for values in [&["0", "1"][..], &["2", "3"], &["4"], &[]] {
            let mut batch = vec![];
            commands.fill_batch(&mut batch, 2);
            assert_eq!(batch.len(), values.len());
            for (cmd, value) in batch.iter().zip(values) {
                assert_eq!(cmd.args_to_string(), ["rpush", "k", value]);
            }
        }
    }

    #[test]
    fn hash_rewrite_applies_field_and_key_deadlines_in_order() {
        let mut hash = HashObject::new();
        hash.key = String::from("k").into();
        hash.value.insert(
            String::from("f").into(),
            (
                String::from("v").into(),
                Some(String::from("4102444800000").into()),
            ),
        );
        let mut entry = snapshot(RedisObject::Hash(hash));
        entry.expire_at_ms = Some(4102444801000);
        let mut fallback =
            RedisSinker::entry_commands(entry.clone(), &RedisWriteMethod::Rewrite, 0, 7.0).unwrap();
        assert!(fallback.reset.is_none());
        let mut batch = vec![];
        fallback.fill_batch(&mut batch, 3);
        assert_eq!(batch[0].get_name(), "restore");
        let mut commands =
            RedisSinker::entry_commands(entry, &RedisWriteMethod::Rewrite, 0, 7.4).unwrap();
        assert!(commands.reset.is_some());
        batch.clear();
        commands.fill_batch(&mut batch, 4);
        assert_eq!(batch.len(), 3);
        assert_eq!(batch[0].args_to_string(), ["hset", "k", "f", "v"]);
        assert_eq!(
            batch[1].args_to_string(),
            ["hpexpireat", "k", "4102444800000", "fields", "1", "f"]
        );
        assert_eq!(
            batch[2].args_to_string(),
            ["PEXPIREAT", "k", "4102444801000"]
        );
    }

    #[test]
    fn expired_rewrite_does_not_delete_the_target() {
        let mut entry = snapshot(RedisObject::new("list"));
        entry.expire_at_ms = Some(1);
        let mut commands =
            RedisSinker::entry_commands(entry, &RedisWriteMethod::Rewrite, 0, 7.0).unwrap();
        assert!(commands.reset.is_none());
        let mut batch = vec![];
        commands.fill_batch(&mut batch, 2);
        assert!(batch.is_empty());
    }

    #[test]
    fn unsupported_metadata_keeps_the_original_dump() {
        let mut stream = StreamObject::new();
        stream.min_rewrite_version = Some(7.0);
        assert!(EntryRewriter::can_rewrite(
            &RedisObject::Stream(stream.clone()),
            7.0
        ));
        for value in [
            RedisObject::new("module"),
            RedisObject::new("stream"),
            RedisObject::Stream(stream),
        ] {
            let mut entry = snapshot(value);
            entry.raw_bytes.resize(1_000_000, 0);
            let mut commands =
                RedisSinker::entry_commands(entry, &RedisWriteMethod::Restore, 1, 6.2).unwrap();
            assert!(commands.reset.is_none());
            let mut batch = vec![];
            commands.fill_batch(&mut batch, 2);
            assert_eq!(batch.len(), 1);
            assert_eq!(batch[0].get_name(), "restore");
            assert_eq!(batch[0].args[3][1..3], [1, b'v']);
        }
    }
}
