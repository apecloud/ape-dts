use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, LazyLock,
    },
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{bail, Context};
use async_trait::async_trait;
use dt_common::{
    config::{
        config_enums::{DbType, ExtractType},
        config_token_parser::{ConfigTokenParser, TokenEscapePair},
    },
    error::DtError,
    filter::DtFilter,
    log_debug, log_error, log_info, log_position, log_warn,
    meta::{
        dt_data::DtData,
        position::{aggregator::redis::RedisPositionAggregator, Position, Progress},
        redis::{command::key_parser::KeyParser, redis_entry::RedisEntry, redis_object::RedisCmd},
    },
    resource::ResourceKind,
    rid,
    utils::{sql_util::SqlUtil, time_util::TimeUtil},
};
use tokio::{sync::Mutex, time::Instant};

use super::redis_client::RedisClient;
use crate::{
    extractor::{
        base_extractor::{BaseExtractor, ExtractState},
        redis::{
            rdb::{rdb_parser::RdbParser, reader::RdbReader},
            redis_resp_types::Value,
        },
        resumer::{recovery::Recovery, utils::ResumerUtil},
    },
    Extractor,
};

pub struct RedisPsyncExtractor {
    pub base_extractor: BaseExtractor,
    pub rdb_split_threshold_mb: u64,
    pub extract_state: ExtractState,
    pub conn: RedisClient,
    pub repl_id: String,
    pub repl_offset: u64,
    pub repl_port: u64,
    pub now_db_id: i64,
    pub keepalive_interval_secs: u64,
    pub heartbeat_interval_secs: u64,
    pub heartbeat_key: String,
    pub progress: Arc<Mutex<Progress>>,
    pub filter: DtFilter,
    pub extract_type: ExtractType,
    pub recovery: Option<Arc<dyn Recovery + Send + Sync>>,
    pub cluster_node: Option<RedisPsyncNode>,
    pub wait_task_finish: bool,
}

#[derive(Clone)]
pub struct RedisPsyncNode {
    pub id: String,
    pub address: String,
    pub heartbeat_hash_tag: Option<String>,
}

#[async_trait]
impl Extractor for RedisPsyncExtractor {
    async fn extract(&mut self) -> anyhow::Result<()> {
        if let Some(recovery) = &self.recovery {
            if let Some(position) = recovery.get_cdc_resume_position().await {
                match &position {
                    Position::Redis {
                        repl_id,
                        repl_offset,
                        repl_port,
                        now_db_id,
                        ..
                    } => {
                        log_info!("redis psync recovery from repl_id:[{}], repl_offset:[{}], repl_port:[{}], now_db_id:[{}]", repl_id, repl_offset, repl_port, now_db_id);
                        self.repl_id = repl_id.to_owned();
                        self.repl_offset = *repl_offset;
                        self.repl_port = *repl_port;
                        self.now_db_id = *now_db_id;
                    }
                    _ => {
                        log_warn!("position:{} is not a valid redis psync position", position);
                    }
                }
            }
        }

        log_info!(
            "RedisPsyncExtractor starts, repl_id: {}, repl_offset: {}, now_db_id: {}, 
             keepalive_interval_secs: {}, heartbeat_interval_secs: {}, heartbeat_key: {}",
            self.repl_id,
            self.repl_offset,
            self.now_db_id,
            self.keepalive_interval_secs,
            self.heartbeat_interval_secs,
            self.heartbeat_key
        );

        let full_sync = self.start_psync().await?;
        if full_sync {
            // server won't send rdb if it's NOT full sync
            self.receive_rdb().await?;
        }

        if matches!(
            self.extract_type,
            ExtractType::Cdc | ExtractType::SnapshotAndCdc
        ) {
            self.receive_aof().await?;
        }

        if self.wait_task_finish {
            self.base_extractor
                .wait_task_finish(&mut self.extract_state)
                .await
        } else {
            self.extract_state.monitor.try_flush(true).await;
            Ok(())
        }
    }

    async fn close(&mut self) -> anyhow::Result<()> {
        self.conn.close().await
    }
}

impl RedisPsyncExtractor {
    pub async fn start_psync(&mut self) -> anyhow::Result<bool> {
        // replconf listening-port [port]
        let repl_port = self.repl_port.to_string();
        let repl_cmd = RedisCmd::from_str_args(&["replconf", "listening-port", &repl_port]);
        log_info!("repl command: {}", repl_cmd.to_string());

        self.conn.send(&repl_cmd).await?;
        if let Value::Okay = self.conn.read().await? {
        } else {
            bail!(DtError::RedisResultError(
                "REPLCONF listening-port response is not OK".to_string()
            ))
        }

        let full_sync = self.repl_id.is_empty() && self.repl_offset == 0;
        let (repl_id, repl_offset) = if full_sync {
            ("?".to_string(), "-1".to_string())
        } else {
            (self.repl_id.clone(), self.repl_offset.to_string())
        };

        // PSYNC [repl_id] [offset]
        let psync_cmd = RedisCmd::from_str_args(&["PSYNC", &repl_id, &repl_offset]);
        log_info!("PSYNC command: {}", psync_cmd.to_string());
        self.conn.send(&psync_cmd).await?;
        // Redis sends LF keepalives while another background job delays the snapshot.
        let value = loop {
            match self.conn.read_with_len().await? {
                (Value::Nil, 1) => continue,
                (reply, _) => break reply,
            }
        };

        if let Value::Status(s) = value {
            log_info!("PSYNC command response status: {:?}", s);
            if full_sync {
                let mut tokens = s.split_whitespace();
                let response_type = tokens.next();
                let repl_id = tokens.next();
                let repl_offset = tokens.next();
                if response_type != Some("FULLRESYNC") || repl_id.is_none() || repl_offset.is_none()
                {
                    bail!(DtError::RedisResultError(format!(
                        "invalid PSYNC full-resync response: {s}"
                    )))
                }
                self.repl_id = repl_id.unwrap_or_default().to_string();
                self.repl_offset = repl_offset.unwrap_or_default().parse::<u64>().context(
                    DtError::RedisResultError(format!(
                        "invalid replication offset in PSYNC response: {s}"
                    )),
                )?;
            } else if s != "CONTINUE" {
                bail!(DtError::RedisResultError(
                    "PSYNC command response is not CONTINUE".to_string()
                ))
            }
        } else {
            bail!(DtError::RedisResultError(
                "PSYNC command response is not a status response".to_string()
            ))
        };
        Ok(full_sync)
    }

    async fn receive_rdb(&mut self) -> anyhow::Result<()> {
        let cluster_node = self.cluster_node.clone();
        let repl_id = self.repl_id.clone();
        let repl_port = self.repl_port;
        let repl_offset = self.repl_offset;

        let stream_reader = &mut self.conn;
        // format: \n\n\n$<length>\r\n<rdb>
        loop {
            let buf = stream_reader.read_bytes(1).await?;
            if buf[0] == b'\n' {
                continue;
            }
            if buf[0] != b'$' {
                bail!(DtError::RedisResultError(format!(
                    "invalid rdb format, expected '$', got byte: {}",
                    buf[0]
                )))
            }
            break;
        }

        // length of rdb data
        let mut rdb_length_str = String::new();
        loop {
            let buf = stream_reader.read_bytes(1).await?;
            if buf[0] == b'\n' {
                break;
            }
            if buf[0] != b'\r' {
                rdb_length_str.push(buf[0] as char);
            }
        }
        let rdb_length = rdb_length_str.parse::<usize>()?;

        let reader = RdbReader::new(stream_reader, rdb_length);
        let mut parser = RdbParser::new(reader, self.now_db_id, self.rdb_split_threshold_mb);

        let version = parser.load_meta().await?;
        log_info!("source redis version: {:?}", version);

        while let Some(entry) = parser.load_entry().await? {
            self.now_db_id = entry.db_id;
            if matches!(
                self.extract_type,
                ExtractType::Snapshot | ExtractType::SnapshotAndCdc
            ) {
                if let Some(data_marker) = &self.extract_state.data_marker {
                    if data_marker.is_redis_marker_info(&entry) {
                        continue;
                    }
                }

                Self::push_to_buf(
                    &self.base_extractor,
                    &mut self.extract_state,
                    &self.filter,
                    entry,
                    Position::None,
                )
                .await?;
            }
        }
        log_info!(
            "end extracting data from rdb, all count: {}",
            self.extract_state.monitor.counters.pushed_record_count
        );

        // this log to mark the snapshot rdb was all received
        let position = Self::position_from_parts(
            &cluster_node,
            &repl_id,
            repl_port,
            repl_offset + 1,
            parser.now_db_id,
            String::default(),
        )
        .await;
        log_position!("start_aof_position | {}", position.to_string());
        Ok(())
    }

    async fn receive_aof(&mut self) -> anyhow::Result<()> {
        let heartbeat_db_key = ConfigTokenParser::parse(
            &self.heartbeat_key,
            &['.'],
            &TokenEscapePair::from_char_pairs(SqlUtil::get_escape_pairs(&DbType::Redis)),
        );
        let heartbeat_db_id = if heartbeat_db_key.len() == 2 {
            heartbeat_db_key[0].parse()?
        } else {
            i64::MIN
        };

        let heartbeat_key = if heartbeat_db_key.len() == 2 {
            self.node_heartbeat_key(&heartbeat_db_key[1])
        } else {
            String::new()
        };

        // start heartbeat
        if heartbeat_db_key.len() == 2 {
            self.start_heartbeat(
                heartbeat_db_id,
                &heartbeat_key,
                self.base_extractor.shut_down.clone(),
            )
            .await?;
        } else {
            log_info!("heartbeat disabled, heartbeat_tb should be like db.key");
        }

        let mut heartbeat_timestamp = String::new();
        let mut start_time = Instant::now();
        loop {
            // heartbeat
            if start_time.elapsed().as_secs() >= self.keepalive_interval_secs {
                self.keep_alive_ack().await?;
                start_time = Instant::now();
            }

            let (value, n) = self.conn.read_with_len().await?;
            if Value::Nil == value {
                TimeUtil::sleep_millis(1).await;
                continue;
            }

            self.repl_offset += n as u64;
            let cmd = self.handle_redis_value(value).await?;
            log_debug!("received cmd: [{}]", cmd);

            if !cmd.args.is_empty() {
                let cmd_name = cmd.get_name().to_ascii_lowercase();

                // switch db
                if cmd_name == "select" {
                    self.now_db_id = String::from_utf8(cmd.args[1].clone())?.parse::<i64>()?;
                    continue;
                }

                // get timestamp generated by heartbeat
                if cmd_name == "set"
                    && self.now_db_id == heartbeat_db_id
                    && cmd
                        .args
                        .get(1)
                        .is_some_and(|key| key == heartbeat_key.as_bytes())
                {
                    let mut timestamp = cmd.get_str_arg(2);
                    if self.cluster_node.is_some() {
                        RedisPositionAggregator::merge_timestamp(
                            &heartbeat_timestamp,
                            &mut timestamp,
                        );
                    }
                    heartbeat_timestamp = timestamp;
                    let position = self.current_position(heartbeat_timestamp.clone()).await;
                    self.base_extractor
                        .push_dt_data(&mut self.extract_state, DtData::Heartbeat {}, position)
                        .await?;
                    continue;
                }

                let position = self.current_position(heartbeat_timestamp.clone()).await;

                // transaction begin
                // if there is only 1 command in a transaction, MULTI/EXEC won't be saved in aof.
                // but in our two-way sync scenario, it is OK since we will always add an additional
                // SET command as data marker following MULTI
                if cmd_name == "multi" {
                    // since not all commands are wrapped by MULTI and EXEC,
                    // in two-way sync scenario, we must push both DtData::Begin and DtData::Commit
                    // to buf to make sure:
                    // 1, only the first command following MULTI be considered as data marker info.
                    // 2, data_marker will be reset following EXEC.
                    self.extract_state
                        .refresh_and_check_data_marker(&DtData::Begin {});
                    // ignore MULTI & EXEC
                    continue;
                }

                // transaction end
                if cmd_name == "exec" {
                    self.extract_state
                        .refresh_and_check_data_marker(&DtData::Commit { xid: String::new() });
                    continue;
                }

                // a single ping(should NOT be in a transaction)
                if cmd_name == "ping" {
                    self.base_extractor
                        .push_dt_data(&mut self.extract_state, DtData::Heartbeat {}, position)
                        .await?;
                    continue;
                }

                // filter dangerous cmds, eg: flushdb, flushall
                if self.filter.filter_cmd(&cmd_name) {
                    continue;
                }

                // build entry and push it to buffer
                let mut entry = RedisEntry::new();
                entry.cmd = cmd;
                entry.db_id = self.now_db_id;

                Self::push_to_buf(
                    &self.base_extractor,
                    &mut self.extract_state,
                    &self.filter,
                    entry,
                    position,
                )
                .await?;
            }
        }
    }

    async fn handle_redis_value(&mut self, value: Value) -> anyhow::Result<RedisCmd> {
        let mut cmd = RedisCmd::new();
        match value {
            Value::Bulk(values) => {
                for v in values {
                    match v {
                        Value::Data(data) => cmd.add_arg(data),
                        _ => {
                            log_error!("received unexpected value in aof bulk: {:?}", v);
                            break;
                        }
                    }
                }
            }
            v => {
                bail!(DtError::RedisResultError(format!(
                    "received unexpected aof value: {:?}",
                    v
                )))
            }
        }
        Ok(cmd)
    }

    async fn current_position(&self, timestamp: String) -> Position {
        self.position_with_offset(self.repl_offset, self.now_db_id, timestamp)
            .await
    }

    fn node_heartbeat_key(&self, key: &str) -> String {
        if let Some(hash_tag) = self
            .cluster_node
            .as_ref()
            .and_then(|node| node.heartbeat_hash_tag.as_ref())
        {
            format!("{}{{{}}}", key, hash_tag)
        } else {
            key.to_string()
        }
    }

    async fn position_with_offset(
        &self,
        repl_offset: u64,
        now_db_id: i64,
        timestamp: String,
    ) -> Position {
        Self::position_from_parts(
            &self.cluster_node,
            &self.repl_id,
            self.repl_port,
            repl_offset,
            now_db_id,
            timestamp,
        )
        .await
    }

    async fn position_from_parts(
        cluster_node: &Option<RedisPsyncNode>,
        repl_id: &str,
        repl_port: u64,
        repl_offset: u64,
        now_db_id: i64,
        timestamp: String,
    ) -> Position {
        if let Some(node) = cluster_node {
            return Position::Redis {
                node_id: Some(node.id.clone()),
                address: Some(node.address.clone()),
                repl_id: repl_id.to_string(),
                repl_port,
                repl_offset,
                now_db_id,
                timestamp,
            };
        }

        Position::Redis {
            node_id: None,
            address: None,
            repl_id: repl_id.to_string(),
            repl_port,
            repl_offset,
            now_db_id,
            timestamp,
        }
    }

    async fn keep_alive_ack(&mut self) -> anyhow::Result<()> {
        // send replconf ack to keep the connection alive
        let mut position_repl_offset = self.repl_offset;
        let committed_position = {
            let progress = self.progress.lock().await;
            if let Some(cluster_node) = &self.cluster_node {
                let position_key = ResumerUtil::get_key_from_position(&Position::Redis {
                    node_id: Some(cluster_node.id.clone()),
                    address: Some(cluster_node.address.clone()),
                    repl_id: String::new(),
                    repl_port: 0,
                    repl_offset: 0,
                    now_db_id: 0,
                    timestamp: String::default(),
                });
                progress
                    .committed_positions
                    .get(&position_key)
                    .cloned()
                    .unwrap_or_else(|| progress.committed_position.clone())
            } else {
                progress.committed_position.clone()
            }
        };
        if let Position::Redis {
            node_id,
            address,
            repl_offset,
            ..
        } = committed_position
        {
            if let Some(cluster_node) = &self.cluster_node {
                let same_node = node_id.as_deref() == Some(cluster_node.id.as_str())
                    || address.as_deref() == Some(cluster_node.address.as_str());
                if same_node && repl_offset >= self.repl_offset {
                    position_repl_offset = repl_offset
                }
            } else if repl_offset >= self.repl_offset {
                position_repl_offset = repl_offset
            }
        }

        let repl_offset = &position_repl_offset.to_string();
        let args = vec!["replconf", "ack", repl_offset];
        let cmd = RedisCmd::from_str_args(&args);
        log_info!("replconf ack cmd: {}", cmd.to_string());
        if let Err(err) = self.conn.send(&cmd).await {
            log_error!("replconf ack failed, error: {:?}", err);
        }
        Ok(())
    }

    async fn start_heartbeat(
        &self,
        db_id: i64,
        key: &str,
        shut_down: Arc<AtomicBool>,
    ) -> anyhow::Result<()> {
        log_info!(
            "try starting heartbeat, heartbeat_interval_secs: {}, db_id: {}, key: {}",
            self.heartbeat_interval_secs,
            db_id,
            key
        );

        if self.heartbeat_interval_secs == 0 || db_id == i64::MIN || key.is_empty() {
            log_info!("heartbeat disabled, heartbeat_tb should be like db_id.key");
            return Ok(());
        }

        let mut conn = RedisClient::new(&self.conn.url, &self.conn.connection_auth).await?;
        let heartbeat_interval_secs = self.heartbeat_interval_secs;
        let key = key.to_string();

        tokio::spawn(async move {
            // set db
            let cmd = RedisCmd::from_str_args(&["SELECT", &db_id.to_string()]);
            if let Err(err) = conn.send(&cmd).await {
                log_error!(
                    "heartbeat failed, cmd: {}, error: {:?}",
                    cmd.to_string(),
                    err
                );
            }

            let mut start_time = Instant::now();
            while !shut_down.load(Ordering::Acquire) {
                if start_time.elapsed().as_secs() >= heartbeat_interval_secs {
                    if let Err(error) = Self::heartbeat(&key, &mut conn).await {
                        log_error!("heartbeat failed: {error:#}");
                        break;
                    }
                    start_time = Instant::now();
                }
                TimeUtil::sleep_millis(1000 * heartbeat_interval_secs).await;
            }
        });
        log_info!("heartbeat started");
        Ok(())
    }

    async fn heartbeat(key: &str, conn: &mut RedisClient) -> anyhow::Result<()> {
        // send `SET heartbeat_key current_timestamp` by another connection to generate timestamp
        let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH)?;
        let timestamp =
            since_epoch.as_secs() * 1000 + since_epoch.subsec_nanos() as u64 / 1_000_000;
        let heartbeat_value = Position::format_timestamp_millis(timestamp as i64);

        let cmd = RedisCmd::from_str_args(&["SET", key, &heartbeat_value]);
        log_info!("heartbeat cmd: {}", cmd.to_string());
        if let Err(err) = conn.send(&cmd).await {
            log_error!("heartbeat failed, error: {:?}", err);
        }
        Ok(())
    }

    // RID omits empty segments. Reserve hex: for empty, non-UTF-8 and ambiguous keys.
    fn key_name(key: &[u8]) -> String {
        match std::str::from_utf8(key) {
            Ok(text) if !text.is_empty() && !text.starts_with("hex:") => text.to_owned(),
            _ => format!("hex:{}", hex::encode(key)),
        }
    }

    fn filter_entry(filter: &DtFilter, entry: &mut RedisEntry) -> anyhow::Result<bool> {
        let db = rid!(entry.db_id.to_string());
        let filter_keys = filter
            .resource_filters()
            .get(&ResourceKind::Key)
            .is_some_and(|rules| !rules.include_set.is_empty() || !rules.exclude_set.is_empty());
        if !filter_keys {
            return filter.filter(db);
        }
        if entry.is_base {
            return filter.filter(db.child(Self::key_name(entry.key.as_bytes())));
        }
        // Skip excluded databases before attempting to parse their commands.
        if filter.filter(&db)? {
            return Ok(true);
        }

        static PARSER: LazyLock<anyhow::Result<KeyParser>> = LazyLock::new(KeyParser::new);
        let cmd = &mut entry.cmd;
        cmd.parse_keys(
            PARSER
                .as_ref()
                .map_err(|error| anyhow::anyhow!("{error:#}"))?,
        )?;
        if cmd.name == "REPLCONF"
            && cmd
                .args
                .get(1)
                .is_some_and(|arg| arg.eq_ignore_ascii_case(b"GETACK"))
        {
            return Ok(true);
        }
        let mut keys = cmd.keys();
        let key = keys
            .next()
            .with_context(|| format!("Redis command {} has no keys for [source.key]", cmd.name))?;
        if keys.next().is_some() {
            let message = format!(
                "Redis command {} has multiple keys in DB {}. [source.key] requires a single key",
                cmd.name, entry.db_id
            );
            log_error!("{}", message);
            bail!(DtError::RedisCmdError(message));
        }
        // Declared keys do not cover indirect access or another database.
        if matches!(
            cmd.name.as_str(),
            "EVAL" | "EVALSHA" | "FCALL" | "SORT" | "MOVE" | "MIGRATE"
        ) {
            bail!(
                "cannot determine all keys of Redis command {} with [source.key]",
                cmd.name
            );
        }
        filter.filter(db.child(Self::key_name(key)))
    }

    pub async fn push_to_buf(
        base_extractor: &BaseExtractor,
        extract_state: &mut ExtractState,
        filter: &DtFilter,
        mut entry: RedisEntry,
        position: Position,
    ) -> anyhow::Result<()> {
        entry.data_size = entry.get_data_malloc_size();
        extract_state.record_extracted_metrics(1, entry.data_size as u64);
        let mut data = DtData::Redis { entry };
        // Consume replication markers before applying user key rules.
        let Some(origin) = extract_state.preprocess_dt_data(&data).await? else {
            return Ok(());
        };
        if let DtData::Redis { entry } = &mut data {
            if Self::filter_entry(filter, entry)? {
                data = DtData::Heartbeat {};
            }
        }
        base_extractor
            .emit_dt_data(extract_state, data, position, origin)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use dt_common::config::filter_config::{FilterConfig, FilterSectionConfig};
    use dt_common::meta::redis::rdb_value::RdbValue;
    use dt_common::{
        meta::dt_queue::DtQueue,
        monitor::{task_monitor::MonitorType, task_monitor_handle::TaskMonitorHandle},
        time_filter::TimeFilter,
    };

    use super::*;
    use crate::data_marker::DataMarker;
    use crate::extractor::extractor_monitor::ExtractorMonitor;
    use crate::sinker::redis::entry_rewriter::EntryRewriter;

    async fn queue() -> (BaseExtractor, ExtractState) {
        let base = BaseExtractor {
            buffer: Arc::new(DtQueue::new(1, 0, None, None)),
            router: None,
            shut_down: Arc::new(AtomicBool::new(false)),
        };
        let state = ExtractState {
            monitor: ExtractorMonitor::new(
                TaskMonitorHandle::noop(MonitorType::Extractor),
                String::new(),
            )
            .await,
            data_marker: None,
            time_filter: TimeFilter::default(),
        };
        (base, state)
    }

    fn cdc_position() -> Position {
        Position::Redis {
            node_id: Some("node-1".into()),
            address: Some("host:6379".into()),
            repl_id: "repl".into(),
            repl_port: 10008,
            repl_offset: 42,
            now_db_id: 0,
            timestamp: String::new(),
        }
    }

    #[tokio::test]
    async fn redis_key_filter_preserves_markers_and_positions() {
        let (base, mut state) = queue().await;
        let include = |value: &str| FilterSectionConfig {
            include_rules: Some(value.into()),
            ..Default::default()
        };
        let config = FilterConfig::Basic(
            [
                ("db".into(), include("0")),
                ("key".into(), include("0.keep*")),
            ]
            .into(),
            Default::default(),
        );
        let filter = DtFilter::from_config(&config, DbType::Redis).unwrap();
        let mut data = vec![0xfc];
        data.extend_from_slice(&4102444801000i64.to_le_bytes());
        data.extend_from_slice(&[1, 1, b'k', 1, 1, b'a', 0xff]);
        let mut cursor = Cursor::new(data.as_slice());
        let reader = RdbReader::new(&mut cursor, data.len());
        let mut parser = RdbParser::new(reader, 0, 0);
        // DEL, RPUSH, expiration and final metadata must all be filtered.
        for _ in 0..4 {
            let entry = parser.load_entry().await.unwrap().unwrap();
            RedisPsyncExtractor::push_to_buf(&base, &mut state, &filter, entry, Position::None)
                .await
                .unwrap();
            assert!(matches!(
                base.buffer.pop().await.unwrap().dt_data,
                DtData::Heartbeat {}
            ));
        }
        assert!(parser.load_entry().await.unwrap().is_none());

        state.data_marker = Some(DataMarker {
            marker: "marker".into(),
            do_nodes: ["source".into()].into(),
            reset: true,
            ..Default::default()
        });
        let command = |args: &[&str]| {
            let mut entry = RedisEntry::new();
            entry.cmd = RedisCmd::from_str_args(args);
            entry
        };
        let marker = command(&["SET", "marker", "source"]);
        RedisPsyncExtractor::push_to_buf(&base, &mut state, &filter, marker, cdc_position())
            .await
            .unwrap();
        assert!(base.buffer.is_empty());
        for (key, skipped) in [("skip", true), ("keep:1", false)] {
            let entry = command(&["SET", key, "v"]);
            RedisPsyncExtractor::push_to_buf(&base, &mut state, &filter, entry, cdc_position())
                .await
                .unwrap();
            let item = base.buffer.pop().await.unwrap();
            assert_eq!(item.position, cdc_position());
            assert_eq!(item.data_origin_node, "source");
            assert_eq!(matches!(item.dt_data, DtData::Heartbeat {}), skipped);
        }
        let mixed = command(&["DEL", "keep:1", "skip"]);
        assert!(RedisPsyncExtractor::push_to_buf(
            &base,
            &mut state,
            &filter,
            mixed,
            cdc_position()
        )
        .await
        .is_err());
        assert!(base.buffer.is_empty());
    }

    #[tokio::test]
    async fn snapshot_commands_enter_the_queue_individually_before_cdc() {
        let (base, mut state) = queue().await;
        let mut filter = DtFilter::new(DbType::Redis);
        filter.add_include(rid!("0")).unwrap();
        let mut data = vec![0xfc];
        data.extend_from_slice(&4102444801000i64.to_le_bytes());
        data.extend_from_slice(&[1, 1, b'k', 2, 1, b'a', 1, b'b', 0xff]);
        let mut cursor = Cursor::new(data.as_slice());
        let reader = RdbReader::new(&mut cursor, data.len());
        let mut parser = RdbParser::new(reader, 0, 0);
        for (expected, size) in [
            (&["DEL", "k"][..], 1),
            (&["rpush", "k", "a"], 2),
            (&["rpush", "k", "b"], 2),
            (&["PEXPIREAT", "k", "4102444801000"], 1 + size_of::<i64>()),
        ] {
            let entry = parser.load_entry().await.unwrap().unwrap();
            RedisPsyncExtractor::push_to_buf(&base, &mut state, &filter, entry, Position::None)
                .await
                .unwrap();
            assert_eq!(base.buffer.get_curr_size(), size as u64);
            let item = base.buffer.pop().await.unwrap();
            assert_eq!(base.buffer.get_curr_size(), 0);
            assert_eq!(item.position, Position::None);
            let DtData::Redis { mut entry } = item.dt_data else {
                panic!("expected Redis item")
            };
            assert!(entry.cmd.args.is_empty());
            assert!(matches!(
                entry.rdb_value,
                Some(RdbValue::Del | RdbValue::List(_) | RdbValue::ExpireAt(_))
            ));
            EntryRewriter::rewrite(&mut entry, 7.0).unwrap();
            assert_eq!(entry.cmd.args_to_string(), expected);
            assert_eq!(entry.data_size, size);
        }
        let summary = parser.load_entry().await.unwrap().unwrap();
        assert!(matches!(summary.rdb_value, Some(RdbValue::Metadata(meta)) if meta.logic_len == 2));
        assert!(parser.load_entry().await.unwrap().is_none());
        let mut entry = RedisEntry::new();
        entry.cmd = RedisCmd::from_str_args(&["RPUSH", "k", "c"]);
        let position = cdc_position();
        RedisPsyncExtractor::push_to_buf(&base, &mut state, &filter, entry, position.clone())
            .await
            .unwrap();
        let item = base.buffer.pop().await.unwrap();
        assert_eq!(item.position, position);
        let DtData::Redis { entry } = item.dt_data else {
            panic!("expected Redis command")
        };
        assert_eq!(entry.cmd.args_to_string(), ["RPUSH", "k", "c"]);
    }

    #[test]
    fn key_filter_preserves_original_bytes_and_matches_snapshot_and_cdc() {
        let mut filter = DtFilter::new(DbType::Redis);
        filter.add_include(rid!("0", "*")).unwrap();
        filter.add_exclude(rid!("0", "hex:ff00")).unwrap();
        filter.add_exclude(rid!("0", "hex:")).unwrap();
        for (key, excluded) in [
            (&b"\xff\0"[..], true),
            (b"\xfe\0", false),
            (b"hex:ff00", false),
            (b"", true),
            ("中文".as_bytes(), false),
        ] {
            let mut entry = RedisEntry::new();
            entry.is_base = true;
            entry.key = key.to_vec().into();
            assert_eq!(
                RedisPsyncExtractor::filter_entry(&filter, &mut entry).unwrap(),
                excluded
            );
            assert_eq!(entry.key.as_bytes(), key);

            let mut entry = RedisEntry::new();
            entry.cmd = RedisCmd::from_args(vec![b"SET".to_vec(), key.to_vec(), vec![255]]);
            assert_eq!(
                RedisPsyncExtractor::filter_entry(&filter, &mut entry).unwrap(),
                excluded
            );
            assert_eq!(entry.cmd.args[1], key);
        }
    }

    #[test]
    fn key_filter_rejects_multi_key_commands_only_in_selected_databases() {
        let mut filter = DtFilter::new(DbType::Redis);
        filter.add_include(rid!("0")).unwrap();
        let mut entry = RedisEntry::new();
        entry.cmd = RedisCmd::from_str_args(&["DEL", "a", "b"]);
        assert!(!RedisPsyncExtractor::filter_entry(&filter, &mut entry).unwrap());

        filter
            .set_resource_filter(ResourceKind::Key, Default::default())
            .unwrap();
        assert!(!RedisPsyncExtractor::filter_entry(&filter, &mut entry).unwrap());

        filter.add_exclude(rid!("0", "heartbeat*")).unwrap();
        for args in [
            &["DEL", "a", "b"][..],
            &["MSET", "heartbeat1", "v", "heartbeat2", "v"],
            &["RENAME", "a", "heartbeat"],
        ] {
            entry.cmd = RedisCmd::from_str_args(args);
            let error = RedisPsyncExtractor::filter_entry(&filter, &mut entry).unwrap_err();
            assert!(error.to_string().contains("multiple keys"));
        }
        entry.db_id = 1;
        assert!(RedisPsyncExtractor::filter_entry(&filter, &mut entry).unwrap());
    }
}
