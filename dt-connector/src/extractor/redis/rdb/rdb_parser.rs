use anyhow::{bail, Context};
use dt_common::meta::redis::{
    redis_entry::RedisEntry,
    redis_object::{RedisCmd, RedisObject, RedisString},
};
use dt_common::{error::DtError, log_debug, log_info};
use sqlx::types::chrono;

use super::{
    entry_parser::entry_parser::EntryParser, entry_rewriter::EntryRewriter,
    reader::rdb_reader::RdbReader,
};
use crate::extractor::redis::{rdb::entry_parser::module2_parser::ModuleParser, StreamReader};

const K_FLAG_SLOT_INFO: u8 = 0xf4; // (244) (Redis 7.4+) RDB_OPCODE_SLOT_INFO: slot info
const _K_FLAG_FUNCTION2: u8 = 0xf5; // (245) function library data
const _K_FLAG_FUNCTION: u8 = 0xf6; // (246) old function library data for 7.0 rc1 and rc2
const K_FLAG_MODULE_AUX: u8 = 0xf7; // (247) Module auxiliary data.
const K_FLAG_IDLE: u8 = 0xf8; // (248) LRU idle time.
const K_FLAG_FREQ: u8 = 0xf9; // (249) LFU frequency.
const K_FLAG_AUX: u8 = 0xfa; // (250) RDB aux field.
const K_FLAG_RESIZE_DB: u8 = 0xfb; // (251) Hash table resize hint.
const K_FLAG_EXPIRE_MS: u8 = 0xfc; // (252) Expire time in milliseconds.
const K_FLAG_EXPIRE: u8 = 0xfd; // (253) Old expire time in seconds.
const K_FLAG_SELECT: u8 = 0xfe; // (254) DB number of the following keys.
const K_EOF: u8 = 0xff; // (255) End of the RDB file.

const RDB_MODULE_OPCODE_EOF: u64 = 0; // End of module value.
const RDB_MODULE_OPCODE_SINT: u64 = 1; // Signed integer.
const RDB_MODULE_OPCODE_UINT: u64 = 2; // Unsigned integer.
const RDB_MODULE_OPCODE_FLOAT: u64 = 3; // Float.
const RDB_MODULE_OPCODE_DOUBLE: u64 = 4; // Double.
const RDB_MODULE_OPCODE_STRING: u64 = 5; // String.

// End a read at a member or quicklist node boundary, never inside a value.
const REWRITE_CHUNK_BYTES: usize = 64 * 1024;

struct PendingRewrite {
    key: RedisString,
    expire_at_ms: Option<i64>,
    parser: EntryParser,
    commands: Box<dyn Iterator<Item = RedisCmd> + Send>,
}

pub struct RdbParser<'a> {
    rewriter: Option<EntryRewriter>,
    pending: Option<PendingRewrite>,
    pub reader: RdbReader<'a>,
    pub repl_stream_db_id: i64,
    pub now_db_id: i64,
    pub expire_ms: i64,
    pub expire_at_ms: Option<i64>,
    pub idle: i64,
    pub freq: i64,

    pub is_end: bool,
}

impl<'a> RdbParser<'a> {
    pub fn new(reader: RdbReader<'a>, now_db_id: i64, rewriter: Option<EntryRewriter>) -> Self {
        Self {
            reader,
            rewriter,
            pending: None,
            repl_stream_db_id: 0,
            now_db_id,
            expire_ms: 0,
            expire_at_ms: None,
            idle: 0,
            freq: 0,
            is_end: false,
        }
    }

    pub async fn load_meta(&mut self) -> anyhow::Result<String> {
        // magic
        let mut buf = self.reader.read_bytes(5).await?;
        let magic = String::from_utf8(buf)
            .context(DtError::redis_rdb("Redis RDB header is not valid UTF-8"))?;
        if magic != "REDIS" {
            bail! {DtError::redis_rdb("invalid rdb format")}
        }

        // version
        buf = self.reader.read_bytes(4).await?;
        let version = String::from_utf8(buf)?;
        Ok(version)
    }

    pub async fn load_entry(&mut self) -> anyhow::Result<Option<RedisEntry>> {
        if self.pending.is_some() {
            return self.next_command().await;
        }
        let type_byte = self.reader.read_byte().await?;
        log_debug!("rdb type_byte: {}", type_byte);

        match type_byte {
            K_FLAG_SLOT_INFO => {
                self.reader.read_length().await?; // slot id
                self.reader.read_length().await?; // slot size
                self.reader.read_length().await?; // expires slot size
            }
            K_FLAG_MODULE_AUX => {
                let module_id = self.reader.read_length().await?; // module id
                let module_name = ModuleParser::module_type_name_by_id(module_id);
                log_info!(
                    "RDB module aux: module_id=[{}], module_name=[{}]",
                    module_id,
                    module_name
                );
                // refer: https://github.com/redis/redis/blob/unstable/src/rdb.c#L3183
                let _when_opcode = self.reader.read_length().await?;
                let _when = self.reader.read_length().await?;
                let mut opcode = self.reader.read_length().await?;
                while opcode != RDB_MODULE_OPCODE_EOF {
                    match opcode {
                        RDB_MODULE_OPCODE_SINT | RDB_MODULE_OPCODE_UINT => {
                            self.reader.read_length().await?;
                        }
                        RDB_MODULE_OPCODE_FLOAT => {
                            self.reader.read_float().await?;
                        }
                        RDB_MODULE_OPCODE_DOUBLE => {
                            self.reader.read_double().await?;
                        }
                        RDB_MODULE_OPCODE_STRING => {
                            self.reader.read_string().await?;
                        }
                        _ => {
                            bail! {DtError::redis_rdb(format!(
                                "module aux opcode not found. module_name=[{}], opcode=[{}]",
                                module_name, opcode
                            ))}
                        }
                    }
                    opcode = self.reader.read_length().await?;
                }
            }

            K_FLAG_IDLE => {
                // OBJECT IDELTIME NOT captured in rdb snapshot
                self.idle = self.reader.read_length().await? as i64;
            }

            K_FLAG_FREQ => {
                // OBJECT FREQ NOT captured in rdb snapshot
                self.freq = self.reader.read_u8().await? as i64;
            }

            K_FLAG_AUX => {
                let key = String::try_from(self.reader.read_string().await?).context(
                    DtError::redis_rdb("Redis RDB metadata key is not valid UTF-8"),
                )?;
                let value = self.reader.read_string().await?;
                match key.as_str() {
                    "repl-stream-db" => {
                        let value = String::try_from(value).context(DtError::redis_rdb(
                            "Redis RDB replication database value is not valid UTF-8",
                        ))?;
                        self.repl_stream_db_id = value
                            .parse::<i64>()
                            .context(DtError::redis_rdb("replication database value is invalid"))?;
                        log_info!("RDB repl-stream-db: {}", self.repl_stream_db_id);
                    }

                    "lua" => {
                        let mut cmd = RedisCmd::new();
                        cmd.add_str_arg("script");
                        cmd.add_str_arg("load");
                        cmd.add_redis_arg(&value);
                        log_info!("LUA script: {:?}", value);

                        let mut entry = RedisEntry::new();
                        entry.is_base = true;
                        entry.db_id = self.now_db_id;
                        entry.cmd = cmd;
                        return Ok(Some(entry));
                    }

                    _ => {
                        log_info!("RDB AUX fields. key=[{}], value=[{:?}]", key, value);
                    }
                }
            }

            K_FLAG_RESIZE_DB => {
                let db_size = self.reader.read_length().await?;
                let expire_size = self.reader.read_length().await?;
                log_info!(
                    "RDB resize db. db_size=[{}], expire_size=[{}]",
                    db_size,
                    expire_size
                )
            }

            K_FLAG_EXPIRE_MS => {
                let mut expire_ms = self.reader.read_u64().await? as i64;
                self.expire_at_ms = Some(expire_ms);
                expire_ms -= chrono::Utc::now().timestamp_millis();
                if expire_ms < 0 {
                    expire_ms = 1
                }
                self.expire_ms = expire_ms;
            }

            K_FLAG_EXPIRE => {
                let mut expire_ms = self.reader.read_u32().await? as i64 * 1000;
                self.expire_at_ms = Some(expire_ms);
                expire_ms -= chrono::Utc::now().timestamp_millis();
                if expire_ms < 0 {
                    expire_ms = 1
                }
                self.expire_ms = expire_ms;
            }

            K_FLAG_SELECT => {
                self.now_db_id = self.reader.read_length().await? as i64;
            }

            K_EOF => {
                self.is_end = true;
                self.reader
                    .read_bytes(self.reader.rdb_length - self.reader.position)
                    .await?;
            }

            _ => {
                return self
                    .load_value(type_byte)
                    .await
                    .context(DtError::redis_rdb("failed to parse Redis RDB entry"));
            }
        }

        Ok(None)
    }

    async fn load_value(&mut self, type_byte: u8) -> anyhow::Result<Option<RedisEntry>> {
        let key = self.reader.read_string().await?;
        let start = self.reader.position;
        let threshold = self
            .rewriter
            .as_ref()
            .map_or(usize::MAX, EntryRewriter::rewrite_threshold);
        let incremental = self
            .rewriter
            .as_ref()
            .is_some_and(|writer| !EntryParser::needs_full_value(type_byte, writer.target_version));
        self.reader.copy_raw = !incremental || threshold > 0;
        let mut parser = EntryParser::new(&mut self.reader, type_byte).await?;
        let chunk_size = if incremental {
            REWRITE_CHUNK_BYTES
        } else {
            usize::MAX
        };
        let mut replay_prefix = false;
        // Until the DUMP threshold is reached, retain only the encoded prefix.
        let mut value = loop {
            let value = parser
                .parse_object(&mut self.reader, key.clone(), chunk_size)
                .await?;
            if !parser.has_more() || self.reader.position - start >= threshold {
                break value;
            }
            replay_prefix = true;
        };
        self.reader.copy_raw = false;

        let mut entry = RedisEntry::new();
        entry.is_base = true;
        entry.db_id = self.now_db_id;
        entry.key = key;
        entry.value_type_byte = type_byte;
        entry.expire_ms = std::mem::take(&mut self.expire_ms);
        entry.expire_at_ms = self.expire_at_ms.take();
        let Some(rewriter) = &self.rewriter else {
            entry.raw_bytes = self.reader.drain_raw_bytes();
            entry.value = value;
            return Ok(Some(entry));
        };

        if self.reader.position - start < threshold || !rewriter.can_rewrite(&value) {
            drop(value);
            entry.cmd = rewriter.restore(&entry, self.reader.drain_raw_bytes())?;
            entry.expire_at_ms = None;
            return Ok(Some(entry));
        }

        if replay_prefix {
            drop(value);
            self.reader.replay_raw();
            parser = EntryParser::new(&mut self.reader, type_byte).await?;
            value = parser
                .parse_object(&mut self.reader, entry.key.clone(), chunk_size)
                .await?;
        } else {
            self.reader.raw_bytes = Vec::new();
        }
        let reset = !matches!(value, RedisObject::String(_));
        self.pending = Some(PendingRewrite {
            key: entry.key.clone(),
            expire_at_ms: entry.expire_at_ms,
            parser,
            commands: EntryRewriter::rewrite(value)?,
        });
        if reset {
            entry.cmd = RedisCmd::from_str_args(&["DEL"]);
            entry.cmd.add_redis_arg(&entry.key);
            return Ok(Some(entry));
        }
        self.next_command().await
    }

    async fn next_command(&mut self) -> anyhow::Result<Option<RedisEntry>> {
        let Some(pending) = &mut self.pending else {
            return Ok(None);
        };
        let mut entry = RedisEntry::new();
        entry.is_base = true;
        entry.db_id = self.now_db_id;
        entry.value_type_byte = pending.parser.type_byte;
        entry.expire_at_ms = pending.expire_at_ms;
        loop {
            if let Some(cmd) = pending.commands.next() {
                entry.key = pending.key.clone();
                entry.cmd = cmd;
                return Ok(Some(entry));
            }
            if !pending.parser.has_more() {
                let deadline = pending.expire_at_ms;
                std::mem::swap(&mut entry.key, &mut pending.key);
                self.pending = None;
                if let Some(deadline) = deadline {
                    entry.cmd = RedisCmd::from_str_args(&["PEXPIREAT"]);
                    entry.cmd.add_redis_arg(&entry.key);
                    entry.cmd.add_str_arg(&deadline.to_string());
                    return Ok(Some(entry));
                }
                return Ok(None);
            }
            let value = pending
                .parser
                .parse_object(&mut self.reader, pending.key.clone(), REWRITE_CHUNK_BYTES)
                .await?;
            pending.commands = EntryRewriter::rewrite(value)?;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use dt_common::meta::redis::command::key_parser::KeyParser;

    use super::*;

    fn rewriter(method: &str, threshold: u64, version: f32) -> EntryRewriter {
        EntryRewriter {
            method: method.parse().unwrap(),
            force_rewrite_threshold_mb: threshold,
            target_version: version,
        }
    }

    fn string(buf: &mut Vec<u8>, len: usize, byte: u8) {
        buf.push(0x80);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
        buf.resize(buf.len() + len, byte);
    }

    async fn parse(mut data: Vec<u8>, writer: Option<EntryRewriter>) -> Vec<RedisEntry> {
        data.push(K_EOF);
        let mut cursor = Cursor::new(data.as_slice());
        let reader = RdbReader::new(&mut cursor, data.len());
        let mut parser = RdbParser::new(reader, 0, writer);
        let mut entries = Vec::new();
        while !parser.is_end {
            if let Some(entry) = parser.load_entry().await.unwrap() {
                entries.push(entry);
            }
        }
        entries
    }

    #[tokio::test]
    async fn restore_forces_rewrite_at_the_configured_dump_size() {
        const MB: usize = 1_000_000;
        for (method, threshold, dump_size, expected) in [
            ("", 512, 18, "restore"),
            ("", 1, MB, "set"),
            ("restore", 0, MB + 1, "restore"),
            ("restore", 1, MB - 1, "restore"),
            ("restore", 1, MB, "set"),
            ("restore", 1, MB + 1, "set"),
            ("restore", u64::MAX, 18, "restore"),
            ("rewrite", 0, 18, "set"),
            ("rewrite", 1, 18, "set"),
        ] {
            let mut data = vec![0, 1, b'k'];
            string(&mut data, dump_size - 16, 255);
            let entries = parse(data, Some(rewriter(method, threshold, 2.8))).await;
            assert_eq!(entries.len(), 1);
            let cmd = &entries[0].cmd;
            assert_eq!(cmd.get_name(), expected, "{method} {threshold} {dump_size}");
            if expected == "set" {
                assert_eq!(cmd.args[2], vec![255; dump_size - 16]);
            } else {
                assert_eq!(cmd.args[3].len(), dump_size);
                assert_eq!(cmd.args.len(), 4);
            }
        }
    }

    #[tokio::test]
    async fn list_emits_one_command_per_entry_before_reading_the_whole_key() {
        let parser = KeyParser::new().unwrap();
        for method in ["restore", "rewrite"] {
            let mut data = vec![K_FLAG_SELECT, 3, K_FLAG_EXPIRE_MS];
            let deadline = 4102444801000i64;
            data.extend_from_slice(&deadline.to_le_bytes());
            data.extend_from_slice(&[18, 2, 255, 0, 6]);
            for i in 0..6 {
                data.push(1); // PLAIN quicklist node
                string(&mut data, 256 * 1024, i);
            }
            let end = data.len();
            data.extend_from_slice(&[0, 1, b'x', 1, b'y', K_EOF]);
            let mut cursor = Cursor::new(data.as_slice());
            let reader = RdbReader::new(&mut cursor, data.len());
            let mut rdb = RdbParser::new(reader, 0, Some(rewriter(method, 1, 7.0)));
            let mut count = 0;
            while !rdb.is_end {
                let Some(mut entry) = rdb.load_entry().await.unwrap() else {
                    continue;
                };
                assert!(entry.raw_bytes.is_empty());
                assert!(matches!(entry.value, RedisObject::Unknown));
                assert_eq!(entry.db_id, 3);
                if count < 8 {
                    assert_eq!(
                        entry.cal_slots(&parser).unwrap(),
                        [KeyParser::calc_slot(&[255, 0])]
                    );
                    assert_eq!(entry.cmd.args[1], [255, 0]);
                }
                match count {
                    0 => {
                        assert_eq!(entry.cmd.get_name(), "DEL");
                        assert!(rdb.reader.position < end);
                        assert!(!rdb.reader.copy_raw);
                    }
                    1..=6 => {
                        assert_eq!(entry.cmd.get_name(), "rpush");
                        assert_eq!(entry.cmd.args[2], vec![count - 1; 256 * 1024]);
                    }
                    7 => {
                        assert_eq!(entry.cmd.get_name(), "PEXPIREAT");
                        assert_eq!(entry.cmd.args[2], deadline.to_string().as_bytes());
                    }
                    8 => {
                        assert_eq!(entry.key.as_bytes(), b"x");
                        assert_eq!(entry.expire_at_ms, None);
                        assert_eq!(entry.cmd.restore_expire_at_ms, None);
                        assert_eq!(
                            entry.cmd.get_name(),
                            if method == "restore" {
                                "restore"
                            } else {
                                "set"
                            }
                        );
                    }
                    _ => panic!("unexpected command"),
                }
                count += 1;
            }
            assert_eq!(count, 9);
        }
    }

    #[tokio::test]
    async fn hash_field_and_key_deadlines_survive_chunk_boundaries() {
        let mut data = vec![K_FLAG_EXPIRE_MS];
        data.extend_from_slice(&4102444801000i64.to_le_bytes());
        data.extend_from_slice(&[24, 1, b'k']);
        data.extend_from_slice(&4102444800000u64.to_le_bytes());
        data.extend_from_slice(&[2, 1, 1, b'f']);
        string(&mut data, REWRITE_CHUNK_BYTES, 0);
        data.extend_from_slice(&[4, 1, b'g', 1, b'v']);
        let fallback = parse(data.clone(), Some(rewriter("rewrite", 0, 7.0))).await;
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].cmd.get_name(), "restore");
        assert_eq!(fallback[0].cmd.restore_expire_at_ms, Some(4102444801000));
        assert_eq!(fallback[0].cmd.args[4], b"replace");
        let entries = parse(data, Some(rewriter("rewrite", 0, 7.4))).await;
        assert_eq!(entries.len(), 6);
        assert_eq!(entries[0].cmd.args_to_string(), ["DEL", "k"]);
        assert_eq!(entries[1].cmd.get_name(), "hset");
        assert_eq!(
            entries[2].cmd.args_to_string(),
            ["hpexpireat", "k", "4102444800000", "fields", "1", "f"]
        );
        assert_eq!(entries[3].cmd.args_to_string(), ["hset", "k", "g", "v"]);
        assert_eq!(
            entries[4].cmd.args_to_string(),
            ["hpexpireat", "k", "4102444800003", "fields", "1", "g"]
        );
        assert_eq!(
            entries[5].cmd.args_to_string(),
            ["PEXPIREAT", "k", "4102444801000"]
        );
    }

    #[tokio::test]
    async fn snapshot_commands_and_fallbacks_keep_their_payloads() {
        let mut data = vec![K_FLAG_AUX, 3, b'l', b'u', b'a', 1, b'x'];
        data.extend_from_slice(&[7, 1, b'm', 1, 0, 15, 1, b's', 0, 0, 0, 0, 0]);
        for method in ["restore", "rewrite"] {
            let entries = parse(data.clone(), Some(rewriter(method, 0, 7.0))).await;
            assert_eq!(entries.len(), 3);
            assert_eq!(entries[0].cmd.args_to_string(), ["script", "load", "x"]);
            for (entry, prefix) in [
                (&entries[1], &[7, 1, 0][..]),
                (&entries[2], &[15, 0, 0, 0, 0, 0][..]),
            ] {
                assert_eq!(entry.cmd.get_name(), "restore");
                assert!(entry.cmd.args[3].starts_with(prefix));
            }
        }
    }

    #[tokio::test]
    async fn checks_and_statistics_still_receive_the_whole_object() {
        let mut data = vec![1, 1, b'k', 2];
        string(&mut data, REWRITE_CHUNK_BYTES, 0);
        string(&mut data, REWRITE_CHUNK_BYTES, 1);
        let entries = parse(data.clone(), None).await;
        assert_eq!(entries.len(), 1);
        assert!(entries[0].cmd.args.is_empty());
        assert_eq!(entries[0].raw_bytes, data[3..]);
        let RedisObject::List(list) = &entries[0].value else {
            panic!("expected list")
        };
        assert_eq!(list.elements.len(), 2);
    }

    #[tokio::test]
    async fn truncated_collection_fails_before_expiration() {
        let mut data = vec![K_FLAG_EXPIRE_MS];
        data.extend_from_slice(&4102444801000i64.to_le_bytes());
        data.extend_from_slice(&[1, 1, b'k', 3]);
        string(&mut data, 500_000, 0);
        string(&mut data, 500_000, 1);
        data.extend_from_slice(&[2, b'v']);
        for method in ["rewrite", "restore"] {
            let mut cursor = Cursor::new(data.as_slice());
            let reader = RdbReader::new(&mut cursor, data.len());
            let mut parser = RdbParser::new(reader, 0, Some(rewriter(method, 1, 7.0)));
            assert!(parser.load_entry().await.unwrap().is_none());
            for name in ["DEL", "rpush", "rpush"] {
                assert_eq!(
                    parser.load_entry().await.unwrap().unwrap().cmd.get_name(),
                    name
                );
            }
            assert!(parser.load_entry().await.is_err());
        }
    }

    #[tokio::test]
    async fn stream_group_commands_route_by_the_original_key() {
        // An empty stream with a nonzero last ID and a group without pending entries.
        let data = vec![15, 1, b's', 0, 0, 1, 0, 1, 1, b'g', 1, 0, 0, 0];
        let fallback = parse(data.clone(), Some(rewriter("rewrite", 0, 4.0))).await;
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].cmd.get_name(), "restore");

        let mut entries = parse(data, Some(rewriter("rewrite", 0, 7.0))).await;
        assert_eq!(entries.len(), 4);
        let parser = KeyParser::new().unwrap();
        for (entry, name) in entries.iter_mut().zip(["DEL", "XADD", "XSETID", "XGROUP"]) {
            assert_eq!(entry.cmd.get_name(), name);
            assert_eq!(
                entry.cal_slots(&parser).unwrap(),
                [KeyParser::calc_slot(b"s")]
            );
        }
        assert_eq!(entries[3].cmd.args[1], b"CREATE");
        assert_eq!(entries[3].cmd.args[2], b"s");
    }

    #[tokio::test]
    async fn collection_counts_are_read_once_across_chunks() {
        for (kind, command) in [
            (1, "rpush"),
            (2, "sadd"),
            (3, "zadd"),
            (4, "hset"),
            (5, "zadd"),
        ] {
            let mut data = vec![kind, 1, b'k', 2];
            for byte in [b'a', b'b'] {
                string(&mut data, REWRITE_CHUNK_BYTES, byte);
                match kind {
                    3 => data.extend_from_slice(&[1, b'1']),
                    4 => data.extend_from_slice(&[1, b'v']),
                    5 => data.extend_from_slice(&1.0f64.to_le_bytes()),
                    _ => {}
                }
            }
            let entries = parse(data.clone(), Some(rewriter("rewrite", 0, 7.0))).await;
            assert_eq!(entries.len(), 3);
            assert_eq!(entries[0].cmd.get_name(), "DEL");
            for (entry, byte) in entries[1..].iter().zip([b'a', b'b']) {
                assert_eq!(entry.cmd.get_name(), command);
                let member = if command == "zadd" { 3 } else { 2 };
                assert_eq!(entry.cmd.args[member], vec![byte; REWRITE_CHUNK_BYTES]);
            }
            let entries = parse(data.clone(), Some(rewriter("restore", 1, 7.0))).await;
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].cmd.get_name(), "restore");
            assert_eq!(&entries[0].cmd.args[3][1..data.len() - 2], &data[3..]);
        }
    }
}
