use std::io::Cursor;

use anyhow::{bail, Context};
use dt_common::meta::redis::{
    rdb_value::RdbValue, redis_entry::RedisEntry, redis_object::RedisCmd,
};
use dt_common::{error::Error, log_debug, log_info};
use sqlx::types::chrono;

use super::{
    entry_parser::{EntryParser, ModuleParser},
    rdb_types::*,
    reader::RdbReader,
    value_splitter::{PendingRdbValue, RdbValueSplitter},
};
use crate::extractor::redis::StreamReader;

pub struct RdbParser<'a> {
    splitter: RdbValueSplitter,
    pending: Option<PendingRdbValue>,
    reader: RdbReader<'a>,
    pub repl_stream_db_id: i64,
    pub now_db_id: i64,
    pub expire_ms: i64,
    pub expire_at_ms: Option<i64>,
    pub idle: i64,
    pub freq: i64,
}

impl<'a> RdbParser<'a> {
    pub fn new(reader: RdbReader<'a>, now_db_id: i64, split_threshold_mb: u64) -> Self {
        Self {
            reader,
            splitter: RdbValueSplitter::new(split_threshold_mb),
            pending: None,
            repl_stream_db_id: 0,
            now_db_id,
            expire_ms: 0,
            expire_at_ms: None,
            idle: 0,
            freq: 0,
        }
    }

    /// Replace the encoded value in place so a checker retry reuses the decoded object.
    pub(crate) async fn decode_raw(entry: &mut RedisEntry) -> anyhow::Result<()> {
        let Some(RdbValue::Raw(raw)) = &entry.rdb_value else {
            return Ok(());
        };
        let mut cursor = Cursor::new(raw.as_slice());
        let mut reader = RdbReader::new(&mut cursor, raw.len());
        entry.value = EntryParser::read_object(&mut reader, entry.value_type_byte, &entry.key)
            .await
            .with_context(|| Error::RedisRdbError("failed to decode Redis RDB value".into()))?;
        entry.rdb_value = None;
        Ok(())
    }

    pub async fn load_meta(&mut self) -> anyhow::Result<String> {
        // magic
        let mut buf = self.reader.read_bytes(5).await?;
        let magic = String::from_utf8(buf)
            .with_context(|| Error::RedisRdbError("Redis RDB header is not valid UTF-8".into()))?;
        if magic != "REDIS" {
            bail! {Error::RedisRdbError("invalid rdb format".into())}
        }

        // version
        buf = self.reader.read_bytes(4).await?;
        let version = String::from_utf8(buf)?;
        Ok(version)
    }

    pub async fn load_entry(&mut self) -> anyhow::Result<Option<RedisEntry>> {
        loop {
            if let Some(pending) = &mut self.pending {
                let entry = pending.next(&mut self.reader).await.with_context(|| {
                    Error::RedisRdbError("failed to parse Redis RDB entry".into())
                })?;
                if matches!(entry.rdb_value, Some(RdbValue::Metadata(_))) {
                    self.pending = None;
                }
                return Ok(Some(entry));
            }
            let type_byte = self.reader.read_byte().await?;
            log_debug!("rdb type_byte: {}", type_byte);
            if type_byte == K_EOF {
                let remaining = self
                    .reader
                    .rdb_length
                    .checked_sub(self.reader.position)
                    .with_context(|| {
                        Error::RedisRdbError("RDB end exceeds the declared length".into())
                    })?;
                self.reader.read_bytes(remaining).await?;
                return Ok(None);
            }
            if let Some(entry) = self.load_record(type_byte).await? {
                return Ok(Some(entry));
            }
        }
    }

    async fn load_record(&mut self, type_byte: u8) -> anyhow::Result<Option<RedisEntry>> {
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
                            bail! {Error::RedisRdbError(format!(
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
                let key = String::from_utf8(self.reader.read_string().await?.bytes).with_context(
                    || Error::RedisRdbError("Redis RDB metadata key is not valid UTF-8".into()),
                )?;
                let value = self.reader.read_string().await?;
                match key.as_str() {
                    "repl-stream-db" => {
                        let value = String::from_utf8(value.bytes).with_context(|| {
                            Error::RedisRdbError(
                                "Redis RDB replication database value is not valid UTF-8".into(),
                            )
                        })?;
                        self.repl_stream_db_id = value.parse::<i64>().with_context(|| {
                            Error::RedisRdbError("replication database value is invalid".into())
                        })?;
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

            K_FLAG_EXPIRE_MS | K_FLAG_EXPIRE => {
                let deadline = if type_byte == K_FLAG_EXPIRE_MS {
                    self.reader.read_u64().await? as i64
                } else {
                    self.reader.read_u32().await? as i64 * 1000
                };
                self.expire_at_ms = Some(deadline);
                let remaining = deadline - chrono::Utc::now().timestamp_millis();
                self.expire_ms = if remaining < 0 { 1 } else { remaining };
            }

            K_FLAG_SELECT => {
                self.now_db_id = self.reader.read_length().await? as i64;
            }

            _ => {
                return self.load_value(type_byte).await.with_context(|| {
                    Error::RedisRdbError("failed to parse Redis RDB entry".into())
                });
            }
        }

        Ok(None)
    }

    async fn load_value(&mut self, type_byte: u8) -> anyhow::Result<Option<RedisEntry>> {
        let mut entry = RedisEntry::new();
        entry.is_base = true;
        entry.db_id = self.now_db_id;
        entry.key = self.reader.read_string().await?;
        entry.value_type_byte = type_byte;
        entry.expire_ms = std::mem::take(&mut self.expire_ms);
        entry.expire_at_ms = self.expire_at_ms.take();

        let start = self.reader.position;
        self.reader.raw_limit_bytes = self.splitter.raw_limit_bytes(type_byte);
        let parser = EntryParser::new(&mut self.reader, type_byte, &entry.key).await?;
        self.pending = self
            .splitter
            .split(parser, &mut self.reader, start, &mut entry)
            .await?;
        let raw = self.reader.drain_raw_bytes();
        if self.pending.is_some() {
            return Ok(None);
        }

        if raw.is_empty() {
            bail!(Error::RedisRdbError(
                "RESTORE requires an encoded Redis value".into()
            ));
        }
        entry.rdb_value = Some(RdbValue::Raw(raw));
        Ok(Some(entry))
    }
}

#[cfg(test)]
mod tests {
    use dt_common::meta::redis::rdb_value::RdbMetadata;
    use dt_common::meta::redis::{command::key_parser::KeyParser, redis_object::RedisObject};

    use super::*;
    use crate::sinker::redis::entry_rewriter::EntryRewriter;

    fn test_parser<'a>(cursor: &'a mut Cursor<&[u8]>, threshold_mb: u64) -> RdbParser<'a> {
        let size = cursor.get_ref().len();
        RdbParser::new(RdbReader::new(cursor, size), 0, threshold_mb)
    }

    // For fixtures with single-token ASCII arguments, compare each argument separately.
    fn assert_commands(entries: &[RedisEntry], expected: &[&str]) {
        assert_eq!(entries.len(), expected.len());
        for (entry, command) in entries.iter().zip(expected) {
            let args: Vec<_> = command
                .split_ascii_whitespace()
                .map(str::as_bytes)
                .collect();
            assert_eq!(entry.cmd.args, args, "{command}");
        }
    }

    async fn next_metadata(parser: &mut RdbParser<'_>) -> RdbMetadata {
        let entry = parser.load_entry().await.unwrap().unwrap();
        let Some(RdbValue::Metadata(meta)) = entry.rdb_value else {
            panic!("missing final metadata");
        };
        meta
    }

    async fn next_command(parser: &mut RdbParser<'_>, version: f32) -> RedisCmd {
        let mut entry = parser.load_entry().await.unwrap().unwrap();
        EntryRewriter::rewrite(&mut entry, version).unwrap();
        entry.cmd
    }

    fn string(buf: &mut Vec<u8>, len: usize, byte: u8) {
        buf.push(0x80);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
        buf.resize(buf.len() + len, byte);
    }

    async fn parse(mut data: Vec<u8>, threshold_mb: u64, version: Option<f32>) -> Vec<RedisEntry> {
        data.push(K_EOF);
        let mut cursor = Cursor::new(data.as_slice());
        let mut parser = test_parser(&mut cursor, threshold_mb);
        let mut entries = Vec::new();
        while let Some(mut entry) = parser.load_entry().await.unwrap() {
            if let Some(version) = version {
                if matches!(entry.rdb_value, Some(RdbValue::Metadata(_))) {
                    continue;
                }
                EntryRewriter::rewrite(&mut entry, version).unwrap();
            }
            entries.push(entry);
        }
        entries
    }

    #[tokio::test]
    async fn metadata_counts_decoded_members_and_excludes_stream_group_events() {
        let mut stream = stream_with_one_message();
        stream.extend([0, 0, 1, 1, 1, b'g', 0, 0, 0, 0, 0]);
        for (data, kind, logic_len) in [
            (
                vec![0, 1, b'k', 0xc3, 5, 32, 0, b'a', 0xe0, 22, 0],
                "string",
                32,
            ),
            (
                packed_list_record(QUICKLIST_2_HEADER, listpack(3)),
                "list",
                3,
            ),
            (vec![2, 1, b'k', 2, 1, b'a', 1, b'b'], "set", 2),
            (vec![4, 1, b'k', 1, 1, b'f', 1, b'v'], "hash", 1),
            (vec![3, 1, b'k', 1, 1, b'm', 1, b'5'], "zset", 1),
            (stream, "stream", 1),
        ] {
            let encoded_size = data.len() - 3;
            let mut raw = parse(data.clone(), 1, None).await;
            assert_eq!(raw.len(), 1);
            let entry = &mut raw[0];
            assert_eq!(entry.get_type(), kind);
            assert!(matches!(entry.value, RedisObject::Unknown));
            assert!(matches!(&entry.rdb_value, Some(RdbValue::Raw(bytes)) if bytes == &data[3..]));
            assert_eq!(entry.get_data_malloc_size(), 1 + encoded_size);
            RdbParser::decode_raw(entry).await.unwrap();
            assert!(entry.rdb_value.is_none());
            assert_eq!(entry.value.get_type(), kind);
            let mut split = parse(data, 0, None).await;
            let entry = split.pop().unwrap();
            assert_eq!(entry.get_type(), kind);
            assert!(matches!(entry.value, RedisObject::Unknown));
            assert!(
                matches!(entry.rdb_value, Some(RdbValue::Metadata(meta)) if meta == RdbMetadata {encoded_size, logic_len})
            );
            assert!(split.iter().all(|e| matches!(e.value, RedisObject::Unknown)
                && !matches!(e.rdb_value, Some(RdbValue::Metadata(_) | RdbValue::Raw(_)))));
        }
    }

    #[tokio::test]
    async fn string_dump_threshold_controls_metadata_and_write_command() {
        for (mb, dump_size, split) in [
            (512, 18, false),
            (0, 18, true),
            (0, 1_000_001, true),
            (1, 999_999, false),
            (1, 1_000_000, true),
            (1, 1_000_001, true),
            (u64::MAX, 18, false),
        ] {
            let mut data = vec![0, 1, b'k'];
            let logic_len = dump_size - 16;
            string(&mut data, logic_len, 0xff);
            let mut entries = parse(data, mb, None).await;
            if split {
                let summary = entries.pop().unwrap();
                assert!(matches!(summary.rdb_value, Some(RdbValue::Metadata(meta))
                    if meta.logic_len == logic_len && meta.encoded_size == dump_size - 11));
            }
            assert_eq!(entries.len(), 1);
            let entry = &mut entries[0];
            if split {
                assert!(matches!(entry.rdb_value, Some(RdbValue::String(_))));
            } else {
                assert!(matches!(entry.value, RedisObject::Unknown));
                assert!(
                    matches!(&entry.rdb_value, Some(RdbValue::Raw(bytes)) if bytes.len() == dump_size - 11)
                );
            }
            EntryRewriter::rewrite(entry, 2.8).unwrap();
            if split {
                assert_eq!(entry.cmd.get_name(), "set");
                assert_eq!(entry.cmd.args[2], vec![0xff; logic_len]);
            } else {
                assert_eq!(entry.cmd.get_name(), "restore");
                assert_eq!(entry.cmd.args.len(), 4);
                assert_eq!(entry.cmd.args[3].len(), dump_size);
            }
        }
    }

    #[tokio::test]
    async fn collection_threshold_uses_the_whole_dump_and_preserves_cached_members() {
        for (threshold_mb, dump_size, rewrite) in [
            (0, 1_000_001, true),
            (1, 999_999, false),
            (1, 1_000_000, true),
            (1, 1_000_001, true),
        ] {
            let mut data = vec![1, 1, b'k', 2, 1, b'a'];
            // 11 bytes of DUMP overhead, one count byte, two bytes for "a" and a five-byte length.
            let len = dump_size - 19;
            string(&mut data, len, b'b');
            let entries = parse(data.clone(), threshold_mb, Some(7.0)).await;
            if rewrite {
                assert_eq!(entries.len(), 3);
                assert_eq!(entries[0].cmd.args_to_string(), ["DEL", "k"]);
                assert_eq!(entries[1].cmd.args_to_string(), ["rpush", "k", "a"]);
                assert_eq!(entries[2].cmd.args[2], vec![b'b'; len]);
            } else {
                assert_eq!(entries.len(), 1);
                let cmd = &entries[0].cmd;
                assert_eq!(cmd.get_name(), "restore");
                assert_eq!(cmd.args[3].len(), dump_size);
                assert_eq!(&cmd.args[3][1..dump_size - 10], &data[3..]);
            }
        }
    }

    #[tokio::test]
    async fn list_rewrite_streams_the_prefix_and_finishes_before_the_next_key() {
        const NODE_SIZE: usize = 256 * 1024;
        let keys = KeyParser::new();
        let deadline = 4102444801000i64;
        let mut data = vec![K_FLAG_SELECT, 3, K_FLAG_EXPIRE_MS];
        data.extend(deadline.to_le_bytes());
        data.extend([18, 2, 255, 0]);
        let start = data.len();
        data.push(6);
        for i in 0..6 {
            data.push(1); // PLAIN quicklist node
            string(&mut data, NODE_SIZE, i);
        }
        let end = data.len();
        data.extend([0, 1, b'x', 1, b'y', K_EOF]);

        for (mb, buffered, next_cmd) in [(1, 4, "restore"), (0, 1, "set")] {
            let mut cursor = Cursor::new(data.as_slice());
            let mut parser = test_parser(&mut cursor, mb);
            for i in 0usize..=7 {
                let mut entry = parser.load_entry().await.unwrap().unwrap();
                assert_eq!(entry.db_id, 3);
                assert!(matches!(entry.value, RedisObject::Unknown));
                assert_eq!(
                    entry.cal_slots(&keys).unwrap(),
                    [KeyParser::calc_slot(&[255, 0])]
                );
                assert_eq!(
                    parser.reader.position,
                    end - (6 - i.clamp(buffered, 6)) * (NODE_SIZE + 6)
                );
                EntryRewriter::rewrite(&mut entry, 7.0).unwrap();
                assert_eq!(entry.cmd.args[1], [255, 0]);
                match i {
                    0 => assert_eq!(entry.cmd.get_name(), "DEL"),
                    7 => {
                        assert_eq!(entry.cmd.get_name(), "PEXPIREAT");
                        assert_eq!(entry.cmd.args[2], deadline.to_string().as_bytes());
                    }
                    _ => {
                        assert_eq!(entry.cmd.get_name(), "rpush");
                        assert_eq!(entry.cmd.args[2], vec![(i - 1) as u8; NODE_SIZE]);
                    }
                }
            }
            let mut summary = parser.load_entry().await.unwrap().unwrap();
            assert_eq!(parser.reader.position, end);
            assert_eq!(summary.db_id, 3);
            assert_eq!(summary.key.as_bytes(), &[255, 0]);
            assert_eq!(summary.get_type(), "list");
            assert_eq!(summary.expire_at_ms, Some(deadline));
            assert_eq!(summary.get_data_malloc_size(), 2);
            assert!(matches!(summary.value, RedisObject::Unknown));
            assert!(
                matches!(summary.rdb_value, Some(RdbValue::Metadata(meta)) if meta.logic_len == 6 && meta.encoded_size == end - start)
            );
            assert!(EntryRewriter::rewrite(&mut summary, 7.0).is_err());

            let mut next = parser.load_entry().await.unwrap().unwrap();
            assert_eq!(next.db_id, 3);
            assert_eq!(next.key.as_bytes(), b"x");
            assert_eq!(next.expire_at_ms, None);
            EntryRewriter::rewrite(&mut next, 7.0).unwrap();
            assert_eq!(next.cmd.get_name(), next_cmd);
            assert_eq!(next.cmd.restore_expire_at_ms, None);
            if mb == 0 {
                assert_eq!(next_metadata(&mut parser).await.logic_len, 1);
            }
            assert!(parser.load_entry().await.unwrap().is_none());
        }
    }

    const ZIPLIST_HEADER: &[u8] = &[10, 1, b'k'];
    const QUICKLIST_2_HEADER: &[u8] = &[18, 1, b'k', 1, 2];

    fn ziplist(count: usize) -> Vec<u8> {
        let mut buf = vec![0; 8];
        buf.extend_from_slice(&u16::try_from(count).unwrap_or(u16::MAX).to_le_bytes());
        let mut tail = 0;
        let mut prev_len = 0;
        for i in 0..count {
            tail = buf.len();
            if prev_len >= 0xfe {
                buf.push(0xfe);
                buf.extend_from_slice(&(prev_len as u32).to_le_bytes());
            } else {
                buf.push(prev_len as u8);
            }
            if i == 0 {
                // A 300-byte string forces a five-byte prevlen on the next entry.
                buf.extend_from_slice(&[0x41, 0x2c]);
                buf.extend_from_slice(&[0xff; 300]);
            } else {
                buf.push(16);
                buf.extend_from_slice(&(i as u128).to_le_bytes());
            }
            prev_len = buf.len() - tail;
        }
        buf[4..8].copy_from_slice(&(tail as u32).to_le_bytes());
        buf.push(0xff);
        buf
    }

    fn listpack(count: usize) -> Vec<u8> {
        let mut buf = vec![0; 4];
        buf.extend_from_slice(&u16::try_from(count).unwrap_or(u16::MAX).to_le_bytes());
        for i in 0..count {
            buf.push(0x90); // 16-byte string
            buf.extend_from_slice(&(i as u128).to_le_bytes());
            buf.push(17);
        }
        buf.push(0xff);
        buf
    }

    fn packed_list_record(header: &[u8], mut buf: Vec<u8>) -> Vec<u8> {
        let size = buf.len() as u32;
        buf[..4].copy_from_slice(&size.to_le_bytes());
        let mut data = header.to_vec();
        data.push(0x80);
        data.extend_from_slice(&size.to_be_bytes());
        data.extend_from_slice(&buf);
        data
    }

    #[tokio::test]
    async fn quicklist_resumes_after_each_packed_node_and_preserves_the_next_key() {
        let mut data = vec![18, 1, b'k', 3];
        data.extend(packed_list_record(&[2], listpack(2)));
        let first_end = data.len();
        data.extend_from_slice(&[1, 1, b'x']);
        data.extend(packed_list_record(&[2], listpack(1)));
        let end = data.len();
        data.extend_from_slice(&[0, 1, b's', 1, b'v', K_EOF]);
        let mut cursor = Cursor::new(data.as_slice());
        let version = 7.0;
        let mut parser = test_parser(&mut cursor, 0);
        assert_eq!(next_command(&mut parser, version).await.get_name(), "DEL");
        let a = 0u128.to_le_bytes();
        let b = 1u128.to_le_bytes();
        for (value, position) in [
            (&a[..], first_end),
            (&b[..], first_end),
            (b"x", first_end + 3),
            (&a[..], end),
        ] {
            let cmd = next_command(&mut parser, version).await;
            assert_eq!(cmd.args[2], value);
            assert_eq!(parser.reader.position, position);
        }
        assert_eq!(next_metadata(&mut parser).await.logic_len, 4);
        assert_eq!(
            next_command(&mut parser, version).await.args_to_string(),
            ["set", "s", "v"]
        );
        assert_eq!(next_metadata(&mut parser).await.logic_len, 1);
        assert!(parser.load_entry().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn packed_collection_expiry_finishes_before_the_next_key() {
        let deadline = 4102444801000i64;
        let mut data = vec![K_FLAG_EXPIRE_MS];
        data.extend_from_slice(&deadline.to_le_bytes());
        // The field, value and absolute deadline are listpack integers.
        let packed = [13, 0, 0, 0, 3, 0, 1, 1, 2, 1, 3, 1, 0xff];
        data.extend_from_slice(&[25, 1, b'h']);
        data.extend_from_slice(&3u64.to_le_bytes());
        data.push(packed.len() as u8);
        data.extend_from_slice(&packed);
        data.extend_from_slice(&[0, 1, b's', 1, b'v']);
        let entries = parse(data.clone(), 0, Some(7.4)).await;
        assert_commands(
            &entries,
            &[
                "DEL h",
                "hset h 1 2",
                "hpexpireat h 3 fields 1 1",
                "PEXPIREAT h 4102444801000",
                "set s v",
            ],
        );
        let entries = parse(data, 1, Some(7.4)).await;
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].cmd.get_name(), "restore");
        assert_eq!(entries[0].cmd.restore_expire_at_ms, Some(deadline));
    }

    #[tokio::test]
    async fn intset_members_are_decoded_for_rewrite_and_check() {
        for width in [2u32, 4, 8] {
            let mut data = vec![11, 1, b'k', (8 + 2 * width) as u8];
            data.extend_from_slice(&width.to_le_bytes());
            data.extend_from_slice(&2u32.to_le_bytes());
            for value in [-17i64, 42] {
                data.extend_from_slice(&value.to_le_bytes()[..width as usize]);
            }
            let entries = parse(data.clone(), 0, Some(7.0)).await;
            assert_eq!(entries[1].cmd.args_to_string(), ["sadd", "k", "-17"]);
            assert_eq!(entries[2].cmd.args_to_string(), ["sadd", "k", "42"]);
            let mut entry = parse(data, 1, None).await.pop().unwrap();
            RdbParser::decode_raw(&mut entry).await.unwrap();
            let RedisObject::Set(set) = entry.value else {
                panic!("expected set")
            };
            assert_eq!(set.elements[0].as_bytes(), b"-17");
            assert_eq!(set.elements[1].as_bytes(), b"42");
        }
    }

    #[tokio::test]
    async fn packed_lists_rewrite_every_member_across_the_count_limit() {
        for count in [65_534, 65_535, 65_536] {
            for (header, buf) in [
                (ZIPLIST_HEADER, ziplist(count)),
                (QUICKLIST_2_HEADER, listpack(count)),
            ] {
                let mut data = packed_list_record(header, buf);
                data.push(K_EOF);
                let mut cursor = Cursor::new(data.as_slice());
                let version = 7.0;
                let mut parser = test_parser(&mut cursor, 1);
                let mut reset = parser.load_entry().await.unwrap().unwrap();
                assert!(matches!(reset.rdb_value, Some(RdbValue::Del)));
                assert!(reset.cmd.args.is_empty());
                EntryRewriter::rewrite(&mut reset, version).unwrap();
                assert_eq!(reset.cmd.args_to_string(), ["DEL", "k"]);
                for i in 0..count {
                    let cmd = next_command(&mut parser, version).await;
                    assert_eq!(cmd.args[0], b"rpush");
                    assert_eq!(cmd.args[1], b"k");
                    if header == ZIPLIST_HEADER && i == 0 {
                        assert_eq!(cmd.args[2], [0xff; 300]);
                    } else {
                        assert_eq!(cmd.args[2], (i as u128).to_le_bytes());
                    }
                }
                assert_eq!(next_metadata(&mut parser).await.logic_len, count);
                assert!(parser.load_entry().await.unwrap().is_none());
            }
        }
    }

    #[tokio::test]
    async fn packed_lists_validate_counts_and_end_markers_while_streaming() {
        for (header, buf, offset) in [
            (ZIPLIST_HEADER, ziplist(2), 8),
            (QUICKLIST_2_HEADER, listpack(2), 4),
        ] {
            for (count, end, valid) in [
                (1, &[0xff][..], false),
                (3, &[0xff], false),
                // Deleting members can leave a short list with an unknown count.
                (u16::MAX, &[0xff], true),
                (u16::MAX, &[], false),
                (u16::MAX, &[0xff, 0xff], false),
            ] {
                let mut body = buf[..buf.len() - 1].to_vec();
                body[offset..offset + 2].copy_from_slice(&count.to_le_bytes());
                body.extend_from_slice(end);
                let mut data = packed_list_record(header, body);
                data.push(K_EOF);
                let mut cursor = Cursor::new(data.as_slice());
                let version = 7.0;
                let mut parser = test_parser(&mut cursor, 0);
                for name in ["DEL", "rpush"] {
                    assert_eq!(next_command(&mut parser, version).await.get_name(), name);
                }
                if count != 1 {
                    assert_eq!(next_command(&mut parser, version).await.get_name(), "rpush");
                }
                if valid {
                    assert_eq!(next_metadata(&mut parser).await.logic_len, 2);
                    assert!(parser.load_entry().await.unwrap().is_none());
                } else {
                    assert!(
                        parser.load_entry().await.is_err(),
                        "{header:?} {count} {end:?}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn packed_hashes_and_zsets_require_complete_pairs() {
        // The field/member is "a" and the value/score is the integer 1.
        let zip_pair = [0, 0, 0, 0, 13, 0, 0, 0, 2, 0, 0, 1, b'a', 3, 0xf2, 0xff];
        let lp_pair = [0, 0, 0, 0, 2, 0, 0x81, b'a', 2, 1, 1, 0xff];
        let hset = ["hset", "k", "a", "1"];
        let zadd = ["zadd", "k", "1", "a"];
        for (kind, expected, pair, incomplete) in [
            (13, hset, zip_pair.to_vec(), ziplist(1)),
            (12, zadd, zip_pair.to_vec(), ziplist(1)),
            (16, hset, lp_pair.to_vec(), listpack(1)),
            (17, zadd, lp_pair.to_vec(), listpack(1)),
        ] {
            let header = [kind, 1, b'k'];
            let data = packed_list_record(&header, incomplete);
            let mut cursor = Cursor::new(data.as_slice());
            let mut parser = test_parser(&mut cursor, 0);
            assert!(parser.load_entry().await.is_err(), "RDB type {kind}");

            let data = packed_list_record(&header, pair);
            let entries = parse(data, 0, Some(7.0)).await;
            assert_eq!(entries.len(), 2);
            assert_eq!(entries[0].cmd.args_to_string(), ["DEL", "k"]);
            assert_eq!(entries[1].cmd.args_to_string(), expected);
        }
    }

    #[tokio::test]
    async fn hash_field_deadlines_follow_their_fields_before_key_expiration() {
        let mut data = vec![K_FLAG_EXPIRE_MS];
        data.extend_from_slice(&4102444801000i64.to_le_bytes());
        data.extend_from_slice(&[24, 1, b'k']);
        data.extend_from_slice(&4102444800000u64.to_le_bytes());
        data.extend_from_slice(&[2, 1, 1, b'f', 1, b'u', 4, 1, b'g', 1, b'v']);
        let fallback = parse(data.clone(), 1, Some(7.4)).await;
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].cmd.get_name(), "restore");
        assert_eq!(fallback[0].cmd.restore_expire_at_ms, Some(4102444801000));
        assert_eq!(fallback[0].cmd.args[4], b"replace");
        let entries = parse(data, 0, Some(7.4)).await;
        assert_eq!(entries.len(), 6);
        assert_eq!(entries[0].cmd.args_to_string(), ["DEL", "k"]);
        // A hash has no field order, but each deadline must follow its own HSET.
        let mut pairs: Vec<_> = entries[1..5].chunks_exact(2).collect();
        pairs.sort_by_key(|pair| &pair[0].cmd.args[2]);
        for (pair, (field, value, deadline)) in pairs
            .iter()
            .zip([("f", "u", "4102444800000"), ("g", "v", "4102444800003")])
        {
            assert_eq!(pair[0].cmd.args_to_string(), ["hset", "k", field, value]);
            assert_eq!(
                pair[1].cmd.args_to_string(),
                ["hpexpireat", "k", deadline, "fields", "1", field]
            );
        }
        assert_eq!(
            entries[5].cmd.args_to_string(),
            ["PEXPIREAT", "k", "4102444801000"]
        );
    }

    #[tokio::test]
    async fn pre_ga_hash_deadlines_are_absolute() {
        let mut data = vec![22, 1, b'k', 1, 0x81];
        data.extend_from_slice(&4102444800000u64.to_be_bytes());
        data.extend_from_slice(&[1, b'f', 1, b'v']);

        let entries = parse(data.clone(), 1, None).await;
        assert!(matches!(&entries[0].rdb_value, Some(RdbValue::Raw(bytes)) if bytes == &data[3..]));
        assert_eq!(entries[0].get_data_malloc_size(), 1 + data.len() - 3);

        let entries = parse(data, 0, Some(7.4)).await;
        assert_commands(
            &entries,
            &[
                "DEL k",
                "hset k f v",
                "hpexpireat k 4102444800000 fields 1 f",
            ],
        );
    }

    #[tokio::test]
    async fn hash_field_expiration_is_preserved_and_does_not_count_as_a_field() {
        let mut data = vec![24, 1, b'k'];
        data.extend(4102444800000u64.to_le_bytes());
        data.extend([1, 1, 1, b'f', 1, b'v']);
        let mut entry = parse(data.clone(), 1, None).await.pop().unwrap();
        RdbParser::decode_raw(&mut entry).await.unwrap();
        let RedisObject::Hash(hash) = entry.value else {
            panic!("checker needs the field expiration");
        };
        assert!(hash.value.values().any(|(_, expiry)| expiry.is_some()));
        let stats = parse(data, 0, None).await.pop().unwrap();
        assert!(matches!(stats.value, RedisObject::Unknown));
        assert!(matches!(
            stats.rdb_value,
            Some(RdbValue::Metadata(RdbMetadata { logic_len: 1, .. }))
        ));
    }

    #[tokio::test]
    async fn late_hash_deadline_streams_after_the_split_threshold() {
        let mut data = vec![24, 1, b'k'];
        data.extend_from_slice(&4102444800000u64.to_le_bytes());
        data.extend_from_slice(&[2, 0, 1, b'f']);
        string(&mut data, 1_000_000, 0);
        let first_end = data.len();
        data.extend_from_slice(&[1, 1, b'g', 1, b'v', K_EOF]);

        for threshold_mb in [1, 0] {
            let mut cursor = Cursor::new(data.as_slice());
            let version = 7.4;
            let mut parser = test_parser(&mut cursor, threshold_mb);
            assert_eq!(next_command(&mut parser, version).await.get_name(), "DEL");
            assert_eq!(parser.reader.position, first_end);
            assert_eq!(parser.reader.raw_limit_bytes, 0);
            let first = next_command(&mut parser, version).await;
            assert_eq!(first.get_name(), "hset");
            assert_eq!(first.args[2], b"f");
            assert_eq!(first.args[3].len(), 1_000_000);
            assert_eq!(
                next_command(&mut parser, version).await.args_to_string(),
                ["hset", "k", "g", "v"]
            );
            assert_eq!(
                next_command(&mut parser, version).await.args_to_string(),
                ["hpexpireat", "k", "4102444800000", "fields", "1", "g"]
            );
            assert_eq!(next_metadata(&mut parser).await.logic_len, 2);
            assert!(parser.load_entry().await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn snapshot_commands_and_fallbacks_keep_their_payloads() {
        let mut data = vec![K_FLAG_AUX, 3, b'l', b'u', b'a', 1, b'x'];
        data.extend_from_slice(&[7, 1, b'm', 1, 0, 15, 1, b's', 0, 0, 0, 0, 0]);
        for threshold_mb in [1, 0] {
            let entries = parse(data.clone(), threshold_mb, Some(7.0)).await;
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
    async fn compressed_list_is_queued_as_raw_and_decoded_once_for_checking() {
        // LZF encodes 32 copies of 'a' in five bytes.
        let data = vec![1, 1, b'k', 2, 0xc3, 5, 32, 0, b'a', 0xe0, 22, 0, 1, b'b'];
        let mut entry = parse(data, 1, None).await.pop().unwrap();
        assert!(entry.cmd.args.is_empty());
        assert!(matches!(&entry.rdb_value, Some(RdbValue::Raw(bytes)) if bytes.len() == 11));
        assert_eq!(entry.get_data_malloc_size(), 1 + 11);
        RdbParser::decode_raw(&mut entry).await.unwrap();
        assert!(entry.rdb_value.is_none());
        RdbParser::decode_raw(&mut entry).await.unwrap();
        let RedisObject::List(list) = &entry.value else {
            panic!("expected list")
        };
        assert_eq!(list.elements.len(), 2);
        assert_eq!(list.elements[0].as_bytes(), &[b'a'; 32]);
        assert_eq!(list.elements[1].as_bytes(), b"b");
    }

    #[tokio::test]
    async fn truncated_collection_stops_before_expiry_and_propagates_the_read_error() {
        let mut data = vec![K_FLAG_EXPIRE_MS];
        data.extend_from_slice(&4102444801000i64.to_le_bytes());
        data.extend_from_slice(&[1, 1, b'k', 3]);
        string(&mut data, 500_000, 0);
        string(&mut data, 500_000, 1);
        data.extend_from_slice(&[2, b'v']);
        for threshold_mb in [0, 1] {
            let mut cursor = Cursor::new(data.as_slice());
            let version = 7.0;
            let mut parser = test_parser(&mut cursor, threshold_mb);
            for name in ["DEL", "rpush", "rpush"] {
                assert_eq!(next_command(&mut parser, version).await.get_name(), name);
            }
            let error = parser.load_entry().await.unwrap_err();
            assert!(matches!(
                error.downcast_ref::<Error>(),
                Some(Error::RedisRdbError(_))
            ));
            assert!(parser.reader.drain_raw_bytes().is_empty());
        }
    }

    #[tokio::test]
    async fn invalid_first_member_or_incomplete_restore_fails_before_del() {
        for (threshold_mb, count) in [(0, 1), (1, 1), (1, 2)] {
            let mut data = vec![1, 1, b'k', count];
            if count == 2 {
                data.extend_from_slice(&[1, b'a']);
            }
            data.extend_from_slice(&[2, b'v']);
            let mut cursor = Cursor::new(data.as_slice());
            let mut parser = test_parser(&mut cursor, threshold_mb);
            assert!(parser.load_entry().await.is_err());
        }
    }

    #[tokio::test]
    async fn empty_collection_fails_before_del() {
        for kind in [1, 2, 3, 4, 5, 14, 18] {
            let mut cursor = Cursor::new([kind, 1, b'k', 0, K_EOF]);
            let reader = RdbReader::new(&mut cursor, 5);
            let mut parser = RdbParser::new(reader, 0, 0);
            assert!(parser.load_entry().await.is_err(), "type {kind}");
        }
    }

    #[tokio::test]
    async fn restore_preserves_binary_data_and_adds_replace_from_redis_3() {
        let data = vec![0, 1, b'k', 2, 0xff, 0x00];
        for (version, replace) in [(2.8, false), (3.0, true), (7.0, true)] {
            let mut entry = parse(data.clone(), 1, None).await.pop().unwrap();
            assert!(entry.cmd.args.is_empty());
            assert_eq!(entry.get_data_malloc_size(), 1 + 3);
            assert!(matches!(&entry.rdb_value, Some(RdbValue::Raw(bytes)) if bytes == &data[3..]));
            EntryRewriter::rewrite(&mut entry, version).unwrap();
            assert!(entry.rdb_value.is_none());
            assert_eq!(entry.cmd.get_name(), "restore");
            assert_eq!(&entry.cmd.args[3][..4], &[0, 2, 0xff, 0]);
            assert_eq!(entry.cmd.args[3].len(), 14);
            assert_eq!(
                entry.cmd.args.get(4).map(Vec::as_slice),
                replace.then_some(&b"replace"[..])
            );
        }
    }

    fn stream_with_one_message() -> Vec<u8> {
        // Type 19, message 1-0 with one field f=v.
        let mut data = vec![19, 1, b's', 1, 16];
        data.extend(1u64.to_be_bytes());
        data.extend(0u64.to_be_bytes());
        data.extend([
            29, 29, 0, 0, 0, 10, 0, 1, 1, 0, 1, 1, 1, 129, b'f', 2, 0, 1, 2, 1, 0, 1, 0, 1, 129,
            b'v', 2, 4, 1, 255,
        ]);
        data.extend([1, 1, 0, 1, 0]); // length, last ID and first ID
        data
    }

    #[tokio::test]
    async fn stream_group_unknown_counter_does_not_require_redis_7() {
        let mut data = stream_with_one_message();
        data.extend([0, 0, 1, 1, 1, b'g', 0, 0, 129]);
        data.extend(u64::MAX.to_be_bytes());
        data.extend([0, 0]);

        for version in [6.2, 7.0] {
            let entries = parse(data.clone(), 0, Some(version)).await;
            assert_commands(
                &entries,
                &[
                    "DEL s",
                    "xadd s 1-0 f v",
                    "XSETID s 1-0",
                    "XGROUP CREATE s g 0-0",
                ],
            );
        }
        let end = data.len() - 2;
        data[end - 8..end].copy_from_slice(&0u64.to_be_bytes());
        let entries = parse(data, 0, Some(7.0)).await;
        assert_eq!(
            entries[3].cmd.args_to_string(),
            ["XGROUP", "CREATE", "s", "g", "0-0", "ENTRIESREAD", "0"]
        );
    }

    #[tokio::test]
    async fn stream_history_consumers_and_delivery_metadata_survive_rewrite() {
        let mut data = stream_with_one_message();
        data.extend([0, 1, 2]); // max deleted ID 0-1, two messages added
        data.extend([1, 1, b'g', 1, 0, 1, 1]); // group at 1-0, one pending message
        let id = 1u128 << 64;
        data.extend(id.to_be_bytes());
        data.extend(1234u64.to_le_bytes());
        data.extend([3, 2]); // delivery count and number of consumers
        data.extend([1, b'a']);
        data.extend(1234u64.to_le_bytes());
        data.extend([0, 1, b'b']);
        data.extend(1234u64.to_le_bytes());
        data.push(1);
        data.extend(id.to_be_bytes());

        let entries = parse(data, 0, Some(7.0)).await;
        assert_commands(
            &entries,
            &[
                "DEL s",
                "xadd s 1-0 f v",
                "XSETID s 1-0 ENTRIESADDED 2 MAXDELETEDID 0-1",
                "XGROUP CREATE s g 1-0 ENTRIESREAD 1",
                "XGROUP CREATECONSUMER s g a",
                "XCLAIM s g b 0 1-0 TIME 1234 RETRYCOUNT 3 JUSTID FORCE",
            ],
        );
    }

    #[tokio::test]
    async fn stream_consumer_without_pending_entries_uses_target_command() {
        let mut data = vec![15, 1, b's', 0, 0, 1, 0, 1, 1, b'g', 1, 0, 0, 1, 1, b'c'];
        data.extend(0u64.to_le_bytes());
        data.push(0);
        let parser = KeyParser::new();
        let history = &["XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", "0"][..];
        let create = &["XGROUP", "CREATECONSUMER", "s", "g", "c"][..];
        for (version, expected) in [(5.0, history), (6.0, history), (6.2, create), (7.0, create)] {
            let mut entries = parse(data.clone(), 0, Some(version)).await;
            assert_eq!(entries.len(), 5);
            assert_eq!(entries[0].cmd.args_to_string(), ["DEL", "s"]);
            assert_eq!(
                entries[3].cmd.args_to_string(),
                ["XGROUP", "CREATE", "s", "g", "1-0"]
            );
            assert_eq!(entries[4].cmd.args_to_string(), expected);
            entries[4].cmd.parse_keys(&parser).unwrap();
            assert_eq!(entries[4].cmd.keys, ["s"]);
            assert_eq!(
                entries[4].cal_slots(&parser).unwrap(),
                [KeyParser::calc_slot(b"s")]
            );
        }
    }

    #[tokio::test]
    async fn stream_group_commands_route_by_the_original_key() {
        // An empty stream with a nonzero last ID and a group without pending entries.
        let data = vec![15, 1, b's', 0, 0, 1, 0, 1, 1, b'g', 1, 0, 0, 0];
        let mut entries = parse(data, 0, Some(7.0)).await;
        assert_eq!(entries.len(), 4);
        let parser = KeyParser::new();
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
    async fn collection_members_rewrite_individually_or_restore_as_one_dump() {
        for (kind, command) in [
            (1, "rpush"),
            (2, "sadd"),
            (3, "zadd"),
            (4, "hset"),
            (5, "zadd"),
        ] {
            let mut data = vec![kind, 1, b'k', 2];
            for byte in [b'a', b'b'] {
                data.extend_from_slice(&[1, byte]);
                match kind {
                    3 => data.extend_from_slice(&[1, b'1']),
                    4 => data.extend_from_slice(&[1, b'v']),
                    5 => data.extend_from_slice(&1.0f64.to_le_bytes()),
                    _ => {}
                }
            }
            let entries = parse(data.clone(), 0, Some(7.0)).await;
            assert_eq!(entries.len(), 3);
            assert_eq!(entries[0].cmd.get_name(), "DEL");
            let mut members = Vec::new();
            for entry in &entries[1..] {
                assert_eq!(entry.cmd.get_name(), command);
                let member = if command == "zadd" { 3 } else { 2 };
                members.push(entry.cmd.args[member].as_slice());
            }
            if command == "hset" {
                members.sort_unstable();
            }
            assert_eq!(members, [b"a", b"b"]);
            let entries = parse(data.clone(), 1, Some(7.0)).await;
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].cmd.get_name(), "restore");
            assert_eq!(&entries[0].cmd.args[3][1..data.len() - 2], &data[3..]);
        }
    }
}
