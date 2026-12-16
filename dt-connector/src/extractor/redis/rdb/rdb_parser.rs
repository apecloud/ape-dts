use anyhow::{bail, Context};
use dt_common::meta::redis::{redis_entry::RedisEntry, redis_object::RedisCmd};
use dt_common::{error::DtError, log_debug, log_info};
use sqlx::types::chrono;

use super::{
    entry_parser::{EntryParser, ModuleParser},
    entry_rewriter::{EntryRewriter, PendingRewrite},
    rdb_types::*,
    reader::RdbReader,
};
use crate::extractor::redis::StreamReader;

pub struct RdbParser<'a> {
    rewriter: Option<EntryRewriter>,
    pending: Option<PendingRewrite>,
    reader: RdbReader<'a>,
    pub repl_stream_db_id: i64,
    pub now_db_id: i64,
    pub expire_ms: i64,
    pub expire_at_ms: Option<i64>,
    pub idle: i64,
    pub freq: i64,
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
        loop {
            if let Some(pending) = &mut self.pending {
                if let Some(entry) = pending.next(&mut self.reader).await? {
                    return Ok(Some(entry));
                }
                self.pending = None;
            }
            let type_byte = self.reader.read_byte().await?;
            log_debug!("rdb type_byte: {}", type_byte);
            if type_byte == K_EOF {
                let remaining = self
                    .reader
                    .rdb_length
                    .checked_sub(self.reader.position)
                    .context(DtError::redis_rdb("RDB end exceeds the declared length"))?;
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
                return self
                    .load_value(type_byte)
                    .await
                    .context(DtError::redis_rdb("failed to parse Redis RDB entry"));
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
        if let Some(rewriter) = &self.rewriter {
            self.reader.raw_limit = rewriter.raw_limit(type_byte);
        }
        let parser = EntryParser::new(&mut self.reader, type_byte, &entry.key).await?;
        let Some(rewriter) = &self.rewriter else {
            entry.value = parser.into_object(&mut self.reader, &entry.key).await?;
            entry.rdb_value_size = Some(self.reader.position - start);
            return Ok(Some(entry));
        };

        self.pending = rewriter
            .rewrite(parser, &mut self.reader, start, &mut entry)
            .await?;
        let raw = self.reader.drain_raw_bytes();
        if self.pending.is_some() {
            return Ok(None);
        }

        rewriter.restore(&mut entry, raw)?;
        Ok(Some(entry))
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use dt_common::meta::redis::{command::key_parser::KeyParser, redis_object::RedisObject};

    use super::*;

    fn rewriter(method: &str, threshold: u64, version: f32) -> EntryRewriter {
        EntryRewriter::new(method.parse().unwrap(), threshold, version)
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
        while let Some(entry) = parser.load_entry().await.unwrap() {
            entries.push(entry);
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
    async fn collection_threshold_uses_the_whole_dump_and_preserves_cached_members() {
        for (threshold, dump_size, rewrite) in [
            (0, 1_000_001, false),
            (1, 999_999, false),
            (1, 1_000_000, true),
            (1, 1_000_001, true),
        ] {
            let mut data = vec![1, 1, b'k', 2, 1, b'a'];
            // 11 bytes of DUMP overhead, one count byte, two bytes for "a" and a five-byte length.
            let len = dump_size - 19;
            string(&mut data, len, b'b');
            let entries = parse(data.clone(), Some(rewriter("restore", threshold, 7.0))).await;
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
    async fn list_rewrite_drains_the_prefix_then_reads_one_node_per_command() {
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
            while let Some(mut entry) = rdb.load_entry().await.unwrap() {
                assert_eq!(entry.rdb_value_size, None);
                assert!(matches!(entry.value, RedisObject::Unknown));
                assert_eq!(entry.db_id, 3);
                if count < 8 {
                    assert_eq!(
                        entry.cal_slots(&parser).unwrap(),
                        [KeyParser::calc_slot(&[255, 0])]
                    );
                    assert_eq!(entry.cmd.args[1], [255, 0]);
                    let buffered = if method == "restore" { 4 } else { 1 };
                    let consumed = usize::from(count.clamp(buffered, 6));
                    assert_eq!(rdb.reader.position, end - (6 - consumed) * (256 * 1024 + 6));
                }
                match count {
                    0 => assert_eq!(entry.cmd.get_name(), "DEL"),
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
        let reader = RdbReader::new(&mut cursor, data.len());
        let mut parser = RdbParser::new(reader, 0, Some(rewriter("rewrite", 0, 7.0)));
        assert_eq!(
            parser.load_entry().await.unwrap().unwrap().cmd.get_name(),
            "DEL"
        );
        let a = 0u128.to_le_bytes();
        let b = 1u128.to_le_bytes();
        for (value, position) in [
            (&a[..], first_end),
            (&b[..], first_end),
            (b"x", first_end + 3),
            (&a[..], end),
        ] {
            let entry = parser.load_entry().await.unwrap().unwrap();
            assert_eq!(entry.cmd.args[2], value);
            assert_eq!(parser.reader.position, position);
        }
        assert_eq!(
            parser
                .load_entry()
                .await
                .unwrap()
                .unwrap()
                .cmd
                .args_to_string(),
            ["set", "s", "v"]
        );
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
        let entries = parse(data.clone(), Some(rewriter("rewrite", 0, 7.4))).await;
        let cmds: Vec<_> = entries.iter().map(|e| e.cmd.args_to_string()).collect();
        assert_eq!(
            cmds,
            [
                &["DEL", "h"][..],
                &["hset", "h", "1", "2"],
                &["hpexpireat", "h", "3", "fields", "1", "1"],
                &["PEXPIREAT", "h", "4102444801000"],
                &["set", "s", "v"],
            ]
        );
        let entries = parse(data, Some(rewriter("rewrite", 0, 7.0))).await;
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].cmd.get_name(), "restore");
    }

    #[tokio::test]
    async fn intset_members_are_decoded_for_rewrite_and_statistics() {
        for width in [2u32, 4, 8] {
            let mut data = vec![11, 1, b'k', (8 + 2 * width) as u8];
            data.extend_from_slice(&width.to_le_bytes());
            data.extend_from_slice(&2u32.to_le_bytes());
            for value in [-17i64, 42] {
                data.extend_from_slice(&value.to_le_bytes()[..width as usize]);
            }
            let entries = parse(data.clone(), Some(rewriter("rewrite", 0, 7.0))).await;
            assert_eq!(entries[1].cmd.args_to_string(), ["sadd", "k", "-17"]);
            assert_eq!(entries[2].cmd.args_to_string(), ["sadd", "k", "42"]);
            let stats = parse(data, None).await;
            let RedisObject::Set(set) = &stats[0].value else {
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
                let reader = RdbReader::new(&mut cursor, data.len());
                let mut parser = RdbParser::new(reader, 0, Some(rewriter("restore", 1, 7.0)));
                let reset = parser.load_entry().await.unwrap().unwrap();
                assert_eq!(reset.cmd.args_to_string(), ["DEL", "k"]);
                let mut i = 0;
                while let Some(entry) = parser.load_entry().await.unwrap() {
                    assert_eq!(entry.cmd.args[0], b"rpush");
                    assert_eq!(entry.cmd.args[1], b"k");
                    if header == ZIPLIST_HEADER && i == 0 {
                        assert_eq!(entry.cmd.args[2], [0xff; 300]);
                    } else {
                        assert_eq!(entry.cmd.args[2], (i as u128).to_le_bytes());
                    }
                    i += 1;
                }
                assert_eq!(i, count, "RDB type {}", header[0]);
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
                let reader = RdbReader::new(&mut cursor, data.len());
                let mut parser = RdbParser::new(reader, 0, Some(rewriter("rewrite", 0, 7.0)));
                if valid {
                    for name in ["DEL", "rpush", "rpush"] {
                        assert_eq!(
                            parser.load_entry().await.unwrap().unwrap().cmd.get_name(),
                            name
                        );
                    }
                    assert!(parser.load_entry().await.unwrap().is_none());
                } else {
                    for name in ["DEL", "rpush"] {
                        assert_eq!(
                            parser.load_entry().await.unwrap().unwrap().cmd.get_name(),
                            name
                        );
                    }
                    if count != 1 {
                        assert_eq!(
                            parser.load_entry().await.unwrap().unwrap().cmd.get_name(),
                            "rpush"
                        );
                    }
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
            let reader = RdbReader::new(&mut cursor, data.len());
            let mut parser = RdbParser::new(reader, 0, Some(rewriter("rewrite", 0, 7.0)));
            assert!(parser.load_entry().await.is_err(), "RDB type {kind}");

            let data = packed_list_record(&header, pair);
            let entries = parse(data, Some(rewriter("rewrite", 0, 7.0))).await;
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
        let fallback = parse(data.clone(), Some(rewriter("rewrite", 0, 7.0))).await;
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].cmd.get_name(), "restore");
        assert_eq!(fallback[0].cmd.restore_expire_at_ms, Some(4102444801000));
        assert_eq!(fallback[0].cmd.args[4], b"replace");
        let entries = parse(data, Some(rewriter("rewrite", 0, 7.4))).await;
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
    async fn pre_ga_hash_deadlines_are_absolute_and_counted_as_decoded_bytes() {
        let mut data = vec![22, 1, b'k', 1, 0x81];
        data.extend_from_slice(&4102444800000u64.to_be_bytes());
        data.extend_from_slice(&[1, b'f', 1, b'v']);

        let entries = parse(data.clone(), None).await;
        assert_eq!(entries[0].rdb_value_size, Some(data.len() - 3));
        assert_eq!(entries[0].get_data_malloc_size(), 2 + 1 + 1 + 13);

        let entries = parse(data, Some(rewriter("rewrite", 0, 7.4))).await;
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[1].cmd.args_to_string(), ["hset", "k", "f", "v"]);
        assert_eq!(
            entries[2].cmd.args_to_string(),
            ["hpexpireat", "k", "4102444800000", "fields", "1", "f"]
        );
    }

    #[tokio::test]
    async fn late_hash_deadline_requires_the_whole_dump_on_older_targets() {
        let mut data = vec![24, 1, b'k'];
        data.extend_from_slice(&4102444800000u64.to_le_bytes());
        data.extend_from_slice(&[2, 0, 1, b'f']);
        string(&mut data, 1_000_000, 0);
        data.extend_from_slice(&[1, 1, b'g', 1, b'v']);

        for method in ["restore", "rewrite"] {
            let entries = parse(data.clone(), Some(rewriter(method, 1, 7.0))).await;
            assert_eq!(entries.len(), 1);
            let cmd = &entries[0].cmd;
            assert_eq!(cmd.get_name(), "restore");
            assert_eq!(&cmd.args[3][1..data.len() - 2], &data[3..]);
        }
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
    async fn compressed_values_keep_encoded_statistics_and_decoded_queue_size() {
        // LZF encodes 32 copies of 'a' in five bytes.
        let data = vec![1, 1, b'k', 2, 0xc3, 5, 32, 0, b'a', 0xe0, 22, 0, 1, b'b'];
        let entries = parse(data, None).await;
        assert_eq!(entries.len(), 1);
        let entry = &entries[0];
        assert!(entry.cmd.args.is_empty());
        assert_eq!(entry.rdb_value_size, Some(11));
        // The routing key and the object's key are independently owned.
        assert_eq!(entry.get_data_malloc_size(), 1 + 1 + 32 + 1);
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
        for method in ["rewrite", "restore"] {
            let mut cursor = Cursor::new(data.as_slice());
            let reader = RdbReader::new(&mut cursor, data.len());
            let mut parser = RdbParser::new(reader, 0, Some(rewriter(method, 1, 7.0)));
            for name in ["DEL", "rpush", "rpush"] {
                assert_eq!(
                    parser.load_entry().await.unwrap().unwrap().cmd.get_name(),
                    name
                );
            }
            assert!(parser.load_entry().await.is_err());
            assert!(parser.reader.drain_raw_bytes().is_empty());
        }
    }

    #[tokio::test]
    async fn invalid_first_member_or_incomplete_restore_fails_before_del() {
        for (method, count) in [("rewrite", 1), ("restore", 1), ("restore", 2)] {
            let mut data = vec![1, 1, b'k', count];
            if count == 2 {
                data.extend_from_slice(&[1, b'a']);
            }
            data.extend_from_slice(&[2, b'v']);
            let mut cursor = Cursor::new(data.as_slice());
            let reader = RdbReader::new(&mut cursor, data.len());
            let mut parser = RdbParser::new(reader, 0, Some(rewriter(method, 1, 7.0)));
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
            let entries = parse(data.clone(), Some(rewriter("rewrite", 0, 7.0))).await;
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
            let entries = parse(data.clone(), Some(rewriter("restore", 1, 7.0))).await;
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].cmd.get_name(), "restore");
            assert_eq!(&entries[0].cmd.args[3][1..data.len() - 2], &data[3..]);
        }
    }
}
