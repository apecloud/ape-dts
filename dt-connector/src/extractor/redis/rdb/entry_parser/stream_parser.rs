use std::collections::{HashMap, HashSet};

use anyhow::{bail, Context};
use byteorder::{BigEndian, ByteOrder};
use dt_common::{
    error::{DtError, DtOptionExt},
    meta::redis::redis_object::{RedisCmd, RedisString, StreamObject},
};

use crate::extractor::redis::rdb::{
    rdb_types::{
        RDB_TYPE_STREAM_LISTPACKS_2, RDB_TYPE_STREAM_LISTPACKS_3, RDB_TYPE_STREAM_LISTPACKS_4,
    },
    reader::RdbReader,
};

pub struct StreamParser {}

impl StreamParser {
    pub async fn load_from_buffer(
        reader: &mut RdbReader<'_>,
        master_key: RedisString,
        type_byte: u8,
    ) -> anyhow::Result<StreamObject> {
        let mut obj = StreamObject::new();
        obj.key = master_key.clone();

        // 1. length(number of listpack), k1, v1, k2, v2, ..., number, ms, seq

        // Load the number of Listpack.
        let n_list_pack = reader.read_length().await?;
        for _ in 0..n_list_pack {
            // Load key
            // key is streamId, like: 1612181627287-0
            let key = reader.read_string().await?;
            if key.as_bytes().len() != 16 {
                bail! {DtError::redis_rdb(format!(
                    "invalid stream ID byte length: {}",
                    key.as_bytes().len()
                ))}
            }
            let master_ms = BigEndian::read_u64(&key.as_bytes()[..8]); // ms
            let master_seq = BigEndian::read_u64(&key.as_bytes()[8..]);

            // value is a listpack
            let elements = reader.read_list_pack().await?;
            let mut inx = 0usize;

            // The front of stream listpack is master entry
            // Parse the master entry
            let mut count = Self::next_integer(&mut inx, &elements)?; // count
            let mut deleted = Self::next_integer(&mut inx, &elements)?; // deleted
            let num_fields = Self::next_integer(&mut inx, &elements)? as usize; // num-fields

            let fields = elements
                .get(3..3 + num_fields)
                .or_dt_error(DtError::redis_rdb(
                    "stream field definitions exceed the listpack length",
                ))?; // fields
            inx = 3 + num_fields;

            // master entry end by zero
            let last_entry = String::try_from(Self::next(&mut inx, &elements)?.clone()).context(
                DtError::redis_rdb("stream listpack marker is not valid UTF-8"),
            )?;
            if last_entry != "0" {
                bail! {DtError::redis_rdb(format!(
                    "master entry not ends by zero. lastEntry=[{}]",
                    last_entry
                ))}
            }

            // Parse entries
            while count != 0 || deleted != 0 {
                let flags = Self::next_integer(&mut inx, &elements)?; // [is_same_fields|is_deleted]
                let entry_ms = Self::next_integer(&mut inx, &elements)?;
                let entry_seq = Self::next_integer(&mut inx, &elements)?;
                // Redis stores signed listpack deltas for unsigned stream IDs.
                let value = &format!(
                    "{}-{}",
                    master_ms.wrapping_add_signed(entry_ms),
                    master_seq.wrapping_add_signed(entry_seq)
                );

                let mut cmd = RedisCmd::new();
                cmd.add_str_arg("xadd");
                cmd.add_redis_arg(&master_key);
                cmd.add_str_arg(value);

                if flags & 2 == 2 {
                    // same fields, get field from master entry.
                    for field in fields.iter().take(num_fields) {
                        cmd.add_redis_arg(field);
                        cmd.add_redis_arg(Self::next(&mut inx, &elements)?);
                    }
                } else {
                    // get field by lp.Next()
                    let num = Self::next_integer(&mut inx, &elements)? as usize;
                    let values =
                        elements
                            .get(inx..inx + num * 2)
                            .or_dt_error(DtError::redis_rdb(
                                "stream entry fields exceed the listpack length",
                            ))?;
                    for ele in values {
                        cmd.add_redis_arg(ele);
                    }
                    inx += num * 2;
                }

                Self::next(&mut inx, &elements)?; // lp_count

                if flags & 1 == 1 {
                    // is_deleted
                    deleted -= 1;
                } else {
                    count -= 1;
                    obj.cmds.push(cmd);
                }
            }
        }

        // Load total number of items inside the stream.
        let length = reader.read_length().await?;
        let mut min_version: f32 = 5.0;
        let mut can_rewrite = type_byte < RDB_TYPE_STREAM_LISTPACKS_4;
        let live_entries = obj.cmds.len();
        if length != live_entries as u64 {
            bail!(DtError::redis_rdb(
                "stream length does not match live entries"
            ));
        }
        // Load the last entry ID.
        let last_ms = reader.read_length().await?;
        let last_seq = reader.read_length().await?;
        let last_id = format!("{}-{}", last_ms, last_seq);
        if length == 0 {
            can_rewrite &= last_ms != 0 || last_seq != 0;
            // Use the XADD MAXLEN 0 trick to generate an empty stream if
            // the key we are serializing is an empty string, which is possible
            // for the Stream type.
            let mut cmd = RedisCmd::new();
            cmd.add_str_arg("XADD");
            cmd.add_redis_arg(&master_key);
            cmd.add_str_arg("MAXLEN");
            cmd.add_str_arg("0");
            cmd.add_str_arg(&last_id);
            cmd.add_str_arg("x");
            cmd.add_str_arg("y");
            obj.cmds.push(cmd);
        }

        // Append XSETID after XADD, make sure lastid is correct,
        // in case of XDEL lastid.
        let mut cmd = RedisCmd::new();
        cmd.add_str_arg("XSETID");
        cmd.add_redis_arg(&master_key);
        cmd.add_str_arg(&last_id);

        if type_byte >= RDB_TYPE_STREAM_LISTPACKS_2 {
            // Load the first entry ID.
            let _ = reader.read_length().await?; // first_ms
            let _ = reader.read_length().await?; // first_seq

            /* Load the maximal deleted entry ID. */
            let deleted_ms = reader.read_length().await?;
            let deleted_seq = reader.read_length().await?;

            /* Load the offset. */
            let added = reader.read_length().await?;
            if deleted_ms != 0 || deleted_seq != 0 || added != length {
                min_version = 7.0;
                cmd.add_str_arg("ENTRIESADDED");
                cmd.add_str_arg(&added.to_string());
                cmd.add_str_arg("MAXDELETEDID");
                cmd.add_str_arg(&format!("{deleted_ms}-{deleted_seq}"));
            }
        }
        obj.cmds.push(cmd);

        // 2. nConsumerGroup, groupName, ms, seq, PEL, Consumers

        // Load the number of groups.
        let n_consumer_group = reader.read_length().await?;
        for _i in 0..n_consumer_group {
            // Load groupName
            let group_name = reader.read_string().await?;

            /* Load the last ID */
            let last_ms = reader.read_length().await?;
            let last_seq = reader.read_length().await?;
            let last_id = format!("{}-{}", last_ms, last_seq);

            /* Create Group */
            let mut cmd = RedisCmd::new();
            cmd.add_str_arg("XGROUP");
            cmd.add_str_arg("CREATE");
            cmd.add_redis_arg(&master_key);
            cmd.add_redis_arg(&group_name);
            cmd.add_str_arg(&last_id);
            if type_byte >= RDB_TYPE_STREAM_LISTPACKS_2 {
                min_version = 7.0;
                // Redis encodes an unknown entries-read counter as -1.
                let entries_read = reader.read_length().await? as i64;
                cmd.add_str_arg("ENTRIESREAD");
                cmd.add_str_arg(&entries_read.to_string());
            }
            obj.cmds.push(cmd);

            /* Load the global PEL */
            let n_pel = reader.read_length().await?;
            let mut pending = HashMap::new();

            for _ in 0..n_pel {
                // Load streamId
                let ms = reader.read_be_u64().await?;
                let seq = reader.read_be_u64().await?;
                let stream_id = format!("{}-{}", ms, seq);

                // Load deliveryTime
                let delivery_time = reader.read_u64().await?.to_string();

                // Load deliveryCount
                let delivery_count = reader.read_length().await?.to_string();

                // Save deliveryTime and deliveryCount
                pending.insert(stream_id, (delivery_time, delivery_count));
            }

            // XCLAIM creates the consumer only when there are pending entries.
            let n_consumer = reader.read_length().await?;
            for _i in 0..n_consumer {
                /* Load consumerName */
                let consumer_name = reader.read_string().await?;

                /* Load lastSeenTime */
                let _ = reader.read_u64().await?;

                if type_byte >= RDB_TYPE_STREAM_LISTPACKS_3 {
                    // consumer->active_time = rdbLoadMillisecondTime(rdb,RDB_VERSION);
                    reader.read_u64().await?;
                }

                /* Consumer PEL */
                let n_pel = reader.read_length().await?;
                if n_pel == 0 {
                    min_version = min_version.max(6.2);
                    let mut cmd = RedisCmd::from_str_args(&["XGROUP", "CREATECONSUMER"]);
                    cmd.add_redis_arg(&master_key);
                    cmd.add_redis_arg(&group_name);
                    cmd.add_redis_arg(&consumer_name);
                    obj.cmds.push(cmd);
                }
                for _i in 0..n_pel {
                    // Load streamId
                    let ms = reader.read_be_u64().await?;
                    let seq = reader.read_be_u64().await?;
                    let stream_id = format!("{}-{}", ms, seq);

                    /* Send */
                    let mut cmd = RedisCmd::new();
                    cmd.add_str_arg("XCLAIM");
                    cmd.add_redis_arg(&master_key);
                    cmd.add_redis_arg(&group_name);
                    cmd.add_redis_arg(&consumer_name);
                    cmd.add_str_arg("0");
                    cmd.add_str_arg(&stream_id);
                    cmd.add_str_arg("TIME");
                    let Some((delivery_time, delivery_count)) = pending.remove(&stream_id) else {
                        bail! {DtError::redis_rdb(format!(
                            "pending stream entry {stream_id} has no delivery metadata"
                        ))}
                    };
                    cmd.add_str_arg(&delivery_time);
                    cmd.add_str_arg("RETRYCOUNT");
                    cmd.add_str_arg(&delivery_count);
                    cmd.add_str_arg("JUSTID");
                    cmd.add_str_arg("FORCE");
                    obj.cmds.push(cmd);
                }
            }
            // XCLAIM cannot reproduce pending messages without an owning consumer.
            can_rewrite &= pending.is_empty();
        }

        // 3. IDMP (Idempotent Message Producer) config and entries.
        // refer: https://github.com/redis/redis/blob/unstable/src/rdb.c, rdbLoadStreamIdmpEntries
        if type_byte >= RDB_TYPE_STREAM_LISTPACKS_4 {
            let _ = reader.read_length().await?; // idmp_duration
            let _ = reader.read_length().await?; // idmp_max_entries

            // IDMP dedup state can not be expressed as redis commands,
            // so entries are only consumed to keep the reader in sync.
            let n_producer = reader.read_length().await?;
            for _ in 0..n_producer {
                let _ = reader.read_string().await?; // producer id
                let n_entry = reader.read_length().await?;
                for _ in 0..n_entry {
                    let _ = reader.read_string().await?; // iid
                    let _ = reader.read_length().await?; // entry id ms
                    let _ = reader.read_length().await?; // entry id seq
                }
            }

            let _ = reader.read_length().await?; // iids_added
            let _ = reader.read_length().await?; // iids_duplicates
        }

        // A deleted message can stay pending, but XCLAIM cannot recreate that PEL entry.
        if n_consumer_group > 0 && can_rewrite {
            let mut pending: HashSet<_> = obj.cmds[live_entries..]
                .iter()
                .filter(|cmd| cmd.args[0] == b"XCLAIM")
                .map(|cmd| cmd.args[5].as_slice())
                .collect();
            for cmd in &obj.cmds[..live_entries] {
                if pending.is_empty() {
                    break;
                }
                pending.remove(cmd.args[2].as_slice());
            }
            can_rewrite = pending.is_empty();
        }
        obj.min_rewrite_version = can_rewrite.then_some(min_version);
        Ok(obj)
    }

    fn next_integer(inx: &mut usize, elements: &[RedisString]) -> anyhow::Result<i64> {
        let ele = elements
            .get(*inx)
            .or_dt_error(DtError::redis_rdb("unexpected end of stream listpack"))?;
        *inx += 1;
        let value = String::try_from(ele.clone()).context(DtError::redis_rdb(
            "stream listpack integer is not valid UTF-8",
        ))?;
        value
            .parse::<i64>()
            .context(DtError::redis_rdb("invalid integer in stream listpack"))
    }

    fn next<'a>(inx: &mut usize, elements: &'a [RedisString]) -> anyhow::Result<&'a RedisString> {
        let ele = elements
            .get(*inx)
            .or_dt_error(DtError::redis_rdb("unexpected end of stream listpack"))?;
        *inx += 1;
        Ok(ele)
    }
}
