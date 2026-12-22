use std::{
    collections::{HashMap, HashSet},
    vec::IntoIter,
};

use anyhow::{bail, Context};
use byteorder::{BigEndian, ByteOrder};
use dt_common::{
    error::Error,
    meta::redis::{
        rdb_value::RedisStream,
        redis_object::{RedisString, StreamObject},
    },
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
        obj.key = master_key;

        // 1. length(number of listpack), k1, v1, k2, v2, ..., number, ms, seq

        // Load the number of Listpack.
        let n_list_pack = reader.read_length().await?;
        for _ in 0..n_list_pack {
            // Load key
            // key is streamId, like: 1612181627287-0
            let key = reader.read_string().await?;
            if key.as_bytes().len() != 16 {
                bail! {Error::RedisRdbError(format!(
                    "invalid stream ID byte length: {}",
                    key.as_bytes().len()
                ))}
            }
            let master_ms = BigEndian::read_u64(&key.as_bytes()[..8]); // ms
            let master_seq = BigEndian::read_u64(&key.as_bytes()[8..]);

            // value is a listpack
            let mut elements = reader.read_list_pack().await?.into_iter();

            // The front of stream listpack is master entry
            // Parse the master entry
            let mut count = Self::next_integer(&mut elements)?; // count
            let mut deleted = Self::next_integer(&mut elements)?; // deleted
            let num_fields = Self::next_integer(&mut elements)? as usize; // num-fields

            if num_fields > elements.len() {
                bail!(Error::RedisRdbError(
                    "stream field definitions exceed the listpack length".into()
                ));
            }
            let fields: Vec<_> = elements.by_ref().take(num_fields).collect();

            // master entry end by zero
            let last_entry =
                String::from_utf8(Self::next(&mut elements)?.bytes).with_context(|| {
                    Error::RedisRdbError("stream listpack marker is not valid UTF-8".into())
                })?;
            if last_entry != "0" {
                bail! {Error::RedisRdbError(format!(
                    "master entry not ends by zero. lastEntry=[{}]",
                    last_entry
                ))}
            }

            // Parse entries
            while count != 0 || deleted != 0 {
                let flags = Self::next_integer(&mut elements)?; // [is_same_fields|is_deleted]
                let entry_ms = Self::next_integer(&mut elements)?;
                let entry_seq = Self::next_integer(&mut elements)?;
                // Redis stores signed listpack deltas for unsigned stream IDs.
                let id = format!(
                    "{}-{}",
                    master_ms.wrapping_add_signed(entry_ms),
                    master_seq.wrapping_add_signed(entry_seq)
                );

                let mut pairs = Vec::new();
                if flags & 2 == 2 {
                    for field in &fields {
                        pairs.push(field.bytes.clone());
                        pairs.push(Self::next(&mut elements)?.bytes);
                    }
                } else {
                    let num = Self::next_integer(&mut elements)? as usize;
                    if num > elements.len() / 2 {
                        bail!(Error::RedisRdbError(
                            "stream entry fields exceed the listpack length".into()
                        ));
                    }
                    pairs.extend(elements.by_ref().take(num * 2).map(|v| v.bytes));
                }

                Self::next(&mut elements)?; // lp_count

                if flags & 1 == 1 {
                    // is_deleted
                    deleted -= 1;
                } else {
                    count -= 1;
                    obj.events.push(RedisStream::Entry { id, fields: pairs });
                }
            }
        }

        // Load total number of items inside the stream.
        let length = reader.read_length().await?;
        let mut can_rewrite = type_byte < RDB_TYPE_STREAM_LISTPACKS_4;
        let live_entries = obj.events.len();
        if length != live_entries as u64 {
            bail!(Error::RedisRdbError(
                "stream length does not match live entries".into()
            ));
        }
        // Load the last entry ID.
        let last_ms = reader.read_length().await?;
        let last_seq = reader.read_length().await?;
        let last_id = format!("{}-{}", last_ms, last_seq);
        if length == 0 {
            can_rewrite &= last_ms != 0 || last_seq != 0;
            obj.events.push(RedisStream::Empty {
                last_id: last_id.clone(),
            });
        }

        let mut history = None;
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
                history = Some((added, format!("{deleted_ms}-{deleted_seq}")));
            }
        }
        obj.events.push(RedisStream::SetId { last_id, history });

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

            let entries_read = if type_byte >= RDB_TYPE_STREAM_LISTPACKS_2 {
                // -1 is the default for an unknown counter, also when ENTRIESREAD is omitted.
                let count = reader.read_length().await? as i64;
                (count != -1).then_some(count)
            } else {
                None
            };
            obj.events.push(RedisStream::Group {
                group: group_name.clone(),
                last_id,
                entries_read,
            });

            /* Load the global PEL */
            let n_pel = reader.read_length().await?;
            let mut pending = HashMap::new();

            for _ in 0..n_pel {
                // Load streamId
                let ms = reader.read_be_u64().await?;
                let seq = reader.read_be_u64().await?;
                let stream_id = format!("{}-{}", ms, seq);

                // Load deliveryTime
                let delivery_time = reader.read_u64().await?;

                // Load deliveryCount
                let delivery_count = reader.read_length().await?;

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
                    obj.events.push(RedisStream::Consumer {
                        group: group_name.clone(),
                        consumer: consumer_name,
                    });
                    continue;
                }
                for _i in 0..n_pel {
                    // Load streamId
                    let ms = reader.read_be_u64().await?;
                    let seq = reader.read_be_u64().await?;
                    let stream_id = format!("{}-{}", ms, seq);

                    let Some((delivery_time, delivery_count)) = pending.remove(&stream_id) else {
                        bail! {Error::RedisRdbError(format!(
                            "pending stream entry {stream_id} has no delivery metadata"
                        ))}
                    };
                    obj.events.push(RedisStream::Pending {
                        group: group_name.clone(),
                        consumer: consumer_name.clone(),
                        id: stream_id,
                        delivery_time,
                        delivery_count,
                    });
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
            let mut pending: HashSet<_> = obj.events[live_entries..]
                .iter()
                .filter_map(|event| match event {
                    RedisStream::Pending { id, .. } => Some(id),
                    _ => None,
                })
                .collect();
            for event in &obj.events[..live_entries] {
                if pending.is_empty() {
                    break;
                }
                if let RedisStream::Entry { id, .. } = event {
                    pending.remove(id);
                }
            }
            can_rewrite = pending.is_empty();
        }
        obj.can_rewrite = can_rewrite;
        Ok(obj)
    }

    fn next_integer(elements: &mut IntoIter<RedisString>) -> anyhow::Result<i64> {
        let value = String::from_utf8(Self::next(elements)?.bytes).with_context(|| {
            Error::RedisRdbError("stream listpack integer is not valid UTF-8".into())
        })?;
        value
            .parse::<i64>()
            .with_context(|| Error::RedisRdbError("invalid integer in stream listpack".into()))
    }

    fn next(elements: &mut IntoIter<RedisString>) -> anyhow::Result<RedisString> {
        elements
            .next()
            .with_context(|| Error::RedisRdbError("unexpected end of stream listpack".into()))
    }
}
