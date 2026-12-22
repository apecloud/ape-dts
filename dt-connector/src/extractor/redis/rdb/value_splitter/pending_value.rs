use std::{mem, vec::IntoIter};

use dt_common::meta::redis::{
    rdb_value::{RdbMetadata, RdbValue, RedisHash, RedisStream},
    redis_entry::RedisEntry,
    redis_object::RedisString,
};

use super::elements::BufferedElements;
use crate::extractor::redis::rdb::{
    entry_parser::{HashParser, ListParser, SetParser, ZsetParser},
    reader::RdbReader,
};

pub(super) enum RdbValueSource {
    String(Option<RedisString>),
    List(BufferedElements<ListParser>),
    Set(BufferedElements<SetParser>),
    Zset(BufferedElements<ZsetParser>),
    Hash(BufferedElements<HashParser>),
    Stream(IntoIter<RedisStream>),
}

pub(crate) struct PendingRdbValue {
    db_id: i64,
    key: RedisString,
    expire_at_ms: Option<i64>,
    value_type_byte: u8,
    start: usize,
    logic_len: usize,
    source: RdbValueSource,
    reset: bool,
    expiry_sent: bool,
    field_expiry: Option<RedisHash>,
}

impl PendingRdbValue {
    pub(super) fn new(entry: &mut RedisEntry, source: RdbValueSource, start: usize) -> Self {
        Self {
            db_id: entry.db_id,
            key: mem::replace(&mut entry.key, RedisString::new()),
            value_type_byte: entry.value_type_byte,
            expire_at_ms: entry.expire_at_ms,
            expiry_sent: false,
            reset: !matches!(source, RdbValueSource::String(_)),
            start,
            logic_len: 0,
            source,
            field_expiry: None,
        }
    }

    async fn next_value(&mut self, reader: &mut RdbReader<'_>) -> anyhow::Result<Option<RdbValue>> {
        Ok(match &mut self.source {
            RdbValueSource::String(value) => value.take().map(RdbValue::String),
            RdbValueSource::List(list) => list.next_elem(reader).await?.map(RdbValue::List),
            RdbValueSource::Set(set) => set.next_elem(reader).await?.map(RdbValue::Set),
            RdbValueSource::Zset(set) => set.next_elem(reader).await?.map(RdbValue::Zset),
            RdbValueSource::Hash(hash) => {
                if let Some(expiry) = self.field_expiry.take() {
                    return Ok(Some(RdbValue::Hash(expiry)));
                }
                let Some((field, (value, ttl))) = hash.next_elem(reader).await? else {
                    return Ok(None);
                };
                self.field_expiry = ttl.map(|expire_at_ms| RedisHash::FieldExpire {
                    field: field.clone(),
                    expire_at_ms,
                });
                Some(RdbValue::Hash(RedisHash::Field { field, value }))
            }
            RdbValueSource::Stream(events) => {
                events.next().map(|event| RdbValue::Stream(Box::new(event)))
            }
        })
    }

    pub(crate) async fn next(&mut self, reader: &mut RdbReader<'_>) -> anyhow::Result<RedisEntry> {
        let mut entry = RedisEntry::new();
        entry.is_base = true;
        entry.db_id = self.db_id;
        entry.value_type_byte = self.value_type_byte;
        entry.expire_at_ms = self.expire_at_ms;
        let value = if self.expiry_sent {
            None
        } else if mem::take(&mut self.reset) {
            Some(RdbValue::Del)
        } else if let Some(value) = self.next_value(reader).await? {
            self.logic_len += match &value {
                RdbValue::String(s) => s.bytes.len(),
                RdbValue::List(_)
                | RdbValue::Set(_)
                | RdbValue::Zset(_)
                | RdbValue::Hash(RedisHash::Field { .. }) => 1,
                RdbValue::Stream(event) => {
                    usize::from(matches!(event.as_ref(), RedisStream::Entry { .. }))
                }
                _ => 0,
            };
            Some(value)
        } else if let Some(deadline) = self.expire_at_ms {
            // Keep the absolute deadline on the final metadata for snapshot checks.
            self.expiry_sent = true;
            Some(RdbValue::ExpireAt(deadline))
        } else {
            None
        };
        if let Some(value) = value {
            entry.key = self.key.clone();
            entry.rdb_value = Some(value);
        } else {
            entry.key = mem::replace(&mut self.key, RedisString::new());
            entry.rdb_value = Some(RdbValue::Metadata(RdbMetadata {
                encoded_size: reader.position - self.start,
                logic_len: self.logic_len,
            }));
        }
        Ok(entry)
    }
}
