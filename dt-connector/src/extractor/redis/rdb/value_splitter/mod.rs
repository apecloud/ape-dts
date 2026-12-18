mod elements;
mod pending_value;

use dt_common::meta::redis::{
    rdb_value::DUMP_OVERHEAD,
    redis_entry::RedisEntry,
    redis_object::{HashObject, ListObject, RedisObject, SetObject, ZsetObject},
};
use elements::Elements;
pub(super) use pending_value::PendingRdbValue;
use pending_value::RdbValueSource;

use super::{
    entry_parser::EntryParser,
    rdb_types::{
        RDB_TYPE_MODULE, RDB_TYPE_MODULE_2, RDB_TYPE_STREAM_LISTPACKS, RDB_TYPE_STREAM_LISTPACKS_2,
        RDB_TYPE_STREAM_LISTPACKS_3, RDB_TYPE_STREAM_LISTPACKS_4,
    },
    reader::RdbReader,
};

pub(super) struct RdbValueSplitter {
    split_threshold_bytes: usize,
}

impl RdbValueSplitter {
    pub(super) fn new(threshold_mb: u64) -> Self {
        // The reader counts only the encoded value, while the threshold covers the full DUMP.
        let split_threshold_bytes = usize::try_from(threshold_mb.saturating_mul(1_000_000))
            .unwrap_or(usize::MAX)
            .saturating_sub(DUMP_OVERHEAD);
        Self {
            split_threshold_bytes,
        }
    }

    pub(super) fn raw_limit_bytes(&self, type_byte: u8) -> usize {
        // A stream's metadata can rule out splitting after its messages have been read.
        match type_byte {
            RDB_TYPE_MODULE
            | RDB_TYPE_MODULE_2
            | RDB_TYPE_STREAM_LISTPACKS
            | RDB_TYPE_STREAM_LISTPACKS_2
            | RDB_TYPE_STREAM_LISTPACKS_3
            | RDB_TYPE_STREAM_LISTPACKS_4 => usize::MAX,
            _ => self.split_threshold_bytes,
        }
    }

    pub(super) async fn split(
        &self,
        parser: EntryParser,
        reader: &mut RdbReader<'_>,
        start: usize,
        entry: &mut RedisEntry,
    ) -> anyhow::Result<Option<PendingRdbValue>> {
        let key = &entry.key;
        let source = match parser {
            EntryParser::List(parser) => match Elements::read_prefix(parser, reader).await? {
                Elements::Split(elements) => RdbValueSource::List(elements),
                Elements::Complete(elements) => {
                    entry.value = RedisObject::List(ListObject {
                        key: key.clone(),
                        elements,
                    });
                    return Ok(None);
                }
            },
            EntryParser::Set(parser) => match Elements::read_prefix(parser, reader).await? {
                Elements::Split(elements) => RdbValueSource::Set(elements),
                Elements::Complete(elements) => {
                    entry.value = RedisObject::Set(SetObject {
                        key: key.clone(),
                        elements,
                    });
                    return Ok(None);
                }
            },
            EntryParser::Zset(parser) => match Elements::read_prefix(parser, reader).await? {
                Elements::Split(elements) => RdbValueSource::Zset(elements),
                Elements::Complete(elements) => {
                    entry.value = RedisObject::Zset(ZsetObject {
                        key: key.clone(),
                        elements,
                    });
                    return Ok(None);
                }
            },
            EntryParser::Hash(parser) => match Elements::read_prefix(parser, reader).await? {
                Elements::Split(elements) => RdbValueSource::Hash(elements),
                Elements::Complete(elements) => {
                    entry.value = RedisObject::Hash(HashObject {
                        key: key.clone(),
                        value: elements.into_iter().collect(),
                    });
                    return Ok(None);
                }
            },
            EntryParser::String(obj) if reader.position - start >= self.split_threshold_bytes => {
                RdbValueSource::String(Some(obj.value))
            }
            EntryParser::Stream(obj)
                if obj.can_rewrite && reader.position - start >= self.split_threshold_bytes =>
            {
                RdbValueSource::Stream(obj.events.into_iter())
            }
            EntryParser::String(obj) => {
                entry.value = RedisObject::String(obj);
                return Ok(None);
            }
            EntryParser::Stream(obj) => {
                entry.value = RedisObject::Stream(obj);
                return Ok(None);
            }
            EntryParser::Module(obj) => {
                entry.value = RedisObject::Module(obj);
                return Ok(None);
            }
        };
        Ok(Some(PendingRdbValue::new(entry, source, start)))
    }
}
