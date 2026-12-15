use anyhow::bail;
use dt_common::{
    error::DtError,
    meta::redis::redis_object::{RedisObject, RedisString},
};

use super::{
    hash_parser::HashParser, list_parser::ListParser, module2_parser::ModuleParser,
    set_parser::SetParser, stream_parser::StreamParser, string_parser::StringParser,
    zset_parser::ZsetParser,
};
use crate::extractor::redis::rdb::reader::rdb_reader::RdbReader;

/// The count in an unpacked collection is stored once, before the first member.
/// A quicklist counts nodes, each of which must be decoded as a unit.
pub struct EntryParser {
    pub type_byte: u8,
    remaining: u64,
    pub(super) min_expire: u64,
    end: usize,
}

impl EntryParser {
    pub async fn new(reader: &mut RdbReader<'_>, type_byte: u8) -> anyhow::Result<Self> {
        let min_expire = if type_byte == super::RDB_TYPE_HASH_METADATA {
            reader.read_u64().await?
        } else {
            0
        };
        let remaining = match type_byte {
            super::RDB_TYPE_LIST
            | super::RDB_TYPE_LIST_QUICKLIST
            | super::RDB_TYPE_LIST_QUICKLIST_2
            | super::RDB_TYPE_SET
            | super::RDB_TYPE_HASH
            | super::RDB_TYPE_HASH_METADATA
            | super::RDB_TYPE_HASH_METADATA_PRE_GA
            | super::RDB_TYPE_ZSET
            | super::RDB_TYPE_ZSET_2 => reader.read_length().await?,
            _ => 0,
        };
        Ok(Self {
            type_byte,
            remaining,
            min_expire,
            end: usize::MAX,
        })
    }

    pub fn has_more(&self) -> bool {
        self.remaining > 0
    }

    pub(super) fn take_member(&mut self, reader: &RdbReader<'_>) -> bool {
        if self.remaining == 0 || reader.position >= self.end {
            return false;
        }
        self.remaining -= 1;
        true
    }

    pub async fn parse_object(
        &mut self,
        reader: &mut RdbReader<'_>,
        key: RedisString,
        chunk_size: usize,
    ) -> anyhow::Result<RedisObject> {
        self.end = reader.position.saturating_add(chunk_size);
        let type_byte = self.type_byte;
        let obj = match type_byte {
            super::RDB_TYPE_STRING => {
                RedisObject::String(StringParser::load_from_buffer(reader, key, type_byte).await?)
            }

            super::RDB_TYPE_LIST
            | super::RDB_TYPE_LIST_ZIPLIST
            | super::RDB_TYPE_LIST_QUICKLIST
            | super::RDB_TYPE_LIST_QUICKLIST_2 => {
                RedisObject::List(ListParser::load_from_buffer(reader, key, self).await?)
            }

            super::RDB_TYPE_SET | super::RDB_TYPE_SET_INTSET | super::RDB_TYPE_SET_LISTPACK => {
                RedisObject::Set(SetParser::load_from_buffer(reader, key, self).await?)
            }

            super::RDB_TYPE_ZSET
            | super::RDB_TYPE_ZSET_2
            | super::RDB_TYPE_ZSET_ZIPLIST
            | super::RDB_TYPE_ZSET_LISTPACK => {
                RedisObject::Zset(ZsetParser::load_from_buffer(reader, key, self).await?)
            }

            super::RDB_TYPE_HASH
            | super::RDB_TYPE_HASH_ZIPMAP
            | super::RDB_TYPE_HASH_ZIPLIST
            | super::RDB_TYPE_HASH_LISTPACK
            | super::RDB_TYPE_HASH_METADATA_PRE_GA
            | super::RDB_TYPE_HASH_LISTPACK_EX_PRE_GA
            | super::RDB_TYPE_HASH_METADATA
            | super::RDB_TYPE_HASH_LISTPACK_EX => {
                RedisObject::Hash(HashParser::load_from_buffer(reader, key, self).await?)
            }

            super::RDB_TYPE_STREAM_LISTPACKS
            | super::RDB_TYPE_STREAM_LISTPACKS_2
            | super::RDB_TYPE_STREAM_LISTPACKS_3
            | super::RDB_TYPE_STREAM_LISTPACKS_4 => {
                RedisObject::Stream(StreamParser::load_from_buffer(reader, key, type_byte).await?)
            }

            super::RDB_TYPE_MODULE | super::RDB_TYPE_MODULE_2 => {
                RedisObject::Module(ModuleParser::load_from_buffer(reader, key, type_byte).await?)
            }

            _ => {
                // The length of an entry can only be determined by parsing it, so an unknown
                // type byte leaves the reader desynchronized. Continuing would silently yield
                // corrupted data for every following entry, so abort the task instead.
                bail! {DtError::redis_rdb(format!(
                    "unsupported RDB type byte: {}, key: {}",
                    type_byte, key
                ))}
            }
        };

        Ok(obj)
    }

    // Some encodings carry metadata at the end that may require the original DUMP.
    pub fn needs_full_value(type_byte: u8, target_version: f32) -> bool {
        match type_byte {
            super::RDB_TYPE_MODULE
            | super::RDB_TYPE_MODULE_2
            | super::RDB_TYPE_STREAM_LISTPACKS
            | super::RDB_TYPE_STREAM_LISTPACKS_2
            | super::RDB_TYPE_STREAM_LISTPACKS_3
            | super::RDB_TYPE_STREAM_LISTPACKS_4 => true,
            super::RDB_TYPE_HASH_METADATA
            | super::RDB_TYPE_HASH_METADATA_PRE_GA
            | super::RDB_TYPE_HASH_LISTPACK_EX
            | super::RDB_TYPE_HASH_LISTPACK_EX_PRE_GA => target_version < 7.4,
            _ => false,
        }
    }
}
