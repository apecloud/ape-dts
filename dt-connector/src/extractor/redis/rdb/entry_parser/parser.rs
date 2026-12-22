use anyhow::bail;
use dt_common::{
    error::Error,
    meta::redis::redis_object::{
        HashObject, ListObject, ModuleObject, RedisObject, RedisString, SetObject, StreamObject,
        StringObject, ZsetObject,
    },
};

use super::{
    stream_parser::StreamParser, string_parser::StringParser, ElementParser, HashParser,
    ListParser, ModuleParser, SetParser, ZsetParser,
};
use crate::extractor::redis::rdb::{rdb_types::*, reader::RdbReader};

pub(crate) enum EntryParser {
    List(ListParser),
    Set(SetParser),
    Zset(ZsetParser),
    Hash(HashParser),
    String(StringObject),
    Stream(StreamObject),
    Module(ModuleObject),
}

impl EntryParser {
    pub(crate) async fn new(
        reader: &mut RdbReader<'_>,
        type_byte: u8,
        key: &RedisString,
    ) -> anyhow::Result<Self> {
        let parser = match type_byte {
            RDB_TYPE_STRING => {
                Self::String(StringParser::load_from_buffer(reader, key.clone(), type_byte).await?)
            }
            RDB_TYPE_LIST
            | RDB_TYPE_LIST_ZIPLIST
            | RDB_TYPE_LIST_QUICKLIST
            | RDB_TYPE_LIST_QUICKLIST_2 => Self::List(ListParser::new(reader, type_byte).await?),
            RDB_TYPE_SET | RDB_TYPE_SET_INTSET | RDB_TYPE_SET_LISTPACK => {
                Self::Set(SetParser::new(reader, type_byte).await?)
            }
            RDB_TYPE_ZSET | RDB_TYPE_ZSET_2 | RDB_TYPE_ZSET_ZIPLIST | RDB_TYPE_ZSET_LISTPACK => {
                Self::Zset(ZsetParser::new(reader, type_byte).await?)
            }
            RDB_TYPE_HASH
            | RDB_TYPE_HASH_ZIPMAP
            | RDB_TYPE_HASH_ZIPLIST
            | RDB_TYPE_HASH_LISTPACK
            | RDB_TYPE_HASH_METADATA_PRE_GA
            | RDB_TYPE_HASH_LISTPACK_EX_PRE_GA
            | RDB_TYPE_HASH_METADATA
            | RDB_TYPE_HASH_LISTPACK_EX => Self::Hash(HashParser::new(reader, type_byte).await?),
            RDB_TYPE_STREAM_LISTPACKS
            | RDB_TYPE_STREAM_LISTPACKS_2
            | RDB_TYPE_STREAM_LISTPACKS_3
            | RDB_TYPE_STREAM_LISTPACKS_4 => {
                Self::Stream(StreamParser::load_from_buffer(reader, key.clone(), type_byte).await?)
            }
            RDB_TYPE_MODULE | RDB_TYPE_MODULE_2 => {
                Self::Module(ModuleParser::load_from_buffer(reader, key.clone(), type_byte).await?)
            }
            _ => bail!(Error::RedisRdbError(format!(
                "unsupported RDB type byte: {type_byte}, key: {key}"
            ))),
        };
        Ok(parser)
    }

    pub(crate) async fn read_object(
        reader: &mut RdbReader<'_>,
        type_byte: u8,
        key: &RedisString,
    ) -> anyhow::Result<RedisObject> {
        Ok(match Self::new(reader, type_byte, key).await? {
            Self::String(obj) => RedisObject::String(obj),
            Self::Stream(obj) => RedisObject::Stream(obj),
            Self::Module(obj) => RedisObject::Module(obj),
            Self::List(mut parser) => RedisObject::List(ListObject {
                key: key.clone(),
                elements: parser.collect(reader).await?,
            }),
            Self::Set(mut parser) => RedisObject::Set(SetObject {
                key: key.clone(),
                elements: parser.collect(reader).await?,
            }),
            Self::Zset(mut parser) => RedisObject::Zset(ZsetObject {
                key: key.clone(),
                elements: parser.collect(reader).await?,
            }),
            Self::Hash(mut parser) => RedisObject::Hash(HashObject {
                key: key.clone(),
                value: parser.collect(reader).await?,
            }),
        })
    }
}
