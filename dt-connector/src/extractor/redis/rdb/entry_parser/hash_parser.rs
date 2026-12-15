use anyhow::bail;
use dt_common::error::DtError;
use dt_common::meta::redis::redis_object::{HashObject, RedisString};

use super::entry_parser::EntryParser;
use crate::extractor::redis::rdb::reader::rdb_reader::RdbReader;

pub struct HashParser {}

impl HashParser {
    pub async fn load_from_buffer(
        reader: &mut RdbReader<'_>,
        key: RedisString,
        parser: &mut EntryParser,
    ) -> anyhow::Result<HashObject> {
        let mut obj = HashObject::new();
        obj.key = key;

        let type_byte = parser.type_byte;
        match type_byte {
            super::RDB_TYPE_HASH => Self::read_hash(&mut obj, reader, parser).await?,
            super::RDB_TYPE_HASH_ZIPMAP => Self::read_hash_zip_map(&mut obj, reader).await?,
            super::RDB_TYPE_HASH_ZIPLIST => Self::read_hash_zip_list(&mut obj, reader).await?,
            super::RDB_TYPE_HASH_LISTPACK => Self::read_hash_list_pack(&mut obj, reader).await?,
            super::RDB_TYPE_HASH_METADATA_PRE_GA => {
                Self::read_hash_ttl(&mut obj, reader, parser, true).await?
            }
            super::RDB_TYPE_HASH_METADATA => {
                Self::read_hash_ttl(&mut obj, reader, parser, false).await?
            }
            super::RDB_TYPE_HASH_LISTPACK_EX_PRE_GA => {
                Self::read_hash_list_pack_ttl(&mut obj, reader, true).await?
            }
            super::RDB_TYPE_HASH_LISTPACK_EX => {
                Self::read_hash_list_pack_ttl(&mut obj, reader, false).await?
            }
            _ => {
                bail! {DtError::redis_rdb(format!(
                    "unknown hash type. type_byte=[{}]",
                    type_byte
                ))}
            }
        }
        Ok(obj)
    }

    async fn read_hash(
        obj: &mut HashObject,
        reader: &mut RdbReader<'_>,
        parser: &mut EntryParser,
    ) -> anyhow::Result<()> {
        while parser.take_member(reader) {
            let key = reader.read_string().await?;
            let value = reader.read_string().await?;
            obj.value.insert(key, (value, None));
        }
        Ok(())
    }

    async fn read_hash_zip_map(
        _obj: &mut HashObject,
        _reader: &mut RdbReader<'_>,
    ) -> anyhow::Result<()> {
        bail! {DtError::redis_rdb("not implemented rdb_type_zip_map")}
    }

    async fn read_hash_zip_list(
        obj: &mut HashObject,
        reader: &mut RdbReader<'_>,
    ) -> anyhow::Result<()> {
        let list = reader.read_zip_list().await?;
        let size = list.len();
        for i in (0..size).step_by(2) {
            let key = list[i].clone();
            let value = list[i + 1].clone();
            obj.value.insert(key, (value, None));
        }
        Ok(())
    }

    async fn read_hash_list_pack(
        obj: &mut HashObject,
        reader: &mut RdbReader<'_>,
    ) -> anyhow::Result<()> {
        let list = reader.read_list_pack().await?;
        let size = list.len();
        for i in (0..size).step_by(2) {
            let key = list[i].clone();
            let value = list[i + 1].clone();
            obj.value.insert(key, (value, None));
        }
        Ok(())
    }

    async fn read_hash_ttl(
        obj: &mut HashObject,
        reader: &mut RdbReader<'_>,
        parser: &mut EntryParser,
        is_pre: bool,
    ) -> anyhow::Result<()> {
        // PRE_GA stores absolute deadlines. GA stores nonzero TTLs relative to minExpire.
        while parser.take_member(reader) {
            let ttl = reader.read_length().await?;
            let expire = match ttl {
                0 => None,
                _ if is_pre => Some(ttl),
                _ => Some(
                    parser
                        .min_expire
                        .checked_add(ttl - 1)
                        .ok_or_else(|| DtError::redis_rdb("hash field deadline overflow"))?,
                ),
            };
            let key = reader.read_string().await?;
            let value = reader.read_string().await?;
            obj.value.insert(
                key,
                (value, expire.map(|at| RedisString::from(at.to_string()))),
            );
        }
        Ok(())
    }

    async fn read_hash_list_pack_ttl(
        obj: &mut HashObject,
        reader: &mut RdbReader<'_>,
        is_pre: bool,
    ) -> anyhow::Result<()> {
        if !is_pre {
            // read minExpire
            reader.read_u64().await?;
        }
        let list = reader.read_list_pack().await?;
        let mut fields = list.into_iter();
        while let Some(key) = fields.next() {
            let (Some(value), Some(expiry)) = (fields.next(), fields.next()) else {
                bail!(DtError::redis_rdb(
                    "invalid hash listpack with field expiration"
                ));
            };
            let expiry = (expiry.as_bytes() != b"0").then_some(expiry);
            obj.value.insert(key, (value, expiry));
        }
        Ok(())
    }
}
