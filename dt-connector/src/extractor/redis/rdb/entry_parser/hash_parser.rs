use anyhow::{bail, Context};
use dt_common::error::Error;
use dt_common::meta::redis::redis_object::RedisString;

use super::ElementParser;
use crate::extractor::redis::rdb::{
    rdb_types::{
        RDB_TYPE_HASH, RDB_TYPE_HASH_LISTPACK, RDB_TYPE_HASH_LISTPACK_EX,
        RDB_TYPE_HASH_LISTPACK_EX_PRE_GA, RDB_TYPE_HASH_METADATA, RDB_TYPE_HASH_METADATA_PRE_GA,
        RDB_TYPE_HASH_ZIPLIST, RDB_TYPE_HASH_ZIPMAP,
    },
    reader::{PackedElements, RdbReader},
};

pub(crate) enum HashParser {
    Fields {
        remaining: u64,
        min_expire: Option<u64>,
    },
    Packed {
        fields: PackedElements,
        has_ttl: bool,
    },
}

impl HashParser {
    pub(crate) async fn new(reader: &mut RdbReader<'_>, type_byte: u8) -> anyhow::Result<Self> {
        let min_expire = match type_byte {
            RDB_TYPE_HASH => None,
            // PRE_GA stores absolute deadlines. GA stores nonzero TTLs relative to minExpire.
            RDB_TYPE_HASH_METADATA_PRE_GA => Some(1),
            RDB_TYPE_HASH_METADATA => Some(reader.read_u64().await?),
            RDB_TYPE_HASH_ZIPLIST => {
                return Ok(Self::Packed {
                    fields: PackedElements::ziplist(reader).await?,
                    has_ttl: false,
                })
            }
            RDB_TYPE_HASH_LISTPACK
            | RDB_TYPE_HASH_LISTPACK_EX
            | RDB_TYPE_HASH_LISTPACK_EX_PRE_GA => {
                if type_byte == RDB_TYPE_HASH_LISTPACK_EX {
                    reader.read_u64().await?; // minExpire
                }
                return Ok(Self::Packed {
                    fields: PackedElements::listpack(reader).await?,
                    has_ttl: type_byte != RDB_TYPE_HASH_LISTPACK,
                });
            }
            RDB_TYPE_HASH_ZIPMAP => {
                bail!(Error::RedisRdbError(
                    "not implemented rdb_type_zip_map".into()
                ))
            }
            _ => bail!(Error::RedisRdbError(format!(
                "unknown hash type {type_byte}"
            ))),
        };
        Ok(Self::Fields {
            remaining: reader.read_length().await?,
            min_expire,
        })
    }
}

impl ElementParser for HashParser {
    type Elem = (RedisString, (RedisString, Option<RedisString>));

    async fn next_elem(
        &mut self,
        reader: &mut RdbReader<'_>,
    ) -> anyhow::Result<Option<Self::Elem>> {
        match self {
            Self::Fields { remaining: 0, .. } => Ok(None),
            Self::Fields {
                remaining,
                min_expire,
            } => {
                *remaining -= 1;
                let expiry = if let Some(min) = min_expire {
                    match reader.read_length().await? {
                        0 => None,
                        ttl => Some(min.checked_add(ttl - 1).with_context(|| {
                            Error::RedisRdbError("hash field deadline overflow".into())
                        })?),
                    }
                } else {
                    None
                };
                let field = reader.read_string().await?;
                let value = reader.read_string().await?;
                Ok(Some((
                    field,
                    (value, expiry.map(|at| RedisString::from(at.to_string()))),
                )))
            }
            Self::Packed { fields, has_ttl } => {
                let Some(field) = fields.next_elem().await? else {
                    return Ok(None);
                };
                let value = fields
                    .next_elem()
                    .await?
                    .with_context(|| Error::RedisRdbError("missing value in packed hash".into()))?;
                let expire = if *has_ttl {
                    let expiry = fields.next_elem().await?.with_context(|| {
                        Error::RedisRdbError("missing packed hash field deadline".into())
                    })?;
                    (expiry.as_bytes() != b"0").then_some(expiry)
                } else {
                    None
                };
                Ok(Some((field, (value, expire))))
            }
        }
    }
}
