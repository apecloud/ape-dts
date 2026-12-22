use anyhow::{bail, Context};
use dt_common::error::Error;
use dt_common::meta::redis::redis_object::{RedisString, ZSetEntry};

use super::ElementParser;
use crate::extractor::redis::rdb::{
    rdb_types::{RDB_TYPE_ZSET, RDB_TYPE_ZSET_2, RDB_TYPE_ZSET_LISTPACK, RDB_TYPE_ZSET_ZIPLIST},
    reader::{PackedElements, RdbReader},
};

pub(crate) enum ZsetParser {
    Members { remaining: u64, binary_score: bool },
    Packed(PackedElements),
}

impl ZsetParser {
    pub(crate) async fn new(reader: &mut RdbReader<'_>, type_byte: u8) -> anyhow::Result<Self> {
        match type_byte {
            RDB_TYPE_ZSET | RDB_TYPE_ZSET_2 => Ok(Self::Members {
                remaining: reader.read_length().await?,
                binary_score: type_byte == RDB_TYPE_ZSET_2,
            }),
            RDB_TYPE_ZSET_ZIPLIST => Ok(Self::Packed(PackedElements::ziplist(reader).await?)),
            RDB_TYPE_ZSET_LISTPACK => Ok(Self::Packed(PackedElements::listpack(reader).await?)),
            _ => bail!(Error::RedisRdbError(format!(
                "unknown zset type {type_byte}"
            ))),
        }
    }
}

impl ElementParser for ZsetParser {
    type Elem = ZSetEntry;

    async fn next_elem(&mut self, reader: &mut RdbReader<'_>) -> anyhow::Result<Option<ZSetEntry>> {
        match self {
            Self::Members { remaining: 0, .. } => Ok(None),
            Self::Members {
                remaining,
                binary_score,
            } => {
                *remaining -= 1;
                let member = reader.read_string().await?;
                let score = if *binary_score {
                    reader.read_double().await?
                } else {
                    reader.read_float().await?
                };
                Ok(Some(ZSetEntry {
                    member,
                    score: RedisString::from(score.to_string()),
                }))
            }
            Self::Packed(pack) => {
                let Some(member) = pack.next_elem().await? else {
                    return Ok(None);
                };
                let score = pack
                    .next_elem()
                    .await?
                    .with_context(|| Error::RedisRdbError("missing score in packed zset".into()))?;
                Ok(Some(ZSetEntry { member, score }))
            }
        }
    }
}
