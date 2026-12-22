use std::io::Cursor;

use anyhow::bail;
use byteorder::{LittleEndian, ReadBytesExt};
use dt_common::error::Error;
use dt_common::meta::redis::redis_object::RedisString;

use super::ElementParser;
use crate::extractor::redis::rdb::{
    rdb_types::{RDB_TYPE_SET, RDB_TYPE_SET_INTSET, RDB_TYPE_SET_LISTPACK},
    reader::{ListPack, RdbReader},
};

pub(crate) enum SetParser {
    Strings(u64),
    IntSet {
        reader: Cursor<Vec<u8>>,
        width: u32,
        remaining: u32,
    },
    ListPack(ListPack),
}

impl SetParser {
    pub(crate) async fn new(reader: &mut RdbReader<'_>, type_byte: u8) -> anyhow::Result<Self> {
        match type_byte {
            RDB_TYPE_SET => Ok(Self::Strings(reader.read_length().await?)),
            RDB_TYPE_SET_LISTPACK => Ok(Self::ListPack(ListPack::read(reader).await?)),
            RDB_TYPE_SET_INTSET => {
                let mut reader = Cursor::new(reader.read_string().await?.bytes);
                let width = reader.read_u32::<LittleEndian>()?;
                let remaining = reader.read_u32::<LittleEndian>()?;
                Ok(Self::IntSet {
                    reader,
                    width,
                    remaining,
                })
            }
            _ => bail!(Error::RedisRdbError(format!(
                "unknown set type {type_byte}"
            ))),
        }
    }
}

impl ElementParser for SetParser {
    type Elem = RedisString;

    async fn next_elem(
        &mut self,
        reader: &mut RdbReader<'_>,
    ) -> anyhow::Result<Option<RedisString>> {
        match self {
            Self::Strings(0) | Self::IntSet { remaining: 0, .. } => Ok(None),
            Self::Strings(remaining) => {
                *remaining -= 1;
                reader.read_string().await.map(Some)
            }
            Self::ListPack(pack) => pack.next_elem().await,
            Self::IntSet {
                reader,
                width,
                remaining,
            } => {
                *remaining -= 1;
                let value = match *width {
                    2 => reader.read_i16::<LittleEndian>()?.to_string(),
                    4 => reader.read_i32::<LittleEndian>()?.to_string(),
                    8 => reader.read_i64::<LittleEndian>()?.to_string(),
                    _ => bail!(Error::RedisRdbError(format!(
                        "unknown int encoding type: {width:x}"
                    ))),
                };
                Ok(Some(RedisString::from(value)))
            }
        }
    }
}
