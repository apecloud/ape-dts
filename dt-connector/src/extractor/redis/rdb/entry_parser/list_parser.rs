use anyhow::bail;
use dt_common::error::Error;
use dt_common::meta::redis::redis_object::RedisString;

use super::ElementParser;
use crate::extractor::redis::rdb::{
    rdb_types::{
        RDB_TYPE_LIST, RDB_TYPE_LIST_QUICKLIST, RDB_TYPE_LIST_QUICKLIST_2, RDB_TYPE_LIST_ZIPLIST,
    },
    reader::{PackedElements, RdbReader},
};

const QUICKLIST_NODE_CONTAINER_PLAIN: u64 = 1;
const QUICKLIST_NODE_CONTAINER_PACKED: u64 = 2;

pub(crate) struct ListParser {
    type_byte: u8,
    remaining: u64,
    node: Option<PackedElements>,
}

impl ListParser {
    pub(crate) async fn new(reader: &mut RdbReader<'_>, type_byte: u8) -> anyhow::Result<Self> {
        let remaining = if type_byte == RDB_TYPE_LIST_ZIPLIST {
            1
        } else {
            reader.read_length().await?
        };
        Ok(Self {
            type_byte,
            remaining,
            node: None,
        })
    }
}

impl ElementParser for ListParser {
    type Elem = RedisString;

    async fn next_elem(
        &mut self,
        reader: &mut RdbReader<'_>,
    ) -> anyhow::Result<Option<RedisString>> {
        loop {
            if let Some(node) = &mut self.node {
                if let Some(elem) = node.next_elem().await? {
                    return Ok(Some(elem));
                }
                self.node = None;
            }
            if self.remaining == 0 {
                return Ok(None);
            }
            self.remaining -= 1;
            self.node = Some(match self.type_byte {
                RDB_TYPE_LIST => return reader.read_string().await.map(Some),
                RDB_TYPE_LIST_ZIPLIST | RDB_TYPE_LIST_QUICKLIST => {
                    PackedElements::ziplist(reader).await?
                }
                RDB_TYPE_LIST_QUICKLIST_2 => match reader.read_length().await? {
                    QUICKLIST_NODE_CONTAINER_PLAIN => return reader.read_string().await.map(Some),
                    QUICKLIST_NODE_CONTAINER_PACKED => PackedElements::listpack(reader).await?,
                    container => bail!(Error::RedisRdbError(format!(
                        "unknown quicklist container {container}"
                    ))),
                },
                kind => bail!(Error::RedisRdbError(format!("unknown list type {kind}"))),
            });
        }
    }
}
