use dt_common::meta::redis::redis_object::RedisString;

use super::{zip_list::ZipList, ListPack, RdbReader};

pub(crate) enum PackedElements {
    ZipList(ZipList),
    ListPack(ListPack),
}

impl PackedElements {
    pub(crate) async fn ziplist(reader: &mut RdbReader<'_>) -> anyhow::Result<Self> {
        Ok(Self::ZipList(ZipList::read(reader).await?))
    }

    pub(crate) async fn listpack(reader: &mut RdbReader<'_>) -> anyhow::Result<Self> {
        Ok(Self::ListPack(ListPack::read(reader).await?))
    }

    pub(crate) async fn next_elem(&mut self) -> anyhow::Result<Option<RedisString>> {
        match self {
            Self::ZipList(list) => list.next_elem().await,
            Self::ListPack(pack) => pack.next_elem().await,
        }
    }
}
