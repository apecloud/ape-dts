use crate::extractor::redis::rdb::reader::RdbReader;

pub(crate) trait ElementParser {
    type Elem;

    async fn next_elem(&mut self, reader: &mut RdbReader<'_>)
        -> anyhow::Result<Option<Self::Elem>>;
}
