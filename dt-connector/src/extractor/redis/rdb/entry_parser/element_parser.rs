use crate::extractor::redis::rdb::reader::RdbReader;

pub(crate) trait ElementParser {
    type Elem;

    async fn next_elem(&mut self, reader: &mut RdbReader<'_>)
        -> anyhow::Result<Option<Self::Elem>>;

    async fn collect<C: Default + Extend<Self::Elem>>(
        mut self,
        reader: &mut RdbReader<'_>,
    ) -> anyhow::Result<C>
    where
        Self: Sized,
    {
        let mut elements = C::default();
        while let Some(elem) = self.next_elem(reader).await? {
            elements.extend(std::iter::once(elem));
        }
        Ok(elements)
    }
}
