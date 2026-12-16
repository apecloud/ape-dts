use std::vec::IntoIter;

use crate::extractor::redis::rdb::{entry_parser::ElementParser, reader::RdbReader};

// A possible RESTORE needs the encoded bytes. Retain decoded elements only
// until the rewrite decision, then resume at the next unread element.
pub(super) struct BufferedElements<P: ElementParser> {
    prefix: IntoIter<P::Elem>,
    parser: Option<P>,
}

impl<P: ElementParser> BufferedElements<P> {
    pub(super) async fn read_prefix(
        mut parser: P,
        reader: &mut RdbReader<'_>,
        threshold: usize,
    ) -> anyhow::Result<Self> {
        let mut prefix = Vec::new();
        // Decode at least one member before allowing DEL.
        while let Some(elem) = parser.next_elem(reader).await? {
            if threshold != usize::MAX {
                prefix.push(elem);
            }
            if reader.raw_limit == 0 {
                return Ok(Self {
                    prefix: prefix.into_iter(),
                    parser: Some(parser),
                });
            }
        }
        Ok(Self {
            prefix: prefix.into_iter(),
            parser: None,
        })
    }

    pub(super) async fn next_elem(
        &mut self,
        reader: &mut RdbReader<'_>,
    ) -> anyhow::Result<Option<P::Elem>> {
        if let Some(elem) = self.prefix.next() {
            if self.prefix.len() == 0 {
                self.prefix = Default::default();
            }
            return Ok(Some(elem));
        }
        let Some(parser) = &mut self.parser else {
            return Ok(None);
        };
        let elem = parser.next_elem(reader).await?;
        if elem.is_none() {
            self.parser = None;
        }
        Ok(elem)
    }

    pub(super) fn buffered(&self) -> &[P::Elem] {
        self.prefix.as_slice()
    }
}
