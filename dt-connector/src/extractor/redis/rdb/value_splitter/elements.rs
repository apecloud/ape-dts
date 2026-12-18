use std::vec::IntoIter;

use anyhow::bail;
use dt_common::error::DtError;

use crate::extractor::redis::rdb::{entry_parser::ElementParser, reader::RdbReader};

pub(super) enum Elements<P: ElementParser> {
    Complete(Vec<P::Elem>),
    Split(BufferedElements<P>),
}

// Drain the decoded prefix before resuming at the next unread member.
pub(super) struct BufferedElements<P: ElementParser> {
    prefix: IntoIter<P::Elem>,
    parser: P,
}

impl<P: ElementParser> Elements<P> {
    pub(super) async fn read_prefix(
        mut parser: P,
        reader: &mut RdbReader<'_>,
    ) -> anyhow::Result<Self> {
        let mut prefix = Vec::new();
        // Decode at least one member before allowing DEL.
        while let Some(elem) = parser.next_elem(reader).await? {
            prefix.push(elem);
            if reader.raw_limit_bytes == 0 {
                return Ok(Self::Split(BufferedElements {
                    prefix: prefix.into_iter(),
                    parser,
                }));
            }
        }
        if prefix.is_empty() {
            bail!(DtError::redis_rdb("empty Redis collection"));
        }
        Ok(Self::Complete(prefix))
    }
}

impl<P: ElementParser> BufferedElements<P> {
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
        self.parser.next_elem(reader).await
    }
}
