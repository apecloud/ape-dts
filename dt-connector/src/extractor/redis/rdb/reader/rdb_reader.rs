use async_trait::async_trait;

use crate::extractor::redis::StreamReader;

pub struct RdbReader<'a> {
    conn: &'a mut (dyn StreamReader + Send),
    pub rdb_length: usize,
    pub position: usize,
    pub raw_limit_bytes: usize,
    raw_bytes: Vec<u8>,
}

impl<'a> RdbReader<'a> {
    pub fn new(conn: &'a mut (dyn StreamReader + Send), rdb_length: usize) -> Self {
        Self {
            conn,
            rdb_length,
            position: 0,
            raw_limit_bytes: 0,
            raw_bytes: Vec::new(),
        }
    }

    pub fn drain_raw_bytes(&mut self) -> Vec<u8> {
        self.raw_limit_bytes = 0;
        std::mem::take(&mut self.raw_bytes)
    }
}

#[async_trait]
impl StreamReader for RdbReader<'_> {
    async fn read_bytes(&mut self, length: usize) -> anyhow::Result<Vec<u8>> {
        let buf = self.conn.read_bytes(length).await?;
        self.position += length;
        if self.raw_limit_bytes > 0 {
            // Release the prefix as soon as RESTORE is ruled out.
            if self.raw_bytes.len() + buf.len() >= self.raw_limit_bytes {
                self.raw_bytes = Vec::new();
                self.raw_limit_bytes = 0;
            } else {
                self.raw_bytes.extend_from_slice(&buf);
            }
        }
        Ok(buf)
    }
}
