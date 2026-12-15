use anyhow::Context;
use async_trait::async_trait;

use crate::extractor::redis::StreamReader;

pub struct RdbReader<'a> {
    conn: &'a mut (dyn StreamReader + Send),
    pub rdb_length: usize,
    pub position: usize,
    pub copy_raw: bool,
    pub raw_bytes: Vec<u8>,
    replay_remaining: usize,
}

impl<'a> RdbReader<'a> {
    pub fn new(conn: &'a mut (dyn StreamReader + Send), rdb_length: usize) -> Self {
        Self {
            conn,
            rdb_length,
            position: 0,
            copy_raw: false,
            raw_bytes: Vec::new(),
            replay_remaining: 0,
        }
    }

    pub fn drain_raw_bytes(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.raw_bytes)
    }

    // Replay only the captured prefix. The live reader is already at the next member.
    pub fn replay_raw(&mut self) {
        self.replay_remaining = self.raw_bytes.len();
        self.position -= self.replay_remaining;
    }
}

#[async_trait]
impl StreamReader for RdbReader<'_> {
    async fn read_bytes(&mut self, length: usize) -> anyhow::Result<Vec<u8>> {
        let buf = if self.replay_remaining > 0 {
            let start = self.raw_bytes.len() - self.replay_remaining;
            let buf = self.raw_bytes[start..]
                .get(..length)
                .context("RDB replay crossed a collection member boundary")?
                .to_vec();
            self.replay_remaining -= length;
            if self.replay_remaining == 0 {
                self.raw_bytes = Vec::new();
            }
            buf
        } else {
            self.conn.read_bytes(length).await?
        };
        self.position += length;
        if self.copy_raw {
            self.raw_bytes.extend_from_slice(&buf);
        }
        Ok(buf)
    }
}
