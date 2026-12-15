use anyhow::Context;
use async_trait::async_trait;
use dt_common::filter::DtFilter;
use dt_common::log_info;
use dt_common::meta::position::Position;
use tokio::{fs::metadata, fs::File, io::AsyncReadExt};

use super::StreamReader;
use crate::extractor::base_extractor::{BaseExtractor, ExtractState};
use crate::extractor::redis::rdb::entry_rewriter::EntryRewriter;
use crate::extractor::redis::rdb::rdb_parser::RdbParser;
use crate::extractor::redis::rdb::reader::rdb_reader::RdbReader;
use crate::extractor::redis::redis_psync_extractor::RedisPsyncExtractor;
use crate::Extractor;

pub struct RedisSnapshotFileExtractor {
    pub file_path: String,
    pub filter: DtFilter,
    pub base_extractor: BaseExtractor,
    pub rewriter: Option<EntryRewriter>,
    pub extract_state: ExtractState,
}

struct RdbFileReader {
    pub file: File,
}

#[async_trait]
impl Extractor for RedisSnapshotFileExtractor {
    async fn extract(&mut self) -> anyhow::Result<()> {
        let file = File::open(&self.file_path)
            .await
            .context("failed to read the configured Redis snapshot file")?;
        let metadata = metadata(&self.file_path)
            .await
            .context("failed to read the configured Redis snapshot file")?;
        let mut file_reader = RdbFileReader { file };
        let reader = RdbReader::new(&mut file_reader, metadata.len() as usize);
        let mut parser = RdbParser::new(reader, 0, self.rewriter.clone());

        let version = parser.load_meta().await?;
        log_info!("source redis version: {:?}", version);

        loop {
            if let Some(entry) = parser.load_entry().await? {
                RedisPsyncExtractor::push_to_buf(
                    &self.base_extractor,
                    &mut self.extract_state,
                    &mut self.filter,
                    entry,
                    Position::None,
                )
                .await?;
            }

            if parser.is_end {
                log_info!(
                    "end extracting data from rdb, all count: {}",
                    self.extract_state.monitor.counters.pushed_record_count
                );
                break;
            }
        }
        self.base_extractor
            .wait_task_finish(&mut self.extract_state)
            .await
    }
}

#[async_trait]
impl StreamReader for RdbFileReader {
    async fn read_bytes(&mut self, size: usize) -> anyhow::Result<Vec<u8>> {
        let mut buf = vec![0; size];
        self.file.read_exact(&mut buf).await?;
        Ok(buf)
    }
}
