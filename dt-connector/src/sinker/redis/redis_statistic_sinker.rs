use async_trait::async_trait;
use serde::Serialize;
use serde_json::json;

use dt_common::log_statistic;
use dt_common::meta::dt_data::DtData;
use dt_common::meta::dt_data::DtItem;
use dt_common::meta::redis::{
    rdb_value::RdbValue, redis_entry::RedisEntry, redis_statistic_type::RedisStatisticType,
};

use crate::sinker::base_sinker::BaseSinker;
use crate::Sinker;

pub struct RedisStatisticSinker {
    pub statistic_type: RedisStatisticType,
    pub base_sinker: BaseSinker,
    pub data_size_threshold: usize,
    pub freq_threshold: i64,
}

#[derive(Serialize)]
struct BigKeyInfo {
    db_id: i64,
    key_type: String,
    key: String,
    data_size: usize,
}

#[derive(Serialize)]
struct HotKeyInfo {
    db_id: i64,
    key: String,
    freq: i64,
}

#[async_trait]
impl Sinker for RedisStatisticSinker {
    async fn sink_raw(&mut self, data: Vec<DtItem>, _batch: bool) -> anyhow::Result<()> {
        for dt_item in &data {
            if let DtData::Redis { entry } = &dt_item.dt_data {
                let Some(data_size) = statistic_size(entry) else {
                    continue;
                };
                match self.statistic_type {
                    RedisStatisticType::BigKey => {
                        if data_size < self.data_size_threshold {
                            continue;
                        }
                        let info = BigKeyInfo {
                            db_id: entry.db_id,
                            key_type: entry.get_type(),
                            key: entry.key.to_string(),
                            data_size,
                        };
                        log_statistic!("{}", json!(info).to_string());
                    }

                    RedisStatisticType::HotKey => {
                        if entry.freq < self.freq_threshold {
                            continue;
                        }
                        let info = HotKeyInfo {
                            db_id: entry.db_id,
                            key: entry.key.to_string(),
                            freq: entry.freq,
                        };
                        log_statistic!("{}", json!(info).to_string());
                    }
                }
            }
        }
        Ok(())
    }
}

fn statistic_size(entry: &RedisEntry) -> Option<usize> {
    match &entry.rdb_value {
        Some(RdbValue::Raw(bytes)) => Some(bytes.len()),
        Some(RdbValue::Metadata(meta)) => Some(meta.encoded_size),
        None if !entry.is_base => Some(entry.get_data_malloc_size()), // SCAN
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use dt_common::meta::redis::rdb_value::RdbMetadata;

    use super::*;

    #[test]
    fn statistics_count_one_encoded_size_per_key_and_keep_scan_size() {
        let mut entry = RedisEntry::new();
        entry.data_size = 100;
        assert_eq!(statistic_size(&entry), Some(100));
        entry.is_base = true;
        assert_eq!(statistic_size(&entry), None);
        entry.rdb_value = Some(RdbValue::Raw(vec![1, 2]));
        assert_eq!(statistic_size(&entry), Some(2));
        entry.rdb_value = Some(RdbValue::Del);
        assert_eq!(statistic_size(&entry), None);
        entry.rdb_value = Some(RdbValue::Metadata(RdbMetadata {
            encoded_size: 20,
            logic_len: 3,
        }));
        assert_eq!(statistic_size(&entry), Some(20));
    }
}
