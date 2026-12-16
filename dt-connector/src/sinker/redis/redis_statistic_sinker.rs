use async_trait::async_trait;
use dt_common::log_statistic;
use dt_common::meta::dt_data::DtData;
use dt_common::meta::dt_data::DtItem;
use dt_common::meta::redis::redis_statistic_type::RedisStatisticType;
use serde::Serialize;
use serde_json::json;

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
    async fn sink_raw(&mut self, mut data: Vec<DtItem>, _batch: bool) -> anyhow::Result<()> {
        for dt_item in data.iter_mut() {
            if let DtData::Redis { entry } = &mut dt_item.dt_data {
                match self.statistic_type {
                    RedisStatisticType::BigKey => {
                        let data_size = entry
                            .rdb_value_size
                            .unwrap_or_else(|| entry.get_data_malloc_size());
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
