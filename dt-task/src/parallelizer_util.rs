use std::collections::HashMap;

use dt_common::{
    config::{
        config_enums::{ParallelType, SinkType},
        sinker_config::SinkerConfig,
        task_config::TaskConfig,
    },
    error::{DtError, DtOptionExt},
    meta::redis::command::key_parser::KeyParser,
    monitor::task_monitor_handle::TaskMonitorHandle,
    utils::redis_util::RedisUtil,
};
use dt_parallelizer::{
    base_parallelizer::BaseParallelizer, merge_parallelizer::MergeParallelizer,
    mongo_merger::MongoMerger, partition_parallelizer::PartitionParallelizer,
    rdb_merger::RdbMerger, rdb_partitioner::RdbPartitioner, redis_parallelizer::RedisParallelizer,
    serial_parallelizer::SerialParallelizer, snapshot_parallelizer::SnapshotParallelizer,
    table_parallelizer::TableParallelizer, Merger, Parallelizer,
};

use super::{extractor_util::ExtractorUtil, task_util::TaskUtil};

pub struct ParallelizerUtil {}

impl ParallelizerUtil {
    pub async fn create_parallelizer(
        config: &TaskConfig,
        monitor: TaskMonitorHandle,
    ) -> anyhow::Result<Box<dyn Parallelizer + Send + Sync>> {
        let parallel_size = config.parallelizer.parallel_size();
        let parallel_type = Self::parallel_type(config);
        let sink_rate = (!matches!(parallel_type, ParallelType::RdbPartition))
            .then_some(&config.sinker_basic.rate_limiter);
        let base_parallelizer = BaseParallelizer::new(monitor, sink_rate);

        let parallelizer: Box<dyn Parallelizer + Send + Sync> = match parallel_type {
            ParallelType::Snapshot => Box::new(SnapshotParallelizer {
                base_parallelizer,
                parallel_size,
                chunk_partitioner_rebalance: config
                    .parallelizer
                    .chunk_partitioner_rebalance()
                    .or_dt_error(DtError::InvalidConfig(
                        "snapshot parallelizer rebalance configuration is missing".to_string(),
                    ))?
                    .clone(),
            }),

            ParallelType::RdbPartition => {
                let partitioner = Self::create_rdb_partitioner(config).await?;
                Box::new(PartitionParallelizer {
                    base_parallelizer,
                    partitioner,
                    parallel_size,
                })
            }

            ParallelType::RdbMerge => {
                Self::create_rdb_merge_parallelizer(config, base_parallelizer, parallel_size)
                    .await?
            }

            ParallelType::Serial => Box::new(SerialParallelizer { base_parallelizer }),

            ParallelType::Table => Box::new(TableParallelizer {
                base_parallelizer,
                parallel_size,
            }),

            ParallelType::Mongo => {
                Self::create_mongo_parallelizer(config, base_parallelizer, parallel_size).await?
            }

            ParallelType::Redis => {
                let mut slot_node_map = HashMap::new();
                let mut conn = RedisUtil::create_redis_conn(
                    &config.sinker_basic.url,
                    &config.sinker_basic.connection_auth,
                )
                .await?;
                if RedisUtil::is_redis_cluster(&mut conn, config.sinker_basic.is_cluster) {
                    let nodes = RedisUtil::get_cluster_master_nodes(&mut conn)?;
                    slot_node_map = RedisUtil::get_slot_address_map(&nodes);
                }
                Box::new(RedisParallelizer {
                    base_parallelizer,
                    parallel_size,
                    slot_node_map,
                    key_parser: KeyParser::new()?,
                    node_sinker_index_map: HashMap::new(),
                })
            }
        };
        Ok(parallelizer)
    }

    fn parallel_type(config: &TaskConfig) -> ParallelType {
        match config.parallelizer.parallel_type() {
            // All commands rebuilding a key must go to the same sinker in order.
            ParallelType::Snapshot
                if matches!(config.sinker_basic.sink_type, SinkType::Write)
                    && matches!(config.sinker, SinkerConfig::Redis { .. })
                    && ExtractorUtil::is_redis_snapshot(&config.extractor) =>
            {
                ParallelType::Redis
            }
            other => other,
        }
    }

    async fn create_rdb_merger(
        config: &TaskConfig,
    ) -> anyhow::Result<Box<dyn Merger + Send + Sync>> {
        let rdb_meta_manager = TaskUtil::create_rdb_meta_manager(config)
            .await?
            .or_dt_error(DtError::InvalidConfig(
                "the selected merger requires a relational database endpoint".to_string(),
            ))?;

        let allow_missing_meta = config
            .task_type()
            .is_some_and(|task_type| task_type.is_standalone_snapshot_check());
        let rdb_merger = RdbMerger {
            rdb_meta_manager,
            allow_missing_meta,
        };
        Ok(Box::new(rdb_merger))
    }

    async fn create_rdb_partitioner(config: &TaskConfig) -> anyhow::Result<RdbPartitioner> {
        let meta_manager = TaskUtil::create_rdb_meta_manager(config)
            .await?
            .or_dt_error(DtError::InvalidConfig(
                "the selected partitioner requires a relational database endpoint".to_string(),
            ))?;
        Ok(RdbPartitioner { meta_manager })
    }

    async fn create_rdb_merge_parallelizer(
        config: &TaskConfig,
        base_parallelizer: BaseParallelizer,
        parallel_size: usize,
    ) -> anyhow::Result<Box<dyn Parallelizer + Send + Sync>> {
        let merger = Self::create_rdb_merger(config).await?;
        if config.checker.is_some() {
            Ok(Box::new(MergeParallelizer::for_check(
                base_parallelizer,
                merger,
                parallel_size,
                config.sinker_basic.clone(),
            )))
        } else {
            Ok(Box::new(MergeParallelizer::for_rdb_merge(
                base_parallelizer,
                merger,
                parallel_size,
                config.sinker_basic.clone(),
                TaskUtil::create_rdb_meta_manager(config).await?,
            )))
        }
    }

    async fn create_mongo_parallelizer(
        config: &TaskConfig,
        base_parallelizer: BaseParallelizer,
        parallel_size: usize,
    ) -> anyhow::Result<Box<dyn Parallelizer + Send + Sync>> {
        if config.checker.is_some() {
            Ok(Box::new(MergeParallelizer::for_check(
                base_parallelizer,
                Box::new(MongoMerger {}),
                parallel_size,
                config.sinker_basic.clone(),
            )))
        } else {
            Ok(Box::new(MergeParallelizer::for_mongo(
                base_parallelizer,
                parallel_size,
                config.sinker_basic.clone(),
            )))
        }
    }
}
