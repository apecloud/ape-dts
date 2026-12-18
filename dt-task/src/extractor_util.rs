use std::{
    collections::HashMap,
    str::FromStr,
    sync::{atomic::AtomicBool, Arc},
};

use anyhow::{bail, Context};
use dt_common::router::DtRouter;
use dt_common::{
    config::{
        config_enums::{CheckMode, DbType, ExtractType, SinkType, TaskKind},
        config_token_parser::{ConfigTokenParser, TokenEscapePair},
        extractor_config::ExtractorConfig,
        sinker_config::SinkerConfig,
        task_config::{TaskConfig, DEFAULT_RDB_SPLIT_THRESHOLD_MB},
    },
    error::DtError,
    meta::{
        avro::avro_converter::AvroConverter,
        dt_queue::DtQueue,
        mssql::{
            mssql_connection_pool::MssqlConnectionPool, mssql_meta_manager::MssqlMetaManager,
            MSSQL_DEFAULT_SCHEMA,
        },
        mysql::mysql_meta_manager::MysqlMetaManager,
        pg::pg_meta_manager::PgMetaManager,
        position::Progress,
        rdb_meta_manager::RdbMetaManager,
        redis::{redis_statistic_type::RedisStatisticType, redis_write_method::RedisWriteMethod},
    },
    monitor::task_monitor_handle::TaskMonitorHandle,
    time_filter::TimeFilter,
    utils::{redis_util::RedisUtil, sql_util::SqlUtil},
};
use dt_connector::{
    data_marker::DataMarker,
    extractor::{
        base_extractor::{BaseExtractor, ExtractState},
        extractor_monitor::ExtractorMonitor,
        kafka::kafka_extractor::KafkaExtractor,
        mongo::{
            mongo_cdc_extractor::MongoCdcExtractor, mongo_check_extractor::MongoCheckExtractor,
            mongo_snapshot_extractor::MongoSnapshotExtractor,
            mongo_struct_extractor::MongoStructExtractor,
        },
        mssql::{
            mssql_snapshot_extractor::{MssqlSnapshotExtractor, MssqlSnapshotShared},
            mssql_struct_extractor::MssqlStructExtractor,
        },
        mysql::{
            mysql_cdc_extractor::MysqlCdcExtractor,
            mysql_check_extractor::MysqlCheckExtractor,
            mysql_snapshot_extractor::{MysqlSnapshotExtractor, MysqlSnapshotShared},
            mysql_struct_extractor::MysqlStructExtractor,
        },
        pg::{
            pg_cdc_extractor::PgCdcExtractor,
            pg_check_extractor::PgCheckExtractor,
            pg_snapshot_extractor::{PgSnapshotExtractor, PgSnapshotShared},
            pg_struct_extractor::PgStructExtractor,
        },
        redis::{
            redis_client::RedisClient, redis_cluster_psync_extractor::RedisClusterPsyncExtractor,
            redis_psync_extractor::RedisPsyncExtractor,
            redis_reshard_extractor::RedisReshardExtractor,
            redis_scan_extractor::RedisScanExtractor,
            redis_snapshot_file_extractor::RedisSnapshotFileExtractor,
        },
        resumer::recovery::Recovery,
    },
    Extractor,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use super::task_util::TaskUtil;
use crate::task_util::ConnClient;

pub type PartitionCols = HashMap<(String, String, String), String>;

const JSON_PREFIX: &str = "json:";

pub struct ExtractorUtil {}

impl ExtractorUtil {
    fn use_mongo_raw_document(sinker: &SinkerConfig, sink_type: &SinkType) -> bool {
        matches!(sinker, SinkerConfig::Mongo { .. }) && matches!(sink_type, SinkType::Write)
    }

    // Preserve legacy rewrite behavior for writes without changing standalone checks.
    fn redis_split_threshold_mb(config: &TaskConfig, threshold_mb: u64) -> u64 {
        match (&config.sinker_basic.sink_type, &config.sinker) {
            (
                SinkType::Write,
                SinkerConfig::Redis {
                    method: RedisWriteMethod::Rewrite,
                    ..
                },
            ) => 0,
            _ => threshold_mb,
        }
    }

    pub(crate) fn is_redis_snapshot(extractor: &ExtractorConfig) -> bool {
        matches!(
            extractor,
            ExtractorConfig::RedisSnapshot { .. }
                | ExtractorConfig::RedisSnapshotFile { .. }
                | ExtractorConfig::RedisSnapshotAndCdc { .. }
        )
    }

    fn sample_rate(config: &TaskConfig, extractor_config: &ExtractorConfig) -> Option<u8> {
        let standalone_snapshot_check = config.task_type().is_some_and(|task_type| {
            matches!(task_type.kind, TaskKind::Snapshot)
                && matches!(task_type.check, Some(CheckMode::Standalone))
        });
        if standalone_snapshot_check
            && matches!(
                extractor_config,
                ExtractorConfig::MysqlSnapshot { .. }
                    | ExtractorConfig::PgSnapshot { .. }
                    | ExtractorConfig::MssqlSnapshot { .. }
                    | ExtractorConfig::MongoSnapshot { .. }
            )
        {
            config
                .checker
                .as_ref()
                .and_then(|checker| checker.sample_percent)
        } else {
            None
        }
    }

    pub async fn create_extractor(
        config: &TaskConfig,
        extractor_config: &ExtractorConfig,
        extractor_client: ConnClient,
        buffer: Arc<DtQueue>,
        shut_down: Arc<AtomicBool>,
        progress: Arc<Mutex<Progress>>,
        monitor: TaskMonitorHandle,
        monitor_task_id: String,
        data_marker: Option<DataMarker>,
        router: Option<DtRouter>,
        recovery: Option<Arc<dyn Recovery + Send + Sync>>,
    ) -> anyhow::Result<Box<dyn Extractor + Send>> {
        let base_extractor = BaseExtractor {
            buffer,
            router,
            shut_down,
        };
        let mut extract_state = ExtractState {
            monitor: ExtractorMonitor::new(monitor, monitor_task_id).await,
            data_marker,
            time_filter: TimeFilter::default(),
        };

        let filter = config.build_filter()?;

        let extractor: Box<dyn Extractor + Send> = match extractor_config.to_owned() {
            ExtractorConfig::MysqlSnapshot {
                url,
                connection_auth,
                tbs,
                partition_cols,
                parallel_size,
                parallel_type,
                batch_size,
                ..
            } => {
                let conn_pool = match extractor_client {
                    ConnClient::MySQL(conn_pool) => conn_pool,
                    _ => {
                        bail!(DtError::MissingSourceClient);
                    }
                };
                let meta_manager = TaskUtil::create_mysql_meta_manager(
                    &url,
                    &connection_auth,
                    &config.runtime.log_level,
                    DbType::Mysql,
                    config.meta_center.clone(),
                    Some(conn_pool.clone()),
                )
                .await?;
                let extractor = MysqlSnapshotExtractor {
                    shared: MysqlSnapshotShared {
                        base_extractor,
                        conn_pool,
                        meta_manager,
                        filter: Arc::new(filter),
                        partition_cols: Arc::new(Self::parse_partition_cols(
                            &partition_cols,
                            &DbType::Mysql,
                        )?),
                        batch_size,
                        parallel_type,
                        sample_rate: Self::sample_rate(config, extractor_config),
                        recovery,
                    },
                    tbs,
                    parallel_size,
                    extract_state,
                };
                Box::new(extractor)
            }

            ExtractorConfig::MysqlCheck {
                url,
                connection_auth,
                check_log_dir,
                batch_size,
            } => {
                let conn_pool = match extractor_client {
                    ConnClient::MySQL(conn_pool) => conn_pool,
                    _ => {
                        bail!(DtError::MissingSourceClient);
                    }
                };
                let meta_manager = TaskUtil::create_mysql_meta_manager(
                    &url,
                    &connection_auth,
                    &config.runtime.log_level,
                    DbType::Mysql,
                    config.meta_center.clone(),
                    None,
                )
                .await?;
                let extractor = MysqlCheckExtractor {
                    conn_pool,
                    meta_manager,
                    check_log_dir,
                    batch_size,
                    replay_diff_as_update: config.checker.is_none(),
                    base_extractor,
                    extract_state,
                    filter,
                };
                Box::new(extractor)
            }

            ExtractorConfig::MysqlCdc {
                url,
                connection_auth,
                binlog_filename,
                binlog_position,
                server_id,
                gtid_enabled,
                gtid_set,
                binlog_heartbeat_interval_secs,
                binlog_timeout_secs,
                heartbeat_interval_secs,
                heartbeat_tb,
                keepalive_idle_secs,
                keepalive_interval_secs,
                start_time_utc,
                end_time_utc,
            } => {
                let conn_pool = match extractor_client {
                    ConnClient::MySQL(conn_pool) => conn_pool,
                    _ => bail!(DtError::MissingSourceClient),
                };
                let meta_manager = TaskUtil::create_mysql_meta_manager(
                    &url,
                    &connection_auth,
                    &config.runtime.log_level,
                    DbType::Mysql,
                    config.meta_center.clone(),
                    Some(conn_pool.clone()),
                )
                .await?;
                extract_state.time_filter = TimeFilter::new(&start_time_utc, &end_time_utc)?;
                let extractor = MysqlCdcExtractor {
                    meta_manager,
                    filter,
                    conn_pool,
                    url,
                    connection_auth,
                    binlog_filename,
                    binlog_position,
                    server_id,
                    binlog_heartbeat_interval_secs,
                    binlog_timeout_secs,
                    heartbeat_interval_secs,
                    heartbeat_tb,
                    keepalive_idle_secs,
                    keepalive_interval_secs,
                    progress,
                    base_extractor,
                    extract_state,
                    gtid_enabled,
                    gtid_set,
                    recovery,
                };
                Box::new(extractor)
            }

            ExtractorConfig::PgSnapshot {
                tbs,
                partition_cols,
                parallel_size,
                parallel_type,
                batch_size,
                ..
            } => {
                let conn_pool = match extractor_client {
                    ConnClient::PostgreSQL(conn_pool) => conn_pool,
                    _ => {
                        bail!(DtError::MissingSourceClient);
                    }
                };
                let meta_manager = PgMetaManager::new(conn_pool.clone()).await?;
                let extractor = PgSnapshotExtractor {
                    shared: PgSnapshotShared {
                        base_extractor,
                        conn_pool,
                        meta_manager,
                        filter: Arc::new(filter),
                        partition_cols: Arc::new(Self::parse_partition_cols(
                            &partition_cols,
                            &DbType::Pg,
                        )?),
                        batch_size,
                        parallel_type,
                        sample_rate: Self::sample_rate(config, extractor_config),
                        recovery,
                    },
                    parallel_size,
                    tbs,
                    extract_state,
                };
                Box::new(extractor)
            }

            ExtractorConfig::MssqlSnapshot {
                tbs,
                partition_cols,
                parallel_size,
                parallel_type,
                batch_size,
                ..
            } => {
                let connection_pool = match extractor_client {
                    ConnClient::Mssql(connection_pool) => connection_pool,
                    _ => bail!(DtError::MissingSourceClient),
                };
                let meta_manager = MssqlMetaManager::new(connection_pool.clone()).await?;
                let extractor = MssqlSnapshotExtractor {
                    shared: MssqlSnapshotShared {
                        base_extractor,
                        connection_pool,
                        meta_manager,
                        filter: Arc::new(filter),
                        partition_cols: Arc::new(Self::parse_partition_cols(
                            &partition_cols,
                            &DbType::Mssql,
                        )?),
                        batch_size,
                        parallel_type,
                        recovery,
                        sample_rate: Self::sample_rate(config, extractor_config),
                    },
                    parallel_size,
                    tbs,
                    extract_state,
                };
                Box::new(extractor)
            }

            ExtractorConfig::PgCheck {
                check_log_dir,
                batch_size,
                ..
            } => {
                let conn_pool = match extractor_client {
                    ConnClient::PostgreSQL(conn_pool) => conn_pool,
                    _ => {
                        bail!(DtError::MissingSourceClient);
                    }
                };
                let meta_manager = PgMetaManager::new(conn_pool.clone()).await?;
                let extractor = PgCheckExtractor {
                    conn_pool,
                    meta_manager,
                    check_log_dir,
                    batch_size,
                    replay_diff_as_update: config.checker.is_none(),
                    base_extractor,
                    extract_state,
                    filter,
                };
                Box::new(extractor)
            }

            ExtractorConfig::PgCdc {
                url,
                connection_auth,
                slot_name,
                pub_name,
                start_lsn,
                recreate_slot_if_exists,
                keepalive_interval_secs,
                heartbeat_interval_secs,
                heartbeat_tb,
                ddl_meta_tb,
                start_time_utc,
                end_time_utc,
            } => {
                let conn_pool = match extractor_client {
                    ConnClient::PostgreSQL(conn_pool) => conn_pool,
                    _ => bail!(DtError::MissingSourceClient),
                };
                let meta_manager = PgMetaManager::new(conn_pool.clone()).await?;
                extract_state.time_filter = TimeFilter::new(&start_time_utc, &end_time_utc)?;
                let extractor = PgCdcExtractor {
                    meta_manager,
                    filter,
                    url,
                    connection_auth,
                    conn_pool,
                    slot_name,
                    pub_name,
                    start_lsn,
                    recreate_slot_if_exists,
                    progress,
                    keepalive_interval_secs,
                    heartbeat_interval_secs,
                    heartbeat_tb,
                    ddl_meta_tb,
                    base_extractor,
                    extract_state,
                    recovery,
                };
                Box::new(extractor)
            }

            ExtractorConfig::MongoSnapshot {
                tbs,
                parallel_size,
                parallel_type,
                batch_size,
                ..
            } => {
                let mongo_client = match extractor_client {
                    ConnClient::MongoDB(mongo_client) => mongo_client,
                    _ => bail!(DtError::MissingSourceClient),
                };
                let extractor = MongoSnapshotExtractor {
                    tbs,
                    parallel_type,
                    parallel_size,
                    batch_size,
                    mongo_client,
                    sample_rate: Self::sample_rate(config, extractor_config),
                    base_extractor,
                    extract_state,
                    recovery,
                    filter: filter.clone(),
                    use_raw_document: Self::use_mongo_raw_document(
                        &config.sinker,
                        &config.sinker_basic.sink_type,
                    ),
                };
                Box::new(extractor)
            }

            ExtractorConfig::MongoCdc {
                app_name,
                resume_token,
                start_timestamp,
                source,
                heartbeat_interval_secs,
                heartbeat_tb,
                ..
            } => {
                let mongo_client = match extractor_client {
                    ConnClient::MongoDB(mongo_client) => mongo_client,
                    _ => bail!(DtError::MissingSourceClient),
                };
                let extractor = MongoCdcExtractor {
                    filter,
                    resume_token,
                    start_timestamp,
                    source,
                    mongo_client,
                    app_name,
                    base_extractor,
                    extract_state,
                    heartbeat_interval_secs,
                    heartbeat_tb,
                    use_raw_document: matches!(config.sinker, SinkerConfig::Mongo { .. }),
                    progress,
                    recovery,
                };
                Box::new(extractor)
            }

            ExtractorConfig::MongoCheck {
                check_log_dir,
                batch_size,
                ..
            } => {
                let mongo_client = match extractor_client {
                    ConnClient::MongoDB(mongo_client) => mongo_client,
                    _ => bail!(DtError::MissingSourceClient),
                };
                let extractor = MongoCheckExtractor {
                    mongo_client,
                    check_log_dir,
                    batch_size,
                    base_extractor,
                    extract_state,
                };
                Box::new(extractor)
            }

            ExtractorConfig::MongoStruct {
                dbs, db_batch_size, ..
            } => {
                let mongo_client = match extractor_client {
                    ConnClient::MongoDB(mongo_client) => mongo_client,
                    _ => bail!(DtError::MissingSourceClient),
                };
                let db_batch_size_validated =
                    MongoStructExtractor::validate_db_batch_size(db_batch_size)?;
                let extractor = MongoStructExtractor {
                    mongo_client,
                    dbs,
                    filter,
                    base_extractor,
                    extract_state,
                    db_batch_size: db_batch_size_validated,
                };
                Box::new(extractor)
            }

            ExtractorConfig::MysqlStruct {
                dbs, db_batch_size, ..
            } => {
                let conn_pool = match extractor_client {
                    ConnClient::MySQL(conn_pool) => conn_pool,
                    _ => {
                        bail!(DtError::MissingSourceClient);
                    }
                };
                let db_batch_size_validated =
                    MysqlStructExtractor::validate_db_batch_size(db_batch_size)?;
                let extractor = MysqlStructExtractor {
                    conn_pool,
                    dbs,
                    filter,
                    base_extractor,
                    extract_state,
                    db_batch_size: db_batch_size_validated,
                };
                Box::new(extractor)
            }

            ExtractorConfig::PgStruct {
                schemas,
                do_global_structs,
                db_batch_size,
                ..
            } => {
                let conn_pool = match extractor_client {
                    ConnClient::PostgreSQL(conn_pool) => conn_pool,
                    _ => {
                        bail!(DtError::MissingSourceClient);
                    }
                };
                let db_batch_size_validated =
                    PgStructExtractor::validate_db_batch_size(db_batch_size)?;
                let extractor = PgStructExtractor {
                    conn_pool,
                    schemas,
                    do_global_structs,
                    filter,
                    base_extractor,
                    extract_state,
                    db_batch_size: db_batch_size_validated,
                };
                Box::new(extractor)
            }

            ExtractorConfig::MssqlStruct { dbs, .. } => {
                let connection_pool = match extractor_client {
                    ConnClient::Mssql(connection_pool) => connection_pool,
                    _ => bail!(DtError::MissingSourceClient),
                };
                let extractor = MssqlStructExtractor {
                    base_extractor,
                    extract_state,
                    connection_pool,
                    dbs,
                    filter,
                };
                Box::new(extractor)
            }

            ExtractorConfig::RedisSnapshot {
                url,
                connection_auth,
                repl_port,
                is_cluster,
                rdb_split_threshold_mb,
            } => {
                let rdb_split_threshold_mb =
                    Self::redis_split_threshold_mb(config, rdb_split_threshold_mb);
                let mut conn = RedisUtil::create_redis_conn(&url, &connection_auth)
                    .await
                    .context("failed to create Redis extractor connection")?;
                let is_cluster = RedisUtil::is_redis_cluster(&mut conn, is_cluster);
                if is_cluster {
                    let extractor = RedisClusterPsyncExtractor {
                        rdb_split_threshold_mb,
                        url,
                        connection_auth,
                        repl_port,
                        progress,
                        filter,
                        base_extractor,
                        extract_state,
                        extract_type: ExtractType::Snapshot,
                        keepalive_interval_secs: 0,
                        heartbeat_interval_secs: 0,
                        heartbeat_key: String::new(),
                        recovery,
                    };
                    return Ok(Box::new(extractor));
                }

                let extractor = RedisPsyncExtractor {
                    rdb_split_threshold_mb,
                    conn: RedisClient::new(&url, &connection_auth).await?,
                    progress,
                    repl_port,
                    filter,
                    base_extractor,
                    extract_state,
                    extract_type: ExtractType::Snapshot,
                    repl_id: String::new(),
                    repl_offset: 0,
                    now_db_id: 0,
                    keepalive_interval_secs: 0,
                    heartbeat_interval_secs: 0,
                    heartbeat_key: String::new(),
                    recovery,
                    cluster_node: None,
                    wait_task_finish: true,
                };
                Box::new(extractor)
            }

            ExtractorConfig::RedisSnapshotFile {
                file_path,
                rdb_split_threshold_mb,
            } => {
                let extractor = RedisSnapshotFileExtractor {
                    rdb_split_threshold_mb: Self::redis_split_threshold_mb(
                        config,
                        rdb_split_threshold_mb,
                    ),
                    file_path,
                    filter,
                    base_extractor,
                    extract_state,
                };
                Box::new(extractor)
            }

            ExtractorConfig::RedisScan {
                url,
                connection_auth,
                scan_count,
                statistic_type,
                ..
            } => {
                let conn = RedisUtil::create_redis_conn(&url, &connection_auth).await?;
                let statistic_type = RedisStatisticType::from_str(&statistic_type)?;
                let extractor = RedisScanExtractor {
                    conn,
                    statistic_type,
                    scan_count,
                    filter,
                    base_extractor,
                    extract_state,
                };
                Box::new(extractor)
            }

            ExtractorConfig::RedisCdc {
                url,
                connection_auth,
                repl_id,
                repl_offset,
                now_db_id,
                repl_port,
                keepalive_interval_secs,
                heartbeat_interval_secs,
                heartbeat_key,
                is_cluster,
            } => {
                let mut conn = RedisUtil::create_redis_conn(&url, &connection_auth)
                    .await
                    .context("failed to create Redis extractor connection")?;
                let is_cluster = RedisUtil::is_redis_cluster(&mut conn, is_cluster);
                if is_cluster {
                    let extractor = RedisClusterPsyncExtractor {
                        rdb_split_threshold_mb: DEFAULT_RDB_SPLIT_THRESHOLD_MB,
                        url,
                        connection_auth,
                        repl_port,
                        keepalive_interval_secs,
                        heartbeat_interval_secs,
                        heartbeat_key,
                        progress,
                        filter,
                        base_extractor,
                        extract_state,
                        extract_type: ExtractType::Cdc,
                        recovery,
                    };
                    return Ok(Box::new(extractor));
                }

                let extractor = RedisPsyncExtractor {
                    rdb_split_threshold_mb: DEFAULT_RDB_SPLIT_THRESHOLD_MB,
                    conn: RedisClient::new(&url, &connection_auth).await?,
                    repl_id,
                    repl_offset,
                    keepalive_interval_secs,
                    heartbeat_interval_secs,
                    heartbeat_key,
                    progress,
                    repl_port,
                    now_db_id,
                    filter,
                    base_extractor,
                    extract_state,
                    extract_type: ExtractType::Cdc,
                    recovery,
                    cluster_node: None,
                    wait_task_finish: true,
                };
                Box::new(extractor)
            }

            ExtractorConfig::RedisSnapshotAndCdc {
                url,
                connection_auth,
                repl_id,
                repl_port,
                keepalive_interval_secs,
                heartbeat_interval_secs,
                heartbeat_key,
                is_cluster,
                rdb_split_threshold_mb,
            } => {
                let rdb_split_threshold_mb =
                    Self::redis_split_threshold_mb(config, rdb_split_threshold_mb);
                let mut conn = RedisUtil::create_redis_conn(&url, &connection_auth)
                    .await
                    .context("failed to create Redis extractor connection")?;
                let is_cluster = RedisUtil::is_redis_cluster(&mut conn, is_cluster);
                if is_cluster {
                    let extractor = RedisClusterPsyncExtractor {
                        rdb_split_threshold_mb,
                        url,
                        connection_auth,
                        repl_port,
                        keepalive_interval_secs,
                        heartbeat_interval_secs,
                        heartbeat_key,
                        progress,
                        filter,
                        base_extractor,
                        extract_state,
                        extract_type: ExtractType::SnapshotAndCdc,
                        recovery,
                    };
                    return Ok(Box::new(extractor));
                }

                let extractor = RedisPsyncExtractor {
                    rdb_split_threshold_mb,
                    conn: RedisClient::new(&url, &connection_auth).await?,
                    progress,
                    repl_port,
                    filter,
                    base_extractor,
                    extract_state,
                    extract_type: ExtractType::SnapshotAndCdc,
                    repl_id,
                    repl_offset: 0,
                    now_db_id: 0,
                    keepalive_interval_secs,
                    heartbeat_interval_secs,
                    heartbeat_key,
                    recovery,
                    cluster_node: None,
                    wait_task_finish: true,
                };
                Box::new(extractor)
            }

            ExtractorConfig::RedisReshard {
                url,
                connection_auth,
            } => {
                let extractor = RedisReshardExtractor {
                    base_extractor,
                    extract_state,
                    url,
                    connection_auth,
                };
                Box::new(extractor)
            }

            ExtractorConfig::Kafka {
                url,
                group,
                topic,
                partition,
                offset,
                ack_interval_secs,
            } => {
                let meta_manager = TaskUtil::create_rdb_meta_manager(config).await?;
                let avro_converter = AvroConverter::new(meta_manager, false)?;
                let extractor = KafkaExtractor {
                    url,
                    group,
                    topic,
                    partition,
                    offset,
                    ack_interval_secs,
                    avro_converter,
                    progress,
                    base_extractor,
                    extract_state,
                    recovery,
                };
                Box::new(extractor)
            }
        };
        Ok(extractor)
    }

    pub async fn get_extractor_meta_manager(
        task_config: &TaskConfig,
    ) -> anyhow::Result<Option<RdbMetaManager>> {
        let extractor_url = &task_config.extractor_basic.url;
        let connection_auth = &task_config.extractor_basic.connection_auth;

        let meta_manager = match task_config.extractor_basic.db_type {
            DbType::Mysql => {
                let conn_pool = TaskUtil::create_mysql_conn_pool(
                    extractor_url,
                    &DbType::Mysql,
                    connection_auth,
                    1,
                    true,
                    None,
                )
                .await?;
                let meta_manager = MysqlMetaManager::new(conn_pool.clone()).await?;
                Some(RdbMetaManager::from_mysql(meta_manager))
            }
            DbType::Pg => {
                let conn_pool =
                    TaskUtil::create_pg_conn_pool(extractor_url, connection_auth, 1, true, false)
                        .await?;
                let meta_manager = PgMetaManager::new(conn_pool.clone()).await?;
                Some(RdbMetaManager::from_pg(meta_manager))
            }
            DbType::Mssql => {
                let connection_pool = MssqlConnectionPool::from_config(
                    extractor_url,
                    connection_auth,
                    task_config.extractor_basic.app_name.as_deref(),
                    1,
                    task_config.extractor_basic.connection_timeout_secs,
                )
                .await?;
                let meta_manager = MssqlMetaManager::new(connection_pool).await?;
                Some(RdbMetaManager::from_mssql(meta_manager))
            }
            _ => None,
        };
        Ok(meta_manager)
    }

    pub fn parse_partition_cols(
        config_str: &str,
        db_type: &DbType,
    ) -> anyhow::Result<PartitionCols> {
        let mut results = PartitionCols::new();
        if config_str.trim().is_empty() {
            return Ok(results);
        }
        // partition_cols=json:[{"db":"test_db","tb":"tb_1","partition_col":"id"}]
        #[derive(Serialize, Deserialize)]
        struct PartitionColsType {
            db: String,
            tb: String,
            partition_col: String,
        }
        let config: Vec<PartitionColsType> = serde_json::from_str(
            config_str.trim_start_matches(JSON_PREFIX),
        )
        .context(DtError::InvalidConfig(
            "config [extractor].partition_cols is invalid JSON".to_string(),
        ))?;
        for i in config {
            if matches!(db_type, DbType::Mssql) {
                let db = Self::parse_mssql_identifier(&i.db)?;
                let raw_escape_pairs = [TokenEscapePair::String(("r#".into(), "#".into()))];
                let parts = ConfigTokenParser::parse_config_with_delimiters(
                    &i.tb,
                    db_type,
                    &['.'],
                    Some(&raw_escape_pairs),
                )?;
                let (schema, tb) = match parts.as_slice() {
                    [tb] => (
                        MSSQL_DEFAULT_SCHEMA.to_string(),
                        Self::parse_mssql_identifier(tb)?,
                    ),
                    [schema, dot, tb] if dot == "." => (
                        Self::parse_mssql_identifier(schema)?,
                        Self::parse_mssql_identifier(tb)?,
                    ),
                    _ => bail!(DtError::InvalidConfig(format!(
                        "MSSQL partition_cols table [{}] must be table or schema.table",
                        i.tb
                    ))),
                };
                results.insert((db, schema, tb), i.partition_col);
            } else {
                results.insert((String::new(), i.db, i.tb), i.partition_col);
            }
        }
        Ok(results)
    }

    fn parse_mssql_identifier(identifier: &str) -> anyhow::Result<String> {
        if let Some(raw) = identifier
            .strip_prefix("r#")
            .and_then(|value| value.strip_suffix('#'))
        {
            if raw.is_empty() {
                bail!(DtError::InvalidConfig(
                    "MSSQL identifier must not be empty".to_string()
                ));
            }
            return Ok(raw.to_string());
        }
        let tokens = ConfigTokenParser::parse_config(identifier, &DbType::Mssql, &[], None)?;
        if tokens.len() != 1 || tokens[0].is_empty() {
            bail!(DtError::InvalidConfig(format!(
                "invalid MSSQL identifier [{}]",
                identifier
            )));
        }
        Ok(SqlUtil::unescape_by_db_type(&tokens[0], &DbType::Mssql))
    }
}

#[cfg(test)]
mod tests {
    use dt_common::config::connection_auth_config::ConnectionAuthConfig;

    use super::*;

    #[test]
    fn redis_legacy_rewrite_overrides_the_split_threshold_only_for_writes() {
        use configparser::ini::Ini;
        use dt_common::config::ini_loader::IniLoader;

        for (sink_type, method, setting, configured, effective) in [
            ("write", "rewrite", "", 512, 0),
            ("write", "rewrite", "rdb_split_threshold_mb=10", 10, 0),
            ("write", "restore", "rdb_split_threshold_mb=10", 10, 10),
            ("write", "restore", "rdb_split_threshold_mb=0", 0, 0),
            ("check", "rewrite", "", 512, 512),
            ("check", "rewrite", "rdb_split_threshold_mb=1", 1, 1),
            ("check", "rewrite", "rdb_split_threshold_mb=0", 0, 0),
        ] {
            let mut ini = Ini::new();
            ini.read(format!(
                r#"[extractor]
db_type=redis
extract_type=snapshot
url=redis://127.0.0.1:6379
{setting}

[sinker]
db_type=redis
sink_type={sink_type}
method={method}
url=redis://127.0.0.1:6380

[parallelizer]
parallel_type=redis
"#
            ))
            .unwrap();
            let config = TaskConfig::from_loader(&IniLoader { ini }).unwrap();
            let ExtractorConfig::RedisSnapshot {
                rdb_split_threshold_mb,
                ..
            } = &config.extractor
            else {
                panic!("expected a Redis snapshot");
            };
            assert_eq!(*rdb_split_threshold_mb, configured);
            assert_eq!(
                ExtractorUtil::redis_split_threshold_mb(&config, *rdb_split_threshold_mb),
                effective
            );
        }
    }

    fn mongo_sinker() -> SinkerConfig {
        SinkerConfig::Mongo {
            url: String::new(),
            connection_auth: ConnectionAuthConfig::default(),
            is_direct_connection: None,
            app_name: String::new(),
            batch_size: 1,
            require_shard_key_filter: false,
        }
    }

    #[test]
    fn mongo_standalone_check_does_not_use_raw_documents() {
        assert!(!ExtractorUtil::use_mongo_raw_document(
            &mongo_sinker(),
            &SinkType::Check,
        ));
    }

    #[test]
    fn mongo_write_sinker_keeps_using_raw_documents() {
        assert!(ExtractorUtil::use_mongo_raw_document(
            &mongo_sinker(),
            &SinkType::Write,
        ));
    }

    #[test]
    fn partition_cols_preserve_mssql_schema_table_chunk_key() {
        let partition_cols = ExtractorUtil::parse_partition_cols(
            r#"json:[{"db":"test_db","tb":"dbo.basic_test","partition_col":"id"}]"#,
            &DbType::Mssql,
        )
        .unwrap();

        assert_eq!(
            partition_cols
                .get(&(
                    "test_db".to_string(),
                    "dbo".to_string(),
                    "basic_test".to_string(),
                ))
                .map(String::as_str),
            Some("id")
        );
    }

    #[test]
    fn mssql_partition_cols_default_to_dbo_and_support_raw_identifiers() {
        let partition_cols = ExtractorUtil::parse_partition_cols(
            r##"json:[{"db":"r#db.one#","tb":"r#table.one#","partition_col":"id"}]"##,
            &DbType::Mssql,
        )
        .unwrap();

        assert_eq!(
            partition_cols
                .get(&(
                    "db.one".to_string(),
                    "dbo".to_string(),
                    "table.one".to_string(),
                ))
                .map(String::as_str),
            Some("id")
        );
    }
}
