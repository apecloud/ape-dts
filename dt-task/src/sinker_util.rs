use std::{collections::HashMap, str::FromStr, sync::Arc, time::Duration};

use anyhow::{bail, Context};
use dt_common::{
    config::{config_enums::DbType, sinker_config::SinkerConfig, task_config::TaskConfig},
    error::{DtError, DtOptionExt},
    meta::{
        avro::avro_converter::AvroConverter,
        mongo::mongo_shard::{is_mongos, list_shard_collections},
        mssql::mssql_meta_manager::MssqlMetaManager,
        mysql::mysql_meta_manager::MysqlMetaManager,
        pg::pg_meta_manager::PgMetaManager,
        rdb_meta_manager::RdbMetaManager,
        redis::{
            command::key_parser::KeyParser, redis_statistic_type::RedisStatisticType,
            redis_write_method::RedisWriteMethod,
        },
    },
    monitor::{sinker_worker_metrics::SinkerWorkerMetrics, task_monitor_handle::TaskMonitorHandle},
    resource::ResourceKind,
    utils::redis_util::RedisUtil,
};
use dt_connector::{
    checker::CheckerHandle,
    data_marker::DataMarker,
    sinker::{
        base_sinker::BaseSinker,
        busy_tracking_sinker::BusyTrackingSinker,
        checkable_sinker::{wrap_sinker_with_checker, CheckableSink},
        clickhouse::{
            clickhouse_sinker::ClickhouseSinker, clickhouse_struct_sinker::ClickhouseStructSinker,
        },
        dummy_sinker::DummySinker,
        kafka::kafka_sinker::KafkaSinker,
        mongo::{mongo_sinker::MongoSinker, mongo_struct_sinker::MongoStructSinker},
        mssql::{mssql_sinker::MssqlSinker, mssql_struct_sinker::MssqlStructSinker},
        mysql::{mysql_sinker::MysqlSinker, mysql_struct_sinker::MysqlStructSinker},
        pg::{pg_sinker::PgSinker, pg_struct_sinker::PgStructSinker},
        redis::{redis_sinker::RedisSinker, redis_statistic_sinker::RedisStatisticSinker},
        sql_sinker::SqlSinker,
        starrocks::{
            starrocks_sinker::StarRocksSinker, starrocks_struct_sinker::StarrocksStructSinker,
        },
    },
    Sinker,
};
use kafka::producer::{Producer, RequiredAcks};
use reqwest::{redirect::Policy, Url};
use sqlx::types::chrono::Utc;
use tokio::sync::RwLock;

use super::task_util::TaskUtil;
use crate::{extractor_util::ExtractorUtil, task_util::ConnClient};

type Sinkers = Vec<Arc<async_mutex::Mutex<Box<dyn Sinker + Send>>>>;

pub struct SinkerUtil {}

impl SinkerUtil {
    fn parse_http_endpoint(value: &str) -> anyhow::Result<(Url, String, String)> {
        let url = Url::parse(value).with_context(|| {
            DtError::InvalidConfig(format!("invalid destination HTTP URL: {value}"))
        })?;
        let host = url
            .host_str()
            .map(str::to_string)
            .or_dt_error(DtError::invalid_config(
                "the destination HTTP URL must include a host",
            ))?;
        let port = url
            .port_or_known_default()
            .or_dt_error(DtError::invalid_config(
                "the destination HTTP URL must include a port",
            ))?;
        Ok((url, host, port.to_string()))
    }

    fn push_sinker<S: Sinker + Send + 'static>(
        sub_sinkers: &mut Sinkers,
        sinker: S,
        metrics: &Arc<SinkerWorkerMetrics>,
    ) {
        let sinker = BusyTrackingSinker::new(Box::new(sinker), metrics.register_worker());
        sub_sinkers.push(Arc::new(async_mutex::Mutex::new(Box::new(sinker))));
    }

    async fn require_extractor_meta_manager(config: &TaskConfig) -> anyhow::Result<RdbMetaManager> {
        ExtractorUtil::get_extractor_meta_manager(config)
            .await?
            .or_dt_error(DtError::InvalidConfig(
                "the selected sinker requires relational source metadata".to_string(),
            ))
    }

    fn push_checkable_sinker<S: CheckableSink + Send + 'static>(
        sub_sinkers: &mut Sinkers,
        sinker: S,
        checker: &Option<CheckerHandle>,
        lifecycle_owner: bool,
        metrics: &Arc<SinkerWorkerMetrics>,
    ) {
        let sinker = wrap_sinker_with_checker(sinker, checker.clone(), lifecycle_owner);
        let sinker = BusyTrackingSinker::new(sinker, metrics.register_worker());
        sub_sinkers.push(Arc::new(async_mutex::Mutex::new(Box::new(sinker))));
    }

    pub async fn create_sinkers(
        config: &TaskConfig,
        client: ConnClient,
        monitor: TaskMonitorHandle,
        data_marker: Option<Arc<RwLock<DataMarker>>>,
        checker: Option<CheckerHandle>,
    ) -> anyhow::Result<Sinkers> {
        let log_level = &config.runtime.log_level;
        let enable_sqlx_log = TaskUtil::check_enable_sqlx_log(log_level);
        let parallel_size = config.parallelizer.parallel_size() as u32;
        let monitor_interval = config.pipeline.checkpoint_interval_secs;
        let sinker_worker_metrics = monitor.sinker_worker_metrics();

        let mut sub_sinkers: Sinkers = Vec::new();
        match config.sinker.clone() {
            SinkerConfig::Dummy => {
                for index in 0..parallel_size {
                    let sinker = DummySinker {};
                    Self::push_checkable_sinker(
                        &mut sub_sinkers,
                        sinker,
                        &checker,
                        index + 1 == parallel_size,
                        &sinker_worker_metrics,
                    );
                }
            }

            SinkerConfig::Mysql {
                url,
                connection_auth,
                batch_size,
                replace,
                ..
            } => {
                let router = config.build_router()?;

                let conn_pool = match client {
                    ConnClient::MySQL(conn_pool) => conn_pool,
                    _ => {
                        bail!(DtError::MissingDestinationClient);
                    }
                };
                let meta_manager = MysqlMetaManager::new(conn_pool.clone()).await?;

                for index in 0..parallel_size {
                    let sinker = MysqlSinker {
                        url: url.to_string(),
                        connection_auth: connection_auth.clone(),
                        conn_pool: conn_pool.clone(),
                        meta_manager: meta_manager.clone(),
                        router: router.clone(),
                        batch_size,
                        base_sinker: BaseSinker::new(monitor.clone(), monitor_interval),
                        data_marker: data_marker.clone(),
                        replace,
                    };
                    Self::push_checkable_sinker(
                        &mut sub_sinkers,
                        sinker,
                        &checker,
                        index + 1 == parallel_size,
                        &sinker_worker_metrics,
                    );
                }
            }

            SinkerConfig::Pg {
                url,
                connection_auth,
                batch_size,
                replace,
                ..
            } => {
                let router = config.build_router()?;
                let conn_pool = match client {
                    ConnClient::PostgreSQL(conn_pool) => conn_pool,
                    _ => {
                        bail!(DtError::MissingDestinationClient);
                    }
                };
                let meta_manager = PgMetaManager::new(conn_pool.clone()).await?;

                for index in 0..parallel_size {
                    let sinker = PgSinker {
                        url: url.to_string(),
                        connection_auth: connection_auth.clone(),
                        conn_pool: conn_pool.clone(),
                        meta_manager: meta_manager.clone(),
                        router: router.clone(),
                        batch_size,
                        base_sinker: BaseSinker::new(monitor.clone(), monitor_interval),
                        data_marker: data_marker.clone(),
                        replace,
                    };
                    Self::push_checkable_sinker(
                        &mut sub_sinkers,
                        sinker,
                        &checker,
                        index + 1 == parallel_size,
                        &sinker_worker_metrics,
                    );
                }
            }

            SinkerConfig::Mssql {
                batch_size,
                replace,
                ..
            } => {
                let router = config.build_router()?;
                let conn_pool = match client {
                    ConnClient::Mssql(conn_pool) => conn_pool,
                    _ => {
                        bail!(DtError::MissingDestinationClient);
                    }
                };
                let meta_manager = MssqlMetaManager::new(conn_pool.clone()).await?;

                for index in 0..parallel_size {
                    let sinker = MssqlSinker::new(
                        conn_pool.clone(),
                        meta_manager.clone(),
                        router.clone(),
                        batch_size,
                        replace,
                        BaseSinker::new(monitor.clone(), monitor_interval),
                    );
                    Self::push_checkable_sinker(
                        &mut sub_sinkers,
                        sinker,
                        &checker,
                        index + 1 == parallel_size,
                        &sinker_worker_metrics,
                    );
                }
            }

            SinkerConfig::Mongo {
                batch_size,
                require_shard_key_filter,
                ..
            } => {
                let router = config.build_router()?;
                let mongo_client = match client {
                    ConnClient::MongoDB(mongo_client) => mongo_client,
                    _ => {
                        bail!(DtError::MissingDestinationClient);
                    }
                };
                let is_target_mongos = is_mongos(&mongo_client).await?;
                for index in 0..parallel_size {
                    let sinker = MongoSinker {
                        batch_size,
                        router: router.clone(),
                        mongo_client: mongo_client.clone(),
                        base_sinker: BaseSinker::new(monitor.clone(), monitor_interval),
                        target_shard_collections: HashMap::new(),
                        require_shard_key_filter,
                        is_target_mongos,
                    };
                    Self::push_checkable_sinker(
                        &mut sub_sinkers,
                        sinker,
                        &checker,
                        index + 1 == parallel_size,
                        &sinker_worker_metrics,
                    );
                }
            }

            SinkerConfig::MongoStruct {
                conflict_policy, ..
            } => {
                let filter = config.build_filter()?;
                let mongo_client = match client {
                    ConnClient::MongoDB(mongo_client) => mongo_client,
                    _ => {
                        bail!(DtError::MissingDestinationClient);
                    }
                };
                let (is_target_mongos, target_shard_collections) =
                    list_shard_collections(&mongo_client).await?;
                let sinker = MongoStructSinker {
                    mongo_client,
                    conflict_policy,
                    filter,
                    base_sinker: BaseSinker::new(monitor.clone(), monitor_interval),
                    target_shard_collections,
                    is_target_mongos,
                };
                Self::push_sinker(&mut sub_sinkers, sinker, &sinker_worker_metrics);
            }

            SinkerConfig::Kafka {
                url,
                batch_size,
                ack_timeout_secs,
                required_acks,
                with_field_defs,
            } => {
                let router = config.build_router()?.or_dt_error(DtError::invalid_config(
                    "Kafka sinker requires [router].topic_map or [source.<resource>].to_topic",
                ))?;
                // kafka sinker may need meta data from RDB extractor
                let meta_manager = ExtractorUtil::get_extractor_meta_manager(config).await?;
                let mut avro_converter = AvroConverter::new(meta_manager, with_field_defs)?;
                avro_converter.router = Some(router.clone());

                let brokers = vec![url.to_string()];
                let acks = match required_acks.as_str() {
                    "all" => RequiredAcks::All,
                    "none" => RequiredAcks::None,
                    _ => RequiredAcks::One,
                };

                for _ in 0..parallel_size {
                    // TODO, authentication, https://github.com/kafka-rust/kafka-rust/blob/master/examples/example-ssl.rs
                    let producer = Producer::from_hosts(brokers.clone())
                        .with_ack_timeout(Duration::from_secs(ack_timeout_secs))
                        .with_required_acks(acks)
                        .create()?;
                    // the sending performance of RdkafkaSinker is much worse than KafkaSinker
                    let sinker = KafkaSinker {
                        batch_size,
                        router: router.clone(),
                        producer,
                        avro_converter: avro_converter.clone(),
                        base_sinker: BaseSinker::new(monitor.clone(), monitor_interval),
                    };
                    Self::push_sinker(&mut sub_sinkers, sinker, &sinker_worker_metrics);
                }
            }

            SinkerConfig::MysqlStruct {
                conflict_policy, ..
            } => {
                let filter = config.build_filter()?;
                let router = config.build_router()?;

                let conn_pool = match client {
                    ConnClient::MySQL(conn_pool) => conn_pool,
                    _ => {
                        bail!(DtError::MissingDestinationClient);
                    }
                };
                let sinker = MysqlStructSinker {
                    conn_pool,
                    conflict_policy: conflict_policy.clone(),
                    filter: filter.clone(),
                    router,
                    base_sinker: BaseSinker::new(monitor.clone(), monitor_interval),
                };
                Self::push_sinker(&mut sub_sinkers, sinker, &sinker_worker_metrics);
            }

            SinkerConfig::PgStruct {
                conflict_policy, ..
            } => {
                let filter = config.build_filter()?;
                let router = config.build_router()?;

                let conn_pool = match client {
                    ConnClient::PostgreSQL(conn_pool) => conn_pool,
                    _ => {
                        bail!(DtError::MissingDestinationClient);
                    }
                };
                let sinker = PgStructSinker {
                    conn_pool,
                    conflict_policy: conflict_policy.clone(),
                    filter: filter.clone(),
                    router,
                    base_sinker: BaseSinker::new(monitor.clone(), monitor_interval),
                };
                Self::push_sinker(&mut sub_sinkers, sinker, &sinker_worker_metrics);
            }

            SinkerConfig::MssqlStruct {
                conflict_policy, ..
            } => {
                let filter = config.build_filter()?;
                let router = config.build_router()?;

                let connection_pool = match client {
                    ConnClient::Mssql(connection_pool) => connection_pool,
                    _ => bail!(DtError::MissingDestinationClient),
                };
                let sinker = MssqlStructSinker {
                    connection_pool,
                    conflict_policy: conflict_policy.clone(),
                    filter: filter.clone(),
                    router,
                    base_sinker: BaseSinker::new(monitor.clone(), monitor_interval),
                };
                Self::push_sinker(&mut sub_sinkers, sinker, &sinker_worker_metrics);
            }

            SinkerConfig::Redis {
                url,
                connection_auth,
                batch_size,
                method,
                force_rewrite_threshold_mb,
                is_cluster,
                ..
            } => {
                // redis sinker may need meta data from RDB extractor
                let meta_manager = ExtractorUtil::get_extractor_meta_manager(config).await?;
                let mut conn = RedisUtil::create_redis_conn(&url, &connection_auth)
                    .await
                    .context("failed to create Redis sinker connection")?;
                let is_cluster = RedisUtil::is_redis_cluster(&mut conn, is_cluster);
                let version = RedisUtil::get_redis_version(&mut conn)?;
                let method = RedisWriteMethod::from_str(&method)?;
                let router = config.build_router()?;
                if let Some(router) = &router {
                    if let Some(databases) = router.resource_routers().get(&ResourceKind::Database)
                    {
                        for (source, target) in databases.mappings() {
                            source.segments()[0]
                                .parse::<i64>()
                                .context("invalid Redis source database")?;
                            let target_db = target.segments()[0]
                                .parse::<i64>()
                                .context("invalid Redis target database")?;
                            anyhow::ensure!(
                                !is_cluster || target_db == 0,
                                "Redis Cluster target only supports db 0: {source} -> {target}"
                            );
                        }
                    }
                }

                if is_cluster {
                    let nodes = RedisUtil::get_cluster_master_nodes(&mut conn)?;
                    for node in nodes.iter() {
                        if !node.is_master {
                            continue;
                        }

                        let new_url =
                            RedisUtil::replace_url_address(&url, &node.host, node.port.parse()?)?;
                        let conn = RedisUtil::create_redis_conn(&new_url, &connection_auth).await?;
                        let sinker = RedisSinker {
                            cluster_node: Some(node.clone()),
                            conn,
                            batch_size,
                            now_db_id: -1,
                            version,
                            method: method.clone(),
                            force_rewrite_threshold_mb,
                            meta_manager: meta_manager.clone(),
                            base_sinker: BaseSinker::new(monitor.clone(), monitor_interval),
                            data_marker: data_marker.clone(),
                            key_parser: KeyParser::new()?,
                            router: router.clone(),
                        };
                        Self::push_sinker(&mut sub_sinkers, sinker, &sinker_worker_metrics);
                    }
                } else {
                    for _ in 0..parallel_size {
                        let conn = RedisUtil::create_redis_conn(&url, &connection_auth).await?;
                        let sinker = RedisSinker {
                            cluster_node: None,
                            conn,
                            batch_size,
                            now_db_id: -1,
                            version,
                            method: method.clone(),
                            force_rewrite_threshold_mb,
                            meta_manager: meta_manager.clone(),
                            base_sinker: BaseSinker::new(monitor.clone(), monitor_interval),
                            data_marker: data_marker.clone(),
                            key_parser: KeyParser::new()?,
                            router: router.clone(),
                        };
                        Self::push_sinker(&mut sub_sinkers, sinker, &sinker_worker_metrics);
                    }
                }
            }

            SinkerConfig::RedisStatistic {
                statistic_type,
                data_size_threshold,
                freq_threshold,
                ..
            } => {
                let statistic_type = RedisStatisticType::from_str(&statistic_type)?;
                for _ in 0..parallel_size {
                    let sinker = RedisStatisticSinker {
                        statistic_type: statistic_type.clone(),
                        data_size_threshold,
                        freq_threshold,
                        base_sinker: BaseSinker::new(monitor.clone(), monitor_interval),
                    };
                    Self::push_sinker(&mut sub_sinkers, sinker, &sinker_worker_metrics);
                }
            }

            SinkerConfig::StarRocks {
                url,
                connection_auth,
                batch_size,
                stream_load_url,
                ..
            }
            | SinkerConfig::Doris {
                url,
                connection_auth,
                batch_size,
                stream_load_url,
            } => {
                for _ in 0..parallel_size {
                    let (url_info, host, port) = Self::parse_http_endpoint(&stream_load_url)?;
                    let username = url_info.username().to_string();
                    let password = url_info.password().unwrap_or("").to_string();
                    let custom = Policy::custom(|attempt| attempt.follow());
                    let http_client = reqwest::Client::builder()
                        .http1_title_case_headers()
                        .redirect(custom)
                        .build()?;
                    let conn_pool = TaskUtil::create_mysql_conn_pool(
                        &url,
                        &DbType::StarRocks,
                        &connection_auth,
                        parallel_size * 2,
                        enable_sqlx_log,
                        None,
                    )
                    .await?;
                    let meta_manager = MysqlMetaManager::new_mysql_compatible(
                        conn_pool.clone(),
                        DbType::StarRocks,
                    )
                    .await?;

                    let mut sinker = StarRocksSinker {
                        db_type: config.sinker_basic.db_type.clone(),
                        http_client,
                        host,
                        port,
                        username,
                        password,
                        batch_size,
                        meta_manager,
                        base_sinker: BaseSinker::new(monitor.clone(), monitor_interval),
                        sync_timestamp: Utc::now().timestamp_millis(),
                        hard_delete: false,
                    };
                    if let SinkerConfig::StarRocks { hard_delete, .. } = config.sinker {
                        sinker.hard_delete = hard_delete;
                    }

                    Self::push_sinker(&mut sub_sinkers, sinker, &sinker_worker_metrics);
                }
            }

            SinkerConfig::StarRocksStruct {
                url,
                connection_auth,
                conflict_policy,
            }
            | SinkerConfig::DorisStruct {
                url,
                connection_auth,
                conflict_policy,
            } => {
                let conn_pool = TaskUtil::create_mysql_conn_pool(
                    &url,
                    &DbType::StarRocks,
                    &connection_auth,
                    2,
                    enable_sqlx_log,
                    None,
                )
                .await?;
                let filter = config.build_filter()?;
                let router = config.build_router()?;
                let extractor_meta_manager = Self::require_extractor_meta_manager(config).await?;
                let sinker = StarrocksStructSinker {
                    db_type: config.sinker_basic.db_type.clone(),
                    conn_pool,
                    conflict_policy,
                    filter,
                    router,
                    extractor_meta_manager,
                    backend_count: 0,
                };
                Self::push_sinker(&mut sub_sinkers, sinker, &sinker_worker_metrics);
            }

            SinkerConfig::ClickHouse { url, batch_size } => {
                for _ in 0..parallel_size {
                    let (url_info, host, port) = Self::parse_http_endpoint(&url)?;
                    let username = url_info.username().to_string();
                    let password = url_info.password().unwrap_or("").to_string();
                    let custom = Policy::custom(|attempt| attempt.follow());
                    let http_client = reqwest::Client::builder()
                        .http1_title_case_headers()
                        .redirect(custom)
                        .build()?;
                    let sinker = ClickhouseSinker {
                        http_client,
                        host,
                        port,
                        username,
                        password,
                        batch_size,
                        base_sinker: BaseSinker::new(monitor.clone(), monitor_interval),
                        sync_timestamp: Utc::now().timestamp_millis(),
                    };
                    Self::push_sinker(&mut sub_sinkers, sinker, &sinker_worker_metrics);
                }
            }

            SinkerConfig::ClickhouseStruct {
                url,
                conflict_policy,
                engine,
            } => {
                let (url_info, host, port) = Self::parse_http_endpoint(&url)?;
                let client = clickhouse::Client::default()
                    .with_url(format!("http://{}:{}", host, port))
                    .with_user(url_info.username())
                    .with_password(url_info.password().unwrap_or(""));
                let filter = config.build_filter()?;
                let router = config.build_router()?;
                let extractor_meta_manager = Self::require_extractor_meta_manager(config).await?;
                let sinker = ClickhouseStructSinker {
                    client,
                    conflict_policy,
                    engine,
                    filter,
                    router,
                    extractor_meta_manager,
                };
                Self::push_sinker(&mut sub_sinkers, sinker, &sinker_worker_metrics);
            }

            SinkerConfig::Sql { reverse } => {
                let router = config.build_router()?;

                for _ in 0..parallel_size {
                    let meta_manager = Self::require_extractor_meta_manager(config).await?;
                    let sinker = SqlSinker {
                        meta_manager,
                        router: router.clone(),
                        reverse,
                        base_sinker: BaseSinker::new(monitor.clone(), monitor_interval),
                    };
                    Self::push_sinker(&mut sub_sinkers, sinker, &sinker_worker_metrics);
                }
            }
        };
        Ok(sub_sinkers)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use dt_common::monitor::sinker_worker_metrics::SinkerWorkerMetrics;
    use dt_connector::sinker::dummy_sinker::DummySinker;

    use super::{SinkerUtil, Sinkers};

    #[test]
    fn both_push_helpers_register_workers_on_the_shared_tracker() {
        let metrics = Arc::new(SinkerWorkerMetrics::default());
        let mut sinkers = Sinkers::new();

        SinkerUtil::push_sinker(&mut sinkers, DummySinker {}, &metrics);
        SinkerUtil::push_checkable_sinker(&mut sinkers, DummySinker {}, &None, true, &metrics);

        assert_eq!(sinkers.len(), 2);
        assert_eq!(metrics.snapshot().configured, 2);
    }
}
