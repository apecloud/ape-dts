use super::config_enums::{ConflictPolicyEnum, DbType};
use crate::config::{
    config_enums::{RdbTransactionIsolation, SinkType},
    connection_auth_config::ConnectionAuthConfig,
    limiter_config::RateLimiterConfig,
    task_config::APE_DTS,
};
use crate::meta::redis::redis_write_method::RedisWriteMethod;

pub const DEFAULT_REDIS_FORCE_REWRITE_THRESHOLD_MB: u64 = 512;
pub const DEFAULT_REDIS_TTL_TOLERANCE_MS: u64 = 10000;

#[derive(Clone, Debug)]
pub enum SinkerConfig {
    Dummy,

    Mysql {
        url: String,
        connection_auth: ConnectionAuthConfig,
        batch_size: usize,
        replace: bool,
        disable_foreign_key_checks: bool,
        // Specifies the transaction isolation level used for writes. The database default is used if not specified.
        // If ReadCommitted or ReadUncommitted is set, the target database must have BINLOG_FORMAT set to at least MIXED (ROW is recommended). Otherwise, write operations will fail.
        transaction_isolation: RdbTransactionIsolation,
    },

    Pg {
        url: String,
        connection_auth: ConnectionAuthConfig,
        batch_size: usize,
        replace: bool,
        disable_foreign_key_checks: bool,
    },

    Mssql {
        url: String,
        connection_auth: ConnectionAuthConfig,
        batch_size: usize,
        replace: bool,
        // todo: support disable_foreign_key_checks for MSSQL, currently not supported
    },

    Mongo {
        url: String,
        connection_auth: ConnectionAuthConfig,
        is_direct_connection: Option<bool>,
        app_name: String,
        batch_size: usize,
        require_shard_key_filter: bool,
    },

    MongoStruct {
        url: String,
        connection_auth: ConnectionAuthConfig,
        is_direct_connection: Option<bool>,
        app_name: String,
        conflict_policy: ConflictPolicyEnum,
    },

    MysqlStruct {
        url: String,
        connection_auth: ConnectionAuthConfig,
        conflict_policy: ConflictPolicyEnum,
    },

    PgStruct {
        url: String,
        connection_auth: ConnectionAuthConfig,
        conflict_policy: ConflictPolicyEnum,
    },

    MssqlStruct {
        url: String,
        connection_auth: ConnectionAuthConfig,
        conflict_policy: ConflictPolicyEnum,
    },

    Kafka {
        url: String,
        batch_size: usize,
        ack_timeout_secs: u64,
        required_acks: String,
        with_field_defs: bool,
    },

    Redis {
        url: String,
        connection_auth: ConnectionAuthConfig,
        batch_size: usize,
        method: RedisWriteMethod,
        force_rewrite_threshold_mb: u64,
        is_cluster: Option<bool>,
        ttl_tolerance_ms: u64,
    },

    RedisStatistic {
        statistic_type: String,
        data_size_threshold: usize,
        freq_threshold: i64,
        statistic_log_dir: String,
    },

    StarRocks {
        url: String,
        connection_auth: ConnectionAuthConfig,
        batch_size: usize,
        stream_load_url: String,
        hard_delete: bool,
    },

    DorisStruct {
        url: String,
        connection_auth: ConnectionAuthConfig,
        conflict_policy: ConflictPolicyEnum,
    },

    Doris {
        url: String,
        connection_auth: ConnectionAuthConfig,
        batch_size: usize,
        stream_load_url: String,
    },

    StarRocksStruct {
        url: String,
        connection_auth: ConnectionAuthConfig,
        conflict_policy: ConflictPolicyEnum,
    },

    ClickHouse {
        url: String,
        batch_size: usize,
    },

    ClickhouseStruct {
        url: String,
        conflict_policy: ConflictPolicyEnum,
        engine: String,
    },

    Sql {
        reverse: bool,
    },
}

#[derive(Clone, Debug, Hash)]
pub struct BasicSinkerConfig {
    pub sink_type: SinkType,
    pub db_type: DbType,
    pub url: String,
    pub connection_auth: ConnectionAuthConfig,
    pub batch_size: usize,
    pub max_connections: u32,
    pub connection_timeout_secs: u64,
    pub rate_limiter: RateLimiterConfig,
    // mongo special attrs
    pub app_name: Option<String>,
    pub is_direct_connection: Option<bool>,
    // redis special attrs
    pub is_cluster: Option<bool>,
}

impl Default for BasicSinkerConfig {
    fn default() -> Self {
        Self {
            sink_type: SinkType::default(),
            db_type: DbType::default(),
            url: String::new(),
            connection_auth: ConnectionAuthConfig::default(),
            batch_size: 0,
            max_connections: 10,
            connection_timeout_secs: 15,
            rate_limiter: RateLimiterConfig::default(),
            app_name: Some(APE_DTS.to_string()),
            is_direct_connection: None,
            is_cluster: None,
        }
    }
}
