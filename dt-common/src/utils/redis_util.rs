use std::{collections::HashMap, str::FromStr, time::Duration};

use anyhow::{bail, Context};
use redis::{
    aio::MultiplexedConnection, AsyncConnectionConfig, Cmd, Connection, ConnectionLike,
    FromRedisValue, Value,
};
use regex::Regex;
use url::Url;

use crate::{
    config::{
        config_enums::DbType,
        connection_auth_config::ConnectionAuthConfig,
        ssl_config::{SslConfig, SslMode},
    },
    error::{DtError, DtOptionExt},
    log_info,
    meta::redis::{
        cluster_node::ClusterNode,
        command::{cmd_encoder::CmdEncoder, key_parser::KeyParser},
        redis_object::RedisCmd,
    },
};

pub struct RedisUtil {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedRedisConfig {
    pub url: String,
    pub ssl_config: SslConfig,
}

const SLOTS_COUNT: usize = 16384;

impl RedisUtil {
    pub async fn create_redis_conn(
        url: &str,
        connection_auth: &ConnectionAuthConfig,
    ) -> anyhow::Result<redis::Connection> {
        Self::create_redis_client(url, connection_auth)?
            .get_connection()
            .context("failed to connect to Redis")
    }

    fn create_redis_client(
        url: &str,
        connection_auth: &ConnectionAuthConfig,
    ) -> anyhow::Result<redis::Client> {
        let resolved = Self::resolve_connection_config(url, connection_auth)?;
        resolved
            .ssl_config
            .apply_redis(&resolved.url)
            .context("invalid Redis TLS configuration")
    }

    pub fn resolve_connection_config(
        url: &str,
        connection_auth: &ConnectionAuthConfig,
    ) -> anyhow::Result<ResolvedRedisConfig> {
        let final_url = ConnectionAuthConfig::merge_url_with_auth(url, connection_auth)?;
        let parsed = Url::parse(&final_url).context(DtError::DatabaseInvalidConfig(
            DbType::Redis,
            "invalid Redis connection URL".to_string(),
        ))?;

        let url_ssl_config = match parsed.scheme() {
            "redis" => SslConfig {
                ssl_mode: SslMode::Disable,
                ssl_ca_path: String::new(),
                ..SslConfig::default()
            },
            "rediss" => SslConfig {
                ssl_mode: SslMode::Require,
                ..SslConfig::default()
            },
            scheme => bail!(DtError::DatabaseInvalidConfig(
                DbType::Redis,
                format!("unsupported Redis URL scheme: {}", scheme)
            )),
        };

        let ssl_config = connection_auth
            .ssl_config()
            .cloned()
            .unwrap_or(url_ssl_config);
        let parsed = ssl_config.apply_redis_url(parsed)?;

        Ok(ResolvedRedisConfig {
            url: parsed.to_string(),
            ssl_config,
        })
    }

    pub fn replace_url_address(base_url: &str, host: &str, port: u16) -> anyhow::Result<String> {
        let mut url = Url::parse(base_url).context(DtError::DatabaseInvalidConfig(
            DbType::Redis,
            "invalid Redis connection URL".to_string(),
        ))?;
        url.set_host(Some(host)).map_err(|_| {
            DtError::DatabaseInvalidConfig(DbType::Redis, format!("invalid Redis host: {}", host))
        })?;
        url.set_port(Some(port)).map_err(|_| {
            DtError::DatabaseInvalidConfig(DbType::Redis, format!("invalid Redis port: {}", port))
        })?;
        Ok(url.to_string())
    }

    pub fn is_redis_cluster(conn: &mut Connection, is_cluster_option: Option<bool>) -> bool {
        if let Some(is_cluster_option) = is_cluster_option {
            is_cluster_option
        } else {
            Self::send_cmd(conn, &["INFO", "cluster"])
                .ok()
                .and_then(|value| Self::parse_result_as_string(value).ok())
                .is_some_and(|values| values.iter().any(|info| Self::is_cluster_info(info)))
        }
    }

    fn is_cluster_info(info: &str) -> bool {
        info.lines().any(|line| line.trim() == "cluster_enabled:1")
    }

    pub fn send_cmd(conn: &mut Connection, cmd: &[&str]) -> anyhow::Result<Value> {
        let cmd = RedisCmd::from_str_args(cmd);
        let packed_cmd = CmdEncoder::encode(&cmd);
        Ok(conn.req_packed_command(&packed_cmd)?)
    }

    pub fn get_cluster_master_nodes(
        conn: &mut redis::Connection,
    ) -> anyhow::Result<Vec<ClusterNode>> {
        let cmd = RedisCmd::from_str_args(&["cluster", "nodes"]);
        let value = conn.req_packed_command(&CmdEncoder::encode(&cmd))?;
        if let redis::Value::BulkString(data) = value {
            let nodes_str = String::from_utf8(data).context(DtError::RedisTopology(
                "the Redis CLUSTER NODES response could not be decoded".to_string(),
            ))?;
            Self::parse_cluster_master_nodes(&nodes_str)
        } else {
            bail! {DtError::RedisTopology(
                "Redis did not return CLUSTER NODES data".to_string(),
            )}
        }
    }

    pub fn get_slot_address_map(nodes: &[ClusterNode]) -> HashMap<u16, &'static str> {
        let mut slot_address_map = HashMap::new();
        for node in nodes.iter() {
            if !node.is_master {
                continue;
            }

            let address: &'static str = Box::leak(node.address.clone().into_boxed_str());
            for slot in node.slots.iter() {
                slot_address_map.insert(*slot, address);
            }
        }
        slot_address_map
    }

    pub fn get_redis_version(conn: &mut redis::Connection) -> anyhow::Result<f32> {
        let cmd = RedisCmd::from_str_args(&["INFO"]);
        let value = conn.req_packed_command(&CmdEncoder::encode(&cmd))?;
        if let redis::Value::BulkString(data) = value {
            let info = String::from_utf8(data).context(DtError::UnsupportedDatabaseVersion(
                DbType::Redis,
                "Redis INFO response is not valid UTF-8".to_string(),
            ))?;
            log_info!("redis INFO result: {}", info);
            let re = Regex::new(r"redis_version:(\S+)").context(DtError::DatabaseInvariant(
                DbType::Redis,
                "the Redis version matcher is invalid".to_string(),
            ))?;
            let cap = re
                .captures(&info)
                .or_dt_error(DtError::UnsupportedDatabaseVersion(
                    DbType::Redis,
                    "can not get redis version from the INFO response".to_string(),
                ))?;

            let version_str = cap[1].to_string();
            let tokens: Vec<&str> = version_str.split('.').collect();
            if tokens.is_empty() {
                bail! {DtError::UnsupportedDatabaseVersion(
                    DbType::Redis,
                    "can not get redis version by INFO".to_string(),
                )}
            }

            let mut version = tokens[0].to_string();
            if tokens.len() > 1 {
                version = format!("{}.{}", tokens[0], tokens[1]);
            }
            return f32::from_str(&version).context(DtError::UnsupportedDatabaseVersion(
                DbType::Redis,
                format!("Redis returned an invalid version: {version}"),
            ));
        }
        bail! {DtError::UnsupportedDatabaseVersion(
            DbType::Redis,
            "can not get redis version by INFO".to_string(),
        )}
    }

    pub fn parse_result_as_string(value: Value) -> anyhow::Result<Vec<String>> {
        let mut results = Vec::new();
        match value {
            Value::BulkString(data) => {
                results.push(String::from_utf8_lossy(&data).to_string());
            }

            Value::SimpleString(data) => {
                results.push(data);
            }

            Value::Array(data) | Value::Set(data) => {
                for i in data {
                    let sub_results = Self::parse_result_as_string(i)?;
                    results.extend_from_slice(&sub_results);
                }
            }

            Value::Int(data) => results.push(data.to_string()),

            Value::Double(data) => {
                results.push(format!("{}", data));
            }

            Value::Boolean(data) => {
                results.push(format!("{}", data));
            }

            Value::BigNumber(data) => {
                results.push(data.to_string());
            }

            _ => {
                bail! {DtError::RedisResultError(
                    format!("redis result type can not be parsed as string, value: {:?}", value),
                )}
            }
        }
        Ok(results)
    }

    fn get_slot_hash_tag_map() -> HashMap<u16, String> {
        let mut res: HashMap<u16, String> = HashMap::new();
        for i in 0.. {
            let key = i.to_string();
            let slot = KeyParser::calc_slot(key.as_bytes());
            //  0 to 16383
            if (slot as usize) < SLOTS_COUNT && !res.contains_key(&slot) {
                res.insert(slot, key);
            }
            if res.len() >= SLOTS_COUNT {
                break;
            }
        }
        res
    }

    fn parse_cluster_master_nodes(nodes_str: &str) -> anyhow::Result<Vec<ClusterNode>> {
        Ok(Self::parse_cluster_nodes(nodes_str)?
            .into_iter()
            .filter(|node| node.is_master)
            .collect())
    }

    fn parse_cluster_nodes(nodes_str: &str) -> anyhow::Result<Vec<ClusterNode>> {
        let mut all_slots_count = 0;
        let mut parsed_nodes = Vec::new();
        let all_slot_hash_tag_map = Self::get_slot_hash_tag_map();

        log_info!("cluster nodes: {}", nodes_str);
        // 5bafc7277da3038a8fbf01873179260351ed0a0a 172.28.0.13:6379@16379 master - 0 1712124938134 3 connected 12589-15758 15760-16383
        // 0e9d360631a20c27f629267bf3e01de8e8c4cbec 172.28.0.11:6379@16379 myself,master - 0 1712124940000 1 connected 1672-2267 2269-5460
        // 587ec020a7cd63397afe33d6e92ee975b4ab79a2 172.28.0.14:6379@16379 slave 5bafc7277da3038a8fbf01873179260351ed0a0a 0 1712124940213 3 connected
        for line in nodes_str.lines() {
            let line = line.trim();
            let words: Vec<&str> = line.split_whitespace().collect();

            if words.len() < 8 {
                bail! {DtError::RedisTopology(
                    format!("invalid cluster nodes line: {}", line),
                )}
            }

            let id = words[0].to_string();
            let master_id = words[3].to_string();
            let is_master = words[2].contains("master");

            let raw_address = words[1]
                .split('@')
                .next()
                .or_dt_error(DtError::RedisTopology(format!(
                    "Redis cluster node has an invalid address: {}",
                    words[1]
                )))?;
            let (host, port) = raw_address
                .rsplit_once(':')
                .or_dt_error(DtError::RedisTopology(format!(
                    "Redis cluster node has an invalid address: {raw_address}"
                )))?;
            let host = host.trim_matches(['[', ']']).to_string();
            if host.is_empty() || port.is_empty() {
                return Err(DtError::RedisTopology(format!(
                    "Redis cluster node has an invalid address: {raw_address}"
                ))
                .into());
            }
            let port = port.to_string();
            let address = if host.contains(':') {
                format!("[{}]:{}", host, port)
            } else {
                format!("{}:{}", host, port)
            };

            let mut node = ClusterNode {
                is_master,
                id,
                master_id,
                port,
                host,
                address,
                slots: Vec::new(),
                slot_hash_tag_map: HashMap::new(),
            };

            if !is_master {
                parsed_nodes.push(node);
                continue;
            }

            if words.len() < 9 {
                log::warn!(
                    "the current master node does not hold any slots. address=[{}]",
                    node.address
                );
                parsed_nodes.push(node);
                continue;
            }

            let mut slots = Vec::new();
            for word in words.iter().skip(8) {
                if word.starts_with('[') {
                    break;
                }

                let range: Vec<&str> = word.split('-').collect();
                let (start, end) = if range.len() > 1 {
                    (
                        range[0]
                            .parse::<u16>()
                            .context(DtError::RedisTopology(format!(
                                "Redis cluster returned an invalid slot range: {word}"
                            )))?,
                        range[1]
                            .parse::<u16>()
                            .context(DtError::RedisTopology(format!(
                                "Redis cluster returned an invalid slot range: {word}"
                            )))?,
                    )
                } else {
                    let slot_num = word.parse::<u16>().context(DtError::RedisTopology(format!(
                        "Redis cluster returned an invalid slot: {word}"
                    )))?;
                    (slot_num, slot_num)
                };

                if start > end || end as usize >= SLOTS_COUNT {
                    return Err(DtError::RedisTopology(format!(
                        "Redis cluster returned an invalid slot range: {word}"
                    ))
                    .into());
                }

                for j in start..=end {
                    slots.push(j);
                }
            }

            all_slots_count += slots.len();
            if !slots.is_empty() {
                let mut node_slot_hash_tag_map = HashMap::with_capacity(slots.len());
                for i in slots.iter() {
                    let hash_tag = all_slot_hash_tag_map.get(i).cloned().or_dt_error(
                        DtError::DatabaseInvariant(
                            DbType::Redis,
                            format!("Redis slot {i} has no generated hash tag"),
                        ),
                    )?;
                    node_slot_hash_tag_map.insert(*i, hash_tag);
                }
                node.slot_hash_tag_map = node_slot_hash_tag_map;
            }
            node.slots = slots;
            parsed_nodes.push(node);
        }

        if all_slots_count != SLOTS_COUNT {
            bail! {DtError::RedisTopology(
                format!(
                    "Redis cluster reports {all_slots_count} assigned slots; expected {SLOTS_COUNT}"
                ),
            )}
        } else {
            Ok(parsed_nodes)
        }
    }
}

struct RedisEndpointNode {
    id: String,
    conn: MultiplexedConnection,
    db: i64,
}

pub struct RedisEndpoint {
    nodes: Vec<RedisEndpointNode>,
    slots: Vec<usize>,
}

impl RedisEndpoint {
    pub async fn new(
        url: &str,
        auth: &ConnectionAuthConfig,
        is_cluster: Option<bool>,
    ) -> anyhow::Result<Self> {
        let mut seed = Self::connect(url, auth).await?;
        let cluster = match is_cluster {
            Some(cluster) => cluster,
            None => {
                let info: String = redis::cmd("INFO")
                    .arg("cluster")
                    .query_async(&mut seed)
                    .await
                    .context("failed to read Redis cluster configuration")?;
                RedisUtil::is_cluster_info(&info)
            }
        };
        if !cluster {
            // Start with DB 0 even when the URL specifies a different database.
            redis::cmd("SELECT")
                .arg(0)
                .query_async::<()>(&mut seed)
                .await?;
            return Ok(Self {
                nodes: vec![RedisEndpointNode {
                    id: String::new(),
                    conn: seed,
                    db: 0,
                }],
                slots: Vec::new(),
            });
        }

        let topology: String = redis::cmd("CLUSTER")
            .arg("NODES")
            .query_async(&mut seed)
            .await
            .context("failed to read Redis master topology")?;
        let mut masters = RedisUtil::parse_cluster_master_nodes(&topology)?;
        masters.sort_by(|a, b| a.address.cmp(&b.address));
        let mut slots = vec![usize::MAX; SLOTS_COUNT];
        let mut nodes = Vec::with_capacity(masters.len());
        for master in masters {
            for slot in master.slots {
                let destination = &mut slots[usize::from(slot)];
                anyhow::ensure!(
                    *destination == usize::MAX,
                    "Redis slot has multiple masters"
                );
                *destination = nodes.len();
            }
            let url = RedisUtil::replace_url_address(url, &master.host, master.port.parse()?)?;
            nodes.push(RedisEndpointNode {
                id: master.address,
                conn: Self::connect(&url, auth).await?,
                db: 0,
            });
        }
        anyhow::ensure!(
            !nodes.is_empty() && !slots.contains(&usize::MAX),
            "Redis master topology does not cover every slot"
        );
        Ok(Self { nodes, slots })
    }

    async fn connect(
        url: &str,
        auth: &ConnectionAuthConfig,
    ) -> anyhow::Result<MultiplexedConnection> {
        RedisUtil::create_redis_client(url, auth)?
            .get_multiplexed_async_connection_with_config(
                &AsyncConnectionConfig::new()
                    .set_connection_timeout(Duration::from_secs(30))
                    .set_response_timeout(Duration::from_secs(30)),
            )
            .await
            .context("failed to connect to Redis endpoint")
    }

    pub fn is_cluster(&self) -> bool {
        !self.slots.is_empty()
    }

    pub fn node_ids(&self) -> Vec<String> {
        self.nodes.iter().map(|node| node.id.clone()).collect()
    }

    pub async fn query<T: FromRedisValue>(
        &mut self,
        db: i64,
        key: &[u8],
        cmd: &Cmd,
    ) -> anyhow::Result<T> {
        cmd.query_async(self.connection(db, key).await?)
            .await
            .context("Redis query failed")
    }

    pub async fn pipeline<T: FromRedisValue>(
        &mut self,
        db: i64,
        key: &[u8],
        pipeline: &redis::Pipeline,
    ) -> anyhow::Result<T> {
        pipeline
            .query_async(self.connection(db, key).await?)
            .await
            .context("Redis pipeline query failed")
    }

    async fn connection(
        &mut self,
        db: i64,
        key: &[u8],
    ) -> anyhow::Result<&mut MultiplexedConnection> {
        if db < 0 || (self.is_cluster() && db != 0) {
            bail!("invalid logical database for Redis endpoint: {db}");
        }
        let index = if self.is_cluster() {
            self.slots[usize::from(KeyParser::calc_slot(key))]
        } else {
            0
        };
        let node = self
            .nodes
            .get_mut(index)
            .context("missing Redis master connection")?;
        if node.db != db {
            redis::cmd("SELECT")
                .arg(db)
                .query_async::<()>(&mut node.conn)
                .await
                .context("failed to select Redis database")?;
            node.db = db;
        }
        Ok(&mut node.conn)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ssl_config::SslConfig;

    fn ssl_auth(ssl_mode: SslMode) -> ConnectionAuthConfig {
        ssl_auth_with_ca(ssl_mode, "")
    }

    fn ssl_auth_with_ca(ssl_mode: SslMode, ssl_ca_path: &str) -> ConnectionAuthConfig {
        ConnectionAuthConfig::BasicSsl {
            username: None,
            password: None,
            ssl_config: SslConfig {
                ssl_mode,
                ssl_ca_path: ssl_ca_path.to_string(),
                ..SslConfig::default()
            },
        }
    }

    enum ResolveExpectation {
        Resolved {
            scheme: &'static str,
            fragment: Option<&'static str>,
            query: Option<&'static str>,
            ssl_mode: SslMode,
            ssl_ca_path: &'static str,
        },
        Error(&'static str),
    }

    struct ResolveCase {
        name: &'static str,
        url: &'static str,
        auth: ConnectionAuthConfig,
        expected: ResolveExpectation,
    }

    #[test]
    fn resolve_connection_config_table() {
        let cases = [
            ResolveCase {
                name: "plain URL uses plaintext",
                url: "redis://:secret@localhost:6379/2",
                auth: ConnectionAuthConfig::NoAuth,
                expected: ResolveExpectation::Resolved {
                    scheme: "redis",
                    fragment: None,
                    query: None,
                    ssl_mode: SslMode::Disable,
                    ssl_ca_path: "",
                },
            },
            ResolveCase {
                name: "rediss URL enables insecure TLS",
                url: "rediss://:secret@localhost:6380/2",
                auth: ConnectionAuthConfig::NoAuth,
                expected: ResolveExpectation::Resolved {
                    scheme: "rediss",
                    fragment: Some("insecure"),
                    query: None,
                    ssl_mode: SslMode::Require,
                    ssl_ca_path: "",
                },
            },
            ResolveCase {
                name: "existing insecure fragment is preserved",
                url: "rediss://:secret@localhost:6380/2#insecure",
                auth: ConnectionAuthConfig::NoAuth,
                expected: ResolveExpectation::Resolved {
                    scheme: "rediss",
                    fragment: Some("insecure"),
                    query: None,
                    ssl_mode: SslMode::Require,
                    ssl_ca_path: "",
                },
            },
            ResolveCase {
                name: "require overrides redis URL",
                url: "redis://localhost:6379/0?protocol=resp2",
                auth: ssl_auth(SslMode::Require),
                expected: ResolveExpectation::Resolved {
                    scheme: "rediss",
                    fragment: Some("insecure"),
                    query: Some("protocol=resp2"),
                    ssl_mode: SslMode::Require,
                    ssl_ca_path: "",
                },
            },
            ResolveCase {
                name: "disable overrides rediss URL",
                url: "rediss://localhost:6379/0#insecure",
                auth: ssl_auth(SslMode::Disable),
                expected: ResolveExpectation::Resolved {
                    scheme: "redis",
                    fragment: None,
                    query: None,
                    ssl_mode: SslMode::Disable,
                    ssl_ca_path: "",
                },
            },
            ResolveCase {
                name: "verify_ca enables secure TLS and keeps CA path",
                url: "redis://127.0.0.1:6379/0?protocol=resp2",
                auth: ssl_auth_with_ca(SslMode::VerifyCa, "/tmp/redis-ca.pem"),
                expected: ResolveExpectation::Resolved {
                    scheme: "rediss",
                    fragment: None,
                    query: Some("protocol=resp2"),
                    ssl_mode: SslMode::VerifyCa,
                    ssl_ca_path: "/tmp/redis-ca.pem",
                },
            },
            ResolveCase {
                name: "verify_ca requires a CA path",
                url: "redis://localhost:6379",
                auth: ssl_auth(SslMode::VerifyCa),
                expected: ResolveExpectation::Error("ssl_ca_path is required"),
            },
            ResolveCase {
                name: "verify_ca overrides insecure URL",
                url: "rediss://localhost:6379/0#insecure",
                auth: ssl_auth_with_ca(SslMode::VerifyCa, "/tmp/redis-ca.pem"),
                expected: ResolveExpectation::Resolved {
                    scheme: "rediss",
                    fragment: None,
                    query: None,
                    ssl_mode: SslMode::VerifyCa,
                    ssl_ca_path: "/tmp/redis-ca.pem",
                },
            },
            ResolveCase {
                name: "verify_full overrides insecure URL",
                url: "rediss://localhost:6379/0#insecure",
                auth: ssl_auth_with_ca(SslMode::VerifyFull, "/tmp/redis-ca.pem"),
                expected: ResolveExpectation::Resolved {
                    scheme: "rediss",
                    fragment: None,
                    query: None,
                    ssl_mode: SslMode::VerifyFull,
                    ssl_ca_path: "/tmp/redis-ca.pem",
                },
            },
            ResolveCase {
                name: "verify_full requires a CA path",
                url: "redis://localhost:6379",
                auth: ssl_auth(SslMode::VerifyFull),
                expected: ResolveExpectation::Error("ssl_ca_path is required"),
            },
            ResolveCase {
                name: "unknown scheme is rejected",
                url: "https://localhost:6379",
                auth: ConnectionAuthConfig::NoAuth,
                expected: ResolveExpectation::Error("unsupported Redis URL scheme"),
            },
            ResolveCase {
                name: "unknown fragment is rejected",
                url: "rediss://localhost:6379#unknown",
                auth: ConnectionAuthConfig::NoAuth,
                expected: ResolveExpectation::Error("unsupported Redis URL fragment"),
            },
        ];

        for case in cases {
            let result = RedisUtil::resolve_connection_config(case.url, &case.auth);
            match case.expected {
                ResolveExpectation::Resolved {
                    scheme,
                    fragment,
                    query,
                    ssl_mode,
                    ssl_ca_path,
                } => {
                    let resolved = result.unwrap_or_else(|error| {
                        panic!(
                            "case [{}] returned an unexpected error: {}",
                            case.name, error
                        )
                    });
                    let resolved_url = Url::parse(&resolved.url).unwrap_or_else(|error| {
                        panic!(
                            "case [{}] returned an invalid URL [{}]: {}",
                            case.name, resolved.url, error
                        )
                    });
                    assert_eq!(resolved_url.scheme(), scheme, "case [{}]", case.name);
                    assert_eq!(resolved_url.fragment(), fragment, "case [{}]", case.name);
                    assert_eq!(resolved_url.query(), query, "case [{}]", case.name);
                    assert_eq!(
                        resolved.ssl_config.ssl_mode, ssl_mode,
                        "case [{}]",
                        case.name
                    );
                    assert_eq!(
                        resolved.ssl_config.ssl_ca_path, ssl_ca_path,
                        "case [{}]",
                        case.name
                    );
                }
                ResolveExpectation::Error(expected) => {
                    let error = result.unwrap_err();
                    assert!(
                        error.to_string().contains(expected),
                        "case [{}], error: {}",
                        case.name,
                        error
                    );
                }
            }
        }
    }

    #[test]
    fn replace_url_address_preserves_tls_and_auth() {
        let url = RedisUtil::replace_url_address(
            "rediss://user:secret@seed:6379/3#insecure",
            "redis-node",
            6380,
        )
        .unwrap();
        assert_eq!(url, "rediss://user:secret@redis-node:6380/3#insecure");
    }

    #[test]
    fn test_parse_cluster_nodes() {
        let cluster_nodes = r#"09596be5c2150ad93c51fdca1ff9116d1077e042 172.28.0.17:6379@16379 master - 0 1711678515085 7 connected 0-1671 2268 5461-7127 8620 10923-12588 15759
        0e9d360631a20c27f629267bf3e01de8e8c4cbec 172.28.0.11:6379@16379 myself,master - 0 1711678514000 1 connected 1672-2267 2269-5460
        5bafc7277da3038a8fbf01873179260351ed0a0a 172.28.0.13:6379@16379 master - 0 1711678515180 3 connected 12589-15758 15760-16383
        c02d3f6210367e1b7bbfd131b5c2269520ef4f73 172.28.0.12:6379@16379 master - 0 1711678514044 2 connected 7128-8619 8621-10922
        66e84ed6d7f28971cdf59d530c490561c64dda61 172.28.0.16:6379@16379 slave c02d3f6210367e1b7bbfd131b5c2269520ef4f73 0 1711678514561 2 connected
        7dd62287c3543b076551b7412cd7425f8251809d 172.28.0.18:6379@16379 slave 09596be5c2150ad93c51fdca1ff9116d1077e042 0 1711678514000 7 connected
        76d90b851f7692358d9a01d783cf64c1ac673ef5 172.28.0.15:6379@16379 slave 0e9d360631a20c27f629267bf3e01de8e8c4cbec 0 1711678514562 1 connected
        587ec020a7cd63397afe33d6e92ee975b4ab79a2 172.28.0.14:6379@16379 slave 5bafc7277da3038a8fbf01873179260351ed0a0a 0 1711678514562 3 connected"#;
        let nodes = RedisUtil::parse_cluster_nodes(cluster_nodes).unwrap();

        assert_eq!(nodes.len(), 8);

        assert_eq!(nodes[0].slots.len(), 5008);
        assert_eq!(nodes[1].slots.len(), 3788);
        assert_eq!(nodes[2].slots.len(), 3794);
        assert_eq!(nodes[3].slots.len(), 3794);

        assert!(nodes[0].slots.contains(&0));
        assert!(nodes[0].slots.contains(&1671));
        assert!(nodes[0].slots.contains(&15759));

        assert!(nodes[1].slots.contains(&1672));
        assert!(nodes[1].slots.contains(&2267));
        assert!(nodes[1].slots.contains(&2269));
        assert!(nodes[1].slots.contains(&5460));

        assert!(nodes[0].is_master);
        assert!(nodes[1].is_master);
        assert!(!nodes[4].is_master);
    }
}
