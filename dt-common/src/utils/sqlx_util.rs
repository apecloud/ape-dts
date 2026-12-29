use std::{str::FromStr, time::Duration};

use sqlx::{mysql::MySqlConnectOptions, postgres::PgConnectOptions, ConnectOptions, TcpKeepalive};
use url::Url;

pub struct SqlxUtil {}

impl SqlxUtil {
    pub fn mysql_connect_options(url: &str) -> anyhow::Result<MySqlConnectOptions> {
        let options = MySqlConnectOptions::from_str(url)?;
        Ok(options.tcp_keepalive(Self::tcp_keepalive(TcpKeepalive::new())))
    }

    pub fn pg_connect_options(url: &str) -> anyhow::Result<PgConnectOptions> {
        let url = Url::parse(url)?;
        let options = PgConnectOptions::from_url(&url)?;
        // SQLx returns None for both an absent setting and an explicit keepalives=0.
        let keepalive = match options.get_tcp_keepalive() {
            Some(keepalive) => *keepalive,
            None if url.query_pairs().any(|(key, _)| key == "keepalives") => return Ok(options),
            None => TcpKeepalive::new(),
        };
        Ok(options.tcp_keepalive(Self::tcp_keepalive(keepalive)))
    }

    fn tcp_keepalive(config: TcpKeepalive) -> TcpKeepalive {
        config
            .with_idle(config.idle().unwrap_or(Duration::from_secs(90)))
            .with_interval(config.interval().unwrap_or(Duration::from_secs(75)))
            .with_retries(config.retries().unwrap_or(9))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sqlx_tcp_keepalive() {
        let mysql = SqlxUtil::mysql_connect_options("mysql://localhost/db").unwrap();
        let pg = SqlxUtil::pg_connect_options("postgres://localhost/db").unwrap();
        for keepalive in [mysql.get_tcp_keepalive(), pg.get_tcp_keepalive()] {
            let keepalive = keepalive.unwrap();
            assert_eq!(keepalive.idle(), Some(Duration::from_secs(90)));
            assert_eq!(keepalive.interval(), Some(Duration::from_secs(75)));
            assert_eq!(keepalive.retries(), Some(9));
        }
    }

    #[test]
    fn test_pg_tcp_keepalive_overrides() {
        for (params, idle, interval, retries) in [
            ("keepalives=1", 90, 75, 9),
            ("keepalives_interval=20", 90, 20, 9),
            ("keepalives_idle=30&keepalives_count=3", 30, 75, 3),
        ] {
            let options =
                SqlxUtil::pg_connect_options(&format!("postgres://localhost/db?{params}")).unwrap();
            let keepalive = options.get_tcp_keepalive().unwrap();
            assert_eq!(keepalive.idle(), Some(Duration::from_secs(idle)));
            assert_eq!(keepalive.interval(), Some(Duration::from_secs(interval)));
            assert_eq!(keepalive.retries(), Some(retries));
        }

        let options = SqlxUtil::pg_connect_options("postgres://localhost/db?keepalives=0").unwrap();
        assert!(options.get_tcp_keepalive().is_none());
    }
}
