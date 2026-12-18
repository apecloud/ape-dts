use std::collections::{HashMap, HashSet};

use anyhow::Context;
use dt_common::{
    log_info,
    meta::redis::{
        redis_entry::RedisEntry,
        redis_object::{RedisCmd, RedisString},
    },
};

#[derive(Default)]
pub struct CmdExpiration {
    skipped_keys: HashMap<i64, HashSet<RedisString>>,
}

impl CmdExpiration {
    // Decide once at DEL or SET. A sequence that started must reach PEXPIREAT,
    // even if it expires while other keys or batches are being written.
    pub(super) fn should_skip(&mut self, entry: &RedisEntry) -> bool {
        let Some(deadline) = entry.expire_at_ms else {
            return false;
        };
        match entry.cmd.args.first().map(Vec::as_slice) {
            Some(b"DEL" | b"set") if deadline <= chrono::Utc::now().timestamp_millis() => {
                self.skipped_keys
                    .entry(entry.db_id)
                    .or_default()
                    .insert(entry.key.clone());
                true
            }
            Some(b"PEXPIREAT") => {
                let Some(keys) = self.skipped_keys.get_mut(&entry.db_id) else {
                    return false;
                };
                let skipped = keys.remove(&entry.key);
                if keys.is_empty() {
                    self.skipped_keys.remove(&entry.db_id);
                }
                skipped
            }
            _ => self
                .skipped_keys
                .get(&entry.db_id)
                .is_some_and(|keys| keys.contains(&entry.key)),
        }
    }

    /// Resolve the relative TTL at flush time only for commands carrying a deadline.
    pub(super) fn prepare_restore_ttl(cmd: &mut RedisCmd) -> anyhow::Result<bool> {
        let Some(deadline) = cmd.restore_expire_at_ms else {
            return Ok(true);
        };
        let now_ms = chrono::Utc::now().timestamp_millis();
        let remaining = deadline.saturating_sub(now_ms);
        if remaining <= 0 {
            let key = cmd
                .args
                .get(1)
                .context("Redis RESTORE command has no key")?;
            log_info!(
                "skip expired Redis RESTORE: key_hex={}, expire_at_ms={}, now_ms={}",
                hex::encode(key),
                deadline,
                now_ms
            );
            return Ok(false);
        }
        *cmd.args
            .get_mut(2)
            .context("Redis RESTORE command has no TTL")? = remaining.to_string().into_bytes();
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrite_expiration_is_decided_once_per_key() {
        let mut expiration = CmdExpiration::default();
        for (db, key, cmd, deadline, skip) in [
            (0, "k", "DEL", 0, true),
            (1, "k", "DEL", i64::MAX, false),
            (0, "s", "set", 0, true),
            (0, "k", "rpush", 0, true),
            (1, "k", "rpush", 0, false),
            (1, "k", "PEXPIREAT", 0, false),
            (0, "k", "PEXPIREAT", 0, true),
            (0, "k", "DEL", i64::MAX, false),
            (0, "s", "PEXPIREAT", 0, true),
        ] {
            let mut entry = RedisEntry::new();
            entry.db_id = db;
            entry.key = RedisString::from(key.to_owned());
            entry.cmd = RedisCmd::from_str_args(&[cmd, key]);
            entry.expire_at_ms = Some(deadline);
            assert_eq!(expiration.should_skip(&entry), skip, "{db} {key} {cmd}");
        }
        assert!(expiration.skipped_keys.is_empty());
    }

    #[test]
    fn commands_without_deadlines_leave_skipped_keys_unchanged() {
        let mut expiration = CmdExpiration::default();
        let mut entry = RedisEntry::new();
        entry.key = RedisString::from(vec![0xff, 0]);
        entry.cmd = RedisCmd::from_args(vec![b"DEL".to_vec(), entry.key.bytes.clone()]);
        entry.expire_at_ms = Some(0);
        assert!(expiration.should_skip(&entry));

        entry.expire_at_ms = None;
        assert!(!expiration.should_skip(&entry));
        entry.cmd = RedisCmd::from_args(vec![
            b"PEXPIREAT".to_vec(),
            entry.key.bytes.clone(),
            b"1".to_vec(),
        ]);
        assert!(!expiration.should_skip(&entry));
        entry.expire_at_ms = Some(0);
        assert!(expiration.should_skip(&entry));
        assert!(expiration.skipped_keys.is_empty());
    }

    #[test]
    fn only_snapshot_restore_uses_remaining_ttl_at_flush() {
        let mut cmd = RedisCmd::from_str_args(&["restore", "k", "0", "data"]);
        assert!(CmdExpiration::prepare_restore_ttl(&mut cmd).unwrap());
        assert_eq!(cmd.args[2], b"0");
        let deadline = chrono::Utc::now().timestamp_millis() + 60_000;
        cmd.restore_expire_at_ms = Some(deadline);
        assert!(CmdExpiration::prepare_restore_ttl(&mut cmd).unwrap());
        let remaining = cmd.get_str_arg(2).parse::<i64>().unwrap();
        assert!((deadline - chrono::Utc::now().timestamp_millis()..=60_000).contains(&remaining));
        cmd.restore_expire_at_ms = Some(0);
        assert!(!CmdExpiration::prepare_restore_ttl(&mut cmd).unwrap());
    }
}
