mod dump;
mod stream;

use anyhow::bail;
use dt_common::error::DtError;
use dt_common::meta::redis::{
    rdb_value::{RdbValue, RedisHash},
    redis_entry::RedisEntry,
    redis_object::{RedisCmd, RedisString},
};
use dump::create_value_dump;

pub(crate) struct EntryRewriter;

impl EntryRewriter {
    fn command(name: &str, key: &RedisString) -> RedisCmd {
        let mut cmd = RedisCmd::new();
        cmd.add_str_arg(name);
        cmd.add_redis_arg(key);
        cmd
    }

    pub(crate) fn rewrite(entry: &mut RedisEntry, version: f32) -> anyhow::Result<()> {
        let Some(value) = entry.rdb_value.take() else {
            return Ok(());
        };
        let key = &entry.key;
        entry.cmd = match value {
            RdbValue::Del => Self::command("DEL", key),
            RdbValue::Metadata(_) => bail!(DtError::RedisCmdError(
                "Redis metadata cannot be written as a command".to_string(),
            )),
            RdbValue::Raw(raw) => {
                let mut cmd = Self::command("restore", key);
                cmd.add_str_arg("0");
                cmd.restore_expire_at_ms = entry.expire_at_ms.take();
                cmd.add_arg(create_value_dump(entry.value_type_byte, raw));
                if version >= 3.0 {
                    cmd.add_str_arg("replace");
                }
                cmd
            }
            RdbValue::String(value) => Self::with_args("set", key, [value]),
            RdbValue::List(value) => Self::with_args("rpush", key, [value]),
            RdbValue::Set(value) => Self::with_args("sadd", key, [value]),
            RdbValue::Zset(value) => Self::with_args("zadd", key, [value.score, value.member]),
            RdbValue::Hash(RedisHash::Field { field, value }) => {
                Self::with_args("hset", key, [field, value])
            }
            RdbValue::Hash(RedisHash::FieldExpire {
                field,
                expire_at_ms,
            }) => {
                let mut cmd = Self::command("hpexpireat", key);
                cmd.add_arg(expire_at_ms.bytes);
                cmd.add_str_arg("fields");
                cmd.add_str_arg("1");
                cmd.add_arg(field.bytes);
                cmd
            }
            RdbValue::Stream(event) => Self::stream(key, *event, version),
            RdbValue::ExpireAt(deadline) => {
                let mut cmd = Self::command("PEXPIREAT", key);
                cmd.add_arg(deadline.to_string().into_bytes());
                cmd
            }
        };
        Ok(())
    }

    fn with_args(
        name: &str,
        key: &RedisString,
        args: impl IntoIterator<Item = RedisString>,
    ) -> RedisCmd {
        let mut cmd = Self::command(name, key);
        cmd.args.extend(args.into_iter().map(|arg| arg.bytes));
        cmd
    }
}
