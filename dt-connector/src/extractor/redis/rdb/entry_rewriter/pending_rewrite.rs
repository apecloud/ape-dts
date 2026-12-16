use std::{mem, vec::IntoIter};

use dt_common::meta::redis::{
    redis_entry::RedisEntry,
    redis_object::{RedisCmd, RedisString},
};

use super::elements::BufferedElements;
use crate::extractor::redis::rdb::{
    entry_parser::{HashParser, ListParser, SetParser, ZsetParser},
    reader::RdbReader,
};

pub(super) enum RewriteSource {
    String(Option<RedisString>),
    List(BufferedElements<ListParser>),
    Set(BufferedElements<SetParser>),
    Zset(BufferedElements<ZsetParser>),
    Hash(BufferedElements<HashParser>),
    Stream(IntoIter<RedisCmd>),
}

pub(crate) struct PendingRewrite {
    db_id: i64,
    key: RedisString,
    expire_at_ms: Option<i64>,
    value_type_byte: u8,
    source: RewriteSource,
    pending_cmd: Option<RedisCmd>,
}

impl PendingRewrite {
    pub(super) fn new(entry: &mut RedisEntry, source: RewriteSource) -> Self {
        let pending_cmd = (!matches!(source, RewriteSource::String(_)))
            .then(|| Self::command("DEL", &entry.key, []));
        Self {
            db_id: entry.db_id,
            key: mem::replace(&mut entry.key, RedisString::new()),
            value_type_byte: entry.value_type_byte,
            expire_at_ms: entry.expire_at_ms,
            source,
            pending_cmd,
        }
    }

    fn command(
        name: &str,
        key: &RedisString,
        args: impl IntoIterator<Item = RedisString>,
    ) -> RedisCmd {
        let mut cmd = RedisCmd::new();
        cmd.add_str_arg(name);
        cmd.add_redis_arg(key);
        for arg in args {
            cmd.add_arg(arg.bytes);
        }
        cmd
    }

    async fn next_cmd(&mut self, reader: &mut RdbReader<'_>) -> anyhow::Result<Option<RedisCmd>> {
        let key = &self.key;
        if let Some(cmd) = self.pending_cmd.take() {
            return Ok(Some(cmd));
        }

        Ok(match &mut self.source {
            RewriteSource::String(value) => value.take().map(|v| Self::command("set", key, [v])),
            RewriteSource::List(list) => list
                .next_elem(reader)
                .await?
                .map(|v| Self::command("rpush", key, [v])),
            RewriteSource::Set(set) => set
                .next_elem(reader)
                .await?
                .map(|v| Self::command("sadd", key, [v])),
            RewriteSource::Zset(set) => set
                .next_elem(reader)
                .await?
                .map(|v| Self::command("zadd", key, [v.score, v.member])),
            RewriteSource::Hash(hash) => {
                let Some((field, (value, ttl))) = hash.next_elem(reader).await? else {
                    return Ok(None);
                };
                self.pending_cmd = ttl.map(|ttl| {
                    Self::command(
                        "hpexpireat",
                        key,
                        [
                            ttl,
                            RedisString::from("fields".to_string()),
                            RedisString::from("1".to_string()),
                            field.clone(),
                        ],
                    )
                });
                Some(Self::command("hset", key, [field, value]))
            }
            RewriteSource::Stream(cmds) => cmds.next(),
        })
    }

    pub(crate) async fn next(
        &mut self,
        reader: &mut RdbReader<'_>,
    ) -> anyhow::Result<Option<RedisEntry>> {
        let mut entry = RedisEntry::new();
        entry.is_base = true;
        entry.db_id = self.db_id;
        entry.value_type_byte = self.value_type_byte;
        entry.expire_at_ms = self.expire_at_ms;
        if let Some(cmd) = self.next_cmd(reader).await? {
            entry.key = self.key.clone();
            entry.cmd = cmd;
        } else if let Some(deadline) = self.expire_at_ms.take() {
            entry.key = mem::replace(&mut self.key, RedisString::new());
            entry.cmd = Self::command(
                "PEXPIREAT",
                &entry.key,
                [RedisString::from(deadline.to_string())],
            );
        } else {
            return Ok(None);
        }
        Ok(Some(entry))
    }
}
