use anyhow::bail;
use dt_common::error::DtError;
use dt_common::meta::redis::{
    redis_entry::RedisEntry, redis_object::RedisCmd, redis_write_method::RedisWriteMethod,
};

use super::{
    dump::{create_value_dump, DUMP_OVERHEAD},
    elements::BufferedElements,
    pending_rewrite::{PendingRewrite, RewriteSource},
};
use crate::extractor::redis::rdb::{
    entry_parser::EntryParser,
    rdb_types::{
        RDB_TYPE_HASH_LISTPACK_EX, RDB_TYPE_HASH_LISTPACK_EX_PRE_GA, RDB_TYPE_HASH_METADATA,
        RDB_TYPE_HASH_METADATA_PRE_GA, RDB_TYPE_MODULE, RDB_TYPE_MODULE_2,
        RDB_TYPE_STREAM_LISTPACKS, RDB_TYPE_STREAM_LISTPACKS_2, RDB_TYPE_STREAM_LISTPACKS_3,
        RDB_TYPE_STREAM_LISTPACKS_4,
    },
    reader::RdbReader,
};

#[derive(Clone, Copy)]
pub struct EntryRewriter {
    threshold: usize,
    target_version: f32,
}

impl EntryRewriter {
    pub fn new(
        method: RedisWriteMethod,
        force_rewrite_threshold_mb: u64,
        target_version: f32,
    ) -> Self {
        let threshold = match method {
            RedisWriteMethod::Rewrite => 0,
            RedisWriteMethod::Restore if force_rewrite_threshold_mb == 0 => usize::MAX,
            RedisWriteMethod::Restore => {
                usize::try_from(force_rewrite_threshold_mb.saturating_mul(1_000_000))
                    .unwrap_or(usize::MAX)
                    .saturating_sub(DUMP_OVERHEAD)
            }
        };
        Self {
            threshold,
            target_version,
        }
    }

    // Keep the full encoding when metadata can require RESTORE even above the threshold.
    pub(crate) fn raw_limit(&self, type_byte: u8) -> usize {
        match type_byte {
            RDB_TYPE_MODULE
            | RDB_TYPE_MODULE_2
            | RDB_TYPE_STREAM_LISTPACKS
            | RDB_TYPE_STREAM_LISTPACKS_2
            | RDB_TYPE_STREAM_LISTPACKS_3
            | RDB_TYPE_STREAM_LISTPACKS_4 => usize::MAX,
            RDB_TYPE_HASH_METADATA
            | RDB_TYPE_HASH_METADATA_PRE_GA
            | RDB_TYPE_HASH_LISTPACK_EX
            | RDB_TYPE_HASH_LISTPACK_EX_PRE_GA
                if self.target_version < 7.4 =>
            {
                usize::MAX
            }
            _ => self.threshold,
        }
    }

    pub(crate) async fn rewrite(
        &self,
        parser: EntryParser,
        reader: &mut RdbReader<'_>,
        start: usize,
        entry: &mut RedisEntry,
    ) -> anyhow::Result<Option<PendingRewrite>> {
        let source = match parser {
            EntryParser::List(parser) => RewriteSource::List(
                BufferedElements::read_prefix(parser, reader, self.threshold).await?,
            ),
            EntryParser::Set(parser) => RewriteSource::Set(
                BufferedElements::read_prefix(parser, reader, self.threshold).await?,
            ),
            EntryParser::Zset(parser) => RewriteSource::Zset(
                BufferedElements::read_prefix(parser, reader, self.threshold).await?,
            ),
            EntryParser::Hash(parser) => {
                let fields = BufferedElements::read_prefix(parser, reader, self.threshold).await?;
                if self.target_version < 7.4
                    && fields.buffered().iter().any(|(_, (_, ttl))| ttl.is_some())
                {
                    return Ok(None);
                }
                RewriteSource::Hash(fields)
            }
            EntryParser::String(obj) => RewriteSource::String(Some(obj.value)),
            EntryParser::Stream(obj)
                if obj
                    .min_rewrite_version
                    .is_some_and(|min| self.target_version >= min) =>
            {
                RewriteSource::Stream(obj.cmds.into_iter())
            }
            EntryParser::Stream(_) | EntryParser::Module(_) => return Ok(None),
        };
        if reader.position - start < self.threshold {
            return Ok(None);
        }
        Ok(Some(PendingRewrite::new(entry, source)))
    }

    pub(crate) fn restore(&self, entry: &mut RedisEntry, raw: Vec<u8>) -> anyhow::Result<()> {
        if raw.is_empty() {
            bail!(DtError::RedisCmdError(
                "RESTORE requires an encoded Redis value".to_string()
            ));
        }
        let value = create_value_dump(entry.value_type_byte, raw);
        let mut cmd = RedisCmd::new();
        cmd.add_str_arg("restore");
        cmd.add_redis_arg(&entry.key);
        cmd.add_str_arg("0");
        cmd.restore_expire_at_ms = entry.expire_at_ms.take();
        cmd.add_arg(value);
        if self.target_version >= 3.0 {
            cmd.add_str_arg("replace");
        }
        entry.cmd = cmd;
        Ok(())
    }
}
