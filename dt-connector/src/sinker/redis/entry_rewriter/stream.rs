use dt_common::meta::redis::{
    rdb_value::RedisStream,
    redis_object::{RedisCmd, RedisString},
};

use super::EntryRewriter;

impl EntryRewriter {
    pub(super) fn stream(key: &RedisString, event: RedisStream, version: f32) -> RedisCmd {
        match event {
            RedisStream::Entry { id, fields } => {
                let mut cmd = Self::command("xadd", key);
                cmd.add_arg(id.into_bytes());
                cmd.args.extend(fields);
                cmd
            }
            RedisStream::Empty { last_id } => {
                // MAXLEN 0 creates the stream without retaining the synthetic entry.
                let mut cmd = Self::command("XADD", key);
                cmd.add_str_arg("MAXLEN");
                cmd.add_str_arg("0");
                cmd.add_arg(last_id.into_bytes());
                cmd.add_str_arg("x");
                cmd.add_str_arg("y");
                cmd
            }
            RedisStream::SetId { last_id, history } => {
                let mut cmd = Self::command("XSETID", key);
                cmd.add_arg(last_id.into_bytes());
                if let Some((added, deleted_id)) = history {
                    cmd.add_str_arg("ENTRIESADDED");
                    cmd.add_arg(added.to_string().into_bytes());
                    cmd.add_str_arg("MAXDELETEDID");
                    cmd.add_arg(deleted_id.into_bytes());
                }
                cmd
            }
            RedisStream::Group {
                group,
                last_id,
                entries_read,
            } => {
                let mut cmd = RedisCmd::from_str_args(&["XGROUP", "CREATE"]);
                cmd.add_redis_arg(key);
                cmd.add_arg(group.bytes);
                cmd.add_arg(last_id.into_bytes());
                if let Some(count) = entries_read {
                    cmd.add_str_arg("ENTRIESREAD");
                    cmd.add_arg(count.to_string().into_bytes());
                }
                cmd
            }
            RedisStream::Consumer { group, consumer } if version < 6.2 => {
                // Reading the new consumer's empty PEL creates it without advancing the group.
                let mut cmd = RedisCmd::from_str_args(&["XREADGROUP", "GROUP"]);
                cmd.add_arg(group.bytes);
                cmd.add_arg(consumer.bytes);
                cmd.add_str_arg("STREAMS");
                cmd.add_redis_arg(key);
                cmd.add_str_arg("0");
                cmd
            }
            RedisStream::Consumer { group, consumer } => {
                let mut cmd = RedisCmd::from_str_args(&["XGROUP", "CREATECONSUMER"]);
                cmd.add_redis_arg(key);
                cmd.add_arg(group.bytes);
                cmd.add_arg(consumer.bytes);
                cmd
            }
            RedisStream::Pending {
                group,
                consumer,
                id,
                delivery_time,
                delivery_count,
            } => {
                let mut cmd = Self::with_args("XCLAIM", key, [group, consumer]);
                cmd.add_str_arg("0");
                cmd.add_arg(id.into_bytes());
                cmd.add_str_arg("TIME");
                cmd.add_arg(delivery_time.to_string().into_bytes());
                cmd.add_str_arg("RETRYCOUNT");
                cmd.add_arg(delivery_count.to_string().into_bytes());
                cmd.add_str_arg("JUSTID");
                cmd.add_str_arg("FORCE");
                cmd
            }
        }
    }
}
