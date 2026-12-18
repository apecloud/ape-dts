use crate::meta::redis::redis_object::RedisString;

#[derive(Debug, Clone)]
pub enum RedisStream {
    Entry {
        id: String,
        fields: Vec<Vec<u8>>,
    },
    Empty {
        last_id: String,
    },
    SetId {
        last_id: String,
        history: Option<(u64, String)>,
    },
    Group {
        group: RedisString,
        last_id: String,
        entries_read: Option<i64>,
    },
    Consumer {
        group: RedisString,
        consumer: RedisString,
    },
    Pending {
        group: RedisString,
        consumer: RedisString,
        id: String,
        delivery_time: u64,
        delivery_count: u64,
    },
}

impl RedisStream {
    pub fn get_malloc_size(&self) -> usize {
        match self {
            Self::Entry { id, fields } => id.len() + fields.iter().map(Vec::len).sum::<usize>(),
            Self::Empty { last_id } => last_id.len(),
            Self::SetId { last_id, history } => {
                last_id.len()
                    + history
                        .as_ref()
                        .map_or(0, |(_, id)| size_of::<u64>() + id.len())
            }
            Self::Group {
                group,
                last_id,
                entries_read,
            } => group.bytes.len() + last_id.len() + entries_read.map_or(0, |_| size_of::<i64>()),
            Self::Consumer { group, consumer } => group.bytes.len() + consumer.bytes.len(),
            Self::Pending {
                group,
                consumer,
                id,
                ..
            } => group.bytes.len() + consumer.bytes.len() + id.len() + 2 * size_of::<u64>(),
        }
    }
}
