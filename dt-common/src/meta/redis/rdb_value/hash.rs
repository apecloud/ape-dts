use crate::meta::redis::redis_object::RedisString;

#[derive(Debug, Clone)]
pub enum RedisHash {
    Field {
        field: RedisString,
        value: RedisString,
    },
    FieldExpire {
        field: RedisString,
        expire_at_ms: RedisString,
    },
}

impl RedisHash {
    pub(super) fn get_malloc_size(&self) -> usize {
        match self {
            Self::Field { field, value } => field.bytes.len() + value.bytes.len(),
            Self::FieldExpire {
                field,
                expire_at_ms,
            } => field.bytes.len() + expire_at_ms.bytes.len(),
        }
    }
}
