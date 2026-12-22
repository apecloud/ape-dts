mod hash;
mod stream;
pub mod types;

pub use hash::RedisHash;
pub use stream::RedisStream;

use super::redis_object::{RedisString, ZSetEntry};

pub const DUMP_OVERHEAD: usize = 1 + 2 + 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RdbMetadata {
    // Complete value size excluding the key, type and DUMP trailer.
    pub encoded_size: usize,
    // Decoded string bytes or live members. Module values have no comparable length.
    pub logic_len: usize,
}

#[derive(Debug, Clone)]
pub enum RdbValue {
    Raw(Vec<u8>),
    Metadata(RdbMetadata),
    Del,
    String(RedisString),
    List(RedisString),
    Set(RedisString),
    Zset(ZSetEntry),
    Hash(RedisHash),
    Stream(Box<RedisStream>),
    ExpireAt(i64),
}

impl RdbValue {
    pub fn get_malloc_size(&self) -> usize {
        match self {
            Self::Raw(bytes) => bytes.len(),
            Self::Metadata(_) | Self::Del => 0,
            Self::String(v) | Self::List(v) | Self::Set(v) => v.bytes.len(),
            Self::Zset(v) => v.member.bytes.len() + v.score.bytes.len(),
            Self::Hash(hash) => hash.get_malloc_size(),
            Self::Stream(stream) => stream.get_malloc_size(),
            Self::ExpireAt(_) => size_of::<i64>(),
        }
    }
}
