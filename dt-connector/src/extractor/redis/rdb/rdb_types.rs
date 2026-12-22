pub(super) use dt_common::meta::redis::rdb_value::types::*;

pub(super) const K_FLAG_SLOT_INFO: u8 = 0xf4; // (244) (Redis 7.4+) RDB_OPCODE_SLOT_INFO: slot info
pub(super) const _K_FLAG_FUNCTION2: u8 = 0xf5; // (245) function library data
pub(super) const _K_FLAG_FUNCTION: u8 = 0xf6; // (246) old function library data for 7.0 rc1 and rc2
pub(super) const K_FLAG_MODULE_AUX: u8 = 0xf7; // (247) Module auxiliary data.
pub(super) const K_FLAG_IDLE: u8 = 0xf8; // (248) LRU idle time.
pub(super) const K_FLAG_FREQ: u8 = 0xf9; // (249) LFU frequency.
pub(super) const K_FLAG_AUX: u8 = 0xfa; // (250) RDB aux field.
pub(super) const K_FLAG_RESIZE_DB: u8 = 0xfb; // (251) Hash table resize hint.
pub(super) const K_FLAG_EXPIRE_MS: u8 = 0xfc; // (252) Expire time in milliseconds.
pub(super) const K_FLAG_EXPIRE: u8 = 0xfd; // (253) Old expire time in seconds.
pub(super) const K_FLAG_SELECT: u8 = 0xfe; // (254) DB number of the following keys.
pub(super) const K_EOF: u8 = 0xff; // (255) End of the RDB file.

pub(super) const RDB_MODULE_OPCODE_EOF: u64 = 0; // End of module value.
pub(super) const RDB_MODULE_OPCODE_SINT: u64 = 1; // Signed integer.
pub(super) const RDB_MODULE_OPCODE_UINT: u64 = 2; // Unsigned integer.
pub(super) const RDB_MODULE_OPCODE_FLOAT: u64 = 3; // Float.
pub(super) const RDB_MODULE_OPCODE_DOUBLE: u64 = 4; // Double.
pub(super) const RDB_MODULE_OPCODE_STRING: u64 = 5; // String.
