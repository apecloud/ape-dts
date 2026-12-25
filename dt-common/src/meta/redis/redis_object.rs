use std::{collections::HashMap, string::FromUtf8Error};

use super::{
    command::key_parser::KeyParser,
    rdb_value::{types::*, RedisStream},
};

const TYPE_STRING: &str = "string";
const TYPE_LIST: &str = "list";
const TYPE_HASH: &str = "hash";
const TYPE_SET: &str = "set";
const TYPE_ZSET: &str = "zset";
const TYPE_MODULE: &str = "module";
const TYPE_STREAM: &str = "stream";
const TYPE_UNKNOWN: &str = "unknown";

#[derive(Debug, Clone)]
pub enum RedisObject {
    String(StringObject),
    List(ListObject),
    Hash(HashObject),
    Set(SetObject),
    Zset(ZsetObject),
    Module(ModuleObject),
    Stream(StreamObject),
    Unknown,
}

impl RedisObject {
    pub fn get_type(&self) -> String {
        match self {
            Self::String(_) => TYPE_STRING,
            Self::List(_) => TYPE_LIST,
            Self::Hash(_) => TYPE_HASH,
            Self::Set(_) => TYPE_SET,
            Self::Zset(_) => TYPE_ZSET,
            Self::Module(_) => TYPE_MODULE,
            Self::Stream(_) => TYPE_STREAM,
            Self::Unknown => TYPE_UNKNOWN,
        }
        .to_string()
    }

    pub fn rdb_type_name(type_byte: u8) -> &'static str {
        match type_byte {
            RDB_TYPE_STRING => TYPE_STRING,
            RDB_TYPE_LIST
            | RDB_TYPE_LIST_ZIPLIST
            | RDB_TYPE_LIST_QUICKLIST
            | RDB_TYPE_LIST_QUICKLIST_2 => TYPE_LIST,
            RDB_TYPE_HASH
            | RDB_TYPE_HASH_ZIPMAP
            | RDB_TYPE_HASH_ZIPLIST
            | RDB_TYPE_HASH_LISTPACK
            | RDB_TYPE_HASH_METADATA_PRE_GA
            | RDB_TYPE_HASH_METADATA
            | RDB_TYPE_HASH_LISTPACK_EX_PRE_GA
            | RDB_TYPE_HASH_LISTPACK_EX => TYPE_HASH,
            RDB_TYPE_SET | RDB_TYPE_SET_INTSET | RDB_TYPE_SET_LISTPACK => TYPE_SET,
            RDB_TYPE_ZSET | RDB_TYPE_ZSET_2 | RDB_TYPE_ZSET_ZIPLIST | RDB_TYPE_ZSET_LISTPACK => {
                TYPE_ZSET
            }
            RDB_TYPE_MODULE | RDB_TYPE_MODULE_2 => TYPE_MODULE,
            RDB_TYPE_STREAM_LISTPACKS
            | RDB_TYPE_STREAM_LISTPACKS_2
            | RDB_TYPE_STREAM_LISTPACKS_3
            | RDB_TYPE_STREAM_LISTPACKS_4 => TYPE_STREAM,
            _ => TYPE_UNKNOWN,
        }
    }

    pub fn new(key_type: &str) -> Self {
        match key_type {
            TYPE_STRING => Self::String(StringObject::new()),
            TYPE_LIST => Self::List(ListObject::new()),
            TYPE_HASH => Self::Hash(HashObject::new()),
            TYPE_SET => Self::Set(SetObject::new()),
            TYPE_ZSET => Self::Zset(ZsetObject::new()),
            TYPE_MODULE => Self::Module(ModuleObject::new()),
            TYPE_STREAM => Self::Stream(StreamObject::new()),
            _ => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone)]
pub struct HashObject {
    pub key: RedisString,
    pub value: HashMap<RedisString, (RedisString, Option<RedisString>)>,
}

impl HashObject {
    pub fn new() -> Self {
        Self {
            key: RedisString::new(),
            value: HashMap::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ListObject {
    pub key: RedisString,
    pub elements: Vec<RedisString>,
}

impl ListObject {
    pub fn new() -> Self {
        Self {
            key: RedisString::new(),
            elements: vec![],
        }
    }
}

#[derive(Debug, Clone)]
pub struct ModuleObject {}

impl ModuleObject {
    pub fn new() -> Self {
        Self {}
    }
}

#[derive(Debug, Clone)]
pub struct SetObject {
    pub key: RedisString,
    pub elements: Vec<RedisString>,
}

impl SetObject {
    pub fn new() -> Self {
        Self {
            key: RedisString::new(),
            elements: vec![],
        }
    }
}

#[derive(Debug, Clone)]
pub struct StreamObject {
    pub can_rewrite: bool,
    pub key: RedisString,
    pub events: Vec<RedisStream>,
}

impl StreamObject {
    pub fn new() -> Self {
        Self {
            key: RedisString::new(),
            can_rewrite: false,
            events: vec![],
        }
    }
}

#[derive(Debug, Clone)]
pub struct StringObject {
    pub key: RedisString,
    pub value: RedisString,
}

impl StringObject {
    pub fn new() -> Self {
        Self {
            key: RedisString::new(),
            value: RedisString::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ZSetEntry {
    pub member: RedisString,
    pub score: RedisString,
}

#[derive(Debug, Clone)]
pub struct ZsetObject {
    pub key: RedisString,
    pub elements: Vec<ZSetEntry>,
}

impl ZsetObject {
    pub fn new() -> Self {
        Self {
            key: RedisString::new(),
            elements: vec![],
        }
    }
}

/// raw bytes
#[derive(PartialEq, Eq, Clone, Debug, Hash)]
pub struct RedisString {
    pub bytes: Vec<u8>,
}

impl RedisString {
    pub fn new() -> Self {
        Self { bytes: Vec::new() }
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl std::fmt::Display for RedisString {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", String::from_utf8_lossy(&self.bytes))
    }
}

impl From<Vec<u8>> for RedisString {
    fn from(bytes: Vec<u8>) -> Self {
        Self { bytes }
    }
}

impl From<String> for RedisString {
    fn from(str: String) -> Self {
        Self {
            bytes: str.into_bytes(),
        }
    }
}

impl TryFrom<RedisString> for String {
    type Error = FromUtf8Error;

    fn try_from(redis_string: RedisString) -> Result<Self, Self::Error> {
        String::from_utf8(redis_string.bytes)
    }
}

#[derive(Debug, Clone, Default)]
pub struct RedisCmd {
    pub args: Vec<Vec<u8>>,
    pub name: String,
    pub group: String,
    key_indexes: Vec<usize>,
    pub restore_expire_at_ms: Option<i64>,
}

impl RedisCmd {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_args(args: Vec<Vec<u8>>) -> Self {
        let mut me = Self::new();
        for arg in args {
            me.args.push(arg);
        }
        me
    }

    pub fn from_str_args(args: &[&str]) -> Self {
        let mut me = Self::new();
        for arg in args.iter() {
            me.args.push(arg.as_bytes().to_vec());
        }
        me
    }

    pub fn add_arg(&mut self, arg: Vec<u8>) {
        self.args.push(arg);
    }

    pub fn add_str_arg(&mut self, arg: &str) {
        self.args.push(arg.as_bytes().to_vec());
    }

    pub fn add_redis_arg(&mut self, arg: &RedisString) {
        self.args.push(arg.as_bytes().to_vec());
    }

    pub fn get_name(&self) -> String {
        if self.name.is_empty() {
            return self.get_str_arg(0);
        }
        self.name.clone()
    }

    pub fn get_str_arg(&self, idx: usize) -> String {
        if self.args.len() <= idx {
            String::new()
        } else {
            String::from_utf8_lossy(&self.args[idx]).to_string()
        }
    }

    pub fn args_to_string(&self) -> Vec<String> {
        let mut str_args = Vec::new();
        for arg in self.args.iter() {
            str_args.push(String::from_utf8_lossy(arg).to_string());
        }
        str_args
    }

    pub fn get_malloc_size(&self) -> usize {
        let mut size = 0;
        for arg in &self.args {
            size += arg.len();
        }
        size
    }

    pub fn parse_keys(&mut self, key_parser: &KeyParser) -> anyhow::Result<()> {
        if !self.key_indexes.is_empty() {
            return Ok(());
        }
        let (cmd_name, group, keys_indexes) = key_parser.parse_key_from_argv(&self.args)?;
        self.name = cmd_name;
        self.group = group;
        self.key_indexes = keys_indexes;
        Ok(())
    }

    // The parser validates each index against the original command arguments.
    pub fn keys(&self) -> impl Iterator<Item = &[u8]> {
        self.key_indexes
            .iter()
            .map(|&index| self.args[index].as_slice())
    }
}

impl std::fmt::Display for RedisCmd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.args_to_string().join(" "))
    }
}

impl RedisObject {
    pub fn get_malloc_size(&self) -> usize {
        match self {
            RedisObject::String(v) => v.key.bytes.len() + v.value.bytes.len(),
            RedisObject::List(v) => {
                let mut size = 0;
                for i in v.elements.iter() {
                    size += i.bytes.len();
                }
                size + v.key.bytes.len()
            }
            RedisObject::Hash(v) => {
                let mut size = 0;
                for (key, (value, expire)) in &v.value {
                    size += key.bytes.len() + value.bytes.len();
                    if let Some(expire) = expire {
                        size += expire.bytes.len();
                    }
                }
                size + v.key.bytes.len()
            }
            RedisObject::Set(v) => {
                let mut size = 0;
                for i in v.elements.iter() {
                    size += i.bytes.len();
                }
                size + v.key.bytes.len()
            }
            RedisObject::Zset(v) => {
                let mut size = 0;
                for i in v.elements.iter() {
                    size += i.member.bytes.len() + i.score.bytes.len()
                }
                size + v.key.bytes.len()
            }
            RedisObject::Stream(v) => {
                let mut size = 0;
                for event in &v.events {
                    size += event.get_malloc_size();
                }
                size + v.key.bytes.len()
            }
            RedisObject::Module(_) => 0,
            RedisObject::Unknown => 0,
        }
    }
}
