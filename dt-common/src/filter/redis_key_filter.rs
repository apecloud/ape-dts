use anyhow::{ensure, Context, Result};
use regex::bytes::{RegexSet, RegexSetBuilder};

use super::DtFilter;
use crate::{
    config::{
        config_enums::DbType, config_token_parser::ConfigTokenParser,
        filter_config::FilterSectionConfig,
    },
    meta::redis::{command::key_parser::KeyParser, redis_entry::RedisEntry},
    resource::{ResourceConfigParser, REGEX_PREFIX, REGEX_SUFFIX},
    utils::sql_util::REDIS_ESCAPE,
};

#[derive(Debug)]
pub(super) struct RedisKeyFilter {
    include: RegexSet,
    exclude: RegexSet,
    parser: KeyParser,
}

impl RedisKeyFilter {
    pub(super) fn from_config(section: &FilterSectionConfig) -> Result<Self> {
        ensure!(
            section.where_conditions.is_none(),
            "[source.key] only accepts include and exclude"
        );
        let include = Self::patterns(section.include_rules.as_deref().unwrap_or_default())
            .context("[source.key].include")?;
        let exclude = Self::patterns(section.exclude_rules.as_deref().unwrap_or_default())
            .context("[source.key].exclude")?;
        ensure!(
            !include.is_empty() || !exclude.is_empty(),
            "[source.key] requires include or exclude"
        );
        Ok(Self {
            include,
            exclude,
            parser: KeyParser::new()?,
        })
    }

    fn patterns(value: &str) -> Result<RegexSet> {
        let pairs = ResourceConfigParser::escape_pairs(&[&DbType::Redis]);
        let tokens = ConfigTokenParser::tokens(value, &[','], &pairs)?;
        let expressions = tokens.iter().step_by(2).map(|token| {
            let pattern = if let Some(raw) = token
                .strip_prefix(REGEX_PREFIX)
                .and_then(|s| s.strip_suffix(REGEX_SUFFIX))
            {
                raw.to_owned()
            } else if let Some(literal) = token
                .strip_prefix(REDIS_ESCAPE)
                .and_then(|s| s.strip_suffix(REDIS_ESCAPE))
            {
                regex::escape(literal)
            } else {
                regex::escape(token)
                    .replace(r"\*", ".*")
                    .replace(r"\?", ".?")
            };
            format!(r"\A(?:{pattern})\z")
        });
        // Wildcards also cover non-UTF-8 bytes and newlines in Redis keys.
        Ok(RegexSetBuilder::new(expressions)
            .unicode(false)
            .dot_matches_new_line(true)
            .build()?)
    }

    fn excludes(&self, key: &[u8]) -> bool {
        self.exclude.is_match(key) || (!self.include.is_empty() && !self.include.is_match(key))
    }

    fn filter_entry(&self, entry: &mut RedisEntry) -> Result<bool> {
        if entry.is_base {
            return Ok(self.excludes(entry.key.as_bytes()));
        }
        let cmd = &mut entry.cmd;
        cmd.parse_keys(&self.parser)?;
        if cmd.name == "REPLCONF"
            && cmd
                .args
                .get(1)
                .is_some_and(|arg| arg.eq_ignore_ascii_case(b"GETACK"))
        {
            return Ok(true);
        }
        // Scripts and SORT may access keys outside the command's declared key list.
        ensure!(
            !matches!(cmd.name.as_str(), "EVAL" | "EVALSHA" | "FCALL" | "SORT"),
            "cannot determine all keys of Redis command {} with [source.key]",
            cmd.name
        );
        let mut keys = cmd.keys();
        let first = keys.next().with_context(|| format!(
            "Redis command {} has no keys for [source.key], use [filter].ignore_cmds to skip it", cmd.name
        ))?;
        let excluded = self.excludes(first);
        ensure!(
            keys.all(|key| self.excludes(key) == excluded),
            "Redis command {} contains both included and excluded keys in DB {}",
            cmd.name,
            entry.db_id
        );
        Ok(excluded)
    }
}

impl DtFilter {
    pub fn filter_redis_key(&self, key: &[u8]) -> bool {
        self.redis_keys
            .as_ref()
            .is_some_and(|keys| keys.excludes(key))
    }

    pub fn filter_redis_entry(&self, entry: &mut RedisEntry) -> Result<bool> {
        match &self.redis_keys {
            Some(keys) => keys.filter_entry(entry),
            None => Ok(false),
        }
    }
}

#[cfg(test)]
mod tests {
    use configparser::ini::Ini;

    use super::*;
    use crate::{
        config::{filter_config::FilterConfig, router_config::RouterConfig},
        meta::redis::redis_object::RedisCmd,
        rid,
        router::DtRouter,
    };

    fn load(text: &str) -> Result<DtFilter> {
        let mut ini = Ini::new();
        ini.set_inline_comment_symbols(Some(&Vec::new()));
        ini.read(text.to_owned()).unwrap();
        DtRouter::from_config(&RouterConfig::from_ini(&ini)?, DbType::Redis, DbType::Redis)?;
        DtFilter::from_config(&FilterConfig::from_ini(&ini)?, DbType::Redis)
    }

    #[test]
    fn matches_whole_binary_keys_in_selected_databases() {
        let filter = load(
            r#"[source.db]
include=0,2
route=2:3
[source.key]
include=user:*,a.b,中文,ab?,"a,b*",r#id:[0-9]{1,2}|xyz#,r#\xFF#
exclude=user:tmp:*
[filter]
ignore_cmds=flushdb"#,
        )
        .unwrap();
        assert!(!filter.filter(rid!("2")).unwrap());
        assert!(filter.filter(rid!("1")).unwrap());
        assert!(filter.filter_cmd("flushdb"));
        for (key, excluded) in [
            (&b"user:\xff\0\n"[..], false),
            (b"user:tmp:1", true),
            (b"User:1", true),
            (b"a.b", false),
            (b"axb", true),
            ("中文".as_bytes(), false),
            (b"ab", false),
            (b"abc", false),
            (b"abcd", true),
            (b"a,b*", false),
            (b"a,b1", true),
            (b"id:11", false),
            (b"id:111", true),
            (b"prefixxyz", true),
            (b"\xff", false),
            (b"\xfe", true),
        ] {
            let mut entry = RedisEntry::new();
            entry.is_base = true;
            entry.key = key.to_vec().into();
            assert_eq!(
                filter.filter_redis_entry(&mut entry).unwrap(),
                excluded,
                "{key:?}"
            );
            entry.is_base = false;
            entry.cmd = RedisCmd::from_args(vec![b"SET".to_vec(), key.to_vec(), vec![255]]);
            assert_eq!(
                filter.filter_redis_entry(&mut entry).unwrap(),
                excluded,
                "{key:?}"
            );
            assert_eq!(
                entry
                    .cal_slots(&filter.redis_keys.as_ref().unwrap().parser)
                    .unwrap(),
                [KeyParser::calc_slot(key)]
            );
        }
    }

    #[test]
    fn cdc_requires_a_single_decision_for_all_keys() {
        let filter = load("[source.db]\ninclude=*\n[source.key]\nexclude=skip:*").unwrap();
        for (args, excluded) in [
            (&["SET", "keep", "skip:value"][..], false),
            (&["XGROUP", "CREATE", "skip:s", "keep", "$"], true),
            (&["DEL", "keep", "also-keep"], false),
            (&["MSET", "skip:1", "keep", "skip:2", "keep"], true),
            (&["ZUNIONSTORE", "z", "2", "a", "b"], false),
            (&["REPLCONF", "GETACK", "*"], true),
        ] {
            let mut entry = RedisEntry::new();
            entry.cmd = RedisCmd::from_str_args(args);
            assert_eq!(
                filter.filter_redis_entry(&mut entry).unwrap(),
                excluded,
                "{args:?}"
            );
        }
        for args in [
            &["DEL", "keep", "skip:1"][..],
            &["RENAME", "skip:1", "keep"],
            &["MSET", "keep", "value", "skip:1", "value"],
            &["ZUNIONSTORE", "z", "2", "a", "skip:b"],
            &["FLUSHALL"],
            &["FLUSHDB"],
            &["SWAPDB", "0", "1"],
            &["UNKNOWN"],
            &["SET"],
            &["SORT", "list", "STORE", "skip:s"],
            &["EVAL", "return 1", "1", "k"],
        ] {
            let mut entry = RedisEntry::new();
            entry.cmd = RedisCmd::from_str_args(args);
            assert!(filter.filter_redis_entry(&mut entry).is_err(), "{args:?}");
            assert!(!DtFilter::new(DbType::Redis)
                .filter_redis_entry(&mut entry)
                .unwrap());
        }
    }

    #[test]
    fn rejects_invalid_key_filters() {
        for rules in [
            "include=r#[#",
            "include=one,,two",
            "include=",
            "exclude=r#open",
            "include=*\nroute=a:b",
            "include=*\nwhere_conditions=x",
            "to_db=a:b",
        ] {
            assert!(
                load(&format!("[source.db]\ninclude=*\n[source.key]\n{rules}")).is_err(),
                "{rules}"
            );
        }
        assert!(load("[filter]\ndo_dbs=0\n[source.key]\ninclude=user:*").is_err());
    }
}
