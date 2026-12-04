use std::{
    cell::Cell,
    collections::BTreeMap,
    panic,
    path::{Path, PathBuf},
};

use anyhow::{anyhow, bail, ensure, Context, Result};
use clap::ValueEnum;
use configparser::ini::Ini;
use dt_common::{
    config::{
        config_enums::{CheckMode, DbType as EngineDbType},
        ini_loader::IniLoader,
        resumer_config::ResumerConfig,
        task_config::TaskConfig,
    },
    rdb_filter::RdbFilter,
};
use dt_connector::rdb_router::RdbRouter;
use url::Url;

use crate::{resolve_workspace_path, CreateArgs};

const SERVER_ID_MIN: u64 = 10001;
const SERVER_ID_MAX: u64 = 4_294_836_224;

#[derive(Debug, Clone, PartialEq, Eq, Default, ValueEnum)]
pub enum Mode {
    Struct,
    #[default]
    Snapshot,
    Cdc,
    StructCheck,
    SnapshotCheck,
}

impl Mode {
    pub fn is_check(&self) -> bool {
        matches!(self, Self::StructCheck | Self::SnapshotCheck)
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Struct => "struct",
            Self::Snapshot => "snapshot",
            Self::Cdc => "cdc",
            Self::StructCheck => "struct-check",
            Self::SnapshotCheck => "snapshot-check",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, ValueEnum)]
pub enum DbType {
    Mysql,
    #[value(alias = "postgres", alias = "postgresql")]
    Pg,
    #[value(alias = "mongodb")]
    Mongo,
    Redis,
}

impl DbType {
    pub fn from_scheme(scheme: &str) -> Result<Self> {
        match scheme {
            "mysql" => Ok(Self::Mysql),
            "pg" | "postgres" | "postgresql" => Ok(Self::Pg),
            "mongo" | "mongodb" => Ok(Self::Mongo),
            "redis" | "rediss" => Ok(Self::Redis),
            "mongodb+srv" => Ok(Self::Mongo),
            _ => bail!(
                    "Unsupported URL scheme [{scheme}]; expected mysql, pg, postgres, postgresql, mongo, mongodb, mongodb+srv, redis, or rediss"
                ),
        }
    }

    pub fn engine_type(&self) -> EngineDbType {
        match self {
            Self::Mysql => EngineDbType::Mysql,
            Self::Pg => EngineDbType::Pg,
            Self::Mongo => EngineDbType::Mongo,
            Self::Redis => EngineDbType::Redis,
        }
    }

    pub fn as_config_value(&self) -> &'static str {
        match self {
            Self::Mysql => "mysql",
            Self::Pg => "pg",
            Self::Mongo => "mongo",
            Self::Redis => "redis",
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct CreateConfig {
    pub task_name: String,
    pub mode: Mode,
    pub preflight: bool,
    pub source_url: String,
    pub target_url: String,
    pub source_db: Option<DbType>,
    pub target_db: Option<DbType>,
    pub source_user: Option<String>,
    pub source_password: Option<String>,
    pub target_user: Option<String>,
    pub target_password: Option<String>,
    pub filter_do: Option<String>,
    pub filter_ignore: Option<String>,
    pub do_events: Option<String>,
    pub mysql_server_id: Option<String>,
    pub pg_slot_name: Option<String>,
    pub set: Vec<String>,
}

impl CreateArgs {
    pub(crate) fn into_config(self) -> Result<CreateConfig> {
        Ok(CreateConfig {
            task_name: self.task_name,
            mode: self
                .mode
                .context("--mode is required unless --file is provided")?,
            preflight: self.preflight,
            source_url: self
                .source_url
                .context("--source is required unless --file is provided")?,
            target_url: self
                .target_url
                .context("--target is required unless --file is provided")?,
            source_db: self.source_db,
            target_db: self.target_db,
            source_user: self.source_user,
            source_password: self.source_password,
            target_user: self.target_user,
            target_password: self.target_password,
            filter_do: self.filter_do,
            filter_ignore: self.filter_ignore,
            do_events: self.do_events,
            mysql_server_id: self.mysql_server_id,
            pg_slot_name: self.pg_slot_name,
            set: self.set,
        })
    }
}

pub fn infer_db_type(url: &str, explicit: Option<DbType>) -> Result<DbType> {
    let scheme = url
        .split_once("://")
        .map(|(scheme, _)| scheme)
        .with_context(|| format!("Invalid endpoint URL [{url}]; expected <scheme>://..."))?;
    let inferred = DbType::from_scheme(scheme)?;
    if let Some(value) = explicit {
        if value != inferred {
            bail!(
                "Explicit database type [{}] does not match URL scheme [{scheme}]",
                value.as_config_value()
            );
        }
    } else if matches!(inferred, DbType::Pg) {
        let parsed = Url::parse(url).with_context(|| format!("Invalid endpoint URL [{url}]"))?;
        if parsed.path().trim_matches('/').is_empty() {
            bail!(
                "Database is required in inferred {} URL [{url}]",
                inferred.as_config_value()
            );
        }
    }
    Ok(inferred)
}

pub fn build_task_config(
    create: &CreateConfig,
    source_db: &DbType,
    target_db: &DbType,
    runtime_log_dir: &Path,
    runtime_log4rs_file: &Path,
) -> Result<String> {
    let mut ini = IniDoc::new();
    ini.set("global", "task_id", &create.task_name);
    ini.set("extractor", "db_type", source_db.as_config_value());
    ini.set("extractor", "extract_type", extract_type(&create.mode));
    ini.set("extractor", "url", &create.source_url);
    set_optional(&mut ini, "extractor", "username", &create.source_user);
    set_optional(&mut ini, "extractor", "password", &create.source_password);

    ini.set("sinker", "db_type", target_db.as_config_value());
    ini.set("sinker", "sink_type", sink_type(&create.mode));
    ini.set(
        "sinker",
        "batch_size",
        &default_sinker_batch_size(&create.mode).to_string(),
    );
    ini.set("sinker", "url", &create.target_url);
    set_optional(&mut ini, "sinker", "username", &create.target_user);
    set_optional(&mut ini, "sinker", "password", &create.target_password);

    if matches!(create.mode, Mode::Snapshot | Mode::Cdc) {
        ini.set("resumer", "resume_type", "from_target");
    }

    if matches!(create.mode, Mode::Cdc) {
        match source_db {
            DbType::Mysql => ini.set(
                "extractor",
                "server_id",
                &create
                    .mysql_server_id
                    .clone()
                    .unwrap_or_else(|| random_mysql_server_id().to_string()),
            ),
            DbType::Pg => {
                let slot_name = create
                    .pg_slot_name
                    .clone()
                    .unwrap_or_else(|| pg_slot_name_from_task_name(&create.task_name));
                ini.set("extractor", "slot_name", &slot_name);
                ini.set(
                    "extractor",
                    "pub_name",
                    &format!("{}_publication_for_all_tables", slot_name),
                );
            }
            DbType::Redis => {
                ini.set("extractor", "repl_port", "10008");
            }
            DbType::Mongo => {}
        }
    }

    let filter_do = split_filter_patterns(create.filter_do.as_deref().unwrap_or(""), source_db)?;
    let filter_ignore =
        split_filter_patterns(create.filter_ignore.as_deref().unwrap_or(""), source_db)?;
    ini.set("filter", "do_dbs", &filter_do.dbs);
    ini.set("filter", "ignore_dbs", &filter_ignore.dbs);
    ini.set("filter", "do_tbs", &filter_do.tbs);
    ini.set("filter", "ignore_tbs", &filter_ignore.tbs);
    ini.set(
        "filter",
        "do_events",
        create.do_events.as_deref().unwrap_or(""),
    );
    ini.set("router", "db_map", "");
    ini.set("router", "tb_map", "");
    ini.set("router", "col_map", "");
    let parallelizer = default_parallelizer(&create.mode, source_db);
    ini.set("parallelizer", "parallel_type", parallelizer.parallel_type);
    ini.set(
        "parallelizer",
        "parallel_size",
        &parallelizer.parallel_size.to_string(),
    );
    ini.set("pipeline", "buffer_size", "16000");
    ini.set("pipeline", "checkpoint_interval_secs", "10");
    ini.set("runtime", "log_level", "info");
    ini.set(
        "runtime",
        "log4rs_file",
        &runtime_log4rs_file.display().to_string(),
    );
    ini.set("runtime", "log_dir", &runtime_log_dir.display().to_string());

    if create.preflight {
        let do_cdc = matches!(create.mode, Mode::Cdc)
            || (matches!(source_db, DbType::Redis) && matches!(create.mode, Mode::Snapshot));
        ini.set(
            "precheck",
            "do_struct_init",
            if matches!(create.mode, Mode::Struct) {
                "true"
            } else {
                "false"
            },
        );
        ini.set("precheck", "do_cdc", if do_cdc { "true" } else { "false" });
    }

    for item in &create.set {
        let (path, value) = item
            .split_once('=')
            .with_context(|| format!("--set must use section.key=value; received [{item}]"))?;
        let (section, key) = path
            .split_once('.')
            .with_context(|| format!("--set must use section.key=value; received [{item}]"))?;
        ini.set(section, key, value);
    }

    Ok(ini.render())
}

fn set_optional(ini: &mut IniDoc, section: &str, key: &str, value: &Option<String>) {
    if let Some(value) = value {
        ini.set(section, key, value);
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct FilterPatterns {
    dbs: String,
    tbs: String,
}

fn split_filter_patterns(patterns: &str, db_type: &DbType) -> Result<FilterPatterns> {
    if patterns.trim().is_empty() {
        return Ok(FilterPatterns::default());
    }

    let escape = identifier_escape(db_type);
    let mut dbs = Vec::new();
    let mut tbs = Vec::new();

    for pattern in split_unescaped(patterns, ',', escape)? {
        match split_unescaped(pattern, '.', escape)?.len() {
            1 => dbs.push(pattern),
            2 => tbs.push(pattern),
            _ => bail!(
                "invalid filter expression '{pattern}', expected db or db.table; enclose names containing '.' or ',' with the database identifier escape"
            ),
        }
    }

    Ok(FilterPatterns {
        dbs: dbs.join(","),
        tbs: tbs.join(","),
    })
}

// Keep this mapping aligned with dt-common's SqlUtil::get_escape_pairs.
fn identifier_escape(db_type: &DbType) -> Option<char> {
    match db_type {
        DbType::Mysql => Some('`'),
        DbType::Pg | DbType::Redis => Some('"'),
        DbType::Mongo => None,
    }
}

fn split_unescaped(value: &str, delimiter: char, escape: Option<char>) -> Result<Vec<&str>> {
    let mut tokens = Vec::new();
    let mut start = 0;
    let mut in_escape = false;
    let mut in_regex = false;
    let mut chars = value.char_indices().peekable();

    while let Some((index, ch)) = chars.next() {
        if in_regex {
            if ch == '#' {
                in_regex = false;
            }
            continue;
        }
        if Some(ch) == escape {
            in_escape = !in_escape;
        } else if !in_escape
            && ch == 'r'
            && value[index..].starts_with("r#")
            && is_filter_token_start(value, index)
        {
            in_regex = true;
            chars.next();
        } else if ch == delimiter && !in_escape {
            push_filter_token(&mut tokens, &value[start..index], value)?;
            start = index + ch.len_utf8();
        }
    }
    if in_escape {
        bail!("unclosed identifier escape in filter expression '{value}'");
    }
    if in_regex {
        bail!("unclosed regex escape in filter expression '{value}'");
    }
    push_filter_token(&mut tokens, &value[start..], value)?;
    Ok(tokens)
}

fn is_filter_token_start(value: &str, index: usize) -> bool {
    value[..index]
        .chars()
        .rev()
        .find(|ch| !ch.is_whitespace())
        .map(|ch| matches!(ch, ',' | '.'))
        .unwrap_or(true)
}

fn push_filter_token<'a>(tokens: &mut Vec<&'a str>, token: &'a str, value: &str) -> Result<()> {
    let token = token.trim();
    if token.is_empty() {
        bail!("empty filter expression in '{value}'");
    }
    tokens.push(token);
    Ok(())
}

fn extract_type(mode: &Mode) -> &'static str {
    match mode {
        Mode::Struct | Mode::StructCheck => "struct",
        Mode::Snapshot | Mode::SnapshotCheck => "snapshot",
        Mode::Cdc => "cdc",
    }
}

fn sink_type(mode: &Mode) -> &'static str {
    match mode {
        Mode::Struct => "struct",
        Mode::StructCheck | Mode::SnapshotCheck => "check",
        _ => "write",
    }
}

fn default_sinker_batch_size(mode: &Mode) -> usize {
    match mode {
        Mode::Snapshot | Mode::SnapshotCheck | Mode::Cdc => 100,
        Mode::Struct | Mode::StructCheck => 1,
    }
}

#[derive(Debug, PartialEq, Eq)]
struct ParallelizerDefaults {
    parallel_type: &'static str,
    parallel_size: usize,
}

fn default_parallelizer(mode: &Mode, db_type: &DbType) -> ParallelizerDefaults {
    match mode {
        Mode::Struct | Mode::StructCheck => ParallelizerDefaults {
            parallel_type: "serial",
            parallel_size: 1,
        },
        Mode::Snapshot | Mode::SnapshotCheck => match db_type {
            DbType::Redis => ParallelizerDefaults {
                parallel_type: "redis",
                parallel_size: 8,
            },
            _ => ParallelizerDefaults {
                parallel_type: "snapshot",
                parallel_size: 8,
            },
        },
        Mode::Cdc => match db_type {
            DbType::Mysql | DbType::Pg => ParallelizerDefaults {
                parallel_type: "rdb_merge",
                parallel_size: 8,
            },
            DbType::Mongo => ParallelizerDefaults {
                parallel_type: "mongo",
                parallel_size: 8,
            },
            DbType::Redis => ParallelizerDefaults {
                parallel_type: "redis",
                parallel_size: 8,
            },
        },
    }
}

#[derive(Debug, Default)]
struct IniDoc {
    sections: Vec<String>,
    values: BTreeMap<String, Vec<(String, String)>>,
}

impl IniDoc {
    fn new() -> Self {
        Self::default()
    }

    fn set(&mut self, section: &str, key: &str, value: &str) {
        if !self.values.contains_key(section) {
            self.sections.push(section.to_string());
        }
        let entries = self.values.entry(section.to_string()).or_default();
        if let Some((_, old)) = entries.iter_mut().find(|(item_key, _)| item_key == key) {
            *old = value.to_string();
        } else {
            entries.push((key.to_string(), value.to_string()));
        }
    }

    fn render(&self) -> String {
        let mut output = String::new();
        for section in &self.sections {
            output.push_str(&format!("[{}]\n", section));
            if let Some(entries) = self.values.get(section) {
                for (key, value) in entries {
                    output.push_str(&format!("{}={}\n", key, value));
                }
            }
            output.push('\n');
        }
        output
    }
}

fn pg_slot_name_from_task_name(task_name: &str) -> String {
    let mut normalized = String::from("ape_dts_");
    for ch in task_name.chars() {
        if ch.is_ascii_alphanumeric() {
            normalized.push(ch.to_ascii_lowercase());
        } else {
            normalized.push('_');
        }
    }
    while normalized.contains("__") {
        normalized = normalized.replace("__", "_");
    }
    normalized = normalized.trim_matches('_').to_string();
    if normalized.is_empty() {
        normalized = "ape_dts_task".to_string();
    }
    if normalized.len() <= 63 {
        return normalized;
    }
    let hash = stable_hash(task_name);
    let suffix = format!("_{hash:08x}");
    let keep = 63 - suffix.len();
    format!("{}{}", &normalized[..keep], suffix)
}

fn stable_hash(value: &str) -> u32 {
    let mut hash = 2_166_136_261u32;
    for byte in value.as_bytes() {
        hash ^= *byte as u32;
        hash = hash.wrapping_mul(16_777_619);
    }
    hash
}

fn random_mysql_server_id() -> u64 {
    let span = SERVER_ID_MAX - SERVER_ID_MIN + 1;
    SERVER_ID_MIN + (randomish_u64() % span)
}

fn randomish_u64() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    nanos ^ ((std::process::id() as u64) << 32)
}

pub fn parse_task_ini(contents: String) -> Result<Ini> {
    let mut ini = Ini::new();
    ini.set_inline_comment_symbols(Some(&[]));
    ini.read(contents)
        .map_err(|_| anyhow::anyhow!("invalid task INI"))?;
    Ok(ini)
}

pub fn standalone_check_mode(ini: &Ini) -> Option<Mode> {
    if ini.get("sinker", "sink_type").as_deref() != Some("check") {
        return None;
    }
    match ini.get("extractor", "extract_type").as_deref() {
        Some("struct") => Some(Mode::StructCheck),
        Some("snapshot") => Some(Mode::SnapshotCheck),
        // Keep the existing file entry point for replay and other engine tasks.
        _ => None,
    }
}

pub fn check_mode_for_import(ini: &Ini) -> Result<Option<Mode>> {
    let mode = standalone_check_mode(ini);
    ensure!(
        mode.is_some()
            || ini.get("sinker", "sink_type").as_deref() != Some("check")
            || ini.get("extractor", "extract_type").as_deref() == Some("check_log"),
        "[sinker].sink_type=check requires [extractor].extract_type=struct, snapshot, or check_log"
    );
    Ok(mode)
}

pub fn derive_task_ini(
    source: &Ini,
    source_name: &str,
    task_name: &str,
    mode: &Mode,
    source_workspace: &Path,
    default_log_dir: &Path,
) -> Result<Ini> {
    let source_extract = source.get("extractor", "extract_type");
    let source_is_check = standalone_check_mode(source).is_some();
    let mut ini = source.clone();
    resolve_task_files(&mut ini, source_workspace);

    if mode.is_check() {
        if !source_is_check {
            validate_check_source(source)?;
            if source_extract.as_deref() != Some(extract_type(mode)) {
                ini.remove_key("filter", "do_events");
            }
            for key in [
                "binlog_filename",
                "binlog_position",
                "gtid_set",
                "start_lsn",
                "resume_token",
                "start_timestamp",
                "repl_id",
                "repl_offset",
            ] {
                ini.remove_key("extractor", key);
            }
            ini.remove_section("checker");
            ini.remove_section("checker_output");
        }
        ini.remove_section("resumer");
        ini.remove_section("checker_cdc");
    } else {
        if source_is_check {
            ini.remove_section("checker");
            ini.remove_section("checker_output");
        }
        if *mode != Mode::Cdc {
            ini.remove_section("checker_cdc");
        }

        let log_dir = ini.get("runtime", "log_dir");
        let log_dir = match log_dir.as_deref().filter(|dir| !dir.is_empty()) {
            Some(dir) if !source_is_check => {
                let path = resolve_workspace_path(source_workspace, dir);
                if path.file_name().is_some_and(|name| name == source_name) {
                    path.with_file_name(task_name)
                } else {
                    path
                }
            }
            _ => default_log_dir.to_path_buf(),
        };
        ini.setstr("runtime", "log_dir", Some(&log_dir.to_string_lossy()));
    }

    if let Some(db_type) = ini.get("extractor", "db_type") {
        if source_extract.as_deref() != Some(extract_type(mode)) {
            if let Ok(db) = DbType::from_scheme(&db_type) {
                let parallelizer = default_parallelizer(mode, &db);
                ini.setstr(
                    "parallelizer",
                    "parallel_type",
                    Some(parallelizer.parallel_type),
                );
                if ini.get("parallelizer", "parallel_size").is_none() {
                    ini.setstr(
                        "parallelizer",
                        "parallel_size",
                        Some(&parallelizer.parallel_size.to_string()),
                    );
                }
            }
        }
        if *mode == Mode::Cdc {
            // Supply required CDC settings when the source INI did not define them.
            match db_type.as_str() {
                "mysql"
                    if ini
                        .get("extractor", "server_id")
                        .is_none_or(|id| id.is_empty()) =>
                {
                    ini.setstr(
                        "extractor",
                        "server_id",
                        Some(&random_mysql_server_id().to_string()),
                    );
                }
                "pg" if ini
                    .get("extractor", "slot_name")
                    .is_none_or(|slot| slot.is_empty()) =>
                {
                    let slot = pg_slot_name_from_task_name(task_name);
                    ini.setstr("extractor", "slot_name", Some(&slot));
                    if ini.get("extractor", "pub_name").is_none() {
                        let publication = format!("{slot}_publication_for_all_tables");
                        ini.setstr("extractor", "pub_name", Some(&publication));
                    }
                }
                _ => {}
            }
        }
    }

    ini.remove_section("precheck");
    ini.setstr("global", "task_id", Some(task_name));
    ini.setstr("extractor", "extract_type", Some(extract_type(mode)));
    ini.setstr("sinker", "sink_type", Some(sink_type(mode)));
    Ok(ini)
}

fn validate_check_source(source: &Ini) -> Result<()> {
    if source
        .get("processor", "lua_code_file")
        .is_some_and(|value| !value.is_empty())
    {
        bail!("cannot derive a check with [processor].lua_code_file; supply a standalone configuration with --file");
    }
    if source.get_map_ref().contains_key("data_marker") {
        bail!("cannot derive a check with [data_marker]; supply a standalone configuration with --file");
    }
    if source.get("meta_center", "type").as_deref() == Some("dbengine") {
        bail!("cannot derive a check with [meta_center].type=dbengine; supply a standalone configuration with --file");
    }
    Ok(())
}

pub fn prepare_derived_migration(
    mut ini: Ini,
    task_name: &str,
    mode: &Mode,
    overrides: &[String],
    workspace: &Path,
) -> Result<Ini> {
    apply_ini_overrides(&mut ini, overrides)?;
    resolve_task_files(&mut ini, workspace);
    ini.setstr("global", "task_id", Some(task_name));
    validate_task_mode(&ini, mode)?;
    ensure!(
        !ini.get_map_ref().contains_key("precheck"),
        "derived migrations do not support [precheck]"
    );
    load_task_config(&ini)?;
    Ok(ini)
}

pub fn build_check_ini(
    mut create: CreateConfig,
    source_db: &DbType,
    target_db: &DbType,
    workspace: &Path,
) -> Result<Ini> {
    ensure!(
        !create.preflight
            && create.do_events.is_none()
            && create.mysql_server_id.is_none()
            && create.pg_slot_name.is_none(),
        "standalone check does not support --preflight or CDC-only arguments"
    );
    // Check overrides are applied uniformly for direct, derived, and imported INIs.
    create.set.clear();
    parse_task_ini(build_task_config(
        &create,
        source_db,
        target_db,
        Path::new("./logs"),
        &workspace.join("log4rs.yaml"),
    )?)
}

pub fn prepare_check_ini(
    mut ini: Ini,
    task_name: &str,
    mode: &Mode,
    workspace: &Path,
    preview_dir: &Path,
    overrides: &[String],
) -> Result<(Ini, TaskConfig)> {
    apply_ini_overrides(&mut ini, overrides)?;
    if ini.get("runtime", "log4rs_file").is_none() {
        ini.setstr("runtime", "log4rs_file", Some("./log4rs.yaml"));
    }
    resolve_task_files(&mut ini, workspace);
    ini.setstr("global", "task_id", Some(task_name));
    set_check_run_output(&mut ini, preview_dir);
    let config = validate_check_ini(&ini, mode)?;
    Ok((ini, config))
}

fn apply_ini_overrides(ini: &mut Ini, overrides: &[String]) -> Result<()> {
    for item in overrides {
        let (name, value) = item
            .split_once('=')
            .context("--set requires section.key=value")?;
        let (section, key) = name
            .rsplit_once('.')
            .context("--set requires section.key=value")?;
        ensure!(
            [section, key].iter().all(|part| {
                !part.is_empty()
                    && part
                        .chars()
                        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '.' | '-'))
            }) && !value.contains(['\r', '\n']),
            "--set requires a valid section.key and a single-line value"
        );
        ini.setstr(section, key, Some(value.trim()));
    }
    Ok(())
}

fn resolve_task_files(ini: &mut Ini, workspace: &Path) {
    for (section, key) in [
        ("runtime", "log4rs_file"),
        ("processor", "lua_code_file"),
        ("resumer", "config_file"),
        ("resumer", "log_dir"),
        ("extractor", "ssl_ca_path"),
        ("extractor", "ssl_client_cert_path"),
        ("extractor", "ssl_client_key_path"),
        ("sinker", "ssl_ca_path"),
        ("sinker", "ssl_client_cert_path"),
        ("sinker", "ssl_client_key_path"),
    ] {
        if let Some(value) = ini.get(section, key).filter(|value| !value.is_empty()) {
            let path = resolve_workspace_path(workspace, &value);
            ini.setstr(section, key, Some(&path.to_string_lossy()));
        }
    }
}

pub fn set_check_run_output(ini: &mut Ini, run_dir: &Path) {
    ini.setstr("runtime", "log_dir", Some(&run_dir.to_string_lossy()));
    ini.setstr(
        "checker_output",
        "check_log_dir",
        Some(&run_dir.join("check").to_string_lossy()),
    );
    ini.setstr("runtime", "check_result_stdout_only", Some("false"));
}

fn validate_task_mode(ini: &Ini, mode: &Mode) -> Result<()> {
    let extract = extract_type(mode);
    let sink = sink_type(mode);
    ensure!(
        ini.get("extractor", "extract_type").as_deref() == Some(extract)
            && ini.get("sinker", "sink_type").as_deref() == Some(sink),
        "configuration must remain {} ([extractor].extract_type={extract}, [sinker].sink_type={sink})",
        mode.as_str()
    );
    Ok(())
}

pub fn validate_check_ini(ini: &Ini, expected: &Mode) -> Result<TaskConfig> {
    validate_task_mode(ini, expected)?;
    ensure!(
        !ini.get_map_ref().contains_key("precheck"),
        "standalone check does not support [precheck]"
    );
    // Validate what the engine will read after the CLI serializes this configuration.
    ensure!(
        ini.get("resumer", "resume_type")
            .is_none_or(|mode| mode.is_empty() || mode == "dummy"),
        "standalone check must start fresh; remove [resumer] or use resume_type=dummy"
    );
    let config = load_task_config(ini)?;
    ensure!(
        config
            .task_type()
            .is_some_and(|task| task.check == Some(CheckMode::Standalone)),
        "configuration must enable the standalone checker"
    );
    ensure!(
        config.extractor_basic.db_type == config.sinker_basic.db_type,
        "standalone check requires a same-engine pair (source {}, target {})",
        config.extractor_basic.db_type,
        config.sinker_basic.db_type
    );
    let db = &config.extractor_basic.db_type;
    for (section, url) in [
        ("extractor", &config.extractor_basic.url),
        ("sinker", &config.sinker_basic.url),
    ] {
        let matches_db = url.split_once("://").is_some_and(|(scheme, address)| {
            !address.is_empty()
                && DbType::from_scheme(scheme).is_ok_and(|db_type| &db_type.engine_type() == db)
        });
        ensure!(
            matches_db,
            "[{section}].url must use a {db} connection scheme"
        );
    }
    ensure!(
        matches!(config.resumer, ResumerConfig::Dummy),
        "standalone check must start fresh; remove [resumer] or use resume_type=dummy"
    );
    Ok(config)
}

thread_local! {
    static VALIDATING_TASK_INI: Cell<bool> = const { Cell::new(false) };
}

pub fn install_config_panic_hook() {
    let default_hook = panic::take_hook();
    panic::set_hook(Box::new(move |info| {
        if !VALIDATING_TASK_INI.get() {
            default_hook(info);
        }
    }));
}

fn load_task_config(ini: &Ini) -> Result<TaskConfig> {
    let loader = IniLoader {
        ini: parse_task_ini(ini.writes())?,
    };
    // The release loader panics on malformed typed fields. Keep invalid INIs on
    // the CLI error path without printing the panic payload, which can contain values.
    VALIDATING_TASK_INI.set(true);
    let result = panic::catch_unwind(|| TaskConfig::from_loader(&loader));
    VALIDATING_TASK_INI.set(false);
    let config = result.map_err(|_| anyhow!("invalid or missing task INI option"))??;
    let db = &config.extractor_basic.db_type;
    RdbFilter::from_config(&config.filter, db)?;
    RdbRouter::from_config(&config.router, db)?;
    Ok(config)
}

pub fn redact_task_ini(mut ini: Ini) -> String {
    for fields in ini.get_mut_map().values_mut() {
        for (key, value) in fields {
            let Some(value) = value else { continue };
            if key.contains("password")
                || key.contains("secret")
                || key.contains("token")
                || key.contains("username")
                || key.ends_with("access_key")
                || key.ends_with("access_key_id")
            {
                *value = "<redacted>".into();
            } else if key == "url" || key.ends_with("_url") {
                *value = redact_url(value);
            }
        }
    }
    ini.writes()
}

pub fn redact_url(value: &str) -> String {
    // JDBC/ADO strings and URLs with complex authorities may store credentials outside userinfo.
    if !value.contains("://") || value.contains(';') || value.starts_with("jdbc:") {
        return "<redacted>".into();
    }
    let Ok(mut url) = Url::parse(value) else {
        return "<redacted>".into();
    };
    if (url.password().is_some() && url.set_password(None).is_err())
        || (!url.username().is_empty() && url.set_username("").is_err())
    {
        return "<redacted>".into();
    }
    url.set_query(None);
    url.set_fragment(None);
    url.to_string()
}

#[derive(Debug)]
pub struct TaskConfigDetails {
    pub mode: String,
    pub source_db: String,
    pub target_db: String,
    pub source_url: String,
    pub target_url: String,
    pub runtime_log_dir: PathBuf,
    pub runtime_log4rs_file: PathBuf,
    pub preflight: bool,
}

pub fn inspect_task_config(ini: &Ini, workspace: &Path) -> TaskConfigDetails {
    let runtime_log_dir = resolve_workspace_path(
        workspace,
        ini.get("runtime", "log_dir").as_deref().unwrap_or("./logs"),
    );
    let runtime_log4rs_file = resolve_workspace_path(
        workspace,
        ini.get("runtime", "log4rs_file")
            .as_deref()
            .unwrap_or("./log4rs.yaml"),
    );
    let preflight =
        ini.get("precheck", "do_struct_init").is_some() && ini.get("precheck", "do_cdc").is_some();

    TaskConfigDetails {
        mode: ini
            .get("extractor", "extract_type")
            .unwrap_or_else(|| "file".to_string()),
        source_db: ini
            .get("extractor", "db_type")
            .unwrap_or_else(|| "-".to_string()),
        target_db: ini
            .get("sinker", "db_type")
            .unwrap_or_else(|| "-".to_string()),
        source_url: ini.get("extractor", "url").unwrap_or_default(),
        target_url: ini.get("sinker", "url").unwrap_or_default(),
        runtime_log_dir,
        runtime_log4rs_file,
        preflight,
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    const IMPORTED_CHECK: &str = r#"
[extractor]
db_type=mysql
extract_type=snapshot
url=mysql://src
[sinker]
db_type=mysql
sink_type=check
url=mysql://dst
"#;

    #[test]
    fn direct_connections_generate_both_check_modes() {
        for (mode, extract, parallel) in [
            (Mode::StructCheck, "struct", "serial"),
            (Mode::SnapshotCheck, "snapshot", "snapshot"),
        ] {
            let workspace = Path::new("/opt/ape-dts");
            let output = Path::new("/tmp/dts/runs/preview");
            let ini = build_check_ini(
                CreateConfig {
                    task_name: "orders_check".into(),
                    mode: mode.clone(),
                    source_url: "mysql://my-user:my-secret@src?password=query-secret".into(),
                    target_url: "mysql://dst".into(),
                    target_password: Some("target-secret".into()),
                    filter_do: Some("shop.*".into()),
                    filter_ignore: Some("shop.tmp_*".into()),
                    ..CreateConfig::default()
                },
                &DbType::Mysql,
                &DbType::Mysql,
                workspace,
            )
            .unwrap();
            let (ini, cfg) =
                prepare_check_ini(ini, "orders_check", &mode, workspace, output, &[]).unwrap();
            for (section, key, expected) in [
                ("global", "task_id", "orders_check"),
                ("extractor", "extract_type", extract),
                ("sinker", "sink_type", "check"),
                ("parallelizer", "parallel_type", parallel),
                ("filter", "do_tbs", "shop.*"),
                ("filter", "ignore_tbs", "shop.tmp_*"),
                ("runtime", "log_dir", "/tmp/dts/runs/preview"),
                ("runtime", "log4rs_file", "/opt/ape-dts/log4rs.yaml"),
                (
                    "checker_output",
                    "check_log_dir",
                    "/tmp/dts/runs/preview/check",
                ),
            ] {
                assert_eq!(ini.get(section, key).as_deref(), Some(expected));
            }
            assert!(matches!(cfg.resumer, ResumerConfig::Dummy));
            let preview = redact_task_ini(ini);
            for credential in ["my-user", "my-secret", "query-secret", "target-secret"] {
                assert!(!preview.contains(credential));
            }
        }
    }

    #[test]
    fn check_import_detects_mode_and_validates_effective_overrides() {
        let ini = parse_task_ini(IMPORTED_CHECK.into()).unwrap();
        assert_eq!(standalone_check_mode(&ini), Some(Mode::SnapshotCheck));
        for (extract, sink, expected) in [
            ("struct", "check", Some(Mode::StructCheck)),
            ("snapshot", "write", None),
            ("check_log", "check", None),
        ] {
            let mut ini = ini.clone();
            ini.setstr("extractor", "extract_type", Some(extract));
            ini.setstr("sinker", "sink_type", Some(sink));
            assert_eq!(standalone_check_mode(&ini), expected);
        }

        let prepare = |arg: &str| {
            prepare_check_ini(
                ini.clone(),
                "orders_check",
                &Mode::SnapshotCheck,
                Path::new("/opt/ape-dts"),
                Path::new("/tmp/dts/run"),
                &[arg.into()],
            )
        };
        let (_, cfg) = prepare("checker.sample_percent=25").unwrap();
        assert_eq!(cfg.checker.unwrap().sample_percent, Some(25));
        for invalid in [
            "extractor.extract_type=struct",
            "sinker.sink_type=write",
            "sinker.db_type=pg",
            "checker.sample_percent=101",
            "resumer.resume_type=from_target",
            "extractor.db_type=mssql",
            "checker.batch_size=invalid",
        ] {
            assert!(prepare(invalid).is_err(), "{invalid}");
        }
    }

    fn derive_for_test(source: &Ini, mode: &Mode) -> Result<Ini> {
        derive_task_ini(
            source,
            "original",
            "derived",
            mode,
            Path::new("/opt/source"),
            Path::new("/logs/derived"),
        )
    }

    #[test]
    fn derives_checks_from_cdc_connections_filters_and_routes() {
        let source = parse_task_ini(
            r#"
[extractor]
db_type=mysql
extract_type=cdc
url=mysql://src
username=replica
ssl_mode=require
ssl_ca_path=ca.pem
binlog_filename=mysql-bin.000013
[sinker]
db_type=mysql
sink_type=write
url=mysql://dst
[filter]
do_tbs=shop.*
ignore_tbs=shop.tmp_*
do_events=update
[router]
db_map=shop:archive
tb_map=shop.orders:archive.orders
col_map=json:[{"db":"shop","tb":"orders","col_map":{"id":"order_id"}}]
[parallelizer]
parallel_type=rdb_merge
[resumer]
resume_type=from_target
[checker_cdc]
is_enabled=true
"#
            .into(),
        )
        .unwrap();
        for mode in [Mode::StructCheck, Mode::SnapshotCheck] {
            let ini = derive_for_test(&source, &mode).unwrap();
            assert_eq!(standalone_check_mode(&ini), Some(mode.clone()));
            assert_eq!(ini.get("extractor", "username").as_deref(), Some("replica"));
            assert_eq!(
                ini.get("extractor", "ssl_ca_path").as_deref(),
                Some("/opt/source/ca.pem")
            );
            for (section, keys) in [
                ("filter", &["do_tbs", "ignore_tbs"][..]),
                ("router", &["db_map", "tb_map", "col_map"][..]),
            ] {
                for key in keys {
                    assert_eq!(ini.get(section, key), source.get(section, key));
                }
            }
            assert!(ini.get("extractor", "binlog_filename").is_none());
            assert!(ini.get("filter", "do_events").is_none());
            assert!(!ini.get_map_ref().contains_key("resumer"));
            assert!(!ini.get_map_ref().contains_key("checker_cdc"));
            assert_ne!(
                ini.get("parallelizer", "parallel_type"),
                source.get("parallelizer", "parallel_type")
            );
            validate_check_ini(&ini, &mode).unwrap();
        }

        let mut with_processor = source;
        with_processor.setstr("processor", "lua_code_file", Some("transform.lua"));
        let err = derive_for_test(&with_processor, &Mode::SnapshotCheck).unwrap_err();
        assert!(err.to_string().contains("[processor].lua_code_file"));
    }

    #[test]
    fn derived_migrations_copy_the_source_and_apply_explicit_overrides() {
        let source = parse_task_ini(
            "[global]
task_id=original
             [extractor]
db_type=mysql
extract_type=cdc
url=mysql://src
server_id=50019
             [sinker]
db_type=mysql
sink_type=write
url=mysql://dst
             [pipeline]
buffer_size=999
             [parallelizer]
parallel_type=rdb_merge
parallel_size=3
             [resumer]
resume_type=from_target
             [runtime]
log_dir=./custom-logs/original
log4rs_file=./log4rs.yaml
"
            .into(),
        )
        .unwrap();
        let derived = derive_for_test(&source, &Mode::Cdc).unwrap();
        assert_eq!(
            derived.get("extractor", "server_id").as_deref(),
            Some("50019")
        );
        let derived = prepare_derived_migration(
            derived,
            "derived",
            &Mode::Cdc,
            &[
                "extractor.server_id=50020".into(),
                "pipeline.buffer_size=1000".into(),
            ],
            Path::new("/opt/destination"),
        )
        .unwrap();
        for (section, key, expected) in [
            ("global", "task_id", "derived"),
            ("extractor", "extract_type", "cdc"),
            ("extractor", "server_id", "50020"),
            ("sinker", "url", "mysql://dst"),
            ("pipeline", "buffer_size", "1000"),
            ("parallelizer", "parallel_type", "rdb_merge"),
            ("parallelizer", "parallel_size", "3"),
            ("resumer", "resume_type", "from_target"),
            ("runtime", "log_dir", "/opt/source/custom-logs/derived"),
            ("runtime", "log4rs_file", "/opt/source/log4rs.yaml"),
        ] {
            assert_eq!(derived.get(section, key).as_deref(), Some(expected));
        }
        assert_eq!(source.get("global", "task_id").as_deref(), Some("original"));
        assert_eq!(
            source.get("pipeline", "buffer_size").as_deref(),
            Some("999")
        );
    }

    #[test]
    fn snapshot_checks_inherit_snapshot_event_filters() {
        let mut source = parse_task_ini(IMPORTED_CHECK.into()).unwrap();
        source.setstr("sinker", "sink_type", Some("write"));
        source.setstr("filter", "do_events", Some("update"));
        let ini = derive_for_test(&source, &Mode::SnapshotCheck).unwrap();
        assert_eq!(ini.get("filter", "do_events").as_deref(), Some("update"));

        let structure = derive_for_test(&source, &Mode::StructCheck).unwrap();
        assert!(structure.get("filter", "do_events").is_none());
    }

    #[test]
    fn inspect_task_config_resolves_runtime_paths_and_detects_preflight() {
        let ini = parse_task_ini(
            "[extractor]\nextract_type=struct\ndb_type=mysql\nurl=mysql://src\n\
             [sinker]\ndb_type=mysql\nurl=mysql://dst\n\
             [runtime]\nlog_dir=./logs/order_sync\nlog4rs_file=./log4rs.yaml\n\
             [precheck]\ndo_struct_init=true\ndo_cdc=false\n"
                .into(),
        )
        .unwrap();
        let workspace = Path::new("/opt/ape-dts");
        let details = inspect_task_config(&ini, workspace);
        assert_eq!(details.mode, "struct");
        assert_eq!(details.source_db, "mysql");
        assert_eq!(details.target_db, "mysql");
        assert_eq!(details.runtime_log_dir, workspace.join("logs/order_sync"));
        assert_eq!(details.runtime_log4rs_file, workspace.join("log4rs.yaml"));
        assert!(details.preflight);
    }

    fn paths() -> (&'static Path, &'static Path) {
        (
            Path::new("/tmp/dts/logs/order_task"),
            Path::new("/opt/ape-dts/log4rs.yaml"),
        )
    }

    #[test]
    fn default_snapshot_configs_load_for_all_cli_engines() {
        let (log_dir, log4rs_file) = paths();
        let cases = [
            (
                DbType::Mysql,
                "mysql://127.0.0.1:3306",
                "mysql://127.0.0.1:3307",
            ),
            (
                DbType::Pg,
                "postgres://127.0.0.1:5432/source",
                "postgres://127.0.0.1:5433/target",
            ),
            (
                DbType::Mongo,
                "mongodb://127.0.0.1:27017",
                "mongodb://127.0.0.1:27018",
            ),
            (
                DbType::Redis,
                "redis://127.0.0.1:6379",
                "redis://127.0.0.1:6380",
            ),
        ];

        for (db_type, source_url, target_url) in cases {
            let create = CreateConfig {
                task_name: format!("{}_default_snapshot", db_type.as_config_value()),
                source_url: source_url.to_string(),
                target_url: target_url.to_string(),
                ..CreateConfig::default()
            };
            let config =
                build_task_config(&create, &db_type, &db_type, log_dir, log4rs_file).unwrap();
            let config_path = std::env::temp_dir().join(format!(
                "dtscli-{}-{}-task-config.ini",
                db_type.as_config_value(),
                randomish_u64()
            ));
            std::fs::write(&config_path, config).unwrap();

            let result = TaskConfig::new(config_path.to_str().unwrap());
            let _ = std::fs::remove_file(&config_path);
            if let Err(err) = result {
                panic!(
                    "default {} config should load without --set overrides: {err:#}",
                    db_type.as_config_value()
                );
            }
        }
    }

    #[test]
    fn preflight_flags_follow_task_mode() {
        let (log_dir, log4rs_file) = paths();
        let cases = [
            (DbType::Mysql, Mode::Struct, "true", "false"),
            (DbType::Mysql, Mode::Snapshot, "false", "false"),
            (DbType::Mysql, Mode::Cdc, "false", "true"),
            (DbType::Redis, Mode::Snapshot, "false", "true"),
        ];

        for (db_type, mode, do_struct_init, do_cdc) in cases {
            let create = CreateConfig {
                task_name: "order_preflight".to_string(),
                mode,
                preflight: true,
                source_url: "mysql://src:3306".to_string(),
                target_url: "mysql://dst:3307".to_string(),
                mysql_server_id: Some("20001".to_string()),
                ..CreateConfig::default()
            };

            let actual =
                build_task_config(&create, &db_type, &db_type, log_dir, log4rs_file).unwrap();

            assert!(actual.contains(&format!(
                "[precheck]\ndo_struct_init={do_struct_init}\ndo_cdc={do_cdc}\n"
            )));
        }
    }

    #[test]
    fn filter_patterns_split_dbs_and_tbs_without_splitting_mysql_escapes() {
        assert_eq!(
            split_filter_patterns(
                "db_1,db_2.tb_2,`heh.e`.`ta,ble`,`db,3`,bar#foo,r#db[.]4#.r#tb[,]4#",
                &DbType::Mysql,
            )
            .unwrap(),
            FilterPatterns {
                dbs: "db_1,`db,3`,bar#foo".to_string(),
                tbs: "db_2.tb_2,`heh.e`.`ta,ble`,r#db[.]4#.r#tb[,]4#".to_string(),
            }
        );
    }

    #[test]
    fn filter_patterns_split_pg_escapes_and_reject_invalid_expressions() {
        assert_eq!(
            split_filter_patterns(r#""heh.e"."ta,ble",public"#, &DbType::Pg).unwrap(),
            FilterPatterns {
                dbs: "public".to_string(),
                tbs: r#""heh.e"."ta,ble""#.to_string(),
            }
        );
        assert!(split_filter_patterns("db.tb.column", &DbType::Mysql).is_err());
        assert!(split_filter_patterns("`db.tb", &DbType::Mysql).is_err());
        assert!(split_filter_patterns("db,,db.tb", &DbType::Mysql).is_err());
    }

    #[test]
    fn mode_2_struct_config_matches_expected() {
        let (log_dir, log4rs_file) = paths();
        let create = CreateConfig {
            task_name: "order_struct".to_string(),
            mode: Mode::Struct,
            source_url: "postgres://src:5432".to_string(),
            target_url: "postgres://dst:5433".to_string(),
            filter_do: Some("public".to_string()),
            ..CreateConfig::default()
        };

        let actual =
            build_task_config(&create, &DbType::Pg, &DbType::Pg, log_dir, log4rs_file).unwrap();

        let expected = r#"[global]
task_id=order_struct

[extractor]
db_type=pg
extract_type=struct
url=postgres://src:5432

[sinker]
db_type=pg
sink_type=struct
batch_size=1
url=postgres://dst:5433

[filter]
do_dbs=public
ignore_dbs=
do_tbs=
ignore_tbs=
do_events=

[router]
db_map=
tb_map=
col_map=

[parallelizer]
parallel_type=serial
parallel_size=1

[pipeline]
buffer_size=16000
checkpoint_interval_secs=10

[runtime]
log_level=info
log4rs_file=/opt/ape-dts/log4rs.yaml
log_dir=/tmp/dts/logs/order_task

"#;
        assert_eq!(actual, expected);
    }

    #[test]
    fn mode_3_snapshot_config_matches_expected() {
        let (log_dir, log4rs_file) = paths();
        let create = CreateConfig {
            task_name: "order_snapshot".to_string(),
            mode: Mode::Snapshot,
            source_url: "mysql://src:3306".to_string(),
            target_url: "mysql://dst:3307".to_string(),
            filter_do: Some("test_db.*".to_string()),
            filter_ignore: Some("test_db.tmp_*".to_string()),
            ..CreateConfig::default()
        };

        let actual = build_task_config(
            &create,
            &DbType::Mysql,
            &DbType::Mysql,
            log_dir,
            log4rs_file,
        )
        .unwrap();

        let expected = r#"[global]
task_id=order_snapshot

[extractor]
db_type=mysql
extract_type=snapshot
url=mysql://src:3306

[sinker]
db_type=mysql
sink_type=write
batch_size=100
url=mysql://dst:3307

[resumer]
resume_type=from_target

[filter]
do_dbs=
ignore_dbs=
do_tbs=test_db.*
ignore_tbs=test_db.tmp_*
do_events=

[router]
db_map=
tb_map=
col_map=

[parallelizer]
parallel_type=snapshot
parallel_size=8

[pipeline]
buffer_size=16000
checkpoint_interval_secs=10

[runtime]
log_level=info
log4rs_file=/opt/ape-dts/log4rs.yaml
log_dir=/tmp/dts/logs/order_task

"#;
        assert_eq!(actual, expected);
    }

    #[test]
    fn mongo_sharding_url_generates_plain_mongo_config_without_topology_flags() {
        let (log_dir, log4rs_file) = paths();
        let create = CreateConfig {
            task_name: "mongo_sharded_snapshot".to_string(),
            mode: Mode::Snapshot,
            source_url: "mongodb://mongos-src:27017".to_string(),
            target_url: "mongodb://mongos-dst:27017".to_string(),
            ..CreateConfig::default()
        };

        let actual = build_task_config(
            &create,
            &DbType::Mongo,
            &DbType::Mongo,
            log_dir,
            log4rs_file,
        )
        .unwrap();

        assert!(actual.contains(
            "[extractor]\ndb_type=mongo\nextract_type=snapshot\nurl=mongodb://mongos-src:27017\n"
        ));
        assert!(actual.contains(
            "[sinker]\ndb_type=mongo\nsink_type=write\nbatch_size=100\nurl=mongodb://mongos-dst:27017\n"
        ));
        assert!(actual.contains("[parallelizer]\nparallel_type=snapshot\nparallel_size=8\n"));
        assert!(!actual.contains("is_direct_connection"));
        assert!(!actual.contains("mongo_require_shard_key_filter"));
    }

    #[test]
    fn mode_4_cdc_config_matches_expected() {
        let (log_dir, log4rs_file) = paths();
        let create = CreateConfig {
            task_name: "order_cdc".to_string(),
            mode: Mode::Cdc,
            source_url: "postgres://src:5432".to_string(),
            target_url: "postgres://dst:5433".to_string(),
            filter_do: Some("public.orders".to_string()),
            do_events: Some("insert,update,delete".to_string()),
            pg_slot_name: Some("ape_dts_order_cdc".to_string()),
            ..CreateConfig::default()
        };

        let actual =
            build_task_config(&create, &DbType::Pg, &DbType::Pg, log_dir, log4rs_file).unwrap();

        let expected = r#"[global]
task_id=order_cdc

[extractor]
db_type=pg
extract_type=cdc
url=postgres://src:5432
slot_name=ape_dts_order_cdc
pub_name=ape_dts_order_cdc_publication_for_all_tables

[sinker]
db_type=pg
sink_type=write
batch_size=100
url=postgres://dst:5433

[resumer]
resume_type=from_target

[filter]
do_dbs=
ignore_dbs=
do_tbs=public.orders
ignore_tbs=
do_events=insert,update,delete

[router]
db_map=
tb_map=
col_map=

[parallelizer]
parallel_type=rdb_merge
parallel_size=8

[pipeline]
buffer_size=16000
checkpoint_interval_secs=10

[runtime]
log_level=info
log4rs_file=/opt/ape-dts/log4rs.yaml
log_dir=/tmp/dts/logs/order_task

"#;
        assert_eq!(actual, expected);
    }

    #[test]
    fn from_target_resumer_is_generated_only_for_migration_data_modes() {
        let (log_dir, log4rs_file) = paths();
        let cases = [
            (Mode::Struct, DbType::Mysql, false),
            (Mode::Struct, DbType::Pg, false),
            (Mode::StructCheck, DbType::Mysql, false),
            (Mode::SnapshotCheck, DbType::Mysql, false),
            (Mode::Snapshot, DbType::Mysql, true),
            (Mode::Snapshot, DbType::Pg, true),
            (Mode::Cdc, DbType::Mysql, true),
            (Mode::Cdc, DbType::Pg, true),
            (Mode::Snapshot, DbType::Mongo, true),
            (Mode::Cdc, DbType::Mongo, true),
            (Mode::Snapshot, DbType::Redis, true),
            (Mode::Cdc, DbType::Redis, true),
        ];

        for (mode, source_db, expected) in cases {
            let create = CreateConfig {
                task_name: "resumer_task".to_string(),
                mode,
                source_url: format!("{}://src", source_db.as_config_value()),
                target_url: "mysql://dst".to_string(),
                mysql_server_id: Some("20001".to_string()),
                ..CreateConfig::default()
            };

            let actual =
                build_task_config(&create, &source_db, &DbType::Mysql, log_dir, log4rs_file)
                    .unwrap();

            assert_eq!(
                actual.contains("[resumer]\nresume_type=from_target\n"),
                expected,
                "unexpected resumer config for mode={} source_db={}",
                create.mode.as_str(),
                source_db.as_config_value(),
            );
        }
    }

    #[test]
    fn infer_db_type_rejects_invalid_url_or_mismatch() {
        assert_eq!(
            infer_db_type("mysql://u:p@127.0.0.1:3306", None).unwrap(),
            DbType::Mysql
        );
        assert_eq!(
            infer_db_type("postgres://u:p@127.0.0.1:5432/postgres", None).unwrap(),
            DbType::Pg
        );
        assert_eq!(
            infer_db_type("mongodb://127.0.0.1:27017/admin", None).unwrap(),
            DbType::Mongo
        );
        assert_eq!(
            infer_db_type("redis://127.0.0.1:6379", None).unwrap(),
            DbType::Redis
        );
        assert!(infer_db_type("postgres://u:p@127.0.0.1:5432", None).is_err());
        assert!(infer_db_type("postgres://u:p@127.0.0.1:5432/", None).is_err());
        assert_eq!(
            infer_db_type("mongodb://127.0.0.1:27017", None).unwrap(),
            DbType::Mongo
        );
        assert_eq!(
            infer_db_type("mongodb://127.0.0.1:27017/", None).unwrap(),
            DbType::Mongo
        );
        assert_eq!(
            infer_db_type("mongodb+srv://cluster.example.com", None).unwrap(),
            DbType::Mongo
        );
        assert_eq!(
            infer_db_type("postgres://u:p@127.0.0.1:5432", Some(DbType::Pg)).unwrap(),
            DbType::Pg
        );
        assert_eq!(
            infer_db_type("mongodb://127.0.0.1:27017", Some(DbType::Mongo)).unwrap(),
            DbType::Mongo
        );
        assert!(infer_db_type("mysql:bad", None).is_err());
        assert!(infer_db_type("mysql://127.0.0.1:3306", Some(DbType::Pg)).is_err());
    }

    #[test]
    fn pg_slot_name_is_valid_and_bounded() {
        let slot = pg_slot_name_from_task_name("Order.Sync-Task");
        assert_eq!(slot, "ape_dts_order_sync_task");
        let long_slot = pg_slot_name_from_task_name("a".repeat(100).as_str());
        assert!(long_slot.len() <= 63);
        assert!(long_slot
            .chars()
            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_'));
    }

    #[test]
    fn parallelizer_defaults_follow_transfer_definition_shapes() {
        assert_eq!(
            default_parallelizer(&Mode::Struct, &DbType::Mysql),
            ParallelizerDefaults {
                parallel_type: "serial",
                parallel_size: 1,
            }
        );
        assert_eq!(
            default_parallelizer(&Mode::Snapshot, &DbType::Mysql),
            ParallelizerDefaults {
                parallel_type: "snapshot",
                parallel_size: 8,
            }
        );
        assert_eq!(
            default_parallelizer(&Mode::Snapshot, &DbType::Redis),
            ParallelizerDefaults {
                parallel_type: "redis",
                parallel_size: 8,
            }
        );
        assert_eq!(
            default_parallelizer(&Mode::Cdc, &DbType::Pg),
            ParallelizerDefaults {
                parallel_type: "rdb_merge",
                parallel_size: 8,
            }
        );
        assert_eq!(
            default_parallelizer(&Mode::Cdc, &DbType::Mongo),
            ParallelizerDefaults {
                parallel_type: "mongo",
                parallel_size: 8,
            }
        );
        assert_eq!(
            default_parallelizer(&Mode::Cdc, &DbType::Redis),
            ParallelizerDefaults {
                parallel_type: "redis",
                parallel_size: 8,
            }
        );
    }

    #[test]
    fn sinker_batch_size_defaults_follow_transfer_definition_shapes() {
        assert_eq!(default_sinker_batch_size(&Mode::Struct), 1);
        assert_eq!(default_sinker_batch_size(&Mode::Snapshot), 100);
        assert_eq!(default_sinker_batch_size(&Mode::Cdc), 100);
    }
}
