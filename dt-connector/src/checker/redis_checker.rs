use std::{
    collections::{BTreeSet, HashMap},
    time::{Duration, Instant},
};

use anyhow::{bail, Context, Result};
use chrono::Local;
use dt_common::{
    config::checker_config::CheckerConfig,
    filter::DtFilter,
    log_diff, log_miss, log_summary, log_warn,
    meta::{
        dt_data::{DtData, DtItem},
        redis::{
            rdb_value::{
                types::{RDB_TYPE_MODULE, RDB_TYPE_MODULE_2},
                RdbValue, RedisStream,
            },
            redis_entry::RedisEntry,
            redis_object::RedisObject,
        },
    },
    monitor::{counter_type::CounterType, task_metrics::TaskMetricsType},
    resource::ResourceKind,
    rid,
    router::DtRouter,
    utils::redis_util::RedisEndpoint,
};
use tokio::time::sleep;

use super::{
    base_checker::{is_summary_consistent, CheckContext},
    check_log::{CheckLog, CheckTableSummaryLog, DiffColValue},
};
use crate::extractor::redis::rdb::rdb_parser::RdbParser;

const STRING_CHUNK_BYTES: usize = 64 * 1024;
type Differences = HashMap<String, DiffColValue>;

enum Outcome {
    Equal,
    MissingTarget,
    Diff(Differences),
    Unstable,
}

#[derive(Clone, Debug)]
enum Expiry {
    Missing,
    Persistent,
    At { millis: i128, uncertainty: i128 },
}

impl Expiry {
    fn same(&self, other: &Self, tolerance: i128) -> bool {
        match (self, other) {
            (Self::Missing, Self::Missing) | (Self::Persistent, Self::Persistent) => true,
            (
                Self::At {
                    millis: a,
                    uncertainty: x,
                },
                Self::At {
                    millis: b,
                    uncertainty: y,
                },
            ) => (a - b).abs() <= tolerance + x + y,
            _ => false,
        }
    }

    fn label(&self, clock_epoch_ms: i64) -> String {
        match self {
            Self::Missing => "missing".into(),
            Self::Persistent => "persistent".into(),
            Self::At { millis, .. } => {
                let epoch_ms = i128::from(clock_epoch_ms) + millis;
                i64::try_from(epoch_ms)
                    .ok()
                    .and_then(chrono::DateTime::from_timestamp_millis)
                    .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
                    .unwrap_or_else(|| format!("epoch milliseconds {epoch_ms}"))
            }
        }
    }
}

struct Metadata {
    kind: String,
    expiry: Expiry,
}

impl Metadata {
    fn exists(&self) -> bool {
        self.kind != "none" && !matches!(self.expiry, Expiry::Missing)
    }
}

/// Standalone Redis comparison of extracted source entries against the target.
pub struct RedisChecker {
    target: RedisEndpoint,
    filter: DtFilter,
    router: Option<DtRouter>,
    page_size: usize,
    tolerance: i128,
    sample_percent: Option<u8>,
    clock: Instant,
    clock_epoch_ms: i64,
    ctx: CheckContext,
    length_only_count: u64,
    failed: bool,
    closed: bool,
}

impl RedisChecker {
    pub fn new(
        target: RedisEndpoint,
        filter: DtFilter,
        router: Option<DtRouter>,
        config: &CheckerConfig,
        ttl_tolerance_ms: u64,
        mut ctx: CheckContext,
    ) -> anyhow::Result<Self> {
        validate_routes(router.as_ref(), &filter, target.is_cluster())?;
        let started_at = Local::now();
        ctx.summary.start_time = started_at.to_rfc3339();
        Ok(Self {
            target,
            filter,
            router,
            page_size: config.batch_size.clamp(1, 1000),
            tolerance: i128::from(ttl_tolerance_ms),
            sample_percent: config.sample_percent,
            clock: Instant::now(),
            clock_epoch_ms: started_at.timestamp_millis(),
            ctx,
            length_only_count: 0,
            failed: false,
            closed: false,
        })
    }

    fn selected(&self, key: &CheckKey) -> anyhow::Result<bool> {
        Ok(!self.filter.filter(rid!(key.db.clone()))?
            && !self.filter.filter_redis_key(&key.key)
            && sampled(key.db.parse()?, &key.key, self.sample_percent))
    }
    fn target_database(&self, db: i64) -> anyhow::Result<i64> {
        map_db(self.router.as_ref(), db)
    }
    async fn compare_snapshot(&mut self, entry: &mut RedisEntry) -> anyhow::Result<Outcome> {
        let db = self.target_database(entry.db_id)?;
        let key = entry.key.as_bytes();
        let source_expiry = match entry.expire_at_ms {
            Some(deadline) => {
                let remaining =
                    i128::from(deadline) - i128::from(chrono::Utc::now().timestamp_millis());
                if remaining <= 0 {
                    let target = metadata(&mut self.target, db, key, self.clock).await?;
                    return Ok(if target.exists() {
                        Outcome::Diff(HashMap::from([(
                            "existence".into(),
                            difference(None, Some("present".into())),
                        )]))
                    } else {
                        Outcome::Equal
                    });
                }
                Expiry::At {
                    millis: self.clock.elapsed().as_millis() as i128 + remaining,
                    uncertainty: 1,
                }
            }
            None if entry.expire_ms == 0 => Expiry::Persistent,
            None => {
                bail!("Redis checker requires an absolute expiration deadline for expiring entries")
            }
        };
        let before = metadata(&mut self.target, db, key, self.clock).await?;
        if !before.exists() {
            return Ok(Outcome::MissingTarget);
        }
        let kind = entry.get_type();
        let mut differences = Differences::new();
        if kind != before.kind {
            differences.insert(
                "type".into(),
                difference(Some(kind.clone()), Some(before.kind.clone())),
            );
        } else if let Some(mut diff) = self.snapshot_content_diff(entry, db, &kind).await? {
            diff.src_type = Some(kind);
            diff.dst_type = Some(before.kind.clone());
            differences.insert("value".into(), diff);
        }
        if !source_expiry.same(&before.expiry, self.tolerance) {
            differences.insert(
                "ttl".into(),
                difference(
                    Some(source_expiry.label(self.clock_epoch_ms)),
                    Some(before.expiry.label(self.clock_epoch_ms)),
                ),
            );
        }
        let after = metadata(&mut self.target, db, entry.key.as_bytes(), self.clock).await?;
        if before.kind != after.kind || !before.expiry.same(&after.expiry, self.tolerance) {
            return Ok(Outcome::Unstable);
        }
        Ok(if differences.is_empty() {
            Outcome::Equal
        } else {
            Outcome::Diff(differences)
        })
    }

    async fn snapshot_content_diff(
        &mut self,
        entry: &mut RedisEntry,
        db: i64,
        kind: &str,
    ) -> anyhow::Result<Option<DiffColValue>> {
        RdbParser::decode_raw(entry).await?;
        let key = entry.key.as_bytes();
        let expected_len = match (&entry.rdb_value, &entry.value) {
            (Some(RdbValue::Metadata(meta)), _) => meta.logic_len,
            (_, RedisObject::String(value)) => value.value.bytes.len(),
            (_, RedisObject::List(value)) => value.elements.len(),
            (_, RedisObject::Hash(value)) => value.value.len(),
            (_, RedisObject::Set(value)) => value.elements.len(),
            (_, RedisObject::Zset(value)) => value.elements.len(),
            (_, RedisObject::Stream(value)) => value
                .events
                .iter()
                .filter(|e| matches!(e, RedisStream::Entry { .. }))
                .count(),
            _ => bail!("Redis checker requires a complete RDB value"),
        };
        let command = match kind {
            "string" => "STRLEN",
            "list" => "LLEN",
            "hash" => "HLEN",
            "set" => "SCARD",
            "zset" => "ZCARD",
            "stream" => "XLEN",
            _ => bail!("Redis checker does not support value type: {kind}"),
        };
        let length: usize = self
            .target
            .query(db, key, redis::cmd(command).arg(key))
            .await?;
        // Split keys are checked once, using their final metadata. Equal lengths do not guarantee equal contents.
        if matches!(entry.rdb_value, Some(RdbValue::Metadata(_)))
            || (length != expected_len && kind != "string")
        {
            return Ok(length_difference(kind, expected_len, length));
        }
        match &entry.value {
            RedisObject::String(value) => {
                let bytes = value.value.as_bytes();
                let max_len = expected_len.max(length);
                // A length mismatch already proves a difference. Read near the
                // shorter end to show it without traversing a large common prefix.
                let first = if length != expected_len && max_len > PREVIEW_BYTES {
                    expected_len.min(length).saturating_sub(PREVIEW_BYTES / 2)
                } else {
                    0
                };
                for start in (first..max_len).step_by(STRING_CHUNK_BYTES) {
                    let end = start.saturating_add(STRING_CHUNK_BYTES).min(max_len);
                    let expected = bytes.get(start..end.min(bytes.len())).unwrap_or_default();
                    let found: Vec<u8> = self
                        .target
                        .query(
                            db,
                            key,
                            redis::cmd("GETRANGE").arg(key).arg(start).arg(end - 1),
                        )
                        .await?;
                    if found != expected {
                        return Ok(Some(string_difference(expected, &found, start)));
                    }
                }
            }
            RedisObject::List(value) => {
                for (page, expected) in value.elements.chunks(self.page_size).enumerate() {
                    let start = page * self.page_size;
                    let found: Vec<Vec<u8>> = self
                        .target
                        .query(
                            db,
                            key,
                            redis::cmd("LRANGE")
                                .arg(key)
                                .arg(start)
                                .arg(start + expected.len() - 1),
                        )
                        .await?;
                    for (offset, item) in expected.iter().enumerate() {
                        let actual = found.get(offset).map(Vec::as_slice);
                        if actual != Some(item.as_bytes()) {
                            let index = start + offset;
                            let render = |bytes| format!("index {index}: {}", preview(bytes));
                            return Ok(Some(difference(
                                Some(render(item.as_bytes())),
                                actual.map(render),
                            )));
                        }
                    }
                }
            }
            RedisObject::Hash(value) => {
                let mut fields = value.value.iter();
                loop {
                    let page: Vec<_> = fields.by_ref().take(self.page_size).collect();
                    if page.is_empty() {
                        break;
                    }
                    let mut cmd = redis::cmd("HMGET");
                    cmd.arg(key);
                    for (field, (_, expiry)) in &page {
                        anyhow::ensure!(
                            expiry.is_none(),
                            "Redis checker does not support hash-field expiration"
                        );
                        cmd.arg(field.as_bytes());
                    }
                    let found: Vec<Option<Vec<u8>>> = self.target.query(db, key, &cmd).await?;
                    for (i, (field, (expected, _))) in page.iter().enumerate() {
                        let actual = found.get(i).and_then(Option::as_deref);
                        if actual != Some(expected.as_bytes()) {
                            let field = preview(field.as_bytes());
                            let render = |bytes| format!("field {field:?}: {}", preview(bytes));
                            return Ok(Some(difference(
                                Some(render(expected.as_bytes())),
                                actual.map(render),
                            )));
                        }
                    }
                }
            }
            RedisObject::Set(value) => {
                for page in value.elements.chunks(self.page_size) {
                    let mut pipeline = redis::pipe();
                    for member in page {
                        pipeline.cmd("SISMEMBER").arg(key).arg(member.as_bytes());
                    }
                    let found: Vec<bool> = self.target.pipeline(db, key, &pipeline).await?;
                    anyhow::ensure!(
                        found.len() == page.len(),
                        "invalid Redis membership response"
                    );
                    if let Some(i) = found.iter().position(|present| !present) {
                        return Ok(Some(difference(
                            Some(format!("member {:?}", preview(page[i].as_bytes()))),
                            None,
                        )));
                    }
                }
            }
            RedisObject::Zset(value) => {
                for page in value.elements.chunks(self.page_size) {
                    let mut pipeline = redis::pipe();
                    for item in page {
                        pipeline.cmd("ZSCORE").arg(key).arg(item.member.as_bytes());
                    }
                    let found: Vec<Option<f64>> = self.target.pipeline(db, key, &pipeline).await?;
                    anyhow::ensure!(found.len() == page.len(), "invalid Redis score response");
                    for (score, expected) in found.iter().zip(page) {
                        let expected_score: f64 =
                            std::str::from_utf8(expected.score.as_bytes())?.parse()?;
                        if *score != Some(expected_score) {
                            let member = preview(expected.member.as_bytes());
                            let render = |score: f64| format!("member {member:?}: {score}");
                            return Ok(Some(difference(
                                Some(render(expected_score)),
                                score.map(render),
                            )));
                        }
                    }
                }
            }
            RedisObject::Stream(value) => {
                let mut entries = value.events.iter().filter_map(|event| match event {
                    RedisStream::Entry { id, fields } => Some((id.as_bytes(), fields.as_slice())),
                    _ => None,
                });
                let mut start = "-".to_string();
                loop {
                    let page: Vec<_> = entries.by_ref().take(self.page_size).collect();
                    if page.is_empty() {
                        break;
                    }
                    let found: Vec<(String, Vec<Vec<u8>>)> = self
                        .target
                        .query(
                            db,
                            key,
                            redis::cmd("XRANGE")
                                .arg(key)
                                .arg(&start)
                                .arg("+")
                                .arg("COUNT")
                                .arg(page.len()),
                        )
                        .await?;
                    for (i, (id, expected)) in page.into_iter().enumerate() {
                        let Some((actual_id, fields)) = found.get(i) else {
                            return Ok(Some(difference(
                                Some(format!("entry ID {}", preview(id))),
                                None,
                            )));
                        };
                        if actual_id.as_bytes() != id {
                            return Ok(Some(difference(
                                Some(format!("entry ID {}", preview(id))),
                                Some(format!("entry ID {actual_id}")),
                            )));
                        }
                        if fields != expected {
                            let index = first_difference(expected, fields) / 2;
                            let render = |values: &[Vec<u8>]| {
                                let field = values.get(index * 2)?;
                                let value = values.get(index * 2 + 1)?;
                                Some(format!(
                                    "entry {actual_id}, field {:?}: {}",
                                    preview(field),
                                    preview(value)
                                ))
                            };
                            return Ok(Some(difference(render(expected), render(fields))));
                        }
                    }
                    let Some((last, _)) = found.last() else {
                        bail!("empty Redis stream page");
                    };
                    let Some(next) = next_stream_id(last)? else {
                        break;
                    };
                    start = next;
                }
                let expected_id = value
                    .events
                    .iter()
                    .find_map(|event| match event {
                        RedisStream::SetId { last_id, .. } => Some(last_id.as_bytes()),
                        _ => None,
                    })
                    .context("RDB stream lacks its last-generated-id")?;
                let info: Vec<redis::Value> = self
                    .target
                    .query(db, key, redis::cmd("XINFO").arg("STREAM").arg(key))
                    .await?;
                let actual_id = stream_last_id(&info)?;
                if actual_id.as_bytes() != expected_id {
                    return Ok(Some(difference(
                        Some(format!("last-generated-id {}", preview(expected_id))),
                        Some(format!("last-generated-id {actual_id}")),
                    )));
                }
            }
            _ => bail!("unsupported Redis value"),
        }
        Ok(None)
    }
}

impl RedisChecker {
    fn target_db(&self, db: &str) -> anyhow::Result<String> {
        Ok(self.target_database(db.parse()?)?.to_string())
    }
    pub fn sink_ids(&self) -> Vec<String> {
        self.target.node_ids()
    }
    async fn compare_item(&mut self, entry: &mut RedisEntry) -> anyhow::Result<Outcome> {
        match self.compare_snapshot(entry).await {
            Err(error) if unstable_read(&error) => Ok(Outcome::Unstable),
            result => result,
        }
    }
}

impl RedisChecker {
    pub async fn check_raw(&mut self, data: Vec<DtItem>) -> anyhow::Result<()> {
        let result = self.check_items(data).await;
        self.failed |= result.is_err();
        result
    }
    async fn check_items(&mut self, items: Vec<DtItem>) -> Result<()> {
        let mut pending = Vec::new();
        let mut checked = 0;
        for item in items {
            let mut entry = match item.dt_data {
                DtData::Heartbeat {} | DtData::Begin { .. } | DtData::Commit { .. } => continue,
                DtData::Redis { entry } => entry,
                _ => bail!("Redis checker received non-Redis data"),
            };
            let Some(key) = snapshot_key(&entry) else {
                continue;
            };
            if !self.selected(&key)? {
                continue;
            }
            if matches!(entry.value_type_byte, RDB_TYPE_MODULE | RDB_TYPE_MODULE_2) {
                log_warn!(
                    "skip Redis module value check: db={}, key_hex={}",
                    key.db,
                    hex::encode(&key.key)
                );
                self.ctx.summary.skip_count += 1;
                let mut table = self.table(&key.db)?;
                table.skip_count = 1;
                self.ctx.summary.merge_table(table);
                continue;
            }
            if matches!(entry.rdb_value, Some(RdbValue::Metadata(_))) {
                self.length_only_count += 1;
            }
            let outcome = self.compare_item(&mut entry).await?;
            self.record_checked(&key.db, 1)?;
            checked += 1;
            if !matches!(outcome, Outcome::Equal) {
                pending.push((entry, key, outcome));
            }
        }
        // Retain the incoming snapshot only for this bounded batch, including retries.
        for _ in 0..self.ctx.max_retries {
            if pending.is_empty() {
                break;
            }
            sleep(Duration::from_secs(self.ctx.retry_interval_secs)).await;
            let mut remaining = Vec::new();
            for (mut entry, key, _) in pending {
                let outcome = self.compare_item(&mut entry).await?;
                if !matches!(outcome, Outcome::Equal) {
                    remaining.push((entry, key, outcome));
                }
            }
            pending = remaining;
        }
        for (_, key, outcome) in pending {
            self.record_result(&key, outcome).await?;
        }
        self.ctx
            .base_sinker
            .update_serial_monitor(checked, 0)
            .await?;
        Ok(())
    }

    fn table(&self, db: &str) -> anyhow::Result<CheckTableSummaryLog> {
        let target = self.target_db(db)?;
        Ok(CheckTableSummaryLog {
            db: db.to_string(),
            target_db: (db != target).then(|| target.to_string()),
            ..Default::default()
        })
    }

    fn record_checked(&mut self, db: &str, count: usize) -> anyhow::Result<()> {
        self.ctx.summary.checked_count += count;
        let mut table = self.table(db)?;
        table.checked_count = count;
        self.ctx.summary.merge_table(table);
        Ok(())
    }

    async fn record_result(&mut self, key: &CheckKey, outcome: Outcome) -> anyhow::Result<()> {
        let mut table = self.table(&key.db)?;
        let differences = match outcome {
            Outcome::Equal => return Ok(()),
            Outcome::MissingTarget => {
                self.ctx.summary.miss_count += 1;
                table.miss_count = 1;
                self.ctx
                    .add_checker_counter(CounterType::CheckerMissCount, 1)
                    .await;
                self.ctx
                    .add_checker_metric(TaskMetricsType::CheckerMissCount, 1);
                Differences::new()
            }
            Outcome::Diff(differences) => {
                self.ctx.summary.diff_count += 1;
                table.diff_count = 1;
                self.ctx
                    .add_checker_counter(CounterType::CheckerDiffCount, 1)
                    .await;
                self.ctx
                    .add_checker_metric(TaskMetricsType::CheckerDiffCount, 1);
                differences
            }
            Outcome::Unstable => {
                self.ctx.summary.skip_count += 1;
                table.skip_count = 1;
                HashMap::from([("unstable".into(), difference(None, None))])
            }
        };
        self.ctx.summary.merge_table(table);
        let target = self.target_db(&key.db)?;
        let log = CheckLog {
            db: key.db.to_string(),
            schema: String::new(),
            tb: display_key(&key.key),
            target_db: (target != key.db).then(|| target.to_string()),
            target_schema: None,
            target_tb: None,
            id_col_values: HashMap::new(),
            diff_col_values: differences,
            src_row: None,
            dst_row: None,
        };
        let json = serde_json::to_string(&log)?;
        if log.diff_col_values.is_empty() {
            log_miss!("{}", json);
        } else {
            log_diff!("{}", json);
        }
        Ok(())
    }

    pub async fn close(&mut self) -> anyhow::Result<()> {
        if self.closed {
            return Ok(());
        }
        if self.failed {
            self.ctx.summary.skip_count += 1;
        }
        if self.length_only_count > 0 {
            log_warn!("Redis checker selected {} large keys for length-only comparison. Equal lengths do not guarantee equal contents.", self.length_only_count);
        }
        self.ctx.summary.end_time = Local::now().to_rfc3339();
        self.ctx.summary.is_consistent = is_summary_consistent(&self.ctx.summary, self.failed);
        self.ctx.summary.sort_tables();
        if let Some(summary) = &self.ctx.global_summary {
            summary.lock().await.merge(&self.ctx.summary);
        } else {
            log_summary!("{}", serde_json::to_string(&self.ctx.summary)?);
        }
        self.closed = true;
        anyhow::ensure!(!self.failed, "Redis checker failed before finalization");
        Ok(())
    }
}

fn unstable_read(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<redis::RedisError>()
        .is_some_and(|e| e.code() == Some("WRONGTYPE") || e.detail() == Some("no such key"))
}
fn display_key(key: &[u8]) -> String {
    match std::str::from_utf8(key) {
        Ok(text) if !text.starts_with("hex:") => text.to_owned(),
        // Reserve the prefix so a literal key cannot be confused with a binary key.
        _ => format!("hex:{}", hex::encode(key)),
    }
}

fn display_bytes(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) => text.to_owned(),
        Err(_) => format!("hex:{}", hex::encode(bytes)),
    }
}

const PREVIEW_BYTES: usize = 128;

fn preview(bytes: &[u8]) -> String {
    if bytes.len() <= PREVIEW_BYTES {
        return display_bytes(bytes);
    }
    let prefix = match std::str::from_utf8(&bytes[..PREVIEW_BYTES]) {
        Ok(text) => text.to_owned(),
        Err(error) if error.error_len().is_none() => display_bytes(&bytes[..error.valid_up_to()]),
        Err(_) => display_bytes(&bytes[..PREVIEW_BYTES]),
    };
    format!("{prefix}… ({} bytes)", bytes.len())
}

fn first_difference<T: PartialEq>(src: &[T], dst: &[T]) -> usize {
    src.iter()
        .zip(dst)
        .position(|(a, b)| a != b)
        .unwrap_or_else(|| src.len().min(dst.len()))
}

fn string_difference(src: &[u8], dst: &[u8], start: usize) -> DiffColValue {
    if start == 0 && src.len().max(dst.len()) <= PREVIEW_BYTES {
        return difference(Some(preview(src)), Some(preview(dst)));
    }
    let index = first_difference(src, dst);
    let render = |bytes: &[u8]| {
        let suffix = bytes.get(index..)?;
        if suffix.is_empty() {
            return None;
        }
        Some(format!("byte {}: {}", start + index, preview(suffix)))
    };
    difference(render(src), render(dst))
}

// A key is complete at either its single raw value or the end of a split sequence.
fn snapshot_key(entry: &RedisEntry) -> Option<CheckKey> {
    match entry.rdb_value {
        Some(RdbValue::Raw(_) | RdbValue::Metadata(_)) => Some(CheckKey {
            db: entry.db_id.to_string(),
            key: entry.key.bytes.clone(),
        }),
        _ => None,
    }
}

fn length_difference(kind: &str, expected: usize, actual: usize) -> Option<DiffColValue> {
    (expected != actual).then(|| {
        let unit = if kind == "string" {
            "bytes"
        } else {
            "elements"
        };
        difference(
            Some(format!("{expected} {unit}")),
            Some(format!("{actual} {unit}")),
        )
    })
}

fn difference(src: Option<String>, dst: Option<String>) -> DiffColValue {
    DiffColValue {
        src,
        dst,
        src_type: None,
        dst_type: None,
    }
}

fn validate_routes(
    router: Option<&DtRouter>,
    filter: &DtFilter,
    target_cluster: bool,
) -> anyhow::Result<()> {
    let Some(router) = router else {
        return Ok(());
    };
    let mut targets = BTreeSet::new();
    if let Some(databases) = router.resource_routers().get(&ResourceKind::Database) {
        for (source, target) in databases.mappings() {
            let source: i64 = source.segments()[0]
                .parse()
                .context("invalid source Redis database")?;
            let target: i64 = target.segments()[0]
                .parse()
                .context("invalid target Redis database")?;
            if filter.filter(rid!(source.to_string()))? {
                continue;
            }
            anyhow::ensure!(
                source >= 0 && target >= 0,
                "Redis databases must be nonnegative"
            );
            anyhow::ensure!(
                !target_cluster || target == 0,
                "Redis Cluster target only supports db 0"
            );
            anyhow::ensure!(
                targets.insert(target),
                "Redis check requires one-to-one database routes"
            );
            if source != target
                && !filter.filter(rid!(target.to_string()))?
                && map_db(Some(router), target)? == target
            {
                bail!("Redis check route collides with an unrenamed source database; select source databases explicitly");
            }
        }
    }
    Ok(())
}

fn map_db(router: Option<&DtRouter>, db: i64) -> anyhow::Result<i64> {
    let Some(router) = router else {
        return Ok(db);
    };
    let mapped: String = router.forward(rid!(db.to_string()))?;
    mapped
        .parse()
        .context("invalid Redis checker database mapping")
}

fn sampled(db: i64, key: &[u8], percent: Option<u8>) -> bool {
    // Use a stable FNV-1a hash of the source database and key.
    let hash = db
        .to_le_bytes()
        .iter()
        .chain(key)
        .fold(0xcbf29ce484222325u64, |hash, b| {
            (hash ^ u64::from(*b)).wrapping_mul(0x100000001b3)
        });
    percent.is_none_or(|percent| hash % 100 < u64::from(percent))
}

async fn metadata(
    endpoint: &mut RedisEndpoint,
    db: i64,
    key: &[u8],
    clock: Instant,
) -> anyhow::Result<Metadata> {
    let before = clock.elapsed().as_millis() as i128;
    let mut pipeline = redis::pipe();
    pipeline.cmd("TYPE").arg(key).cmd("PTTL").arg(key);
    let (kind, ttl): (String, i64) = endpoint.pipeline(db, key, &pipeline).await?;
    let after = clock.elapsed().as_millis() as i128;
    let expiry = match ttl {
        -2 => Expiry::Missing,
        -1 => Expiry::Persistent,
        n if n >= 0 => Expiry::At {
            millis: (before + after) / 2 + i128::from(n),
            uncertainty: (after - before + 1) / 2,
        },
        _ => bail!("invalid Redis PTTL response: {ttl}"),
    };
    Ok(Metadata { kind, expiry })
}

fn next_stream_id(id: &str) -> anyhow::Result<Option<String>> {
    let (millis, sequence) = id.split_once('-').context("invalid Redis stream ID")?;
    let millis: u64 = millis.parse()?;
    let sequence: u64 = sequence.parse()?;
    Ok(if let Some(next) = sequence.checked_add(1) {
        Some(format!("{millis}-{next}"))
    } else {
        millis.checked_add(1).map(|next| format!("{next}-0"))
    })
}

fn stream_last_id(values: &[redis::Value]) -> anyhow::Result<String> {
    anyhow::ensure!(values.len() % 2 == 0, "invalid Redis XINFO STREAM response");
    for pair in values.chunks_exact(2) {
        if redis::from_redis_value::<String>(&pair[0])? == "last-generated-id" {
            return redis::from_redis_value(&pair[1]).map_err(Into::into);
        }
    }
    bail!("Redis XINFO STREAM response lacks last-generated-id")
}

#[cfg(test)]
mod tests {
    use dt_common::meta::redis::{
        rdb_value::{RdbMetadata, RdbValue},
        redis_entry::RedisEntry,
        redis_object::RedisString,
    };

    use super::{display_key, length_difference, snapshot_key};

    #[test]
    fn snapshot_checks_only_complete_values() {
        let mut entry = RedisEntry::new();
        entry.key = RedisString::from("key".to_owned());
        entry.db_id = 3;
        for value in [
            None,
            Some(RdbValue::Del),
            Some(RdbValue::List(RedisString::new())),
            Some(RdbValue::ExpireAt(123)),
        ] {
            entry.rdb_value = value;
            assert!(snapshot_key(&entry).is_none());
        }
        for value in [
            RdbValue::Raw(vec![0]),
            RdbValue::Metadata(RdbMetadata {
                encoded_size: 4,
                logic_len: 1,
            }),
        ] {
            entry.rdb_value = Some(value);
            let key = snapshot_key(&entry).unwrap();
            assert_eq!(key.db, "3");
            assert_eq!(key.key, b"key");
        }
    }

    #[test]
    fn length_only_comparison_distinguishes_bytes_from_members() {
        for (kind, unit) in [
            ("string", "bytes"),
            ("hash", "elements"),
            ("stream", "elements"),
        ] {
            assert!(length_difference(kind, 7, 7).is_none());
            let diff = length_difference(kind, 7, 0).unwrap();
            assert_eq!(diff.src, Some(format!("7 {unit}")));
            assert_eq!(diff.dst, Some(format!("0 {unit}")));
        }
    }

    #[test]
    fn display_key_keeps_text_readable_and_binary_keys_unambiguous() {
        assert_eq!(display_key("dtscheck:中文".as_bytes()), "dtscheck:中文");
        assert_eq!(display_key(b""), "");
        assert_eq!(display_key(b"\0\xff"), "hex:00ff");
        assert_eq!(display_key(b"hex:00ff"), "hex:6865783a30306666");
    }
}

struct CheckKey {
    db: String,
    key: Vec<u8>,
}
