use std::{
    borrow::Cow,
    collections::{BTreeSet, HashMap},
};

use anyhow::Context;
use dt_common::config::config_enums::DbType;
use dt_common::rid;
use dt_common::{
    error::{ErrorCode, ErrorReport},
    log_diff, log_miss, log_sql, log_warn,
    meta::{
        col_value::ColValue, mongo::mongo_constant::MongoConstants, pg::pg_value_type::PgValueType,
        rdb_tb_meta::RdbTbMeta, row_data::RowData, row_type::RowType,
    },
    monitor::{
        counter_type::CounterType, task_metrics::TaskMetricsType,
        task_monitor_handle::TaskMonitorHandle,
    },
    utils::limit_queue::LimitedQueue,
};
use mongodb::bson::Document;
use tokio::time::{sleep, Duration, Instant};

use super::{
    cdc_state::build_identity_key, retry_buffer::RetryItem, CheckContext, CheckEntry,
    CheckInconsistency, Checker, CheckerStoreKey, CheckerTbMeta, DataChecker, RecheckKey,
};
use crate::{
    checker::check_log::{to_json_line, CheckLog, DiffColValue},
    sinker::mongo::mongo_cmd,
};

impl<C: Checker> DataChecker<C> {
    const MAX_DIFF_COLS: usize = 8;

    fn is_missing_target(error: &anyhow::Error) -> bool {
        matches!(
            ErrorReport::from_anyhow(error).code,
            ErrorCode::ObjectNotFound | ErrorCode::DatabaseNotFound
        )
    }

    async fn load_source_table_meta(&mut self, source_row: &RowData) -> anyhow::Result<RdbTbMeta> {
        let meta_manager = self
            .ctx
            .extractor_meta_manager
            .as_mut()
            .context("source table metadata manager is not initialized")?;
        Ok(meta_manager
            .get_tb_meta(&source_row.db, &source_row.schema, &source_row.tb)
            .await?
            .clone())
    }

    fn build_missing_target_entry(
        target_row: &RowData,
        source_row: &RowData,
        source_meta: &RdbTbMeta,
        output_full_row: bool,
        full_row: bool,
    ) -> anyhow::Result<(u128, CheckEntry)> {
        let row_key = Self::row_match_key(source_row, source_meta, full_row)?
            .context("source row has a NULL key component")?;
        let key = RecheckKey::from_row_data(source_row, &source_meta.id_cols)?;
        let db_changed = source_row.db != target_row.db;
        let target_changed =
            source_row.schema != target_row.schema || source_row.tb != target_row.tb;
        let id_col_values = Self::build_id_col_values(source_row, source_meta).unwrap_or_default();
        let src_row = output_full_row
            .then(|| Self::clone_row_values(source_row))
            .flatten();
        let entry = CheckEntry {
            key,
            log: CheckLog {
                db: source_row.db.clone(),
                schema: source_row.schema.clone(),
                tb: source_row.tb.clone(),
                target_db: db_changed.then(|| target_row.db.clone()),
                target_schema: target_changed.then(|| target_row.schema.clone()),
                target_tb: target_changed.then(|| target_row.tb.clone()),
                id_col_values,
                diff_col_values: HashMap::new(),
                src_row,
                dst_row: None,
            },
            revise_sql: None,
            diff_cols: None,
        };
        Ok((row_key, entry))
    }

    async fn record_missing_target_rows(
        &mut self,
        target_rows: Vec<RowData>,
    ) -> anyhow::Result<usize> {
        let first_target_row = target_rows.first().context("checker group is empty")?;
        let first_source_row = self
            .ctx
            .router
            .as_ref()
            .map(|router| router.reverse_route_row(first_target_row.clone()))
            .transpose()?
            .unwrap_or_else(|| first_target_row.clone());
        let source_meta = self.load_source_table_meta(&first_source_row).await?;
        let target_db = first_target_row.db.clone();
        let target_schema = first_target_row.schema.clone();
        let target_tb = first_target_row.tb.clone();
        let mut checked_count = 0;

        for target_row in target_rows {
            let source_row = self
                .ctx
                .router
                .as_ref()
                .map(|router| router.reverse_route_row(target_row.clone()))
                .transpose()?
                .unwrap_or_else(|| target_row.clone());
            match Self::build_missing_target_entry(
                &target_row,
                &source_row,
                &source_meta,
                self.ctx.output_full_row,
                source_meta.order_cols.is_empty()
                    && self
                        .ctx
                        .extractor_meta_manager
                        .as_ref()
                        .is_some_and(|manager| manager.mssql_meta_manager.is_some()),
            ) {
                Ok((row_key, entry)) if Self::should_sample_key(self.ctx.sample_rate, row_key) => {
                    self.store_entry(&target_row, row_key, entry).await?;
                    checked_count += 1;
                }
                Ok(_) => {}
                Err(error) => {
                    log_warn!(
                        "Skipping row in missing target table {}.{}: {}",
                        target_row.schema,
                        target_row.tb,
                        error
                    );
                    self.ctx.record_row_table_counts(&target_row, 0, 1)?;
                    self.ctx.summary.skip_count += 1;
                }
            }
        }

        self.ctx
            .record_table_counts(&target_db, &target_schema, &target_tb, checked_count, 0)?;
        Ok(checked_count)
    }

    fn build_revise_sql(
        output_revise_sql: bool,
        revise_match_full_row: bool,
        tb_meta: &CheckerTbMeta,
        src_row_data: &RowData,
        dst_row_data: Option<&RowData>,
        diff_col_values: Option<&HashMap<String, DiffColValue>>,
    ) -> anyhow::Result<Option<String>> {
        if !output_revise_sql {
            return Ok(None);
        };

        if src_row_data.row_type == RowType::Delete {
            let dst_row = dst_row_data.context("missing dst row for delete revise")?;
            return tb_meta.build_delete_sql(dst_row);
        }

        match diff_col_values {
            None => tb_meta.build_miss_sql(src_row_data),
            Some(diff_col_values) => {
                let dst_row = dst_row_data.context("missing dst row in diff")?;
                tb_meta.build_diff_sql(
                    src_row_data,
                    dst_row,
                    diff_col_values,
                    revise_match_full_row,
                )
            }
        }
    }

    pub async fn build_check_entry(
        check_result: CheckInconsistency,
        src_row_data: &RowData,
        dst_row_data: Option<&RowData>,
        ctx: &mut CheckContext,
        tb_meta: &CheckerTbMeta,
    ) -> anyhow::Result<CheckEntry> {
        let key = RecheckKey::from_row_data(src_row_data, &tb_meta.basic().id_cols)?;
        let (log, revise_sql, diff_cols) = match check_result {
            CheckInconsistency::Miss => {
                let log = Self::build_miss_log(src_row_data, ctx, tb_meta).await?;
                let revise_sql = Self::build_revise_sql(
                    ctx.output_revise_sql,
                    ctx.revise_match_full_row,
                    tb_meta,
                    src_row_data,
                    None,
                    None,
                )?;
                (log, revise_sql, None)
            }
            CheckInconsistency::Diff(diff_col_values) => {
                let dst_row = dst_row_data.context("missing dst row in diff")?;
                let revise_sql = Self::build_revise_sql(
                    ctx.output_revise_sql,
                    ctx.revise_match_full_row,
                    tb_meta,
                    src_row_data,
                    Some(dst_row),
                    Some(&diff_col_values),
                )?;
                let mut log = Self::build_miss_log(src_row_data, ctx, tb_meta).await?;
                let routed_diffs = if let Some(columns) = ctx.router.as_ref().and_then(|router| {
                    router.reverse_column_map(rid!(
                        src_row_data.db,
                        src_row_data.schema,
                        src_row_data.tb
                    ))
                }) {
                    diff_col_values
                        .into_iter()
                        .map(|(col, val)| (columns.get(&col).cloned().unwrap_or(col), val))
                        .collect()
                } else {
                    diff_col_values
                };
                let diff_cols = Self::summarize_diff_cols(&routed_diffs);
                log.diff_col_values = routed_diffs
                    .into_iter()
                    .filter(|(col, _)| diff_cols.contains(col))
                    .collect();
                log.dst_row = if ctx.output_full_row {
                    if let Some(router) = ctx.router.as_ref().filter(|router| {
                        router
                            .reverse_column_map(rid!(dst_row.db, dst_row.schema, dst_row.tb))
                            .is_some()
                    }) {
                        let routed = router.reverse_route_row(dst_row.clone())?;
                        Self::clone_row_values(&routed)
                    } else {
                        Self::clone_row_values(dst_row)
                    }
                } else {
                    None
                };
                (log, revise_sql, Some(diff_cols))
            }
        };

        Ok(CheckEntry {
            key,
            log,
            revise_sql,
            diff_cols,
        })
    }

    fn summarize_diff_cols(diff_col_values: &HashMap<String, DiffColValue>) -> Vec<String> {
        let mut cols = diff_col_values.keys().cloned().collect::<Vec<_>>();
        cols.sort();
        cols.truncate(Self::MAX_DIFF_COLS);
        cols
    }

    // An anonymous, disk-backed SQLite database bounds memory for unordered keyless
    // snapshots. SQLite removes the file when the checker connection closes.
    async fn next_occurrence(&mut self, identity: &[u8]) -> anyhow::Result<i64> {
        use sqlx::ConnectOptions;
        if self.source_occurrences.is_none() {
            let mut db = sqlx::sqlite::SqliteConnectOptions::new()
                .filename("")
                .create_if_missing(true)
                .connect()
                .await?;
            sqlx::query(
                "CREATE TABLE seen (identity BLOB PRIMARY KEY, n INTEGER NOT NULL) WITHOUT ROWID",
            )
            .execute(&mut db)
            .await?;
            self.source_occurrences = Some(db);
        }
        let db = self
            .source_occurrences
            .as_mut()
            .context("missing occurrence database")?;
        Ok(sqlx::query_scalar(
            "INSERT INTO seen VALUES (?, 1) ON CONFLICT(identity) DO UPDATE SET n=n+1 RETURNING n",
        )
        .bind(identity)
        .fetch_one(db)
        .await?)
    }

    async fn check_rows(
        &mut self,
        src_data: Vec<(RowData, u128)>,
        mut dst_row_data_map: HashMap<u128, RowData>,
        full_row_matches: Option<super::FullRowMatches>,
        tb_meta: &CheckerTbMeta,
    ) -> anyhow::Result<usize> {
        let mut checked_count = 0;

        for (src_row_data, key) in src_data {
            checked_count += 1;
            let keyed_row = dst_row_data_map.remove(&key);
            let (dst_row_data, occurrence) = if let Some(matches) = &full_row_matches {
                let identity = super::full_row_identity(&src_row_data, tb_meta.basic())?;
                let ordinal = self.next_occurrence(&identity).await?;
                let dst = matches
                    .get(&identity)
                    .filter(|(count, _)| *count >= ordinal)
                    .map(|(_, row)| row);
                (dst, Some(ordinal))
            } else {
                (keyed_row.as_ref(), None)
            };

            if self.ctx.is_cdc || self.ctx.max_retries == 0 {
                self.reconcile_row_inconsistency(key, &src_row_data, dst_row_data, tb_meta)
                    .await?;
            } else if Self::compare_src_dst(&src_row_data, dst_row_data, tb_meta)?.is_some() {
                let retry_at = Instant::now() + Duration::from_secs(self.ctx.retry_interval_secs);
                let item = RetryItem {
                    row: src_row_data,
                    occurrence,
                    retries_left: self.ctx.max_retries,
                    next_retry_at: retry_at,
                };
                match self.retry_buffer.try_push(item) {
                    Ok(()) => {
                        if self.retry_next_at.is_none_or(|current| retry_at < current) {
                            self.retry_next_at = Some(retry_at);
                        }
                    }
                    Err((item, reason)) => {
                        let overflow_count = self.retry_buffer.overflow_count();
                        if overflow_count == 1 || overflow_count % 100 == 0 {
                            log_warn!(
                                "checker retry buffer is full ({:?}); finalizing current inconsistency without retry, pending rows: {}, pending bytes: {}, total overflowed rows: {}",
                                reason,
                                self.retry_buffer.len(),
                                self.retry_buffer.pending_bytes(),
                                overflow_count
                            );
                        }
                        self.reconcile_row_inconsistency(key, &item.row, dst_row_data, tb_meta)
                            .await?;
                    }
                }
            }
        }

        Ok(checked_count)
    }

    pub fn compare_src_dst(
        src_row: &RowData,
        dst_row: Option<&RowData>,
        tb_meta: &CheckerTbMeta,
    ) -> anyhow::Result<Option<CheckInconsistency>> {
        if src_row.row_type == RowType::Delete {
            return Ok(dst_row
                .is_some()
                .then_some(CheckInconsistency::Diff(HashMap::new())));
        }
        match dst_row {
            Some(dst_row) => {
                let diffs = Self::compare_row_data(src_row, dst_row, tb_meta)?;
                Ok((!diffs.is_empty()).then_some(CheckInconsistency::Diff(diffs)))
            }
            None => Ok(Some(CheckInconsistency::Miss)),
        }
    }

    fn compare_row_data(
        src_row_data: &RowData,
        dst_row_data: &RowData,
        tb_meta: &CheckerTbMeta,
    ) -> anyhow::Result<HashMap<String, DiffColValue>> {
        let src = src_row_data
            .after
            .as_ref()
            .context("src after is missing")?;
        let dst = dst_row_data
            .after
            .as_ref()
            .context("dst after is missing")?;

        let mut diff_col_values = HashMap::new();
        for (col, src_val) in src {
            if src_val.is_unchanged_toast()
                || matches!(tb_meta, CheckerTbMeta::Mssql(meta) if meta.is_server_generated(col))
            {
                continue;
            }
            let maybe_diff = match dst.get(col) {
                Some(dst_val) if Self::is_same_col_value(col, src_val, dst_val, tb_meta)? => None,
                Some(dst_val) => {
                    let src_type = src_val.type_name();
                    let dst_type = dst_val.type_name();
                    let type_diff = src_type != dst_type;
                    Some(DiffColValue {
                        src: src_val.to_option_string(),
                        dst: dst_val.to_option_string(),
                        src_type: type_diff.then(|| src_type.to_string()),
                        dst_type: type_diff.then(|| dst_type.to_string()),
                    })
                }
                None => Some(DiffColValue {
                    src: src_val.to_option_string(),
                    dst: None,
                    src_type: Some(src_val.type_name().to_string()),
                    dst_type: None,
                }),
            };

            if let Some(entry) = maybe_diff {
                diff_col_values.insert(col.to_owned(), entry);
            }
        }

        if diff_col_values.contains_key(MongoConstants::DOC)
            && [src_row_data, dst_row_data].iter().any(|row| {
                matches!(
                    row.after.as_ref().and_then(|m| m.get(MongoConstants::DOC)),
                    Some(ColValue::MongoDoc(_))
                )
            })
        {
            diff_col_values =
                Self::expand_mongo_doc_diff(src_row_data, dst_row_data, diff_col_values);
        }

        Ok(diff_col_values)
    }

    fn is_same_col_value(
        col: &str,
        src_val: &ColValue,
        dst_val: &ColValue,
        tb_meta: &CheckerTbMeta,
    ) -> anyhow::Result<bool> {
        if src_val.is_same_raw_value(dst_val) {
            return Ok(true);
        }

        let is_pg_network_col = matches!(
            tb_meta,
            CheckerTbMeta::Pg(meta)
                if matches!(
                    meta.get_col_type(col)?.value_type,
                    PgValueType::INET | PgValueType::CIDR
                )
        );
        if !is_pg_network_col {
            return Ok(false);
        }

        Ok(match (src_val, dst_val) {
            (ColValue::String(v1), ColValue::String(v2)) => {
                Self::normalize_pg_network_text(v1) == Self::normalize_pg_network_text(v2)
            }
            _ => false,
        })
    }

    fn normalize_pg_network_text(value: &str) -> &str {
        value
            .strip_suffix("/32")
            .or_else(|| value.strip_suffix("/128"))
            .unwrap_or(value)
    }

    pub fn lookup_match_key(
        row_data: &RowData,
        tb_meta: &RdbTbMeta,
    ) -> anyhow::Result<Option<u128>> {
        Self::row_match_key(row_data, tb_meta, false)
    }

    fn row_match_key(
        row_data: &RowData,
        tb_meta: &RdbTbMeta,
        full_row: bool,
    ) -> anyhow::Result<Option<u128>> {
        let id_values = match row_data.row_type {
            RowType::Delete => row_data.require_before()?,
            _ => row_data.require_after()?,
        };
        let key = Self::hash_from_id_values(id_values, tb_meta, full_row)?;
        Ok((key != 0).then_some(key))
    }

    fn match_key_from_values(
        id_values: &HashMap<String, ColValue>,
        tb_meta: &RdbTbMeta,
    ) -> anyhow::Result<Option<u128>> {
        let key = Self::hash_from_id_values(id_values, tb_meta, false)?;
        Ok((key != 0).then_some(key))
    }

    fn should_sample_key(sample_rate: Option<u8>, row_key: u128) -> bool {
        let Some(sample_rate) = sample_rate.filter(|rate| *rate < 100) else {
            return true;
        };
        row_key % 100 < u128::from(sample_rate)
    }

    fn prepare_rows_for_fetch(
        &mut self,
        rows: Vec<RowData>,
        tb_meta: &CheckerTbMeta,
    ) -> anyhow::Result<Vec<(RowData, u128)>> {
        let mut prepared_rows = Vec::with_capacity(rows.len());
        for row in rows {
            match Self::row_match_key(&row, tb_meta.basic(), tb_meta.uses_full_row_lookup()) {
                Ok(Some(key)) => {
                    if self.ctx.is_cdc {
                        self.cleanup_stale_update_key(&row, tb_meta.basic(), Some(key))?;
                    }
                    if Self::should_sample_key(self.ctx.sample_rate, key) {
                        prepared_rows.push((row, key));
                    }
                }
                Ok(None) => {
                    if self.ctx.is_cdc {
                        self.cleanup_stale_update_key(&row, tb_meta.basic(), None)?;
                    }
                    log_warn!(
                        "Skipping row with NULL key component in {}.{}.",
                        row.schema,
                        row.tb
                    );
                    self.ctx.record_row_table_counts(&row, 0, 1)?;
                    self.ctx.summary.skip_count += 1;
                }
                Err(e) => {
                    if self.ctx.is_cdc {
                        self.cleanup_stale_update_key(&row, tb_meta.basic(), None)?;
                    }
                    log_warn!(
                        "Skipping unhashable row in {}.{}: {}",
                        row.schema,
                        row.tb,
                        e
                    );
                    self.ctx.record_row_table_counts(&row, 0, 1)?;
                    self.ctx.summary.skip_count += 1;
                }
            }
        }
        Ok(prepared_rows)
    }

    /// Computes a PK composite hash with `31 * h + col_hash` and returns 0 when any PK column is NULL.
    fn hash_from_id_values(
        id_values: &HashMap<String, ColValue>,
        tb_meta: &RdbTbMeta,
        full_row: bool,
    ) -> anyhow::Result<u128> {
        let mut hash_code = 1u128;
        for col in &tb_meta.id_cols {
            let col_hash_code = id_values
                .get(col)
                .with_context(|| format!("missing id col value: {col}"))?
                .hash_code()
                .with_context(|| {
                    format!(
                        "unhashable _id value in schema: {}, tb: {}, col: {col}",
                        tb_meta.schema, tb_meta.tb
                    )
                })?;
            if col_hash_code == 0
                && !(full_row && matches!(id_values.get(col), Some(ColValue::None)))
            {
                return Ok(0);
            }
            hash_code = 31 * hash_code + u128::from(col_hash_code);
        }
        Ok(hash_code)
    }

    fn select_dst_row(
        src_row: &RowData,
        tb_meta: &CheckerTbMeta,
        dst_rows: Vec<RowData>,
    ) -> anyhow::Result<Option<RowData>> {
        let Some(src_key) = Self::lookup_match_key(src_row, tb_meta.basic())? else {
            return Ok(None);
        };
        for row in dst_rows {
            if Self::lookup_match_key(&row, tb_meta.basic())? == Some(src_key) {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }

    fn log_entry(entry: &CheckEntry) {
        if let Some(log) = to_json_line(&entry.log) {
            if entry.is_miss() {
                log_miss!("{}", log);
            } else {
                log_diff!("{}", log);
            }
        }
        if let Some(sql) = &entry.revise_sql {
            log_sql!("{}", sql);
        }
    }

    fn checker_metric_types(entry: &CheckEntry) -> (TaskMetricsType, CounterType) {
        if entry.is_miss() {
            (
                TaskMetricsType::CheckerMissCount,
                CounterType::CheckerMissCount,
            )
        } else {
            (
                TaskMetricsType::CheckerDiffCount,
                CounterType::CheckerDiffCount,
            )
        }
    }

    fn task_id_for_snapshot_entry(&self, entry: &CheckEntry) -> anyhow::Result<String> {
        let (ref db, ref schema, ref tb) = match &self.ctx.router {
            Some(router) => {
                let id = if router.route_db_type() == &DbType::Mssql {
                    rid!(&entry.key.db, &entry.key.schema, &entry.key.tb)
                } else {
                    rid!(&entry.key.schema, &entry.key.tb)
                };
                if router.src_db_type() == &DbType::Mssql {
                    router.reverse::<(String, String, String)>(id)
                } else {
                    router
                        .reverse::<(String, String)>(id)
                        .map(|(schema, tb)| (String::new(), schema, tb))
                }
            }?,
            None => (
                entry.key.db.to_string(),
                entry.key.schema.to_string(),
                entry.key.tb.to_string(),
            ),
        };
        Ok(self
            .ctx
            .base_sinker
            .task_id_for_db_schema_tb(db, schema, tb))
    }

    async fn add_entry_metrics(&self, entry: &CheckEntry) -> anyhow::Result<()> {
        let (task_metric, counter_type) = Self::checker_metric_types(entry);
        // Update both cumulative task metrics and checker window counters.
        self.ctx.add_checker_metric(task_metric, 1);
        let task_id = self.task_id_for_snapshot_entry(entry)?;
        self.ctx.monitor.ensure_monitor(&task_id);
        self.ctx
            .monitor
            .add_counter(&task_id, counter_type, 1)
            .await;
        Ok(())
    }

    /// Updates cumulative Prometheus summary counters, which differ from point-in-time unresolved snapshot counts.
    async fn update_summary_for_entry(&mut self, entry: &CheckEntry) -> anyhow::Result<()> {
        {
            let summary = &mut self.ctx.summary;
            if entry.is_miss() {
                summary.miss_count += 1;
            } else if entry.counts_as_diff() {
                summary.diff_count += 1;
            }
            if entry.revise_sql.is_some() {
                summary.sql_count = Some(summary.sql_count.unwrap_or_default() + 1);
            }
        }
        self.ctx.record_entry_table_counts(entry);

        self.add_entry_metrics(entry).await?;
        Ok(())
    }

    pub fn update_pending_counter(&self) {
        self.ctx
            .set_checker_counter(CounterType::CheckerPending, self.store.len() as u64);
    }

    pub fn remove_store_entry(&mut self, row_data: &RowData, row_key: u128) -> anyhow::Result<()> {
        let store_key = CheckerStoreKey::new(&row_data.db, &row_data.schema, &row_data.tb, row_key);
        if let Some(entry) = self.store.shift_remove(&store_key) {
            self.dirty_upserts.shift_remove(&store_key);
            let identity_key = build_identity_key(&entry)?;
            if self
                .persisted_identity_keys
                .as_ref()
                .is_some_and(|keys| keys.contains(&identity_key))
            {
                self.dirty_deletes.insert(store_key, identity_key);
            }
            self.store_dirty = !self.dirty_upserts.is_empty() || !self.dirty_deletes.is_empty();
            self.optional_logs_dirty = true;
            self.update_pending_counter();
        }
        Ok(())
    }

    fn cleanup_stale_update_key(
        &mut self,
        row_data: &RowData,
        tb_meta: &RdbTbMeta,
        new_key: Option<u128>,
    ) -> anyhow::Result<()> {
        if row_data.row_type != RowType::Update {
            return Ok(());
        }

        let Some(before_values) = row_data.before.as_ref() else {
            return Ok(());
        };

        match Self::match_key_from_values(before_values, tb_meta) {
            Ok(Some(old_key)) if Some(old_key) != new_key => {
                self.remove_store_entry(row_data, old_key)?;
            }
            Ok(_) => {}
            Err(err) => {
                log_warn!(
                    "Failed to compute pre-update key for {}.{}: {}",
                    row_data.schema,
                    row_data.tb,
                    err
                );
            }
        }
        Ok(())
    }

    async fn reconcile_row_inconsistency(
        &mut self,
        row_key: u128,
        src_row_data: &RowData,
        dst_row_data: Option<&RowData>,
        tb_meta: &CheckerTbMeta,
    ) -> anyhow::Result<()> {
        if let Some(check_result) = Self::compare_src_dst(src_row_data, dst_row_data, tb_meta)? {
            let entry = Self::build_check_entry(
                check_result,
                src_row_data,
                dst_row_data,
                &mut self.ctx,
                tb_meta,
            )
            .await?;
            self.store_entry(src_row_data, row_key, entry).await?;
        } else {
            self.remove_store_entry(src_row_data, row_key)?;
        }
        Ok(())
    }

    pub async fn store_entry(
        &mut self,
        row_data: &RowData,
        row_key: u128,
        entry: CheckEntry,
    ) -> anyhow::Result<()> {
        if !self.ctx.is_cdc {
            Self::log_entry(&entry);
            self.update_summary_for_entry(&entry).await?;
            return Ok(());
        }

        self.store_dirty = true;
        self.optional_logs_dirty = true;
        self.add_entry_metrics(&entry).await?;
        let store_key = CheckerStoreKey::new(&row_data.db, &row_data.schema, &row_data.tb, row_key);
        self.dirty_deletes.shift_remove(&store_key);
        self.dirty_upserts.insert(store_key.clone());
        self.store.insert(store_key, entry);
        self.update_pending_counter();
        Ok(())
    }

    pub async fn flush_store(&mut self) -> anyhow::Result<()> {
        let mut entries = std::mem::take(&mut self.store)
            .into_iter()
            .collect::<Vec<_>>();
        entries.sort_by(|(a, _), (b, _)| a.cmp(b));
        for (_key, entry) in entries {
            Self::log_entry(&entry);
            self.update_summary_for_entry(&entry).await?;
        }
        Ok(())
    }

    async fn build_miss_log(
        src_row_data: &RowData,
        ctx: &mut CheckContext,
        tb_meta: &CheckerTbMeta,
    ) -> anyhow::Result<CheckLog> {
        let id = rid!(src_row_data.db, src_row_data.schema, src_row_data.tb);
        let (db, schema, tb) = match &ctx.router {
            Some(router) => router.reverse(id)?,
            None => id.into(),
        };
        let has_column_map = ctx.router.as_ref().is_some_and(|router| {
            router
                .reverse_column_map(rid!(src_row_data.db, src_row_data.schema, src_row_data.tb))
                .is_some()
        });
        let routed_row = if let Some(router) = ctx.router.as_ref().filter(|_| has_column_map) {
            Cow::Owned(router.reverse_route_row(src_row_data.clone())?)
        } else {
            Cow::Borrowed(src_row_data)
        };
        let db_changed = src_row_data.db != db;
        let schema_changed = src_row_data.schema != schema || src_row_data.tb != tb;

        let id_col_values = if let Some(meta_manager) = ctx.extractor_meta_manager.as_mut() {
            let src_tb_meta = meta_manager.get_tb_meta(&db, &schema, &tb).await?;
            Self::build_id_col_values(&routed_row, src_tb_meta)
                .context("Failed to build ID col values")?
        } else {
            Self::build_id_col_values(&routed_row, tb_meta.basic()).unwrap_or_default()
        };

        let src_row = if ctx.output_full_row {
            Self::clone_row_values(&routed_row)
        } else {
            None
        };

        Ok(CheckLog {
            db,
            schema,
            tb,
            target_db: db_changed.then(|| src_row_data.db.clone()),
            target_schema: schema_changed.then(|| src_row_data.schema.clone()),
            target_tb: schema_changed.then(|| src_row_data.tb.clone()),
            id_col_values,
            diff_col_values: HashMap::new(),
            src_row,
            dst_row: None,
        })
    }

    fn clone_row_values(row_data: &RowData) -> Option<HashMap<String, ColValue>> {
        match row_data.row_type {
            RowType::Insert | RowType::Update => row_data.after.clone(),
            RowType::Delete => row_data.before.clone(),
        }
    }

    fn build_id_col_values(
        row_data: &RowData,
        tb_meta: &RdbTbMeta,
    ) -> Option<HashMap<String, Option<String>>> {
        let col_values = match row_data.row_type {
            RowType::Delete => row_data.require_before().ok()?,
            _ => row_data.require_after().ok()?,
        };

        tb_meta
            .id_cols
            .iter()
            .map(|col| Some((col.to_owned(), col_values.get(col)?.to_option_string())))
            .collect()
    }

    fn expand_mongo_doc_diff(
        src_row_data: &RowData,
        dst_row_data: &RowData,
        mut diff_col_values: HashMap<String, DiffColValue>,
    ) -> HashMap<String, DiffColValue> {
        diff_col_values.remove(MongoConstants::DOC);
        let src_doc = match src_row_data
            .after
            .as_ref()
            .and_then(|after| after.get(MongoConstants::DOC))
        {
            Some(ColValue::MongoDoc(doc)) => Some(doc),
            _ => None,
        };
        let dst_doc = match dst_row_data
            .after
            .as_ref()
            .and_then(|after| after.get(MongoConstants::DOC))
        {
            Some(ColValue::MongoDoc(doc)) => Some(doc),
            _ => None,
        };

        let keys: BTreeSet<_> = src_doc
            .into_iter()
            .flat_map(Document::keys)
            .chain(dst_doc.into_iter().flat_map(Document::keys))
            .cloned()
            .collect();

        for key in keys {
            let src_value = src_doc.and_then(|d| d.get(&key));
            let dst_value = dst_doc.and_then(|d| d.get(&key));
            if src_value == dst_value {
                continue;
            }
            let src_type_name = src_value.map_or("None", mongo_cmd::bson_type_name);
            let dst_type_name = dst_value.map_or("None", mongo_cmd::bson_type_name);
            let type_diff = src_type_name != dst_type_name;
            diff_col_values.insert(
                key,
                DiffColValue {
                    src: src_value.map(mongo_cmd::bson_to_log_literal),
                    dst: dst_value.map(mongo_cmd::bson_to_log_literal),
                    src_type: type_diff.then(|| src_type_name.to_string()),
                    dst_type: type_diff.then(|| dst_type_name.to_string()),
                },
            );
        }

        diff_col_values
    }

    pub async fn process_due_retries(&mut self) -> anyhow::Result<()> {
        if self.retry_buffer.is_empty() {
            return Ok(());
        }
        let now = Instant::now();
        if self.retry_next_at.is_some_and(|t| t > now) {
            return Ok(());
        }

        let mut next_retry_at: Option<Instant> = None;
        let mut first_error = None;
        let pending_len = self.retry_buffer.len();
        for _ in 0..pending_len {
            let Some(mut item) = self.retry_buffer.pop_front() else {
                break;
            };

            if item.next_retry_at > now {
                next_retry_at = Some(
                    next_retry_at
                        .map_or(item.next_retry_at, |c: Instant| c.min(item.next_retry_at)),
                );
                self.retry_buffer.push_existing(item);
                continue;
            }

            match self.retry_check_item(&mut item).await {
                Ok(true) => {
                    next_retry_at = Some(next_retry_at.map_or(item.next_retry_at, |current| {
                        current.min(item.next_retry_at)
                    }));
                    self.retry_buffer.push_existing(item);
                }
                Ok(false) => {}
                Err(err) => {
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                    if item.retries_left > 1 {
                        item.retries_left -= 1;
                        item.next_retry_at =
                            Instant::now() + Duration::from_secs(self.ctx.retry_interval_secs);
                        next_retry_at = Some(next_retry_at.map_or(item.next_retry_at, |current| {
                            current.min(item.next_retry_at)
                        }));
                        self.retry_buffer.push_existing(item);
                    } else {
                        log_warn!(
                            "checker retry query failed after all attempts for {}.{}; recording the row as skipped",
                            item.row.schema,
                            item.row.tb
                        );
                        self.ctx.summary.skip_count += 1;
                        self.ctx.record_row_table_counts(&item.row, 0, 1)?;
                    }
                }
            }
        }
        self.retry_next_at = next_retry_at;
        match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    async fn retry_check_item(&mut self, item: &mut RetryItem) -> anyhow::Result<bool> {
        let row_ref = &item.row;
        let tb_meta = self.checker.load_table_meta(row_ref).await?;
        let Some(key) = Self::row_match_key(&item.row, tb_meta.basic(), item.occurrence.is_some())?
        else {
            log_warn!(
                "Skipping retry row with NULL key component in {}.{}.",
                item.row.schema,
                item.row.tb
            );
            self.ctx.summary.skip_count += 1;
            self.ctx.record_row_table_counts(&item.row, 0, 1)?;
            return Ok(false);
        };
        let dst_row = if let Some(ordinal) = item.occurrence {
            let mut matches = self
                .checker
                .fetch_full_row_matches(&tb_meta, &[row_ref])
                .await?;
            let identity = super::full_row_identity(row_ref, tb_meta.basic())?;
            matches
                .remove(&identity)
                .filter(|(count, _)| *count >= ordinal)
                .map(|(_, row)| row)
        } else {
            let dst_rows = self
                .checker
                .fetch_rows_by_keys(tb_meta.clone(), &[row_ref])
                .await?;
            Self::select_dst_row(&item.row, &tb_meta, dst_rows)?
        };

        if item.retries_left > 1 {
            if Self::compare_src_dst(&item.row, dst_row.as_ref(), tb_meta.as_ref())?.is_none() {
                return Ok(false);
            }
            item.retries_left -= 1;
            item.next_retry_at = Instant::now() + Duration::from_secs(self.ctx.retry_interval_secs);
            return Ok(true);
        }

        self.cleanup_stale_update_key(&item.row, tb_meta.basic(), Some(key))?;
        self.reconcile_row_inconsistency(key, &item.row, dst_row.as_ref(), tb_meta.as_ref())
            .await?;
        Ok(false)
    }

    pub async fn drain_retries(&mut self) -> anyhow::Result<()> {
        while !self.retry_buffer.is_empty() {
            let Some(next_retry_at) = self
                .retry_buffer
                .iter()
                .map(|item| item.next_retry_at)
                .min()
            else {
                break;
            };
            let now = Instant::now();
            if next_retry_at > now {
                sleep(next_retry_at.duration_since(now)).await;
            }
            if let Err(err) = self.process_due_retries().await {
                log_warn!("checker retry drain attempt failed: {}", err);
            }
        }
        self.retry_next_at = None;
        Ok(())
    }

    pub async fn check_batch(&mut self, data: Vec<RowData>, batch: bool) -> anyhow::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        if !batch {
            return self.process_batch(data, true).await;
        }
        let batch_size = self.ctx.batch_size.max(1);
        let mut rows = data.into_iter();
        loop {
            let chunk = rows.by_ref().take(batch_size).collect::<Vec<_>>();
            if chunk.is_empty() {
                break;
            }
            self.process_batch(chunk, false).await?;
        }
        Ok(())
    }

    pub async fn process_batch(
        &mut self,
        mut data: Vec<RowData>,
        is_serial_mode: bool,
    ) -> anyhow::Result<()> {
        if data.is_empty() {
            return Ok(());
        }

        let start_time = tokio::time::Instant::now();
        data.sort_by(|left, right| {
            (&left.db, &left.schema, &left.tb).cmp(&(&right.db, &right.schema, &right.tb))
        });
        let mut grouped: Vec<Vec<RowData>> = Vec::new();
        for row in data {
            if let Some(group) = grouped.last_mut() {
                let first = &group[0];
                if first.db == row.db && first.schema == row.schema && first.tb == row.tb {
                    group.push(row);
                    continue;
                }
            }
            grouped.push(vec![row]);
        }

        let mut total_checked = 0usize;
        let mut monitor_task_id = None;
        for rows in grouped {
            let first_row = rows.first().context("checker group is empty")?;
            if monitor_task_id.is_none() {
                let (ref db, ref schema, ref tb) = match &self.ctx.router {
                    Some(router) => {
                        let id = if router.route_db_type() == &DbType::Mssql {
                            rid!(&first_row.db, &first_row.schema, &first_row.tb)
                        } else {
                            rid!(&first_row.schema, &first_row.tb)
                        };
                        if router.src_db_type() == &DbType::Mssql {
                            router.reverse::<(String, String, String)>(id)
                        } else {
                            router
                                .reverse::<(String, String)>(id)
                                .map(|(schema, tb)| (String::new(), schema, tb))
                        }
                    }?,
                    None => (
                        first_row.db.to_string(),
                        first_row.schema.to_string(),
                        first_row.tb.to_string(),
                    ),
                };
                monitor_task_id =
                    Some(TaskMonitorHandle::task_id_from_db_schema_tb(db, schema, tb))
                        .filter(|id| !id.is_empty());
            }
            let tb_meta = match self.checker.load_table_meta(first_row).await {
                Ok(tb_meta) => tb_meta,
                Err(error) if !self.ctx.is_cdc && Self::is_missing_target(&error) => {
                    total_checked += self.record_missing_target_rows(rows).await?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            let prepared_rows = self.prepare_rows_for_fetch(rows, tb_meta.as_ref())?;
            if prepared_rows.is_empty() {
                continue;
            }
            let rows_to_fetch = prepared_rows.iter().map(|(row, _)| row).collect::<Vec<_>>();
            let first_row = rows_to_fetch.first().context("checker group is empty")?;
            let table_db = first_row.db.clone();
            let table_schema = first_row.schema.clone();
            let table_tb = first_row.tb.clone();
            let mut dst_row_data_map = HashMap::new();
            let full_row_matches = if tb_meta.uses_full_row_lookup() {
                Some(
                    self.checker
                        .fetch_full_row_matches(&tb_meta, &rows_to_fetch)
                        .await?,
                )
            } else {
                let dst_rows = self
                    .checker
                    .fetch_rows_by_keys(tb_meta.clone(), &rows_to_fetch)
                    .await?;
                for row in dst_rows {
                    if let Some(key) = Self::lookup_match_key(&row, tb_meta.basic())? {
                        dst_row_data_map.insert(key, row);
                    }
                }
                None
            };
            let checked_count = self
                .check_rows(
                    prepared_rows,
                    dst_row_data_map,
                    full_row_matches,
                    tb_meta.as_ref(),
                )
                .await?;
            self.ctx
                .record_table_counts(&table_db, &table_schema, &table_tb, checked_count, 0)?;
            total_checked += checked_count;
        }
        if total_checked == 0 {
            return Ok(());
        }

        let mut rts = LimitedQueue::new(1);
        let elapsed_millis = u64::try_from(start_time.elapsed().as_millis()).unwrap_or(u64::MAX);
        rts.push((elapsed_millis, 1));
        let task_id =
            monitor_task_id.unwrap_or_else(|| self.ctx.monitor.default_task_id().to_string());
        self.ctx.monitor.ensure_monitor(&task_id);
        if is_serial_mode {
            self.ctx
                .base_sinker
                .update_serial_monitor_for(&task_id, total_checked as u64, 0)
                .await?;
        } else {
            self.ctx
                .base_sinker
                .update_batch_monitor_for(&task_id, total_checked as u64, 0)
                .await?;
        }
        self.ctx
            .base_sinker
            .update_monitor_rt_for(&task_id, &rts)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex as StdMutex,
    };

    use async_trait::async_trait;
    use dt_common::{
        config::config_enums::DbType,
        error::DtError,
        meta::mysql::{mysql_col_type::MysqlColType, mysql_tb_meta::MysqlTbMeta},
        resource::RID,
        router::DtRouter,
    };

    use super::super::{CheckContext, CheckerIo};
    use super::*;

    struct NoopChecker;

    #[test]
    fn missing_target_error_codes_are_recognized() {
        let database_error = anyhow::Error::new(DtError::DatabaseNotFound(
            DbType::Mysql,
            "test_db".to_string(),
        ));
        let table_error = anyhow::Error::new(DtError::DatabaseObjectNotFound(
            DbType::Mysql,
            "test_db.test_tb".to_string(),
        ));

        assert!(DataChecker::<NoopChecker>::is_missing_target(
            &database_error
        ));
        assert!(DataChecker::<NoopChecker>::is_missing_target(&table_error));
        assert!(!DataChecker::<NoopChecker>::is_missing_target(
            &anyhow::anyhow!("network failure")
        ));
    }

    #[test]
    fn missing_target_row_builds_data_miss_from_source_metadata() {
        let source_row = RowData::new(
            String::new(),
            "source_db".to_string(),
            "source_tb".to_string(),
            0,
            RowType::Insert,
            None,
            Some(HashMap::from([
                ("id".to_string(), ColValue::Long(7)),
                ("value".to_string(), ColValue::String("src".to_string())),
            ])),
        );
        let mut target_row = source_row.clone();
        target_row.schema = "target_db".to_string();
        target_row.tb = "target_tb".to_string();
        let source_meta = RdbTbMeta {
            schema: source_row.schema.clone(),
            tb: source_row.tb.clone(),
            id_cols: vec!["id".to_string()],
            ..Default::default()
        };

        let (_, entry) = DataChecker::<NoopChecker>::build_missing_target_entry(
            &target_row,
            &source_row,
            &source_meta,
            true,
            false,
        )
        .unwrap();

        assert!(entry.is_miss());
        assert_eq!(entry.log.schema, "source_db");
        assert_eq!(entry.log.tb, "source_tb");
        assert_eq!(entry.log.target_schema.as_deref(), Some("target_db"));
        assert_eq!(entry.log.target_tb.as_deref(), Some("target_tb"));
        assert_eq!(
            entry.log.id_col_values.get("id"),
            Some(&Some("7".to_string()))
        );
        assert!(entry.log.src_row.is_some());
        assert!(entry.revise_sql.is_none());
    }

    #[async_trait]
    impl Checker for NoopChecker {
        async fn load_table_meta(
            &mut self,
            _lookup_row: &RowData,
        ) -> anyhow::Result<Arc<CheckerTbMeta>> {
            unreachable!("unit tests do not fetch metadata")
        }

        async fn fetch_rows_by_keys(
            &mut self,
            _table_meta: Arc<CheckerTbMeta>,
            _lookup_rows: &[&RowData],
        ) -> anyhow::Result<Vec<RowData>> {
            unreachable!("unit tests do not fetch rows")
        }
    }

    struct MetaOnlyChecker {
        tb_meta: Arc<CheckerTbMeta>,
        fetch_count: Arc<AtomicU64>,
    }

    #[async_trait]
    impl Checker for MetaOnlyChecker {
        async fn load_table_meta(
            &mut self,
            _lookup_row: &RowData,
        ) -> anyhow::Result<Arc<CheckerTbMeta>> {
            Ok(self.tb_meta.clone())
        }

        async fn fetch_rows_by_keys(
            &mut self,
            _table_meta: Arc<CheckerTbMeta>,
            _lookup_rows: &[&RowData],
        ) -> anyhow::Result<Vec<RowData>> {
            self.fetch_count.fetch_add(1, Ordering::Relaxed);
            Err(anyhow::anyhow!(
                "fetch_rows_by_keys should not be called for empty sample"
            ))
        }
    }

    struct ConsistentChecker {
        tb_meta: Arc<CheckerTbMeta>,
    }

    struct MissingChecker {
        tb_meta: Arc<CheckerTbMeta>,
    }

    #[async_trait]
    impl Checker for ConsistentChecker {
        async fn load_table_meta(
            &mut self,
            _lookup_row: &RowData,
        ) -> anyhow::Result<Arc<CheckerTbMeta>> {
            Ok(self.tb_meta.clone())
        }

        async fn fetch_rows_by_keys(
            &mut self,
            _table_meta: Arc<CheckerTbMeta>,
            lookup_rows: &[&RowData],
        ) -> anyhow::Result<Vec<RowData>> {
            Ok(lookup_rows.iter().map(|row| (*row).clone()).collect())
        }
    }

    #[async_trait]
    impl Checker for MissingChecker {
        async fn load_table_meta(
            &mut self,
            _lookup_row: &RowData,
        ) -> anyhow::Result<Arc<CheckerTbMeta>> {
            Ok(self.tb_meta.clone())
        }

        async fn fetch_rows_by_keys(
            &mut self,
            _table_meta: Arc<CheckerTbMeta>,
            _lookup_rows: &[&RowData],
        ) -> anyhow::Result<Vec<RowData>> {
            Ok(Vec::new())
        }
    }

    fn build_ctx(is_cdc: bool) -> CheckContext {
        CheckContext {
            is_cdc,
            ..Default::default()
        }
    }

    fn build_mysql_tb_meta() -> CheckerTbMeta {
        CheckerTbMeta::Mysql(MysqlTbMeta {
            basic: RdbTbMeta {
                schema: "s1".to_string(),
                tb: "t1".to_string(),
                cols: vec!["id".to_string(), "name".to_string()],
                id_cols: vec!["id".to_string()],
                ..Default::default()
            },
            col_type_map: HashMap::from([
                ("id".to_string(), MysqlColType::BigInt { unsigned: false }),
                (
                    "name".to_string(),
                    MysqlColType::Varchar {
                        length: 32,
                        charset: "utf8mb4".to_string(),
                    },
                ),
            ]),
        })
    }

    fn build_insert_row(id: i32, name: &str) -> RowData {
        RowData::new(
            String::new(),
            "s1".to_string(),
            "t1".to_string(),
            0,
            RowType::Insert,
            None,
            Some(HashMap::from([
                ("id".to_string(), ColValue::Long(id)),
                ("name".to_string(), ColValue::String(name.to_string())),
            ])),
        )
    }

    fn build_null_key_row() -> RowData {
        RowData::new(
            String::new(),
            "s1".to_string(),
            "t1".to_string(),
            0,
            RowType::Insert,
            None,
            Some(HashMap::from([
                ("id".to_string(), ColValue::None),
                ("name".to_string(), ColValue::String("null-key".to_string())),
            ])),
        )
    }

    fn build_checker_with<C: Checker>(checker: C, ctx: CheckContext) -> DataChecker<C> {
        let (_control_tx, control_rx) = tokio::sync::mpsc::unbounded_channel();
        DataChecker::new(
            checker,
            "unit-test".to_string(),
            ctx,
            Some(CheckerIo {
                batch_queue: Arc::new(StdMutex::new(LimitedQueue::new(1))),
                batch_notify: Arc::new(tokio::sync::Notify::new()),
                dropped_items: Arc::new(AtomicU64::new(0)),
                control_rx,
            }),
            "unit-test",
        )
    }

    #[tokio::test]
    async fn build_check_entry_keeps_diff_values_full_rows_and_revise_sql_for_cdc_diff() {
        let src = RowData::new(
            String::new(),
            "s1".to_string(),
            "t1".to_string(),
            0,
            RowType::Insert,
            None,
            Some(HashMap::from([
                ("id".to_string(), ColValue::Long(1)),
                ("name".to_string(), ColValue::String("src".to_string())),
            ])),
        );
        let dst = RowData::new(
            String::new(),
            "s1".to_string(),
            "t1".to_string(),
            0,
            RowType::Insert,
            None,
            Some(HashMap::from([
                ("id".to_string(), ColValue::Long(1)),
                ("name".to_string(), ColValue::String("dst".to_string())),
            ])),
        );
        let tb_meta = build_mysql_tb_meta();
        let mut ctx = build_ctx(true);
        ctx.output_full_row = true;
        ctx.output_revise_sql = true;

        let entry = DataChecker::<NoopChecker>::build_check_entry(
            CheckInconsistency::Diff(HashMap::from([(
                "name".to_string(),
                DiffColValue {
                    src: Some("src".to_string()),
                    dst: Some("dst".to_string()),
                    src_type: None,
                    dst_type: None,
                },
            )])),
            &src,
            Some(&dst),
            &mut ctx,
            &tb_meta,
        )
        .await
        .unwrap();

        assert_eq!(
            entry.log.diff_col_values["name"].src.as_deref(),
            Some("src")
        );
        assert_eq!(
            entry.log.diff_col_values["name"].dst.as_deref(),
            Some("dst")
        );
        assert!(entry.log.src_row.is_some());
        assert!(entry.log.dst_row.is_some());
        assert!(entry.revise_sql.is_some());
    }

    #[tokio::test]
    async fn routed_check_logs_restore_source_names_and_columns() {
        for (src_engine, dst_engine, source, target) in [
            (
                DbType::Mysql,
                DbType::Mysql,
                ["", "s1", "t1"],
                ["", "s2", "t2"],
            ),
            (
                DbType::Mssql,
                DbType::Mssql,
                ["db1", "s1", "t1"],
                ["db2", "s2", "t2"],
            ),
            (
                DbType::Pg,
                DbType::Mssql,
                ["", "s1", "t1"],
                ["db2", "s2", "t2"],
            ),
            (
                DbType::Mssql,
                DbType::Pg,
                ["db1", "s1", "t1"],
                ["", "s2", "t2"],
            ),
        ] {
            for column_table in [None, Some("t1"), Some("other")] {
                let mut rules = vec![(RID::new(source), RID::new(target))];
                if let Some(table) = column_table {
                    let mapped_table = if table == "t1" { target[2] } else { table };
                    rules.push((
                        rid!(source[0], source[1], table, "name"),
                        rid!(target[0], target[1], mapped_table, "new_name"),
                    ));
                }
                let router = DtRouter::new(src_engine.clone(), dst_engine.clone(), rules).unwrap();
                let mut original = build_insert_row(1, "src");
                original.db = source[0].into();
                let routed = router.route_row(original.clone()).unwrap();
                let col = if column_table == Some("t1") {
                    "new_name"
                } else {
                    "name"
                };
                let mut actual = routed.clone();
                actual
                    .after
                    .as_mut()
                    .unwrap()
                    .insert(col.into(), ColValue::String("dst".into()));
                let mut ctx = CheckContext {
                    router: Some(router),
                    output_full_row: true,
                    ..Default::default()
                };
                let entry = DataChecker::<NoopChecker>::build_check_entry(
                    CheckInconsistency::Diff(HashMap::from([(
                        col.into(),
                        DiffColValue {
                            src: Some("src".into()),
                            dst: Some("dst".into()),
                            src_type: None,
                            dst_type: None,
                        },
                    )])),
                    &routed,
                    Some(&actual),
                    &mut ctx,
                    &build_mysql_tb_meta(),
                )
                .await
                .unwrap();
                assert_eq!(
                    [
                        entry.log.db.as_str(),
                        entry.log.schema.as_str(),
                        entry.log.tb.as_str()
                    ],
                    source
                );
                assert_eq!(
                    entry.log.target_db.as_deref(),
                    (source[0] != target[0]).then_some(target[0])
                );
                assert_eq!(entry.log.target_schema.as_deref(), Some(target[1]));
                assert_eq!(entry.log.target_tb.as_deref(), Some(target[2]));
                assert_eq!(entry.log.src_row, original.after);
                assert_eq!(
                    entry.log.dst_row.unwrap()["name"],
                    ColValue::String("dst".into())
                );
                assert_eq!(
                    entry.log.diff_col_values["name"].src.as_deref(),
                    Some("src")
                );
                assert_eq!(
                    entry.log.diff_col_values["name"].dst.as_deref(),
                    Some("dst")
                );
            }
        }
    }

    #[tokio::test]
    async fn pre_fetch_filter_skips_unfetchable_rows_without_target_fetch() {
        let tb_meta = Arc::new(build_mysql_tb_meta());
        let fetch_count = Arc::new(AtomicU64::new(0));
        let mut ctx = build_ctx(false);
        ctx.sample_rate = Some(0);
        let mut checker = build_checker_with(
            MetaOnlyChecker {
                tb_meta: tb_meta.clone(),
                fetch_count: fetch_count.clone(),
            },
            ctx,
        );

        checker
            .process_batch(vec![build_insert_row(1, "not-sampled")], false)
            .await
            .unwrap();

        assert_eq!(fetch_count.load(Ordering::Relaxed), 0);
        let ctx = build_ctx(false);
        let mut checker = build_checker_with(
            MetaOnlyChecker {
                tb_meta,
                fetch_count: fetch_count.clone(),
            },
            ctx,
        );

        checker
            .process_batch(vec![build_null_key_row()], false)
            .await
            .unwrap();

        assert_eq!(fetch_count.load(Ordering::Relaxed), 0);
        assert_eq!(checker.ctx.summary.skip_count, 1);
        assert_eq!(checker.ctx.summary.tables[0].skip_count, 1);
        assert_eq!(checker.ctx.summary.tables[0].checked_count, 0);
    }

    #[tokio::test]
    async fn cdc_consistent_check_updates_summary_without_dirtying_optional_logs() {
        let tb_meta = Arc::new(build_mysql_tb_meta());
        let mut checker = build_checker_with(ConsistentChecker { tb_meta }, build_ctx(true));
        checker.optional_logs_dirty = false;

        checker
            .process_batch(vec![build_insert_row(1, "consistent")], false)
            .await
            .unwrap();

        assert_eq!(checker.ctx.summary.checked_count, 1);
        assert_eq!(checker.ctx.summary.tables[0].checked_count, 1);
        assert!(!checker.optional_logs_dirty);
    }

    #[tokio::test]
    async fn retry_buffer_overflow_finalizes_inconsistency_without_dropping_row() {
        let mut ctx = build_ctx(false);
        ctx.max_retries = 1;
        ctx.retry_interval_secs = 60;
        ctx.retry_buffer_max_rows = 1;
        ctx.retry_buffer_max_bytes = usize::MAX;
        let mut checker = build_checker_with(
            MissingChecker {
                tb_meta: Arc::new(build_mysql_tb_meta()),
            },
            ctx,
        );

        checker
            .process_batch(
                vec![
                    build_insert_row(1, "queued"),
                    build_insert_row(2, "overflow"),
                ],
                false,
            )
            .await
            .unwrap();

        assert_eq!(checker.retry_buffer.len(), 1);
        assert_eq!(checker.retry_buffer.overflow_count(), 1);
        assert_eq!(checker.ctx.summary.checked_count, 2);
        assert_eq!(checker.ctx.summary.miss_count, 1);
    }
}
