use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex as StdMutex,
    },
};

use anyhow::{Context, Result};
use async_mutex::Mutex;
use async_trait::async_trait;
use chrono::Local;
use dt_common::config::config_enums::DbType;
use dt_common::rid;
use dt_common::router::DtRouter;
use dt_common::{
    error::{DtError, DtOptionExt, DtResultExt, Stage},
    log_error, log_info, log_summary, log_warn,
    meta::{
        col_value::ColValue,
        ddl_meta::ddl_data::DdlData,
        dt_data::{DtData, DtItem},
        mssql::{mssql_query_builder::MssqlTableSqlBuilder, mssql_tb_meta::MssqlTbMeta},
        mysql::mysql_tb_meta::MysqlTbMeta,
        pg::pg_tb_meta::PgTbMeta,
        position::Position,
        rdb_meta_manager::RdbMetaManager,
        rdb_tb_meta::RdbTbMeta,
        row_data::RowData,
        row_type::RowType,
        struct_meta::struct_data::StructData,
    },
    monitor::{
        counter_type::CounterType, task_metrics::TaskMetricsType,
        task_monitor_handle::TaskMonitorHandle,
    },
    utils::limit_queue::LimitedQueue,
};
use indexmap::{IndexMap, IndexSet};
use opendal::Operator;
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{mpsc, Notify},
    task::JoinHandle,
    time::{Duration, Instant},
};

use super::struct_checker::StructCheckerHandle;
use crate::{
    checker::check_log::{
        to_json_line, CheckLog, CheckSummaryLog, CheckTableSummaryLog, DiffColValue,
    },
    checker::state_store::CheckerStateStore,
    rdb_query_builder::RdbQueryBuilder,
    sinker::base_sinker::BaseSinker,
    sinker::mongo::mongo_cmd,
};

#[path = "cdc_state.rs"]
mod cdc_state;
#[path = "checker_engine.rs"]
mod checker_engine;
#[path = "retry_buffer.rs"]
mod retry_buffer;

use retry_buffer::RetryBuffer;

pub const CHECKER_MAX_QUERY_BATCH: usize = 1000;

pub(super) fn is_summary_consistent(summary: &CheckSummaryLog, init_failed: bool) -> bool {
    !init_failed && summary.miss_count == 0 && summary.diff_count == 0 && summary.skip_count == 0
}

#[derive(Debug, Clone)]
pub enum CheckerTbMeta {
    Mssql(MssqlTbMeta),
    Mysql(MysqlTbMeta),
    Pg(PgTbMeta),
    Mongo(RdbTbMeta),
}

impl CheckerTbMeta {
    pub fn basic(&self) -> &RdbTbMeta {
        match self {
            CheckerTbMeta::Mssql(m) => &m.basic,
            CheckerTbMeta::Mysql(m) => &m.basic,
            CheckerTbMeta::Pg(m) => &m.basic,
            CheckerTbMeta::Mongo(m) => m,
        }
    }

    fn build_miss_sql(&self, src_row_data: &RowData) -> Result<Option<String>> {
        let after = match &src_row_data.after {
            Some(after) if !after.is_empty() => after.clone(),
            _ => return Ok(None),
        };
        if matches!(self, CheckerTbMeta::Mongo(_)) {
            return Ok(mongo_cmd::build_insert_cmd(src_row_data));
        }
        let mut insert_row = RowData::new(
            src_row_data.db.clone(),
            src_row_data.schema.clone(),
            src_row_data.tb.clone(),
            0,
            RowType::Insert,
            None,
            Some(after),
        );
        insert_row.refresh_data_size();
        self.build_rdb_query(&insert_row, false)
    }

    fn build_delete_sql(&self, dst_row_data: &RowData) -> Result<Option<String>> {
        if matches!(self, CheckerTbMeta::Mongo(_)) {
            return Ok(mongo_cmd::build_delete_cmd(dst_row_data));
        }
        let dst_after = match &dst_row_data.after {
            Some(after) if !after.is_empty() => after.clone(),
            _ => return Ok(None),
        };
        let mut delete_row = RowData::new(
            dst_row_data.db.clone(),
            dst_row_data.schema.clone(),
            dst_row_data.tb.clone(),
            0,
            RowType::Delete,
            Some(dst_after),
            None,
        );
        delete_row.refresh_data_size();
        self.build_rdb_query(&delete_row, false)
    }

    fn build_diff_sql(
        &self,
        src_row_data: &RowData,
        dst_row_data: &RowData,
        diff_col_values: &HashMap<String, DiffColValue>,
        match_full_row: bool,
    ) -> Result<Option<String>> {
        if diff_col_values.is_empty() {
            return Ok(None);
        }
        if matches!(self, CheckerTbMeta::Mongo(_)) {
            return Ok(mongo_cmd::build_update_cmd(src_row_data, diff_col_values));
        }
        let Some(src_after) = src_row_data.require_after().ok() else {
            return Ok(None);
        };
        let update_after: HashMap<_, _> = diff_col_values
            .keys()
            .filter_map(|col| src_after.get(col).map(|v| (col.clone(), v.clone())))
            .collect();
        if update_after.is_empty() {
            return Ok(None);
        }

        let Some(update_before) = dst_row_data
            .require_after()
            .ok()
            .or_else(|| dst_row_data.require_before().ok())
            .filter(|m| !m.is_empty())
            .cloned()
        else {
            return Ok(None);
        };

        let mut update_row = RowData::new(
            src_row_data.db.clone(),
            src_row_data.schema.clone(),
            src_row_data.tb.clone(),
            0,
            RowType::Update,
            Some(update_before),
            Some(update_after),
        );
        update_row.refresh_data_size();
        self.build_rdb_query(&update_row, match_full_row)
    }

    fn build_rdb_query(&self, row_data: &RowData, match_full_row: bool) -> Result<Option<String>> {
        macro_rules! build_query {
            ($meta:expr, $builder:ident) => {{
                let meta_cow = if match_full_row {
                    let mut owned = $meta.clone();
                    owned.basic.id_cols = owned.basic.cols.clone();
                    Cow::Owned(owned)
                } else {
                    Cow::Borrowed($meta)
                };
                RdbQueryBuilder::$builder(meta_cow.as_ref(), None)
                    .get_query_sql(row_data, false)
                    .map(Some)
            }};
        }
        match self {
            CheckerTbMeta::Mssql(meta) => {
                MssqlTableSqlBuilder::new(meta, None).get_query_sql(row_data, match_full_row)
            }
            CheckerTbMeta::Mysql(meta) => build_query!(meta, new_for_mysql),
            CheckerTbMeta::Pg(meta) => build_query!(meta, new_for_pg),
            CheckerTbMeta::Mongo(_) => unreachable!("Mongo handled before build_rdb_query"),
        }
    }
}

#[derive(Clone)]
pub struct CheckContext {
    pub monitor: TaskMonitorHandle,
    pub base_sinker: BaseSinker,
    pub summary: CheckSummaryLog,
    pub output_revise_sql: bool,
    pub extractor_meta_manager: Option<RdbMetaManager>,
    pub router: Option<DtRouter>,
    pub output_full_row: bool,
    pub revise_match_full_row: bool,
    pub global_summary: Option<Arc<Mutex<CheckSummaryLog>>>,
    pub batch_size: usize,
    pub sample_rate: Option<u8>,
    pub retry_interval_secs: u64,
    pub max_retries: u32,
    pub retry_buffer_max_rows: usize,
    pub retry_buffer_max_bytes: usize,
    pub is_cdc: bool,
    pub check_log_dir: String,
    pub cdc_check_log_max_file_size: u64,
    pub cdc_check_log_max_rows: usize,
    pub s3_output: Option<(Operator, String)>,
    pub cdc_check_log_interval_secs: u64,
    pub state_store: Option<Arc<CheckerStateStore>>,
    pub source_checker: Option<Arc<Mutex<Box<dyn Checker>>>>,
    pub expected_resume_position: Option<Position>,
}

impl Default for CheckContext {
    fn default() -> Self {
        let monitor = TaskMonitorHandle::default();
        Self {
            base_sinker: BaseSinker::new(monitor.clone(), 1),
            monitor,
            summary: CheckSummaryLog::default(),
            output_revise_sql: false,
            extractor_meta_manager: None,
            router: None,
            output_full_row: false,
            revise_match_full_row: false,
            global_summary: None,
            batch_size: 1,
            sample_rate: None,
            retry_interval_secs: 0,
            max_retries: 0,
            retry_buffer_max_rows: 10_000,
            retry_buffer_max_bytes: 256 * 1024 * 1024,
            is_cdc: false,
            check_log_dir: String::new(),
            cdc_check_log_max_file_size: 1,
            cdc_check_log_max_rows: 1,
            s3_output: None,
            cdc_check_log_interval_secs: 30,
            state_store: None,
            source_checker: None,
            expected_resume_position: None,
        }
    }
}

impl CheckContext {
    pub async fn add_checker_counter(&self, counter_type: CounterType, value: u64) {
        self.monitor
            .add_counter(self.monitor.default_task_id(), counter_type, value)
            .await;
    }

    pub fn set_checker_counter(&self, counter_type: CounterType, value: u64) {
        self.monitor
            .set_counter(self.monitor.default_task_id(), counter_type, value);
    }

    pub fn add_checker_metric(&self, metrics_type: TaskMetricsType, value: u64) {
        self.monitor.add_no_window_metrics(metrics_type, value);
    }

    fn record_row_table_counts(
        &mut self,
        row: &RowData,
        checked_count: usize,
        skip_count: usize,
    ) -> anyhow::Result<()> {
        self.record_table_counts(&row.db, &row.schema, &row.tb, checked_count, skip_count)?;
        Ok(())
    }

    fn record_table_counts(
        &mut self,
        target_db: &str,
        target_schema: &str,
        target_tb: &str,
        checked_count: usize,
        skip_count: usize,
    ) -> anyhow::Result<()> {
        if checked_count == 0 && skip_count == 0 {
            return Ok(());
        }
        self.summary.checked_count += checked_count;
        let (ref db, ref schema, ref tb) = match &self.router {
            Some(router) => {
                let id = if router.route_db_type() == &DbType::Mssql {
                    rid!(target_db, target_schema, target_tb)
                } else {
                    rid!(target_schema, target_tb)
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
                target_db.to_string(),
                target_schema.to_string(),
                target_tb.to_string(),
            ),
        };
        let has_target_db = target_db != db;
        let has_target = has_target_db || target_schema != schema || target_tb != tb;
        self.summary.merge_table(CheckTableSummaryLog {
            db: db.to_string(),
            schema: schema.to_string(),
            tb: tb.to_string(),
            target_db: has_target_db.then(|| target_db.to_string()),
            target_schema: has_target.then(|| target_schema.to_string()),
            target_tb: has_target.then(|| target_tb.to_string()),
            checked_count,
            skip_count,
            ..Default::default()
        });
        Ok(())
    }

    fn record_entry_table_counts(&mut self, entry: &CheckEntry) {
        let (miss_count, diff_count) = if entry.is_miss() {
            (1, 0)
        } else if entry.counts_as_diff() {
            (0, 1)
        } else {
            return;
        };
        self.summary.merge_table(CheckTableSummaryLog {
            db: entry.log.db.clone(),
            schema: entry.log.schema.clone(),
            tb: entry.log.tb.clone(),
            target_db: entry.log.target_db.clone(),
            target_schema: entry.log.target_schema.clone(),
            target_tb: entry.log.target_tb.clone(),
            miss_count,
            diff_count,
            ..Default::default()
        });
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct CheckerStoreKey {
    db: String,
    schema: String,
    tb: String,
    row_key: u128,
}

impl CheckerStoreKey {
    fn new(db: &str, schema: &str, tb: &str, row_key: u128) -> Self {
        Self {
            db: db.to_string(),
            schema: schema.to_string(),
            tb: tb.to_string(),
            row_key,
        }
    }
}

#[async_trait]
pub trait Checker: Send + Sync + 'static {
    async fn load_table_meta(&mut self, lookup_row: &RowData) -> Result<Arc<CheckerTbMeta>>;
    async fn fetch_rows_by_keys(
        &mut self,
        table_meta: Arc<CheckerTbMeta>,
        lookup_rows: &[&RowData],
    ) -> Result<Vec<RowData>>;
    async fn refresh_meta(&mut self, _data: &[DdlData]) -> Result<()> {
        Ok(())
    }
    async fn invalidate_meta_cache(&mut self, _db: &str, _schema: &str, _tb: &str) -> Result<()> {
        Ok(())
    }
}

enum CheckerControlMsg {
    RecordCheckpoint { position: Position },
    InvalidateMetaCache { data: Vec<DdlData> },
    HandleControlItem { item: Box<DtItem> },
    Close { position: Option<Position> },
}

#[derive(Clone)]
struct DataCheckerShared {
    batch_queue: Arc<StdMutex<LimitedQueue<Vec<RowData>>>>,
    batch_notify: Arc<Notify>,
    control_tx: mpsc::UnboundedSender<CheckerControlMsg>,
    dropped_batches: Arc<AtomicU64>,
    dropped_items: Arc<AtomicU64>,
    is_cdc: bool,
}

#[derive(Clone)]
pub struct DataCheckerHandle {
    shared: DataCheckerShared,
    join_handle: Arc<Mutex<Option<JoinHandle<Result<()>>>>>,
}

#[async_trait]
trait DirectDataChecker: Send {
    async fn check_batch(&mut self, data: Vec<RowData>, batch: bool) -> Result<()>;
    async fn refresh_meta(&mut self, data: &[DdlData]) -> Result<()>;
    async fn handle_control_item(&mut self, item: &DtItem) -> Result<()>;
    async fn close(&mut self) -> Result<()>;
}

enum DirectChecker {
    Data(Box<dyn DirectDataChecker>),
    Struct(StructCheckerHandle),
    Redis(Box<super::redis_checker::RedisChecker>),
}

struct DirectCheckerState {
    checker: Option<DirectChecker>,
}

#[derive(Clone)]
pub struct DirectCheckerHandle {
    state: Arc<Mutex<DirectCheckerState>>,
}

#[derive(Clone)]
pub enum CheckerHandle {
    Direct(DirectCheckerHandle),
    Async(DataCheckerHandle),
}

impl DataCheckerHandle {
    pub fn spawn<C: Checker>(
        checker: C,
        task_id: String,
        ctx: CheckContext,
        buffer_size: usize,
        name: &str,
    ) -> Self {
        let is_cdc = ctx.is_cdc;
        let batch_queue = Arc::new(StdMutex::new(LimitedQueue::new(buffer_size.max(1))));
        let batch_notify = Arc::new(Notify::new());
        let dropped_items = Arc::new(AtomicU64::new(0));
        let (control_tx, control_rx) = mpsc::unbounded_channel::<CheckerControlMsg>();

        let check_job = DataChecker::new(
            checker,
            task_id,
            ctx,
            Some(CheckerIo {
                batch_queue: batch_queue.clone(),
                batch_notify: batch_notify.clone(),
                dropped_items: dropped_items.clone(),
                control_rx,
            }),
            name,
        );
        let join_handle = tokio::spawn(async move { check_job.run().await });

        Self {
            shared: DataCheckerShared {
                batch_queue,
                batch_notify,
                control_tx,
                dropped_batches: Arc::new(AtomicU64::new(0)),
                dropped_items,
                is_cdc,
            },
            join_handle: Arc::new(Mutex::new(Some(join_handle))),
        }
    }

    pub async fn enqueue_check(&self, data: Vec<RowData>) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let dropped = {
            let mut queue = self
                .shared
                .batch_queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            queue.push_with_eviction(data)
        };
        if let Some(dropped) = dropped {
            self.shared.dropped_items.fetch_add(
                u64::try_from(dropped.len()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
            let dropped_batches = self.shared.dropped_batches.fetch_add(1, Ordering::Relaxed) + 1;
            if dropped_batches == 1 || dropped_batches % 100 == 0 {
                log_warn!(
                    "checker queue overflowed; dropped oldest batch, total dropped batches: {}",
                    dropped_batches
                );
            }
        }
        self.shared.batch_notify.notify_one();
        Ok(())
    }

    pub async fn close_with_position(&self, position: Option<&Position>) -> Result<()> {
        if self
            .shared
            .control_tx
            .send(CheckerControlMsg::Close {
                position: position.cloned(),
            })
            .is_err()
        {
            log_warn!("checker close signal dropped because checker already stopped");
        }
        self.shared.batch_notify.notify_one();
        if let Some(handle) = self.join_handle.lock().await.take() {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => log_warn!("checker task ended with error: {}", err),
                Err(err) => log_warn!("checker task join failed: {}", err),
            }
        }
        Ok(())
    }

    pub async fn record_checkpoint(&self, position: &Position) -> Result<()> {
        if !self.shared.is_cdc {
            return Ok(());
        }
        if self
            .shared
            .control_tx
            .send(CheckerControlMsg::RecordCheckpoint {
                position: position.clone(),
            })
            .is_err()
        {
            log_warn!("checker checkpoint signal dropped because checker already stopped");
        }
        self.shared.batch_notify.notify_one();
        Ok(())
    }

    pub async fn refresh_meta(&self, data: Vec<DdlData>) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        if self
            .shared
            .control_tx
            .send(CheckerControlMsg::InvalidateMetaCache { data })
            .is_err()
        {
            log_warn!("checker refresh_meta signal dropped because checker already stopped");
        }
        Ok(())
    }

    pub async fn handle_control_item(&self, item: &DtItem) -> Result<()> {
        if self.shared.is_cdc {
            return Ok(());
        }
        if self
            .shared
            .control_tx
            .send(CheckerControlMsg::HandleControlItem {
                item: Box::new(item.clone()),
            })
            .is_err()
        {
            log_warn!("checker control item signal dropped because checker already stopped");
        }
        self.shared.batch_notify.notify_one();
        Ok(())
    }
}

impl From<super::redis_checker::RedisChecker> for DirectCheckerHandle {
    fn from(checker: super::redis_checker::RedisChecker) -> Self {
        Self {
            state: Arc::new(Mutex::new(DirectCheckerState {
                checker: Some(DirectChecker::Redis(Box::new(checker))),
            })),
        }
    }
}

impl DirectCheckerHandle {
    pub fn data<C: Checker>(checker: C, task_id: String, ctx: CheckContext, name: &str) -> Self {
        let checker = DataChecker::new(checker, task_id, ctx, None, name);
        Self {
            state: Arc::new(Mutex::new(DirectCheckerState {
                checker: Some(DirectChecker::Data(Box::new(checker))),
            })),
        }
    }

    pub async fn check_raw(&self, data: Vec<DtItem>) -> Result<()> {
        let mut state = self.state.lock().await;
        match state.checker.as_mut() {
            Some(DirectChecker::Redis(checker)) => checker.check_raw(data).await,
            _ => anyhow::bail!("raw checking requires a Redis checker"),
        }
    }

    async fn is_raw(&self) -> bool {
        let state = self.state.lock().await;
        matches!(state.checker.as_ref(), Some(DirectChecker::Redis(_)))
    }

    async fn sink_ids(&self) -> Vec<String> {
        let state = self.state.lock().await;
        match state.checker.as_ref() {
            Some(DirectChecker::Redis(checker)) => checker.sink_ids(),
            _ => vec![String::new()],
        }
    }

    pub fn structure(checker: StructCheckerHandle) -> Self {
        Self {
            state: Arc::new(Mutex::new(DirectCheckerState {
                checker: Some(DirectChecker::Struct(checker)),
            })),
        }
    }

    pub async fn check_dml(&self, data: Vec<RowData>, batch: bool) -> Result<()> {
        let mut state = self.state.lock().await;
        match state.checker.as_mut() {
            Some(DirectChecker::Data(checker)) => checker.check_batch(data, batch).await,
            Some(DirectChecker::Struct(_)) => Ok(()),
            Some(DirectChecker::Redis(_)) => anyhow::bail!("Redis checker received DML rows"),
            None => Ok(()),
        }
    }

    pub async fn check_struct(&self, data: Vec<StructData>) -> Result<()> {
        let mut state = self.state.lock().await;
        match state.checker.as_mut() {
            Some(DirectChecker::Struct(checker)) => checker.check_struct(data).await,
            Some(DirectChecker::Data(_)) | Some(DirectChecker::Redis(_)) | None => Ok(()),
        }
    }

    pub async fn refresh_meta(&self, data: Vec<DdlData>) -> Result<()> {
        let mut state = self.state.lock().await;
        match state.checker.as_mut() {
            Some(DirectChecker::Data(checker)) => checker.refresh_meta(&data).await,
            Some(DirectChecker::Struct(_)) | Some(DirectChecker::Redis(_)) | None => Ok(()),
        }
    }

    pub async fn handle_control_item(&self, item: &DtItem) -> Result<()> {
        let mut state = self.state.lock().await;
        match state.checker.as_mut() {
            Some(DirectChecker::Data(checker)) => checker.handle_control_item(item).await,
            Some(DirectChecker::Struct(_)) | Some(DirectChecker::Redis(_)) | None => Ok(()),
        }
    }

    pub async fn close(&self) -> Result<()> {
        let mut state = self.state.lock().await;
        let Some(checker) = state.checker.as_mut() else {
            return Ok(());
        };
        match checker {
            DirectChecker::Data(checker) => checker.close().await?,
            DirectChecker::Struct(checker) => checker.close().await?,
            DirectChecker::Redis(checker) => checker.close().await?,
        }
        state.checker = None;
        Ok(())
    }
}

impl CheckerHandle {
    pub fn is_async(&self) -> bool {
        matches!(self, Self::Async(_))
    }

    pub async fn is_raw(&self) -> bool {
        match self {
            Self::Direct(handle) => handle.is_raw().await,
            Self::Async(_) => false,
        }
    }

    pub async fn sink_ids(&self) -> Vec<String> {
        match self {
            Self::Direct(handle) => handle.sink_ids().await,
            Self::Async(_) => vec![String::new()],
        }
    }

    pub async fn check_raw(&self, data: Vec<DtItem>) -> Result<()> {
        match self {
            Self::Direct(handle) => handle.check_raw(data).await,
            Self::Async(_) => anyhow::bail!("raw checking is only supported in standalone mode"),
        }
    }

    pub async fn check_dml(&self, data: Vec<RowData>, batch: bool) -> Result<()> {
        match self {
            Self::Direct(handle) => handle.check_dml(data, batch).await,
            Self::Async(handle) => handle.enqueue_check(data).await,
        }
    }

    pub async fn close_with_position(&self, position: Option<&Position>) -> Result<()> {
        match self {
            Self::Direct(handle) => handle.close().await,
            Self::Async(handle) => handle.close_with_position(position).await,
        }
    }

    pub async fn record_checkpoint(&self, position: &Position) -> Result<()> {
        match self {
            Self::Async(handle) => handle.record_checkpoint(position).await,
            Self::Direct(_) => Ok(()),
        }
    }

    pub async fn refresh_meta(&self, data: Vec<DdlData>) -> Result<()> {
        match self {
            Self::Direct(handle) => handle.refresh_meta(data).await,
            Self::Async(handle) => handle.refresh_meta(data).await,
        }
    }

    pub async fn handle_control_item(&self, item: &DtItem) -> Result<()> {
        match self {
            Self::Direct(handle) => handle.handle_control_item(item).await,
            Self::Async(handle) => handle.handle_control_item(item).await,
        }
    }

    pub async fn check_struct(&self, data: Vec<StructData>) -> Result<()> {
        match self {
            Self::Direct(handle) => handle.check_struct(data).await,
            Self::Async(_) => Ok(()),
        }
    }
}

enum CheckInconsistency {
    Miss,
    Diff(HashMap<String, DiffColValue>),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub(crate) struct RecheckKey {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    db: String,
    schema: String,
    tb: String,
    is_delete: bool,
    #[serde(with = "dt_common::meta::tagged_col_value_map")]
    pk: BTreeMap<String, ColValue>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct CheckEntry {
    key: RecheckKey,
    log: CheckLog,
    revise_sql: Option<String>,
    diff_cols: Option<Vec<String>>,
}

impl RecheckKey {
    fn from_row_data(row_data: &RowData, id_cols: &[String]) -> Result<Self> {
        let values = match row_data.row_type {
            RowType::Delete => row_data.require_before()?,
            _ => row_data.require_after()?,
        };
        let pk = id_cols
            .iter()
            .map(|col| {
                values
                    .get(col)
                    .cloned()
                    .map(|value| (col.clone(), value))
                    .or_dt_error(DtError::InvariantViolated(format!(
                        "missing ID column value: {col}"
                    )))
                    .stage(Stage::Checker)
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        Ok(Self {
            db: row_data.db.clone(),
            schema: row_data.schema.clone(),
            tb: row_data.tb.clone(),
            is_delete: row_data.row_type == RowType::Delete,
            pk,
        })
    }

    fn to_lookup_row(&self) -> RowData {
        let values = self
            .pk
            .iter()
            .map(|(col, value)| (col.clone(), value.clone()))
            .collect::<HashMap<_, _>>();
        if self.is_delete {
            RowData::new(
                self.db.clone(),
                self.schema.clone(),
                self.tb.clone(),
                0,
                RowType::Delete,
                Some(values),
                None,
            )
        } else {
            RowData::new(
                self.db.clone(),
                self.schema.clone(),
                self.tb.clone(),
                0,
                RowType::Insert,
                None,
                Some(values),
            )
        }
    }
}

impl CheckEntry {
    fn is_miss(&self) -> bool {
        self.diff_cols.is_none()
    }

    fn counts_as_diff(&self) -> bool {
        self.diff_cols.is_some()
    }
}

struct BoundedLineBuffer {
    size_limit: usize,
    row_limit: Option<usize>,
    bytes: usize,
    lines: VecDeque<Vec<u8>>,
}

impl BoundedLineBuffer {
    fn new(size_limit: usize, row_limit: Option<usize>) -> Self {
        Self {
            size_limit: size_limit.max(1),
            row_limit: row_limit.map(|limit| limit.max(1)),
            bytes: 0,
            lines: VecDeque::new(),
        }
    }

    fn push_bytes(&mut self, line: Vec<u8>) {
        let line_size = line.len() + 1;
        if line_size > self.size_limit {
            return;
        }
        self.bytes += line_size;
        self.lines.push_back(line);
        while self.row_limit.is_some_and(|limit| self.lines.len() > limit)
            || self.bytes > self.size_limit
        {
            let Some(front) = self.lines.pop_front() else {
                break;
            };
            self.bytes = self.bytes.saturating_sub(front.len() + 1);
        }
    }

    fn push_str(&mut self, line: &str) {
        self.push_bytes(line.as_bytes().to_vec());
    }

    fn push_json<T: Serialize>(&mut self, value: &T) -> bool {
        let line = match serde_json::to_vec(value) {
            Ok(line) => line,
            Err(e) => {
                log_warn!(
                    "Skipping checker JSON output because serialization failed: {}",
                    e
                );
                return false;
            }
        };
        self.push_bytes(line);
        true
    }

    fn into_bytes(self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(self.bytes);
        for line in self.lines {
            buf.extend_from_slice(&line);
            buf.push(b'\n');
        }
        buf
    }
}

struct DataChecker<C: Checker> {
    checker: C,
    task_id: String,
    ctx: CheckContext,
    retry_buffer: RetryBuffer,
    retry_next_at: Option<Instant>,
    store: IndexMap<CheckerStoreKey, CheckEntry>,
    dirty_upserts: IndexSet<CheckerStoreKey>,
    dirty_deletes: IndexMap<CheckerStoreKey, String>,
    batch_queue: Option<Arc<StdMutex<LimitedQueue<Vec<RowData>>>>>,
    batch_notify: Option<Arc<Notify>>,
    dropped_items: Arc<AtomicU64>,
    control_rx: Option<mpsc::UnboundedReceiver<CheckerControlMsg>>,
    pending_controls: VecDeque<CheckerControlMsg>,
    name: String,
    // Tracks store changes since the last DB checkpoint and is cleared by `record_checkpoint`.
    store_dirty: bool,
    last_checkpoint_position: Option<Position>,
    persisted_identity_keys: Option<BTreeSet<String>>,
    // Tracks CDC miss/diff/sql changes since the last optional log output.
    optional_logs_dirty: bool,
    // Set when `init_cdc_state` fails to avoid overwriting historical inconsistency records.
    init_failed: bool,
    close_requested: bool,
}

struct CheckerIo {
    batch_queue: Arc<StdMutex<LimitedQueue<Vec<RowData>>>>,
    batch_notify: Arc<Notify>,
    dropped_items: Arc<AtomicU64>,
    control_rx: mpsc::UnboundedReceiver<CheckerControlMsg>,
}

impl<C: Checker> DataChecker<C> {
    fn new(
        checker: C,
        task_id: String,
        mut ctx: CheckContext,
        io: Option<CheckerIo>,
        name: &str,
    ) -> Self {
        if ctx.summary.start_time.is_empty() {
            ctx.summary.start_time = Local::now().to_rfc3339();
        }
        let persisted_identity_keys = ctx.state_store.as_ref().map(|_| BTreeSet::new());
        let retry_buffer = RetryBuffer::new(ctx.retry_buffer_max_rows, ctx.retry_buffer_max_bytes);
        Self {
            checker,
            task_id,
            ctx,
            retry_buffer,
            retry_next_at: None,
            store: IndexMap::new(),
            dirty_upserts: IndexSet::new(),
            dirty_deletes: IndexMap::new(),
            batch_queue: io.as_ref().map(|io| io.batch_queue.clone()),
            batch_notify: io.as_ref().map(|io| io.batch_notify.clone()),
            dropped_items: io
                .as_ref()
                .map(|io| io.dropped_items.clone())
                .unwrap_or_else(|| Arc::new(AtomicU64::new(0))),
            control_rx: io.map(|io| io.control_rx),
            pending_controls: VecDeque::new(),
            name: name.to_string(),
            store_dirty: false,
            last_checkpoint_position: None,
            persisted_identity_keys,
            optional_logs_dirty: true,
            init_failed: false,
            close_requested: false,
        }
    }

    fn account_dropped_item_skips(&mut self) {
        let delta = self.dropped_items.swap(0, Ordering::Relaxed);
        if delta == 0 {
            return;
        }
        self.ctx.summary.skip_count = self
            .ctx
            .summary
            .skip_count
            .saturating_add(usize::try_from(delta).unwrap_or(usize::MAX));
    }

    pub async fn run(mut self) -> Result<()> {
        log_info!("Checker [{}] started.", self.name);
        debug_assert!(self.batch_queue.is_some());
        debug_assert!(self.batch_notify.is_some());
        debug_assert!(self.control_rx.is_some());
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        if let Err(err) = self.init_cdc_state().await {
            log_error!(
                "Checker [{}] failed to initialize CDC state: {}",
                self.name,
                err
            );
            self.init_failed = true;
        }
        let output_secs = self.ctx.cdc_check_log_interval_secs.max(1);
        let mut output_interval = tokio::time::interval(Duration::from_secs(output_secs));
        output_interval.tick().await;

        loop {
            if self.close_requested {
                self.drain_pending_batches().await?;
                break;
            }

            tokio::select! {
                biased;
                msg = self.control_rx.as_mut().context("worker control channel is not initialized")?.recv() => {
                    match msg {
                        Some(msg) => {
                            self.pending_controls.push_back(msg);
                            self.drain_pending_batches().await?;
                        }
                        None => self.close_requested = true,
                    }
                }
                _ = self.batch_notify.as_ref().context("worker batch notifier is not initialized")?.notified() => {
                    self.drain_pending_batches().await?;
                }
                _ = interval.tick() => {
                    if let Err(err) = self.process_due_retries().await {
                        log_error!("Checker [{}] retry failed: {}", self.name, err);
                    }
                }
                _ = output_interval.tick(), if self.ctx.is_cdc => {
                    if let Err(err) = self.snapshot_and_output().await {
                        log_error!("Checker [{}] cdc output failed: {}", self.name, err);
                    }
                }
            }
        }
        if let Err(err) = self.shutdown().await {
            log_error!("Checker [{}] shutdown failed: {}", self.name, err);
        }
        log_info!("Checker [{}] stopped.", self.name);
        Ok(())
    }

    async fn handle_control_msg(&mut self, msg: CheckerControlMsg) {
        match msg {
            CheckerControlMsg::RecordCheckpoint { position } => {
                if let Err(err) = self.record_checkpoint(position).await {
                    log_error!("Checker [{}] checkpoint failed: {}", self.name, err);
                }
            }
            CheckerControlMsg::InvalidateMetaCache { data } => {
                if let Err(err) = self.checker.refresh_meta(&data).await {
                    log_error!("Checker [{}] refresh_meta failed: {}", self.name, err);
                }
            }
            CheckerControlMsg::HandleControlItem { item } => {
                if let Err(err) = self.handle_control_item(item.as_ref()).await {
                    log_error!(
                        "Checker [{}] handle_control_item failed: {}",
                        self.name,
                        err
                    );
                }
            }
            CheckerControlMsg::Close { position } => {
                if let Some(position) = position.filter(|p| !matches!(p, Position::None)) {
                    self.last_checkpoint_position = Some(position);
                }
                self.close_requested = true;
            }
        }
    }

    async fn handle_control_item(&mut self, item: &DtItem) -> Result<()> {
        if let (DtData::Commit { .. }, Position::RdbSnapshotFinished { db, schema, tb, .. }) =
            (&item.dt_data, &item.position)
        {
            let task_id = TaskMonitorHandle::task_id_from_db_schema_tb(db, schema, tb);
            self.ctx.monitor.unregister_monitor(&task_id);

            if let Some(meta_manager) = self.ctx.extractor_meta_manager.as_mut() {
                meta_manager.invalidate_cache_for_table(db, schema, tb);
            }

            let (ref target_db, ref target_schema, ref target_tb) = match &self.ctx.router {
                Some(router) => {
                    let id = if router.src_db_type() == &DbType::Mssql {
                        rid!(db, schema, tb)
                    } else {
                        rid!(schema, tb)
                    };
                    if router.route_db_type() == &DbType::Mssql {
                        router.forward::<(String, String, String)>(id)
                    } else {
                        router
                            .forward::<(String, String)>(id)
                            .map(|(schema, tb)| (String::new(), schema, tb))
                    }
                }?,
                None => (db.to_string(), schema.to_string(), tb.to_string()),
            };
            let (target_db, target_schema, target_tb) = (
                target_db.to_string(),
                target_schema.to_string(),
                target_tb.to_string(),
            );
            self.checker
                .invalidate_meta_cache(&target_db, &target_schema, &target_tb)
                .await?;
        }
        Ok(())
    }

    fn collect_pending_controls(&mut self) -> Result<()> {
        let control_rx = self
            .control_rx
            .as_mut()
            .context("worker control channel is not initialized")?;
        while let Ok(msg) = control_rx.try_recv() {
            self.pending_controls.push_back(msg);
        }
        Ok(())
    }

    async fn drain_pending_batches(&mut self) -> Result<()> {
        loop {
            self.account_dropped_item_skips();
            self.collect_pending_controls()?;

            let batch = {
                let mut queue = self
                    .batch_queue
                    .as_ref()
                    .context("worker batch queue is not initialized")?
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                queue.pop()
            };
            let Some(batch) = batch else {
                if let Some(msg) = self.pending_controls.pop_front() {
                    self.handle_control_msg(msg).await;
                    continue;
                }
                return Ok(());
            };

            if let Err(err) = self.check_batch(batch, true).await {
                log_error!("Checker [{}] batch failed: {}", self.name, err);
            }
        }
    }

    async fn shutdown(&mut self) -> Result<()> {
        if self.ctx.is_cdc {
            if self.store_dirty {
                if let Some(position) = self.last_checkpoint_position.clone() {
                    if let Err(err) = self.record_checkpoint(position).await {
                        log_error!("Checker [{}] final checkpoint failed: {}", self.name, err);
                    }
                }
            }
            if let Err(err) = self.snapshot_and_output().await {
                log_error!("Checker [{}] final output failed: {}", self.name, err);
            }
            self.store.clear();
            self.update_pending_counter();
        } else {
            if let Err(err) = self.drain_retries().await {
                log_error!("Checker [{}] drain retries failed: {}", self.name, err);
            }
            self.flush_store().await?;
        }
        self.finish_summary_and_meta().await?;
        Ok(())
    }

    async fn finish_summary_and_meta(&mut self) -> Result<()> {
        self.account_dropped_item_skips();
        self.finish_local_summary();
        let common = &mut self.ctx;
        let summary = &mut common.summary;
        if let Some(global_summary) = common.global_summary.clone() {
            global_summary.lock().await.merge(summary);
        } else if !common.is_cdc {
            if let Some(log) = to_json_line(summary) {
                log_summary!("{}", log);
            }
        }
        if let Some(meta_manager) = common.extractor_meta_manager.as_mut() {
            meta_manager.close().await
        } else {
            Ok(())
        }
    }

    fn finish_local_summary(&mut self) {
        let summary = &mut self.ctx.summary;
        summary.end_time = Local::now().to_rfc3339();
        summary.is_consistent = is_summary_consistent(summary, self.init_failed);
        summary.sort_tables();
    }

    async fn init_cdc_state(&mut self) -> Result<()> {
        if !self.ctx.is_cdc {
            return Ok(());
        }
        let needs_recheck = self.load_initial_state().await?;
        if !needs_recheck {
            return Ok(());
        }
        self.run_recheck().await
    }
}

#[async_trait]
impl<C: Checker> DirectDataChecker for DataChecker<C> {
    async fn check_batch(&mut self, data: Vec<RowData>, batch: bool) -> Result<()> {
        if let Err(err) = self.process_due_retries().await {
            log_error!("Checker [{}] retry failed: {}", self.name, err);
        }
        DataChecker::check_batch(self, data, batch).await
    }

    async fn refresh_meta(&mut self, data: &[DdlData]) -> Result<()> {
        self.checker.refresh_meta(data).await
    }

    async fn handle_control_item(&mut self, item: &DtItem) -> Result<()> {
        DataChecker::handle_control_item(self, item).await
    }

    async fn close(&mut self) -> Result<()> {
        self.shutdown().await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use anyhow::bail;
    use async_trait::async_trait;
    use dt_common::{config::config_enums::DbType, meta::row_type::RowType, rid};
    use opendal::services::Memory;
    use tokio::{
        sync::{mpsc, Notify},
        time::{timeout, Duration},
    };

    use super::*;

    #[derive(Clone)]
    struct BlockingFetchChecker {
        fetch_started: mpsc::UnboundedSender<()>,
        fetch_gate: Arc<Notify>,
    }

    struct CaptureInvalidateChecker {
        invalidated: Arc<StdMutex<Vec<(String, String, String)>>>,
    }

    struct RetryFailureChecker {
        loaded_ids: Arc<StdMutex<Vec<i32>>>,
    }

    #[async_trait]
    impl Checker for BlockingFetchChecker {
        async fn load_table_meta(&mut self, _lookup_row: &RowData) -> Result<Arc<CheckerTbMeta>> {
            Ok(Arc::new(CheckerTbMeta::Mongo(RdbTbMeta {
                schema: "s1".to_string(),
                tb: "t1".to_string(),
                id_cols: vec!["id".to_string()],
                ..Default::default()
            })))
        }

        async fn fetch_rows_by_keys(
            &mut self,
            _table_meta: Arc<CheckerTbMeta>,
            lookup_rows: &[&RowData],
        ) -> Result<Vec<RowData>> {
            let _ = self.fetch_started.send(());
            self.fetch_gate.notified().await;
            Ok(lookup_rows.iter().map(|row| (*row).clone()).collect())
        }
    }

    #[async_trait]
    impl Checker for CaptureInvalidateChecker {
        async fn load_table_meta(&mut self, _lookup_row: &RowData) -> Result<Arc<CheckerTbMeta>> {
            unreachable!("control item test should not load table meta")
        }

        async fn fetch_rows_by_keys(
            &mut self,
            _table_meta: Arc<CheckerTbMeta>,
            _lookup_rows: &[&RowData],
        ) -> Result<Vec<RowData>> {
            unreachable!("control item test should not fetch rows")
        }

        async fn invalidate_meta_cache(&mut self, db: &str, schema: &str, tb: &str) -> Result<()> {
            self.invalidated.lock().unwrap().push((
                db.to_string(),
                schema.to_string(),
                tb.to_string(),
            ));
            Ok(())
        }
    }

    #[async_trait]
    impl Checker for RetryFailureChecker {
        async fn load_table_meta(&mut self, lookup_row: &RowData) -> Result<Arc<CheckerTbMeta>> {
            let id = match lookup_row.require_after()?.get("id") {
                Some(ColValue::Long(id)) => *id,
                value => bail!("unexpected id value: {value:?}"),
            };
            self.loaded_ids.lock().unwrap().push(id);
            if id == 1 {
                bail!("simulated retry failure");
            }
            Ok(Arc::new(CheckerTbMeta::Mongo(RdbTbMeta {
                schema: "s1".to_string(),
                tb: "t1".to_string(),
                id_cols: vec!["id".to_string()],
                ..Default::default()
            })))
        }

        async fn fetch_rows_by_keys(
            &mut self,
            _table_meta: Arc<CheckerTbMeta>,
            _lookup_rows: &[&RowData],
        ) -> Result<Vec<RowData>> {
            Ok(Vec::new())
        }
    }

    fn build_ctx() -> CheckContext {
        CheckContext {
            ..Default::default()
        }
    }

    fn build_row(id: i32) -> RowData {
        RowData::new(
            String::new(),
            "s1".to_string(),
            "t1".to_string(),
            0,
            RowType::Insert,
            None,
            Some(HashMap::from([("id".to_string(), ColValue::Long(id))])),
        )
    }

    #[tokio::test]
    async fn enqueue_check_tracks_dropped_item_count() {
        let (control_tx, _control_rx) = mpsc::unbounded_channel();
        let handle = DataCheckerHandle {
            shared: DataCheckerShared {
                batch_queue: Arc::new(StdMutex::new(LimitedQueue::new(1))),
                batch_notify: Arc::new(Notify::new()),
                control_tx,
                dropped_batches: Arc::new(AtomicU64::new(0)),
                dropped_items: Arc::new(AtomicU64::new(0)),
                is_cdc: false,
            },
            join_handle: Arc::new(Mutex::new(None)),
        };

        handle
            .enqueue_check(vec![build_row(1), build_row(2)])
            .await
            .unwrap();
        handle.enqueue_check(vec![build_row(3)]).await.unwrap();

        assert_eq!(handle.shared.dropped_batches.load(Ordering::Relaxed), 1);
        assert_eq!(handle.shared.dropped_items.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn record_checkpoint_does_not_wait_for_older_batches_to_finish() {
        let (fetch_started_tx, mut fetch_started_rx) = mpsc::unbounded_channel();
        let fetch_gate = Arc::new(Notify::new());
        let output = Operator::new(Memory::default()).unwrap().finish();
        let mut ctx = build_ctx();
        ctx.is_cdc = true;
        ctx.s3_output = Some((output.clone(), "checkpoint".to_string()));
        let handle = DataCheckerHandle::spawn(
            BlockingFetchChecker {
                fetch_started: fetch_started_tx,
                fetch_gate: fetch_gate.clone(),
            },
            "task-1".to_string(),
            ctx,
            4,
            "unit-test",
        );
        handle.enqueue_check(vec![build_row(1)]).await.unwrap();
        timeout(Duration::from_secs(1), fetch_started_rx.recv())
            .await
            .unwrap()
            .unwrap();

        let checkpoint = Position::Kafka {
            topic: "test".to_string(),
            partition: 0,
            offset: 1,
        };
        timeout(
            Duration::from_millis(50),
            handle.record_checkpoint(&checkpoint),
        )
        .await
        .unwrap()
        .unwrap();

        fetch_gate.notify_waiters();
        timeout(Duration::from_secs(1), handle.close_with_position(None))
            .await
            .unwrap()
            .unwrap();

        let bytes = output
            .read("checkpoint/summary.log")
            .await
            .unwrap()
            .to_bytes();
        let json = std::str::from_utf8(&bytes).unwrap();
        let summary: CheckSummaryLog = serde_json::from_str(json).unwrap();
        assert_eq!(summary.checked_count, 1);
        assert!(summary.is_consistent);
    }

    #[tokio::test]
    async fn handle_control_item_routes_snapshot_finished_before_invalidate() {
        for (src, dst, source, target) in [
            (
                DbType::Mysql,
                DbType::Mysql,
                ["connection_db", "src_schema", "src_tb"],
                ["", "dst_schema", "dst_tb"],
            ),
            (
                DbType::Pg,
                DbType::Mssql,
                ["connection_db", "src_schema", "src_tb"],
                ["target_db", "dst_schema", "dst_tb"],
            ),
            (
                DbType::Mssql,
                DbType::Pg,
                ["source_db", "src_schema", "src_tb"],
                ["", "dst_schema", "dst_tb"],
            ),
        ] {
            let (_control_tx, control_rx) = mpsc::unbounded_channel();
            let invalidated = Arc::new(StdMutex::new(Vec::new()));
            let source_db = if src == DbType::Mssql { source[0] } else { "" };
            let router = DtRouter::new(
                src.clone(),
                dst,
                [(
                    rid!(source_db, source[1], source[2]),
                    rid!(target[0], target[1], target[2]),
                )],
            )
            .unwrap();
            let mut checker = DataChecker::new(
                CaptureInvalidateChecker {
                    invalidated: invalidated.clone(),
                },
                "task-1".to_string(),
                CheckContext {
                    router: Some(router),
                    ..Default::default()
                },
                Some(CheckerIo {
                    batch_queue: Arc::new(StdMutex::new(LimitedQueue::new(1))),
                    batch_notify: Arc::new(Notify::new()),
                    dropped_items: Arc::new(AtomicU64::new(0)),
                    control_rx,
                }),
                "unit-test",
            );

            let item = DtItem {
                dt_data: DtData::Commit { xid: String::new() },
                position: Position::RdbSnapshotFinished {
                    db_type: src.to_string(),
                    db: source[0].into(),
                    schema: source[1].into(),
                    tb: source[2].into(),
                },
                data_origin_node: String::new(),
            };
            checker.handle_control_item(&item).await.unwrap();
            assert_eq!(
                invalidated.lock().unwrap().as_slice(),
                &[(target[0].into(), target[1].into(), target[2].into())]
            );

            checker
                .ctx
                .record_table_counts(target[0], target[1], target[2], 1, 0)
                .unwrap();
            let summary = &checker.ctx.summary.tables[0];
            assert_eq!(
                (
                    summary.db.as_str(),
                    summary.schema.as_str(),
                    summary.tb.as_str()
                ),
                (source_db, source[1], source[2])
            );
        }
    }

    #[tokio::test]
    async fn direct_checker_retry_failure_does_not_skip_current_batch() {
        let loaded_ids = Arc::new(StdMutex::new(Vec::new()));
        let mut checker = DataChecker::new(
            RetryFailureChecker {
                loaded_ids: loaded_ids.clone(),
            },
            "task-1".to_string(),
            build_ctx(),
            None,
            "unit-test",
        );
        checker
            .retry_buffer
            .try_push(retry_buffer::RetryItem {
                row: build_row(1),
                retries_left: 1,
                next_retry_at: Instant::now(),
            })
            .unwrap();
        checker.retry_next_at = Some(Instant::now());

        DirectDataChecker::check_batch(&mut checker, vec![build_row(2)], true)
            .await
            .unwrap();

        assert_eq!(loaded_ids.lock().unwrap().as_slice(), &[1, 2]);
    }

    #[tokio::test]
    async fn retry_query_failure_keeps_item_until_attempts_are_exhausted() {
        let mut checker = DataChecker::new(
            RetryFailureChecker {
                loaded_ids: Arc::new(StdMutex::new(Vec::new())),
            },
            "task-1".to_string(),
            build_ctx(),
            None,
            "unit-test",
        );
        checker
            .retry_buffer
            .try_push(retry_buffer::RetryItem {
                row: build_row(1),
                retries_left: 2,
                next_retry_at: Instant::now(),
            })
            .unwrap();
        checker.retry_next_at = Some(Instant::now());

        assert!(checker.process_due_retries().await.is_err());
        assert_eq!(checker.retry_buffer.len(), 1);
        assert_eq!(checker.retry_buffer.iter().next().unwrap().retries_left, 1);
    }
}
