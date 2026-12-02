use std::{
    collections::HashMap,
    panic,
    path::{Component, Path},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex as StdMutex,
    },
};

use anyhow::{bail, Context};
use async_mutex::Mutex as AsyncMutex;
use chrono::Local;
use log4rs::config::{Config, Deserializers, RawConfig};
use opendal::Operator;
use tokio::{
    fs::{self as tokio_fs, metadata, File},
    io::AsyncReadExt,
    runtime::Handle,
    sync::{Mutex, RwLock},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use dt_common::{
    config::{
        checker_config::{CheckerConfig, DEFAULT_CHECK_LOG_FILE_SIZE, DEFAULT_CHECK_LOG_MAX_ROWS},
        config_enums::{DbType, ExtractType, ParallelType, SinkType, TaskKind, TaskType},
        config_token_parser::{ConfigTokenParser, TokenEscapePair},
        extractor_config::ExtractorConfig,
        limiter_config::CapacityLimiterConfig,
        sinker_config::SinkerConfig,
        task_config::TaskConfig,
    },
    error::Error,
    limiter::buffer_limiter::BufferLimiter,
    log_error,
    log_filter::{parse_size_limit, RowLimitFilterDeserializer, SizeLimitFilterDeserializer},
    log_finished, log_info, log_runtime_trace, log_warn,
    meta::{
        dt_queue::DtQueue,
        position::{aggregator::position_aggregator, Progress},
        row_type::RowType,
    },
    monitor::{
        task_metrics::TaskMetricsType,
        task_monitor::{MonitorType, TaskMonitor},
        task_monitor_handle::TaskMonitorHandle,
        FlushableMonitor,
    },
    rdb_filter::RdbFilter,
    runtime_trace,
    utils::{redis_util::RedisEndpoint, sql_util::SqlUtil},
};
use dt_connector::{
    checker::base_checker::CheckContext,
    checker::check_log::{to_json_line, CheckSummaryLog},
    checker::{
        Checker, CheckerHandle, CheckerStateStore, DataCheckerHandle, DirectCheckerHandle,
        MongoChecker, MysqlChecker, PgChecker, StructCheckerHandle,
    },
    data_marker::DataMarker,
    extractor::resumer::{recorder::Recorder, recovery::Recovery},
    rdb_router::RdbRouter,
    sinker::base_sinker::BaseSinker,
    Extractor, Sinker,
};
use dt_pipeline::{
    base_pipeline::BasePipeline, checker_pipeline::CheckerPipeline, lua_processor::LuaProcessor,
    Pipeline,
};

use super::{
    extractor_util::ExtractorUtil, parallelizer_util::ParallelizerUtil, sinker_util::SinkerUtil,
};
use crate::task_util::{ConnClient, TaskUtil};

#[cfg(feature = "metrics")]
use dt_common::monitor::prometheus_metrics::PrometheusMetrics;

static LOG_HANDLE: StdMutex<Option<log4rs::Handle>> = StdMutex::new(None);

#[derive(Clone)]
pub struct TaskInfo {
    pub extractor_config: ExtractorConfig,
    pub no_snapshot_data: bool,
}

#[derive(Clone)]
pub struct TaskRunner {
    task_type: Option<TaskType>,
    config: TaskConfig,
    filter: RdbFilter,
    task_monitor: Arc<TaskMonitor>,
    #[cfg(feature = "metrics")]
    prometheus_metrics: Arc<PrometheusMetrics>,
}

const CHECK_LOG_DIR_PLACEHOLDER: &str = "CHECK_LOG_DIR_PLACEHOLDER";
const STATISTIC_LOG_DIR_PLACEHOLDER: &str = "STATISTIC_LOG_DIR_PLACEHOLDER";
const LOG_LEVEL_PLACEHOLDER: &str = "LOG_LEVEL_PLACEHOLDER";
const LOG_DIR_PLACEHOLDER: &str = "LOG_DIR_PLACEHOLDER";
const CHECK_LOG_FILE_SIZE_PLACEHOLDER: &str = "CHECK_LOG_FILE_SIZE_PLACEHOLDER";
const CHECK_LOG_MAX_ROWS_PLACEHOLDER: &str = "CHECK_LOG_MAX_ROWS_PLACEHOLDER";
const RUNTIME_STDOUT_APPENDER_PLACEHOLDER: &str = "RUNTIME_STDOUT_APPENDER_PLACEHOLDER";
const CHECK_RESULT_STDOUT_APPENDER_PLACEHOLDER: &str = "CHECK_RESULT_STDOUT_APPENDER_PLACEHOLDER";
const DEFAULT_CHECK_LOG_DIR_PLACEHOLDER: &str = "LOG_DIR_PLACEHOLDER/check";
const DEFAULT_STATISTIC_LOG_DIR_PLACEHOLDER: &str = "LOG_DIR_PLACEHOLDER/statistic";

fn init_task_check_summary() -> CheckSummaryLog {
    CheckSummaryLog {
        start_time: Local::now().to_rfc3339(),
        is_consistent: true,
        ..Default::default()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SingleTaskWorker {
    Extractor,
    Pipeline,
}

impl SingleTaskWorker {
    fn as_str(self) -> &'static str {
        match self {
            Self::Extractor => "extractor",
            Self::Pipeline => "pipeline",
        }
    }
}

impl TaskRunner {
    pub fn new(task_config_file: &str) -> anyhow::Result<Self> {
        let config = TaskConfig::new(task_config_file)
            .with_context(|| format!("invalid configs in [{}]", task_config_file))?;
        let task_type = config.task_type();
        #[cfg(not(feature = "metrics"))]
        let task_monitor = Arc::new(TaskMonitor::new(task_type));

        #[cfg(feature = "metrics")]
        let prometheus_metrics =
            Arc::new(PrometheusMetrics::new(task_type, config.metrics.clone()));

        #[cfg(feature = "metrics")]
        let task_monitor = Arc::new(TaskMonitor::new(task_type, prometheus_metrics.clone()));

        Ok(Self {
            filter: RdbFilter::from_config(&config.filter, &config.extractor_basic.db_type)?,
            config,
            task_monitor,
            #[cfg(feature = "metrics")]
            prometheus_metrics,
            task_type,
        })
    }

    pub async fn start_task(&self, is_init: bool) -> anyhow::Result<()> {
        self.clear_check_logs().await?;
        self.init_log4rs().await?;
        runtime_trace::init_tracing();
        runtime_trace::set_task_summary_mode(self.config.tracing.task_summary_mode);
        runtime_trace::set_output_format(self.config.tracing.output_format);

        let worker_thread_cnt = Handle::current().metrics().num_workers();
        log_info!(
            "ape-dts started with {} worker thread(s)",
            worker_thread_cnt
        );

        panic::set_hook(Box::new(|panic_info| {
            let backtrace = std::backtrace::Backtrace::capture();
            log_error!("panic: {}\nbacktrace:\n{}", panic_info, backtrace);
        }));

        log_info!(
            "start task: [taskID: {}, taskType: {:?}]",
            &self.config.global.task_id,
            &self.task_type
        );

        let db_type = &self.config.extractor_basic.db_type;
        let router = Arc::new(RdbRouter::from_config(&self.config.router, db_type)?);
        let (recorder, recovery, checker_state_store) = match &self.task_type {
            Some(task_type) => {
                TaskUtil::build_resumer(
                    task_type.to_owned(),
                    &self.config.global,
                    &self.config.resumer,
                    is_init,
                )
                .await?
            }
            None => (None, None, None),
        };
        if self
            .task_type
            .is_some_and(|task_type| task_type.is_cdc_inline_check())
            && checker_state_store.is_none()
        {
            bail!(Error::ConfigError(
                "config [checker] with CDC tasks requires [resumer] resume_type=from_target or from_db to persist checker state"
                    .into(),
            ));
        }
        let (extractor_client, sinker_client) = ConnClient::from_config(&self.config).await?;

        let check_summary = self
            .config
            .checker
            .as_ref()
            .map(|_| Arc::new(AsyncMutex::new(init_task_check_summary())));

        #[cfg(feature = "metrics")]
        self.prometheus_metrics
            .initialization()
            .start_metrics()
            .await;

        let task_info = self
            .get_task_info(extractor_client.clone(), recovery.clone())
            .await?;
        let should_skip_task = self
            .task_type
            .as_ref()
            .is_some_and(|task_type| matches!(task_type.kind, TaskKind::Snapshot))
            && task_info.no_snapshot_data;
        if !should_skip_task {
            self.clone()
                .create_task(
                    task_info.extractor_config,
                    extractor_client.clone(),
                    sinker_client.clone(),
                    router,
                    recorder,
                    recovery,
                    check_summary.clone(),
                    checker_state_store.clone(),
                )
                .await?;
        }

        // close connections
        extractor_client.close().await?;
        sinker_client.close().await?;

        if let Some(check_summary) = check_summary.as_ref() {
            if self.config.checker.is_none()
                || !self
                    .task_type
                    .as_ref()
                    .is_some_and(|task_type| task_type.is_cdc_inline_check())
            {
                let mut summary = check_summary.lock().await;
                if summary.end_time.is_empty() {
                    summary.end_time = Local::now().to_rfc3339();
                }
                summary.sort_tables();
                if let Some(log) = to_json_line(&*summary) {
                    dt_common::log_summary!("{}", log);
                }
            }
        }

        log::logger().flush();
        self.remove_empty_check_logs().await?;
        self.upload_check_logs_to_s3().await?;
        log_finished!("task finished");
        if let Some(summary) = runtime_trace::dump_global_summary() {
            log_runtime_trace!("{}", summary.trim_end());
        }
        log::logger().flush();
        Ok(())
    }

    async fn clear_check_logs(&self) -> anyhow::Result<()> {
        let Some(cfg) = self.config.checker.as_ref() else {
            return Ok(());
        };
        let check_log_dir = self.check_log_dir(cfg);
        if Self::check_log_replay_reads_from_dir(&self.config.extractor, &check_log_dir) {
            return Ok(());
        }
        if !Self::should_clear_check_logs_before_log4rs(self.task_type) {
            return Ok(());
        }

        tokio_fs::create_dir_all(&check_log_dir).await?;
        for file_name in ["miss.log", "diff.log", "summary.log", "sql.log"] {
            Self::remove_file_if_exists(&format!("{check_log_dir}/{file_name}")).await?;
        }
        Ok(())
    }

    fn should_clear_check_logs_before_log4rs(task_type: Option<TaskType>) -> bool {
        match task_type {
            Some(task_type) => task_type.has_check() && !task_type.is_cdc_inline_check(),
            None => true,
        }
    }

    fn check_log_replay_reads_from_dir(extractor: &ExtractorConfig, check_log_dir: &str) -> bool {
        let replay_dir = match extractor {
            ExtractorConfig::MysqlCheck { check_log_dir, .. }
            | ExtractorConfig::PgCheck { check_log_dir, .. }
            | ExtractorConfig::MongoCheck { check_log_dir, .. } => check_log_dir,
            _ => return false,
        };
        Self::same_check_log_dir(replay_dir, check_log_dir)
    }

    fn same_check_log_dir(left: &str, right: &str) -> bool {
        let normalize = |path: &str| {
            std::fs::canonicalize(path).unwrap_or_else(|_| {
                let path = std::env::current_dir()
                    .unwrap_or_default()
                    .join(Path::new(path));
                path.components().fold(Path::new("").into(), |mut acc, c| {
                    match c {
                        Component::CurDir => {}
                        Component::ParentDir => {
                            acc.pop();
                        }
                        _ => acc.push(c.as_os_str()),
                    }
                    acc
                })
            })
        };
        normalize(left) == normalize(right)
    }

    async fn remove_empty_check_logs(&self) -> anyhow::Result<()> {
        let Some(cfg) = self.config.checker.as_ref() else {
            return Ok(());
        };

        let check_log_dir = self.check_log_dir(cfg);
        for file_name in ["miss.log", "diff.log", "sql.log"] {
            Self::remove_file_if_empty(&format!("{check_log_dir}/{file_name}")).await?;
        }
        Ok(())
    }

    async fn upload_check_logs_to_s3(&self) -> anyhow::Result<()> {
        let Some(cfg) = self.config.checker.as_ref() else {
            return Ok(());
        };
        if !self
            .task_type
            .is_some_and(|task_type| task_type.is_standalone_snapshot_check())
        {
            return Ok(());
        }
        let Some((s3_client, key_prefix)) = self.check_log_s3_output(cfg, "")? else {
            return Ok(());
        };
        Self::upload_local_check_logs_to_s3(&s3_client, &key_prefix, &self.check_log_dir(cfg)).await
    }

    async fn upload_local_check_logs_to_s3(
        s3_client: &Operator,
        key_prefix: &str,
        check_log_dir: &str,
    ) -> anyhow::Result<()> {
        for file_name in ["miss.log", "diff.log"] {
            let key = format!("{key_prefix}/{file_name}");
            let path = format!("{check_log_dir}/{file_name}");
            Self::upload_optional_check_log(s3_client, &key, &path).await?;
        }
        let summary_key = format!("{key_prefix}/summary.log");
        s3_client
            .write(
                &summary_key,
                tokio_fs::read(format!("{check_log_dir}/summary.log")).await?,
            )
            .await?;
        let sql_key = format!("{key_prefix}/sql.log");
        Self::upload_optional_check_log(s3_client, &sql_key, &format!("{check_log_dir}/sql.log"))
            .await?;
        Ok(())
    }

    async fn upload_optional_check_log(
        s3_client: &Operator,
        key: &str,
        path: &str,
    ) -> anyhow::Result<()> {
        match tokio_fs::read(path).await {
            Ok(buf) if !buf.is_empty() => {
                s3_client.write(key, buf).await?;
            }
            Ok(_) => {
                s3_client.delete(key).await?;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                s3_client.delete(key).await?;
            }
            Err(err) => return Err(err.into()),
        }
        Ok(())
    }

    async fn remove_file_if_exists(path: &str) -> anyhow::Result<()> {
        match tokio_fs::remove_file(path).await {
            Ok(_) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(err.into()),
        }
    }

    async fn remove_file_if_empty(path: &str) -> anyhow::Result<()> {
        match metadata(path).await {
            Ok(metadata) if metadata.len() == 0 => Self::remove_file_if_exists(path).await,
            Ok(_) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(err.into()),
        }
    }

    fn check_log_s3_output(
        &self,
        cfg: &CheckerConfig,
        task_id: &str,
    ) -> anyhow::Result<Option<(Operator, String)>> {
        let Some((s3_cfg, _)) = cfg.s3_output() else {
            return Ok(None);
        };
        Ok(Some((
            TaskUtil::create_s3_client(s3_cfg)?,
            self.check_log_s3_key_prefix(cfg, task_id),
        )))
    }

    fn check_log_dir(&self, cfg: &CheckerConfig) -> String {
        if cfg.log_dir().is_empty() {
            format!("{}/check", self.config.runtime.log_dir)
        } else {
            cfg.log_dir().to_string()
        }
    }

    fn check_log_s3_key_prefix(&self, checker: &CheckerConfig, task_id: &str) -> String {
        let configured_prefix = checker
            .s3_output()
            .map(|(_, key_prefix)| key_prefix)
            .unwrap_or("");
        let base = if configured_prefix.is_empty() {
            format!("{}/check", self.config.global.task_id)
        } else {
            configured_prefix.to_string()
        };
        let base = base.trim_end_matches('/');
        if task_id.is_empty() || task_id == self.config.global.task_id {
            return base.to_string();
        }

        let scope = task_id
            .chars()
            .map(|ch| {
                if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
                    ch
                } else {
                    '_'
                }
            })
            .collect::<String>();
        let scope = if scope.is_empty() { "default" } else { &scope };
        format!("{base}/{scope}")
    }

    async fn create_task(
        self,
        extractor_config: ExtractorConfig,
        extractor_client: ConnClient,
        sinker_client: ConnClient,
        router: Arc<Option<RdbRouter>>,
        recorder: Option<Arc<dyn Recorder + Send + Sync>>,
        recovery: Option<Arc<dyn Recovery + Send + Sync>>,
        check_summary: Option<Arc<AsyncMutex<CheckSummaryLog>>>,
        checker_state_store: Option<Arc<CheckerStateStore>>,
    ) -> anyhow::Result<()> {
        // DtQueue is already bounded by buffer_size. Keep only byte capacity in
        // the enqueue limiter to avoid a duplicate records semaphore.
        let enqueue_capacity_limiter = CapacityLimiterConfig {
            buffer_size: 0,
            buffer_memory_mb: self.config.pipeline.capacity_limiter.buffer_memory_mb,
        };
        let enqueue_limiter = BufferLimiter::from_config(
            Some(&self.config.extractor_basic.rate_limiter),
            Some(&enqueue_capacity_limiter),
        );
        let dequeue_limiter = if matches!(
            self.config.parallelizer.parallel_type(),
            ParallelType::RdbPartition
        ) {
            BufferLimiter::from_config(Some(&self.config.sinker_basic.rate_limiter), None)
        } else {
            None
        };
        let max_bytes = self.config.pipeline.capacity_limiter.buffer_memory_mb * 1024 * 1024;
        let buffer = Arc::new(DtQueue::new(
            self.config.pipeline.capacity_limiter.buffer_size,
            max_bytes as u64,
            enqueue_limiter,
            dequeue_limiter,
        ));

        let shut_down = Arc::new(AtomicBool::new(false));
        let progress = Arc::new(Mutex::new(Progress::new(position_aggregator(
            &self.config.extractor_basic.db_type,
        ))));

        let (extractor_data_marker, sinker_data_marker) = if let Some(data_marker_config) =
            &self.config.data_marker
        {
            let sinker_db_type = self
                .config
                .destination_target()
                .map(|target| target.db_type)
                .unwrap_or(self.config.sinker_basic.db_type.clone());
            let extractor_data_marker =
                DataMarker::from_config(data_marker_config, &self.config.extractor_basic.db_type)?;
            let sinker_data_marker = DataMarker::from_config(data_marker_config, &sinker_db_type)?;
            (Some(extractor_data_marker), Some(sinker_data_marker))
        } else {
            (None, None)
        };
        let rw_sinker_data_marker = sinker_data_marker
            .clone()
            .map(|data_marker| Arc::new(RwLock::new(data_marker)));
        let task_id = self.config.global.task_id.clone();
        let is_snapshot_task = self
            .task_type
            .as_ref()
            .is_some_and(|task_type| task_type.kind == TaskKind::Snapshot);

        let monitor_time_window_secs = self.config.pipeline.counter_time_window_secs;
        let monitor_max_sub_count = self.config.pipeline.counter_max_sub_count;
        let monitor_count_window = self.config.pipeline.capacity_limiter.buffer_size as u64;
        let extractor_monitor_handle = TaskMonitorHandle::new(
            self.task_monitor.clone(),
            MonitorType::Extractor,
            task_id.clone(),
            monitor_time_window_secs,
            monitor_max_sub_count,
            monitor_count_window,
        );
        let extractor_monitor = extractor_monitor_handle.build_monitor("extractor", &task_id);
        let extractor = ExtractorUtil::create_extractor(
            &self.config,
            &extractor_config,
            extractor_client.clone(),
            buffer.clone(),
            shut_down.clone(),
            progress.clone(),
            extractor_monitor_handle,
            task_id.clone(),
            extractor_data_marker,
            (*router).clone(),
            recovery.clone(),
        )
        .await?;
        let extractor = Arc::new(Mutex::new(extractor));

        let checker_monitor_handle = TaskMonitorHandle::new(
            self.task_monitor.clone(),
            MonitorType::Checker,
            task_id.clone(),
            monitor_time_window_secs,
            monitor_max_sub_count,
            monitor_count_window,
        );
        let checker_monitor = checker_monitor_handle.build_monitor("checker", &task_id);
        let checker = self
            .create_checker(
                self.config.checker.as_ref(),
                &task_id,
                &extractor_config,
                checker_monitor_handle,
                check_summary.clone(),
                recovery.as_ref(),
                checker_state_store.clone(),
            )
            .await?;

        let sinker_monitor_handle = TaskMonitorHandle::new(
            self.task_monitor.clone(),
            MonitorType::Sinker,
            task_id.clone(),
            monitor_time_window_secs,
            monitor_max_sub_count,
            monitor_count_window,
        );
        let sinker_monitor = sinker_monitor_handle.build_monitor("sinker", &task_id);
        let standalone_check = matches!(self.config.sinker_basic.sink_type, SinkType::Check);
        let sinkers = if standalone_check {
            Vec::new()
        } else {
            SinkerUtil::create_sinkers(
                &self.config,
                sinker_client.clone(),
                sinker_monitor_handle,
                rw_sinker_data_marker.clone(),
                checker.clone(),
            )
            .await?
        };

        let pipeline_monitor_handle = TaskMonitorHandle::new(
            self.task_monitor.clone(),
            MonitorType::Pipeline,
            task_id.clone(),
            monitor_time_window_secs,
            monitor_max_sub_count,
            monitor_count_window,
        );
        let pipeline = self
            .create_pipeline(
                buffer,
                shut_down.clone(),
                progress,
                sinkers,
                pipeline_monitor_handle.clone(),
                rw_sinker_data_marker.clone(),
                recorder.clone(),
                checker,
            )
            .await?;
        let pipeline = Arc::new(Mutex::new(pipeline));

        let mut monitors = vec![(
            MonitorType::Pipeline,
            pipeline_monitor_handle.build_monitor("pipeline", &task_id),
        )];
        if !is_snapshot_task {
            monitors.push((MonitorType::Extractor, extractor_monitor.clone()));
            monitors.push((MonitorType::Sinker, sinker_monitor.clone()));
            monitors.push((MonitorType::Checker, checker_monitor.clone()));
        }
        self.task_monitor.register(&task_id, monitors);

        // do pre operations before task starts
        self.create_task_tables(
            extractor_client.clone(),
            sinker_client.clone(),
            sinker_data_marker,
        )
        .await?;

        let interval_secs = self.config.pipeline.checkpoint_interval_secs;
        let task_flush_monitors: Vec<Arc<dyn FlushableMonitor + Send + Sync>> =
            vec![self.task_monitor.clone()];
        let monitor_shutdown = CancellationToken::new();
        let monitor_task_shutdown = monitor_shutdown.clone();
        let monitor_task = tokio::spawn(async move {
            TaskUtil::flush_monitors(interval_secs, monitor_task_shutdown, &task_flush_monitors)
                .await;
            Ok(())
        });

        let worker_result =
            Self::run_task_workers(extractor.clone(), pipeline.clone(), shut_down.clone()).await;

        monitor_shutdown.cancel();
        let monitor_result = monitor_task
            .await
            .context("monitor task exit error")
            .and_then(|result| result);

        let mut monitor_types = vec![MonitorType::Pipeline];
        if !is_snapshot_task {
            monitor_types.push(MonitorType::Extractor);
            monitor_types.push(MonitorType::Sinker);
            monitor_types.push(MonitorType::Checker);
        }
        self.task_monitor.unregister(&task_id, monitor_types);

        worker_result.and(monitor_result)
    }

    async fn run_task_workers(
        extractor: Arc<Mutex<Box<dyn Extractor + Send>>>,
        pipeline: Arc<Mutex<Box<dyn Pipeline + Send>>>,
        shut_down: Arc<AtomicBool>,
    ) -> anyhow::Result<()> {
        let mut join_set = JoinSet::new();

        let extractor_worker = extractor.clone();
        join_set.spawn(runtime_trace::trace_task_future(
            "task.extractor_worker",
            async move {
                (
                    SingleTaskWorker::Extractor,
                    Self::run_extractor_worker(extractor_worker).await,
                )
            },
        ));

        let pipeline_worker = pipeline.clone();
        join_set.spawn(runtime_trace::trace_task_future(
            "task.pipeline_worker",
            async move {
                (
                    SingleTaskWorker::Pipeline,
                    Self::run_pipeline_worker(pipeline_worker).await,
                )
            },
        ));
        let mut extractor_done = false;
        let mut pipeline_done = false;
        let mut failure = None;
        let mut mark_done = |kind| match kind {
            SingleTaskWorker::Extractor => extractor_done = true,
            SingleTaskWorker::Pipeline => pipeline_done = true,
        };

        while let Some(result) = join_set.join_next().await {
            match result {
                Ok((kind, Ok(()))) => mark_done(kind),
                Ok((kind, Err(err))) => {
                    failure = Some((Some(kind), err));
                    break;
                }
                Err(err) => {
                    failure = Some((
                        None,
                        anyhow::anyhow!("single task worker join error: {}", err),
                    ));
                    break;
                }
            }
        }

        if let Some((failed_worker, err)) = failure {
            shut_down.store(true, Ordering::Release);
            join_set.abort_all();

            while let Some(result) = join_set.join_next().await {
                match result {
                    Ok((kind, Ok(()))) => mark_done(kind),
                    Ok((kind, Err(shutdown_err))) => {
                        log_error!(
                            "single task worker [{}] also failed during shutdown, error: {:#}",
                            kind.as_str(),
                            shutdown_err
                        );
                    }
                    Err(join_err) if !join_err.is_cancelled() => {
                        log_error!(
                            "single task worker join error during shutdown: {}",
                            join_err
                        );
                    }
                    Err(_) => {}
                }
            }

            if !extractor_done && failed_worker != Some(SingleTaskWorker::Extractor) {
                if let Err(clean_err) = Self::close_extractor_after_abort(extractor).await {
                    log_error!(
                        "failed to close extractor after task error: {:#}",
                        clean_err
                    );
                }
            }
            if !pipeline_done && failed_worker != Some(SingleTaskWorker::Pipeline) {
                if let Err(clean_err) = Self::stop_pipeline_after_abort(pipeline).await {
                    log_error!("failed to stop pipeline after task error: {:#}", clean_err);
                }
            }

            return Err(err);
        }

        Ok(())
    }

    async fn run_extractor_worker(
        extractor: Arc<Mutex<Box<dyn Extractor + Send>>>,
    ) -> anyhow::Result<()> {
        let extract_result = {
            let mut extractor = extractor.lock().await;
            extractor.extract().await
        };
        let close_result = {
            let mut extractor = extractor.lock().await;
            extractor.close().await
        };

        extract_result.context("extractor.extract failed")?;
        close_result.context("extractor.close failed")?;
        Ok(())
    }

    async fn run_pipeline_worker(
        pipeline: Arc<Mutex<Box<dyn Pipeline + Send>>>,
    ) -> anyhow::Result<()> {
        let start_result = {
            let mut pipeline = pipeline.lock().await;
            pipeline.start().await
        };
        let stop_result = {
            let mut pipeline = pipeline.lock().await;
            pipeline.stop().await
        };

        start_result.context("pipeline.start failed")?;
        stop_result.context("pipeline.stop failed")?;
        Ok(())
    }

    async fn close_extractor_after_abort(
        extractor: Arc<Mutex<Box<dyn Extractor + Send>>>,
    ) -> anyhow::Result<()> {
        let mut extractor = extractor.lock().await;
        extractor
            .close()
            .await
            .context("extractor.close after abort failed")
    }

    async fn stop_pipeline_after_abort(
        pipeline: Arc<Mutex<Box<dyn Pipeline + Send>>>,
    ) -> anyhow::Result<()> {
        let mut pipeline = pipeline.lock().await;
        pipeline
            .stop()
            .await
            .context("pipeline.stop after abort failed")
    }

    async fn create_pipeline(
        &self,
        buffer: Arc<DtQueue>,
        shut_down: Arc<AtomicBool>,
        progress: Arc<Mutex<Progress>>,
        sinkers: Vec<Arc<AsyncMutex<Box<dyn Sinker + Send>>>>,
        monitor: TaskMonitorHandle,
        data_marker: Option<Arc<RwLock<DataMarker>>>,
        recorder: Option<Arc<dyn Recorder + Send + Sync>>,
        checker: Option<CheckerHandle>,
    ) -> anyhow::Result<Box<dyn Pipeline + Send>> {
        let lua_processor = self
            .config
            .processor
            .as_ref()
            .map(|processor_config| LuaProcessor {
                lua_code: processor_config.lua_code.clone(),
            });

        let parallelizer =
            ParallelizerUtil::create_parallelizer(&self.config, monitor.clone()).await?;

        let propagate_checkpoint_to_sinker = checker.is_some();
        let pipeline = BasePipeline {
            buffer,
            parallelizer,
            sinker_config: self.config.sinker.clone(),
            sinkers,
            shut_down,
            checkpoint_interval_secs: self.config.pipeline.checkpoint_interval_secs,
            batch_sink_interval_secs: self.config.pipeline.batch_sink_interval_secs,
            progress,
            monitor,
            pending_snapshot_finished: HashMap::new(),
            data_marker,
            lua_processor,
            recorder,
            propagate_checkpoint_to_sinker,
        };
        if matches!(self.config.sinker_basic.sink_type, SinkType::Check) {
            let checker = checker.ok_or_else(|| {
                Error::ConfigError("standalone check requires a direct checker runtime".into())
            })?;
            if checker.is_async() {
                bail!("standalone check must not use async checker runtime");
            }
            Ok(Box::new(CheckerPipeline::new(pipeline, checker).await) as Box<dyn Pipeline + Send>)
        } else {
            Ok(Box::new(pipeline) as Box<dyn Pipeline + Send>)
        }
    }

    async fn create_checker(
        &self,
        checker_config: Option<&CheckerConfig>,
        task_id: &str,
        extractor_config: &ExtractorConfig,
        monitor: TaskMonitorHandle,
        check_summary: Option<Arc<AsyncMutex<CheckSummaryLog>>>,
        recovery: Option<&Arc<dyn Recovery + Send + Sync>>,
        checker_state_store: Option<Arc<CheckerStateStore>>,
    ) -> anyhow::Result<Option<CheckerHandle>> {
        let cfg = match checker_config {
            Some(cfg) => cfg,
            None => return Ok(None),
        };
        let log_level = &self.config.runtime.log_level;
        let enable_sqlx_log = TaskUtil::check_enable_sqlx_log(log_level);
        let is_cdc_task = matches!(self.config.extractor_basic.extract_type, ExtractType::Cdc)
            && matches!(self.config.sinker_basic.sink_type, SinkType::Write);
        let expected_resume_position = if is_cdc_task {
            if let Some(recovery_handler) = recovery {
                recovery_handler.get_cdc_resume_position().await
            } else {
                None
            }
        } else {
            None
        };
        let checker_batch_size = cfg.batch_size.max(1);
        if cfg.batch_size == 0 {
            log_warn!("checker.batch_size=0 is invalid. Using 1.");
        }
        let check_log_dir_base = self.check_log_dir(cfg);
        let checker_task_id = task_id.to_string();
        let cdc_check_log_max_file_size = parse_size_limit(cfg.log_file_size()).map_err(|e| {
            Error::ConfigError(format!(
                "invalid config [checker_output].check_log_file_size: {}, error: {}",
                cfg.log_file_size(),
                e
            ))
        })?;
        let cdc_check_log_max_rows = if cfg.log_max_rows() == 0 {
            log_warn!("checker_output.check_log_max_rows=0 is invalid. Using 1.");
            1
        } else {
            cfg.log_max_rows()
        };
        let (max_retries, retry_interval_secs) = if is_cdc_task {
            if cfg.recheck_count > 0 || cfg.recheck_interval_secs > 0 {
                log_warn!(
                    "CDC+check mode does not support retries. Ignoring recheck_count={} and recheck_interval_secs={} from config.",
                    cfg.recheck_count,
                    cfg.recheck_interval_secs
                );
            }
            (0, 0)
        } else {
            (cfg.recheck_count, cfg.recheck_interval_secs)
        };
        let checker_target = self
            .config
            .checker_target()
            .ok_or_else(|| Error::ConfigError("config [checker] target is missing".into()))?;
        let max_connections = checker_target.max_connections.max(1);
        let queue_size = cfg
            .inline_check
            .as_ref()
            .map(|inline| inline.queue_size)
            .unwrap_or(1)
            .max(1);
        let checker_db_type = checker_target.db_type.clone();
        let checker_url = checker_target.url.clone();
        let checker_auth = checker_target.connection_auth.clone();
        let standalone_snapshot_check = self
            .task_type
            .is_some_and(|task_type| task_type.is_standalone_snapshot_check());
        let checker_sample_rate = if standalone_snapshot_check {
            None
        } else {
            cfg.sample_percent
        };

        let is_struct_task = matches!(
            extractor_config,
            ExtractorConfig::MysqlStruct { .. }
                | ExtractorConfig::PgStruct { .. }
                | ExtractorConfig::MongoStruct { .. }
        );

        if is_struct_task {
            let filter = RdbFilter::from_config(&self.config.filter, &checker_db_type)?;
            let router = RdbRouter::from_config(&self.config.router, &checker_db_type)?;
            let checker = match checker_db_type {
                DbType::Mysql => {
                    let conn_pool = TaskUtil::create_mysql_conn_pool(
                        &checker_url,
                        &DbType::Mysql,
                        &checker_auth,
                        max_connections,
                        enable_sqlx_log,
                        None,
                    )
                    .await?;
                    StructCheckerHandle::new(
                        checker_db_type,
                        Some(conn_pool),
                        None,
                        filter,
                        router,
                        cfg.output.output_revise_sql,
                        retry_interval_secs,
                        max_retries,
                        check_summary,
                        monitor.clone(),
                        task_id.to_string(),
                    )
                }
                DbType::Pg => {
                    let conn_pool = TaskUtil::create_pg_conn_pool(
                        &checker_url,
                        &checker_auth,
                        max_connections,
                        enable_sqlx_log,
                        false,
                    )
                    .await?;
                    StructCheckerHandle::new(
                        checker_db_type,
                        None,
                        Some(conn_pool),
                        filter,
                        router,
                        cfg.output.output_revise_sql,
                        retry_interval_secs,
                        max_retries,
                        check_summary,
                        monitor.clone(),
                        task_id.to_string(),
                    )
                }
                DbType::Mongo => {
                    let client = TaskUtil::create_mongo_client(
                        &checker_url,
                        &checker_auth,
                        checker_target.is_direct_connection,
                        checker_target.app_name,
                        Some(max_connections),
                    )
                    .await?;
                    StructCheckerHandle::new(
                        checker_db_type,
                        None,
                        None,
                        filter,
                        // MongoDB structure statements arrive already routed by the extractor.
                        None,
                        false,
                        retry_interval_secs,
                        max_retries,
                        check_summary,
                        monitor.clone(),
                        task_id.to_string(),
                    )
                    .with_mongo_client(client)
                }
                _ => bail!(
                    "struct check not supported for db_type: {}",
                    checker_db_type
                ),
            };
            return Ok(Some(CheckerHandle::Direct(DirectCheckerHandle::structure(
                checker,
            ))));
        }

        let s3_output = if is_cdc_task {
            self.check_log_s3_output(cfg, task_id)?
        } else {
            None
        };
        let state_store = checker_state_store.clone();

        let build_check_context =
            |extractor_meta_manager,
             router,
             source_checker: Option<Arc<AsyncMutex<Box<dyn Checker>>>>,
             revise_match_full_row| CheckContext {
                extractor_meta_manager,
                router,
                batch_size: checker_batch_size,
                monitor: monitor.clone(),
                base_sinker: BaseSinker::new(
                    monitor.clone(),
                    self.config.pipeline.checkpoint_interval_secs,
                ),
                output_full_row: cfg.output.output_full_row,
                output_revise_sql: cfg.output.output_revise_sql,
                revise_match_full_row,
                retry_interval_secs,
                max_retries,
                retry_buffer_max_rows: cfg.recheck_queue_size,
                retry_buffer_max_bytes: cfg.recheck_queue_memory_mb.saturating_mul(1024 * 1024),
                is_cdc: is_cdc_task,
                sample_rate: checker_sample_rate,
                summary: CheckSummaryLog::default(),
                global_summary: check_summary.clone(),
                check_log_dir: check_log_dir_base.clone(),
                cdc_check_log_max_file_size,
                cdc_check_log_max_rows,
                s3_output: s3_output.clone(),
                cdc_check_log_interval_secs: cfg
                    .inline_check
                    .as_ref()
                    .map(|inline| inline.check_log_interval_secs)
                    .unwrap_or(30),
                state_store: state_store.clone(),
                source_checker,
                expected_resume_position: expected_resume_position.clone(),
            };

        match checker_db_type {
            DbType::Mysql => {
                let router = RdbRouter::from_config(&self.config.router, &DbType::Mysql)?;
                let extractor_meta_manager =
                    ExtractorUtil::get_extractor_meta_manager(&self.config).await?;
                let source_checker = self
                    .create_source_checker(is_cdc_task, enable_sqlx_log)
                    .await?;
                let conn_pool = TaskUtil::create_mysql_conn_pool(
                    &checker_url,
                    &DbType::Mysql,
                    &checker_auth,
                    max_connections,
                    enable_sqlx_log,
                    None,
                )
                .await?;
                let meta_manager =
                    dt_common::meta::mysql::mysql_meta_manager::MysqlMetaManager::new(
                        conn_pool.clone(),
                    )
                    .await?;
                let checker = MysqlChecker::new(conn_pool, meta_manager);
                let ctx = build_check_context(
                    extractor_meta_manager,
                    router,
                    source_checker,
                    cfg.output.revise_match_full_row,
                );
                if is_cdc_task {
                    Ok(Some(CheckerHandle::Async(DataCheckerHandle::spawn(
                        checker,
                        checker_task_id.clone(),
                        ctx,
                        queue_size,
                        "MysqlChecker",
                    ))))
                } else {
                    Ok(Some(CheckerHandle::Direct(DirectCheckerHandle::data(
                        checker,
                        checker_task_id.clone(),
                        ctx,
                        "MysqlChecker",
                    ))))
                }
            }
            DbType::Pg => {
                let router = RdbRouter::from_config(&self.config.router, &DbType::Pg)?;
                let extractor_meta_manager =
                    ExtractorUtil::get_extractor_meta_manager(&self.config).await?;
                let source_checker = self
                    .create_source_checker(is_cdc_task, enable_sqlx_log)
                    .await?;
                let conn_pool = TaskUtil::create_pg_conn_pool(
                    &checker_url,
                    &checker_auth,
                    max_connections,
                    enable_sqlx_log,
                    false,
                )
                .await?;
                let meta_manager =
                    dt_common::meta::pg::pg_meta_manager::PgMetaManager::new(conn_pool.clone())
                        .await?;
                let checker = PgChecker::new(conn_pool, meta_manager);
                let ctx = build_check_context(
                    extractor_meta_manager,
                    router,
                    source_checker,
                    cfg.output.revise_match_full_row,
                );
                if is_cdc_task {
                    Ok(Some(CheckerHandle::Async(DataCheckerHandle::spawn(
                        checker,
                        checker_task_id.clone(),
                        ctx,
                        queue_size,
                        "PgChecker",
                    ))))
                } else {
                    Ok(Some(CheckerHandle::Direct(DirectCheckerHandle::data(
                        checker,
                        checker_task_id.clone(),
                        ctx,
                        "PgChecker",
                    ))))
                }
            }
            DbType::Mongo => {
                let router = RdbRouter::from_config(&self.config.router, &DbType::Mongo)?;
                let source_checker = self
                    .create_source_checker(is_cdc_task, enable_sqlx_log)
                    .await?;
                let mongo_client = TaskUtil::create_mongo_client(
                    &checker_url,
                    &checker_auth,
                    checker_target.is_direct_connection,
                    checker_target.app_name,
                    Some(max_connections),
                )
                .await?;
                let checker = MongoChecker::new(mongo_client);
                let ctx = build_check_context(None, router, source_checker, false);
                if is_cdc_task {
                    Ok(Some(CheckerHandle::Async(DataCheckerHandle::spawn(
                        checker,
                        checker_task_id.clone(),
                        ctx,
                        queue_size,
                        "MongoChecker",
                    ))))
                } else {
                    Ok(Some(CheckerHandle::Direct(DirectCheckerHandle::data(
                        checker,
                        checker_task_id.clone(),
                        ctx,
                        "MongoChecker",
                    ))))
                }
            }
            DbType::Redis => {
                let target =
                    RedisEndpoint::new(&checker_url, &checker_auth, checker_target.is_cluster)
                        .await?;
                let router = RdbRouter::from_config(&self.config.router, &DbType::Redis)?;
                let SinkerConfig::Redis {
                    ttl_tolerance_ms, ..
                } = &self.config.sinker
                else {
                    bail!(Error::ConfigError(
                        "Redis checker requires a Redis sinker configuration".into()
                    ));
                };
                let checker = dt_connector::checker::redis_checker::RedisChecker::new(
                    target,
                    RdbFilter::from_config(&self.config.filter, &DbType::Redis)?,
                    router,
                    cfg,
                    *ttl_tolerance_ms,
                    build_check_context(None, None, None, false),
                )?;
                Ok(Some(CheckerHandle::Direct(checker.into())))
            }
            _ => bail!("checker not supported for db_type: {}", checker_db_type),
        }
    }

    async fn create_source_checker(
        &self,
        is_cdc_task: bool,
        enable_sqlx_log: bool,
    ) -> anyhow::Result<Option<Arc<AsyncMutex<Box<dyn Checker>>>>> {
        if !is_cdc_task {
            return Ok(None);
        }

        let checker: Box<dyn Checker> = match self.config.extractor_basic.db_type {
            DbType::Mysql => {
                let pool = TaskUtil::create_mysql_conn_pool(
                    &self.config.extractor_basic.url,
                    &DbType::Mysql,
                    &self.config.extractor_basic.connection_auth,
                    1,
                    enable_sqlx_log,
                    None,
                )
                .await?;
                let meta_manager =
                    dt_common::meta::mysql::mysql_meta_manager::MysqlMetaManager::new(pool.clone())
                        .await?;
                Box::new(MysqlChecker::new(pool, meta_manager))
            }
            DbType::Pg => {
                let pool = TaskUtil::create_pg_conn_pool(
                    &self.config.extractor_basic.url,
                    &self.config.extractor_basic.connection_auth,
                    1,
                    enable_sqlx_log,
                    false,
                )
                .await?;
                let meta_manager =
                    dt_common::meta::pg::pg_meta_manager::PgMetaManager::new(pool.clone()).await?;
                Box::new(PgChecker::new(pool, meta_manager))
            }
            DbType::Mongo => {
                let client = TaskUtil::create_mongo_client(
                    &self.config.extractor_basic.url,
                    &self.config.extractor_basic.connection_auth,
                    self.config.extractor_basic.is_direct_connection,
                    self.config.extractor_basic.app_name.to_owned(),
                    Some(1),
                )
                .await?;
                Box::new(MongoChecker::new(client))
            }
            _ => return Ok(None),
        };

        Ok(Some(Arc::new(AsyncMutex::new(checker))))
    }

    async fn init_log4rs(&self) -> anyhow::Result<()> {
        let log4rs_file = &self.config.runtime.log4rs_file;
        if metadata(log4rs_file).await.is_err() {
            return Ok(());
        }

        let mut config_str = String::new();
        let mut file = File::open(log4rs_file).await?;
        file.read_to_string(&mut config_str).await?;

        match &self.config.sinker {
            SinkerConfig::RedisStatistic {
                statistic_log_dir, ..
            } => {
                if !statistic_log_dir.is_empty() {
                    config_str =
                        config_str.replace(STATISTIC_LOG_DIR_PLACEHOLDER, statistic_log_dir);
                }
            }

            _ => {
                if let Some(cfg) = self.config.checker.as_ref() {
                    let check_log_dir = cfg.log_dir();
                    let check_log_file_size = cfg.log_file_size();
                    if !check_log_dir.is_empty() {
                        config_str = config_str.replace(CHECK_LOG_DIR_PLACEHOLDER, check_log_dir);
                    }
                    config_str =
                        config_str.replace(CHECK_LOG_FILE_SIZE_PLACEHOLDER, check_log_file_size);
                    config_str = config_str.replace(
                        CHECK_LOG_MAX_ROWS_PLACEHOLDER,
                        &cfg.log_max_rows().to_string(),
                    );
                }
            }
        }

        config_str = config_str
            .replace(CHECK_LOG_DIR_PLACEHOLDER, DEFAULT_CHECK_LOG_DIR_PLACEHOLDER)
            .replace(
                STATISTIC_LOG_DIR_PLACEHOLDER,
                DEFAULT_STATISTIC_LOG_DIR_PLACEHOLDER,
            )
            .replace(CHECK_LOG_FILE_SIZE_PLACEHOLDER, DEFAULT_CHECK_LOG_FILE_SIZE)
            .replace(
                CHECK_LOG_MAX_ROWS_PLACEHOLDER,
                &DEFAULT_CHECK_LOG_MAX_ROWS.to_string(),
            )
            .replace(LOG_DIR_PLACEHOLDER, &self.config.runtime.log_dir)
            .replace(LOG_LEVEL_PLACEHOLDER, &self.config.runtime.log_level);

        if self.config.runtime.check_result_stdout_only {
            config_str = config_str
                .replace(
                    RUNTIME_STDOUT_APPENDER_PLACEHOLDER,
                    "silent_stdout_appender",
                )
                .replace(
                    CHECK_RESULT_STDOUT_APPENDER_PLACEHOLDER,
                    "check_stdout_appender",
                );
        } else {
            config_str = config_str
                .replace(RUNTIME_STDOUT_APPENDER_PLACEHOLDER, "stdout")
                .replace(
                    CHECK_RESULT_STDOUT_APPENDER_PLACEHOLDER,
                    "silent_stdout_appender",
                );
        }

        let raw: RawConfig = serde_yaml::from_str(&config_str)?;
        let mut deserializers = Deserializers::default();
        deserializers.insert("size_limit", SizeLimitFilterDeserializer);
        deserializers.insert("row_limit", RowLimitFilterDeserializer);
        let (appenders, errors) = raw.appenders_lossy(&deserializers);
        if !errors.is_empty() {
            bail!("errors deserializing appenders: {:?}", errors);
        }

        let config = Config::builder()
            .appenders(appenders)
            .loggers(raw.loggers())
            .build(raw.root())?;
        let mut handle_guard = LOG_HANDLE.lock().unwrap();
        if let Some(handle) = handle_guard.as_ref() {
            // refresh log4rs config in one process
            handle.set_config(config);
        } else {
            let handle = log4rs::init_config(config)?;
            *handle_guard = Some(handle);
        }
        Ok(())
    }

    async fn create_task_tables(
        &self,
        extractor_client: ConnClient,
        sinker_client: ConnClient,
        sinker_data_marker: Option<DataMarker>,
    ) -> anyhow::Result<()> {
        // create heartbeat table
        let heartbeat_schema_tb = match &self.config.extractor {
            ExtractorConfig::MysqlCdc { heartbeat_tb, .. }
            | ExtractorConfig::PgCdc { heartbeat_tb, .. } => ConfigTokenParser::parse(
                heartbeat_tb,
                &['.'],
                &TokenEscapePair::from_char_pairs(SqlUtil::get_escape_pairs(
                    &self.config.extractor_basic.db_type,
                )),
            ),
            _ => vec![],
        };

        if heartbeat_schema_tb.len() == 2 {
            match &self.config.extractor {
                ExtractorConfig::MysqlCdc { .. } => {
                    let db_sql =
                        format!("CREATE DATABASE IF NOT EXISTS `{}`", heartbeat_schema_tb[0]);
                    let tb_sql = format!(
                        "CREATE TABLE IF NOT EXISTS `{}`.`{}`(
                        server_id INT UNSIGNED,
                        update_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        received_binlog_filename VARCHAR(255),
                        received_next_event_position INT UNSIGNED,
                        received_timestamp VARCHAR(255),
                        flushed_binlog_filename VARCHAR(255),
                        flushed_next_event_position INT UNSIGNED,
                        flushed_timestamp VARCHAR(255),
                        PRIMARY KEY(server_id)
                    )",
                        heartbeat_schema_tb[0], heartbeat_schema_tb[1]
                    );

                    TaskUtil::check_and_create_tb(
                        &extractor_client.clone(),
                        &heartbeat_schema_tb[0],
                        &heartbeat_schema_tb[1],
                        &db_sql,
                        &tb_sql,
                        &DbType::Mysql,
                    )
                    .await?
                }

                ExtractorConfig::PgCdc { .. } => {
                    let schema_sql = format!(
                        r#"CREATE SCHEMA IF NOT EXISTS "{}""#,
                        heartbeat_schema_tb[0]
                    );
                    let tb_sql = format!(
                        r#"CREATE TABLE IF NOT EXISTS "{}"."{}"(
                        slot_name character varying(64) not null,
                        update_timestamp timestamp without time zone default (now() at time zone 'utc'),
                        received_lsn character varying(64),
                        received_timestamp character varying(64),
                        flushed_lsn character varying(64),
                        flushed_timestamp character varying(64),
                        primary key(slot_name)
                    )"#,
                        heartbeat_schema_tb[0], heartbeat_schema_tb[1]
                    );

                    TaskUtil::check_and_create_tb(
                        &extractor_client.clone(),
                        &heartbeat_schema_tb[0],
                        &heartbeat_schema_tb[1],
                        &schema_sql,
                        &tb_sql,
                        &DbType::Pg,
                    )
                    .await?
                }

                _ => {}
            }
        }

        // create data marker table
        if let Some(data_marker) = sinker_data_marker {
            match &self.config.sinker {
                SinkerConfig::Mysql { .. } => {
                    let db_sql = format!(
                        "CREATE DATABASE IF NOT EXISTS `{}`",
                        data_marker.marker_schema
                    );
                    let tb_sql = format!(
                        "CREATE TABLE IF NOT EXISTS `{}`.`{}` (
                            data_origin_node varchar(255) NOT NULL,
                            src_node varchar(255) NOT NULL,
                            dst_node varchar(255) NOT NULL,
                            n bigint DEFAULT NULL,
                            PRIMARY KEY (data_origin_node, src_node, dst_node)
                        )",
                        data_marker.marker_schema, data_marker.marker_tb
                    );

                    TaskUtil::check_and_create_tb(
                        &sinker_client.clone(),
                        &data_marker.marker_schema,
                        &data_marker.marker_tb,
                        &db_sql,
                        &tb_sql,
                        &DbType::Mysql,
                    )
                    .await?
                }

                SinkerConfig::Pg { .. } => {
                    let schema_sql = format!(
                        r#"CREATE SCHEMA IF NOT EXISTS "{}""#,
                        data_marker.marker_schema
                    );
                    let tb_sql = format!(
                        r#"CREATE TABLE IF NOT EXISTS "{}"."{}" (
                            data_origin_node varchar(255) NOT NULL,
                            src_node varchar(255) NOT NULL,
                            dst_node varchar(255) NOT NULL,
                            n bigint DEFAULT NULL,
                            PRIMARY KEY (data_origin_node, src_node, dst_node)
                        )"#,
                        data_marker.marker_schema, data_marker.marker_tb
                    );

                    TaskUtil::check_and_create_tb(
                        &sinker_client.clone(),
                        &data_marker.marker_schema,
                        &data_marker.marker_tb,
                        &schema_sql,
                        &tb_sql,
                        &DbType::Pg,
                    )
                    .await?
                }

                _ => {}
            }
        }
        Ok(())
    }

    async fn get_task_info(
        &self,
        extractor_client: ConnClient,
        recovery: Option<Arc<dyn Recovery + Send + Sync>>,
    ) -> anyhow::Result<TaskInfo> {
        let db_type = &self.config.extractor_basic.db_type;
        let filter = &self.filter;
        let is_snapshot_task = matches!(
            self.config.extractor,
            ExtractorConfig::MysqlSnapshot { .. }
                | ExtractorConfig::PgSnapshot { .. }
                | ExtractorConfig::MongoSnapshot { .. }
        );

        let mut schema_tbs = HashMap::new();
        let schemas = TaskUtil::list_schemas(&extractor_client, db_type)
            .await?
            .iter()
            .filter(|schema| !filter.filter_schema(schema))
            .map(|s| s.to_owned())
            .collect::<Vec<_>>();
        if schemas.is_empty() && is_snapshot_task {
            log_warn!("no schemas to extract");
            return Ok(TaskInfo {
                extractor_config: self.config.extractor.clone(),
                no_snapshot_data: true,
            });
        }

        if is_snapshot_task {
            if let Some(task_type) = &self.task_type {
                log_info!("begin to estimate record count");
                let record_count = TaskUtil::estimate_record_count(
                    task_type,
                    &extractor_client,
                    db_type,
                    &schemas,
                    filter,
                )
                .await?;
                log_info!("estimate record count: {}", record_count);

                self.task_monitor
                    .add_no_window_metrics(TaskMetricsType::ExtractorPlanRecords, record_count);
            }
        }

        match &self.config.extractor {
            ExtractorConfig::MysqlStruct {
                url,
                connection_auth,
                db,
                db_batch_size,
                ..
            } => {
                return Ok(TaskInfo {
                    extractor_config: ExtractorConfig::MysqlStruct {
                        url: url.clone(),
                        connection_auth: connection_auth.clone(),
                        db: db.clone(),
                        dbs: schemas,
                        db_batch_size: *db_batch_size,
                    },
                    no_snapshot_data: false,
                });
            }
            ExtractorConfig::PgStruct {
                url,
                connection_auth,
                schema,
                db_batch_size,
                ..
            } => {
                return Ok(TaskInfo {
                    extractor_config: ExtractorConfig::PgStruct {
                        url: url.clone(),
                        connection_auth: connection_auth.clone(),
                        schema: schema.clone(),
                        schemas,
                        do_global_structs: true,
                        db_batch_size: *db_batch_size,
                    },
                    no_snapshot_data: false,
                })
            }
            ExtractorConfig::MongoStruct {
                url,
                connection_auth,
                is_direct_connection,
                app_name,
                db,
                db_batch_size,
                ..
            } => {
                return Ok(TaskInfo {
                    extractor_config: ExtractorConfig::MongoStruct {
                        url: url.clone(),
                        connection_auth: connection_auth.clone(),
                        is_direct_connection: *is_direct_connection,
                        app_name: app_name.clone(),
                        db: db.clone(),
                        dbs: schemas,
                        db_batch_size: *db_batch_size,
                    },
                    no_snapshot_data: false,
                })
            }
            _ => {}
        };
        for schema in schemas.iter() {
            // find pending tables
            let tbs = TaskUtil::list_tbs(&extractor_client, schema, db_type).await?;

            self.task_monitor
                .add_no_window_metrics(TaskMetricsType::TotalProgressCount, tbs.len() as u64);
            let mut finished_tbs = 0;

            let mut tables = Vec::new();
            for tb in tbs.iter() {
                if let Some(recovery_handler) = recovery.as_ref() {
                    if recovery_handler.check_snapshot_finished(schema, tb).await {
                        log_info!("schema: {}, tb: {}, already finished", schema, tb);
                        finished_tbs += 1;
                        continue;
                    }
                }

                if filter.filter_event(schema, tb, &RowType::Insert) {
                    log_info!("schema: {}, tb: {}, insert events filtered", schema, tb);
                    continue;
                }
                tables.push(tb.to_owned());
            }
            schema_tbs.insert(schema.clone(), tables);

            self.task_monitor
                .add_no_window_metrics(TaskMetricsType::FinishedProgressCount, finished_tbs as u64);
        }
        let extractor_config = match &self.config.extractor {
            ExtractorConfig::MysqlSnapshot {
                url,
                connection_auth,
                sample_rate,
                parallel_size,
                parallel_type,
                batch_size,
                ..
            } => ExtractorConfig::MysqlSnapshot {
                url: url.clone(),
                connection_auth: connection_auth.clone(),
                db: String::new(),
                tb: String::new(),
                db_tbs: schema_tbs,
                sample_rate: *sample_rate,
                parallel_size: *parallel_size,
                parallel_type: parallel_type.clone(),
                batch_size: *batch_size,
                partition_cols: String::new(),
            },

            ExtractorConfig::PgSnapshot {
                url,
                connection_auth,
                sample_rate,
                parallel_size,
                parallel_type,
                batch_size,
                ..
            } => ExtractorConfig::PgSnapshot {
                url: url.clone(),
                connection_auth: connection_auth.clone(),
                schema: String::new(),
                tb: String::new(),
                schema_tbs,
                sample_rate: *sample_rate,
                parallel_size: *parallel_size,
                parallel_type: parallel_type.clone(),
                batch_size: *batch_size,
                partition_cols: String::new(),
            },

            ExtractorConfig::MongoSnapshot {
                url,
                connection_auth,
                is_direct_connection,
                app_name,
                parallel_size,
                parallel_type,
                batch_size,
                ..
            } => ExtractorConfig::MongoSnapshot {
                url: url.clone(),
                connection_auth: connection_auth.clone(),
                is_direct_connection: *is_direct_connection,
                app_name: app_name.clone(),
                db: String::new(),
                tb: String::new(),
                db_tbs: schema_tbs,
                parallel_size: *parallel_size,
                parallel_type: parallel_type.clone(),
                batch_size: *batch_size,
            },
            _ => self.config.extractor.clone(),
        };
        Ok(TaskInfo {
            extractor_config,
            no_snapshot_data: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::TaskRunner;
    use dt_common::config::{
        config_enums::{CheckMode, TaskKind, TaskType},
        connection_auth_config::ConnectionAuthConfig,
        extractor_config::ExtractorConfig,
    };
    use opendal::{services::Memory, Operator};
    use std::{fs, time::SystemTime};

    #[test]
    fn should_clear_task_type_none_by_default() {
        assert!(TaskRunner::should_clear_check_logs_before_log4rs(None));
    }

    #[test]
    fn should_clear_standalone_snapshot_check_logs() {
        let task_type = TaskType::new(TaskKind::Snapshot, Some(CheckMode::Standalone));
        assert!(TaskRunner::should_clear_check_logs_before_log4rs(Some(
            task_type
        )));
    }

    #[test]
    fn check_log_replay_input_output_same_dir_is_detected() {
        let extractor = ExtractorConfig::MysqlCheck {
            url: String::new(),
            connection_auth: ConnectionAuthConfig::NoAuth,
            check_log_dir: "/tmp/ape-dts/check/".to_string(),
            batch_size: 1,
        };

        assert!(TaskRunner::check_log_replay_reads_from_dir(
            &extractor,
            "/tmp/ape-dts/check"
        ));
        assert!(TaskRunner::check_log_replay_reads_from_dir(
            &extractor,
            "/tmp/ape-dts/./check"
        ));
        assert!(TaskRunner::same_check_log_dir(
            "logs/check",
            &std::env::current_dir()
                .unwrap()
                .join("logs/check")
                .to_string_lossy()
        ));
        assert!(!TaskRunner::check_log_replay_reads_from_dir(
            &extractor,
            "/tmp/ape-dts/other"
        ));
    }

    #[tokio::test]
    async fn upload_local_check_logs_to_s3_deletes_empty_optional_logs() {
        let dir = std::env::temp_dir().join(format!(
            "ape-dts-task-runner-{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("miss.log"), "").unwrap();
        fs::write(dir.join("diff.log"), "diff\n").unwrap();
        fs::write(dir.join("summary.log"), "{\"is_consistent\":false}\n").unwrap();

        let op = Operator::new(Memory::default()).unwrap().finish();
        op.write("prefix/miss.log", "stale miss\n").await.unwrap();
        op.write("prefix/diff.log", "stale diff\n").await.unwrap();
        op.write("prefix/sql.log", "stale sql\n").await.unwrap();

        TaskRunner::upload_local_check_logs_to_s3(&op, "prefix", dir.to_str().unwrap())
            .await
            .unwrap();

        assert!(op.stat("prefix/miss.log").await.is_err());
        assert_eq!(
            op.read("prefix/diff.log").await.unwrap().to_vec(),
            b"diff\n"
        );
        assert!(op.stat("prefix/sql.log").await.is_err());
        assert_eq!(
            op.read("prefix/summary.log").await.unwrap().to_vec(),
            b"{\"is_consistent\":false}\n"
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn init_log4rs_registers_builtin_row_limit_filter() {
        let project_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap();
        let config_file = project_root.join(
            "dt-tests/tests/mock_test/mysql_to_mysql/5_7_to_5_7/snapshot/parallel_test/task_config.ini",
        );
        let mut runner = TaskRunner::new(config_file.to_str().unwrap()).unwrap();

        let log_dir = std::env::temp_dir().join(format!(
            "ape-dts-log4rs-{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(log_dir.join("check")).unwrap();
        fs::create_dir_all(log_dir.join("statistic")).unwrap();
        runner.config.runtime.log4rs_file = project_root.join("log4rs.yaml").display().to_string();
        runner.config.runtime.log_dir = log_dir.display().to_string();

        runner.init_log4rs().await.unwrap();

        fs::remove_dir_all(log_dir).unwrap();
    }
}
