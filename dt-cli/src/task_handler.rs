use std::{
    env,
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write},
    os::unix::{
        fs::DirBuilderExt,
        process::{CommandExt, ExitStatusExt},
    },
    path::{Path, PathBuf},
    process::{Command, ExitStatus, Stdio},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{bail, ensure, Context, Result};
use configparser::ini::Ini;
use dt_common::{
    config::ini_loader::IniLoader,
    error::{DtError, DtOptionExt},
};
use serde::{Deserialize, Serialize};

use crate::{
    clean_path,
    config::{self, build_task_config, infer_db_type, DbType, Mode},
    load_cli_config, resolve_dt_main, resolve_path, resolve_workspace, resolve_workspace_binaries,
    warn_if_dt_main_version_unsupported, CliConfig, CreateArgs, DeleteArgs, LogsArgs, ShowArgs,
    StartArgs, StopArgs,
};

static PREFLIGHT_INTERRUPTED: AtomicBool = AtomicBool::new(false);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TaskMetadata {
    task_name: String,
    mode: String,
    source_db: String,
    target_db: String,
    source_url: String,
    target_url: String,
    task_dir: String,
    config_file: String,
    log_dir: String,
    runtime_log4rs_file: String,
    dt_main: String,
    pid: Option<u32>,
    created_at_unix_secs: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    from_task: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workspace: Option<PathBuf>,
}

impl TaskMetadata {
    fn check_mode(&self) -> Option<Mode> {
        match self.mode.as_str() {
            "struct-check" => Some(Mode::StructCheck),
            "snapshot-check" => Some(Mode::SnapshotCheck),
            _ => None,
        }
    }
}

pub(crate) fn handle_create(create: CreateArgs) -> Result<()> {
    let cfg = load_cli_config()?;
    let task_name = create.task_name.clone();
    validate_task_name(&task_name)?;
    let workspace = resolve_workspace(&cfg)?;
    let task_root = cfg.task_root()?;
    let task_dir = task_root.join(&task_name);
    if !create.dry_run && !create.preflight && create.file.is_none() {
        ensure_task_name_available(&task_dir, &task_name)?;
    }

    if let Some(file) = create.file.as_deref() {
        let config_file = resolve_path(file)?;
        let ini = fs::read_to_string(&config_file)
            .context(format!("failed to read {}", config_file.display()))?;
        let parsed = config::parse_task_ini(ini.clone())?;
        let check_mode = config::check_mode_for_import(&parsed)?;
        let details = config::inspect_task_config(&parsed, &workspace);
        if !create.dry_run && (check_mode.is_some() || !details.preflight) {
            ensure_task_name_available(&task_dir, &task_name)?;
        }
        if let Some(mode) = check_mode {
            return create_check(&create, &task_root, &workspace, parsed, &mode);
        }
        if !create.set.is_empty() {
            bail!("--set with --file requires a standalone check INI");
        }
        if create.dry_run {
            print!("{ini}");
            return Ok(());
        }

        let dt_main = resolve_dt_main(&cfg)?;
        warn_if_dt_main_version_unsupported(&dt_main);
        if details.preflight {
            return run_preflight(&dt_main, &workspace, &config_file, None);
        }
        return start_persistent_task(
            &task_dir,
            &task_name,
            &details.mode,
            &details.source_db,
            &details.target_db,
            &details.source_url,
            &details.target_url,
            &workspace,
            &dt_main,
            &config_file,
            None,
            &details.runtime_log_dir,
            &details.runtime_log4rs_file,
            None,
        );
    }

    if let Some(source_name) = create.from_task.as_deref() {
        let mode = create
            .mode
            .as_ref()
            .context("--from-task requires --mode")?;
        let source = read_metadata(&existing_task_dir(source_name)?)?;
        let ini = IniLoader::new(&source.config_file)?.ini;
        let derived = config::derive_task_ini(
            &ini,
            &source.task_name,
            &task_name,
            mode,
            source.workspace.as_deref().unwrap_or(&workspace),
            &resolve_log_dir(&cfg, &task_name)?,
        )?;
        if mode.is_check() {
            return create_check(&create, &task_root, &workspace, derived, mode);
        }

        let ini =
            config::prepare_derived_migration(derived, &task_name, mode, &create.set, &workspace)?;
        if create.dry_run {
            print!("{}", config::redact_task_ini(ini));
            return Ok(());
        }
        let details = config::inspect_task_config(&ini, &workspace);
        let dt_main = resolve_dt_main(&cfg)?;
        warn_if_dt_main_version_unsupported(&dt_main);
        return start_persistent_task(
            &task_dir,
            &task_name,
            mode.as_str(),
            &details.source_db,
            &details.target_db,
            &details.source_url,
            &details.target_url,
            &workspace,
            &dt_main,
            &task_dir.join("task_config.ini"),
            Some(&ini.writes()),
            &details.runtime_log_dir,
            &details.runtime_log4rs_file,
            create.from_task,
        );
    }

    let dry_run = create.dry_run;
    let generated = create.clone().into_config()?;
    let task_name = generated.task_name.as_str();
    let source_url = generated.source_url.as_str();
    let target_url = generated.target_url.as_str();
    let source_db = infer_db_type(source_url, generated.source_db.clone())?;
    let target_db = infer_db_type(target_url, generated.target_db.clone())?;
    if source_db != target_db {
        bail!(DtError::invalid_config(format!(
            "This release only supports same-engine tasks; source is [{}] and destination is [{}]",
            source_db.as_config_value(),
            target_db.as_config_value()
        ),));
    }

    if generated.mode.is_check() {
        let mode = generated.mode.clone();
        let ini = config::build_check_ini(generated, &source_db, &target_db, &workspace)?;
        return create_check(&create, &task_root, &workspace, ini, &mode);
    }
    if matches!(source_db, DbType::Mssql) {
        bail!("direct SQL Server connections are supported for standalone check modes");
    }

    let preflight_dir = generated.preflight.then(|| preflight_temp_dir(task_name));
    let runtime_log_dir = preflight_dir
        .as_ref()
        .map(|dir| dir.join("logs"))
        .unwrap_or(resolve_log_dir(&cfg, task_name)?);
    let runtime_log4rs_file = workspace.join("log4rs.yaml");
    let config_file = preflight_dir
        .as_ref()
        .map(|dir| dir.join("task_config.ini"))
        .unwrap_or_else(|| task_dir.join("task_config.ini"));

    let ini = build_task_config(
        &generated,
        &source_db,
        &target_db,
        &runtime_log_dir,
        &runtime_log4rs_file,
    )?;

    if config::standalone_check_mode(&config::parse_task_ini(ini.clone())?).is_some() {
        bail!("select --mode struct-check or snapshot-check for standalone check");
    }

    if dry_run {
        print!("{ini}");
        return Ok(());
    }

    let dt_main = resolve_dt_main(&cfg)?;
    warn_if_dt_main_version_unsupported(&dt_main);
    if let Some(preflight_dir) = preflight_dir {
        fs::create_dir_all(&runtime_log_dir).context(format!(
            "failed to create log dir {}",
            runtime_log_dir.display()
        ))?;
        fs::write(&config_file, ini)
            .context(format!("failed to write {}", config_file.display()))?;
        return run_preflight(&dt_main, &workspace, &config_file, Some(&preflight_dir));
    }

    start_persistent_task(
        &task_dir,
        task_name,
        generated.mode.as_str(),
        source_db.as_config_value(),
        target_db.as_config_value(),
        source_url,
        target_url,
        &workspace,
        &dt_main,
        &config_file,
        Some(&ini),
        &runtime_log_dir,
        &runtime_log4rs_file,
        None,
    )
}

fn create_check(
    create: &CreateArgs,
    task_root: &Path,
    workspace: &Path,
    ini: Ini,
    mode: &Mode,
) -> Result<()> {
    let task_dir = task_root.join(&create.task_name);
    let (ini, config) = config::prepare_check_ini(
        ini,
        &create.task_name,
        mode,
        workspace,
        &task_dir.join("runs/preview"),
        &create.set,
    )?;
    if create.dry_run {
        print!("{}", config::redact_task_ini(ini));
        return Ok(());
    }

    let dt_main = resolve_workspace_binaries(workspace)
        .dt_main
        .unwrap_or_else(|| workspace.join("dt-main"));
    create_task_directory(&task_dir, &create.task_name, 0o700)?;

    let config_file = task_dir.join("task_config.ini");
    fs::write(&config_file, ini.writes())?;
    let metadata = TaskMetadata {
        task_name: create.task_name.clone(),
        mode: mode.as_str().into(),
        source_db: config.extractor_basic.db_type.to_string(),
        target_db: config.sinker_basic.db_type.to_string(),
        source_url: config::redact_url(&config.extractor_basic.url),
        target_url: config::redact_url(&config.sinker_basic.url),
        task_dir: task_dir.display().to_string(),
        config_file: config_file.display().to_string(),
        log_dir: task_dir.join("runs").display().to_string(),
        runtime_log4rs_file: config.runtime.log4rs_file,
        dt_main: dt_main.display().to_string(),
        pid: None,
        created_at_unix_secs: unix_secs(),
        from_task: create.from_task.clone(),
        workspace: Some(workspace.to_path_buf()),
    };
    write_atomic(
        &task_dir.join("metadata.json"),
        &serde_json::to_vec_pretty(&metadata)?,
    )?;
    warn_check_replication_lag(&metadata);
    launch_check_run(&task_dir, workspace, &dt_main, &metadata)
}

fn warn_check_replication_lag(metadata: &TaskMetadata) {
    if metadata.check_mode() != Some(Mode::SnapshotCheck) {
        return;
    }
    if let Some(source) = &metadata.from_task {
        if let Ok(task_dir) = existing_task_dir(source) {
            if read_metadata(&task_dir)
                .is_ok_and(|source| matches!(source.mode.as_str(), "cdc" | "snapshot_and_cdc"))
                && read_pid(&task_dir).is_some_and(process_exists)
            {
                eprintln!("warning: running CDC task '{source}' may have replication lag and cause temporary differences");
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn start_persistent_task(
    task_dir: &Path,
    task_name: &str,
    mode: &str,
    source_db: &str,
    target_db: &str,
    source_url: &str,
    target_url: &str,
    workspace: &Path,
    dt_main: &Path,
    config_file: &Path,
    config_content: Option<&str>,
    runtime_log_dir: &Path,
    runtime_log4rs_file: &Path,
    from_task: Option<String>,
) -> Result<()> {
    create_task_directory(task_dir, task_name, 0o777)?;
    if let Some(content) = config_content {
        fs::write(config_file, content)
            .context(format!("failed to write {}", config_file.display()))?;
    }

    let mut metadata = TaskMetadata {
        task_name: task_name.to_string(),
        mode: mode.to_string(),
        source_db: source_db.to_string(),
        target_db: target_db.to_string(),
        source_url: source_url.to_string(),
        target_url: target_url.to_string(),
        task_dir: task_dir.display().to_string(),
        config_file: config_file.display().to_string(),
        log_dir: runtime_log_dir.display().to_string(),
        runtime_log4rs_file: runtime_log4rs_file.display().to_string(),
        dt_main: dt_main.display().to_string(),
        pid: None,
        created_at_unix_secs: unix_secs(),
        from_task,
        workspace: None,
    };
    launch_persistent_task(task_dir, workspace, dt_main, &mut metadata, true)
}

fn task_name_conflict(task_dir: &Path, task_name: &str) -> DtError {
    DtError::PrerequisiteNotMet(format!(
        "Task [{task_name}] already exists at [{}]",
        task_dir.display()
    ))
}

fn ensure_task_name_available(task_dir: &Path, task_name: &str) -> Result<()> {
    match fs::symlink_metadata(task_dir) {
        Ok(_) => Err(task_name_conflict(task_dir, task_name).into()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error)
            .with_context(|| format!("failed to inspect task directory {}", task_dir.display())),
    }
}

fn create_task_directory(task_dir: &Path, task_name: &str, mode: u32) -> Result<()> {
    let root = task_dir.parent().context("missing task directory parent")?;
    fs::create_dir_all(root)
        .with_context(|| format!("failed to create task root {}", root.display()))?;
    match fs::DirBuilder::new().mode(mode).create(task_dir) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            Err(task_name_conflict(task_dir, task_name).into())
        }
        Err(error) => Err(error)
            .with_context(|| format!("failed to create task directory {}", task_dir.display())),
    }
}

fn restart_persistent_task(
    task_dir: &Path,
    workspace: &Path,
    dt_main: &Path,
    metadata: &mut TaskMetadata,
) -> Result<()> {
    reject_if_task_running(task_dir, metadata)?;
    launch_persistent_task(task_dir, workspace, dt_main, metadata, false)
}

fn reject_if_task_running(task_dir: &Path, metadata: &TaskMetadata) -> Result<()> {
    let mut pids = Vec::new();
    if let Some(pid) = read_pid(task_dir) {
        pids.push(pid);
    }
    if let Some(pid) = metadata.pid {
        if !pids.contains(&pid) {
            pids.push(pid);
        }
    }
    if let Some(pid) = pids.into_iter().find(|pid| process_exists(*pid)) {
        bail!(DtError::PrerequisiteNotMet(format!(
            "Task [{}] is already running with pid [{pid}]",
            metadata.task_name
        )));
    }
    Ok(())
}

fn launch_persistent_task(
    task_dir: &Path,
    workspace: &Path,
    dt_main: &Path,
    metadata: &mut TaskMetadata,
    init: bool,
) -> Result<()> {
    let config_file = PathBuf::from(&metadata.config_file);
    let runtime_log_dir = PathBuf::from(&metadata.log_dir);
    let runtime_log4rs_file = PathBuf::from(&metadata.runtime_log4rs_file);
    fs::create_dir_all(&runtime_log_dir).context(format!(
        "failed to create log dir {}",
        runtime_log_dir.display()
    ))?;
    warn_if_runtime_log4rs_missing(&runtime_log4rs_file);

    let stdout = OpenOptions::new()
        .create(true)
        .append(true)
        .open(task_dir.join("stdout.log"))
        .context(format!(
            "failed to open {}",
            task_dir.join("stdout.log").display()
        ))?;
    let stderr = OpenOptions::new()
        .create(true)
        .append(true)
        .open(task_dir.join("stderr.log"))
        .context(format!(
            "failed to open {}",
            task_dir.join("stderr.log").display()
        ))?;
    let mut command = Command::new(dt_main);
    command.arg("--config").arg(&config_file);
    if init {
        command.arg("--init");
    }
    let mut child = command
        .current_dir(workspace)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .spawn()
        .context(format!("failed to start {}", dt_main.display()))?;
    let pid = child.id();
    fs::write(task_dir.join("pid"), pid.to_string()).context(format!(
        "failed to write {}",
        task_dir.join("pid").display()
    ))?;

    metadata.dt_main = dt_main.display().to_string();
    metadata.workspace = Some(workspace.to_path_buf());
    metadata.pid = Some(pid);
    let metadata_json = serde_json::to_string_pretty(&metadata).context(
        DtError::InvariantViolated("Failed to serialize task metadata".to_string()),
    )?;
    fs::write(task_dir.join("metadata.json"), metadata_json).context(format!(
        "failed to write {}",
        task_dir.join("metadata.json").display()
    ))?;

    report_task_start(
        &metadata.task_name,
        pid,
        &config_file,
        &runtime_log_dir,
        &mut child,
    )
}

fn warn_if_runtime_log4rs_missing(runtime_log4rs_file: &Path) {
    if !runtime_log4rs_file.is_file() {
        eprintln!(
            "warning: log4rs config not found at {}; default.log will not be created; stderr/stdout are fallback logs",
            runtime_log4rs_file.display()
        );
    }
}

fn run_preflight(
    dt_main: &Path,
    workspace: &Path,
    config_file: &Path,
    temp_dir: Option<&Path>,
) -> Result<()> {
    println!(
        "running preflight with config={}; streaming output until precheck exits (Ctrl-C to stop)",
        config_file.display()
    );
    PREFLIGHT_INTERRUPTED.store(false, Ordering::SeqCst);
    let _signal_guard = PreflightSignalGuard::install();
    let result = Command::new(dt_main)
        .arg(config_file)
        .current_dir(workspace)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .context(format!("failed to start {}", dt_main.display()))
        .and_then(|mut child| wait_for_preflight(&mut child));

    if let Some(temp_dir) = temp_dir {
        if let Err(err) = fs::remove_dir_all(temp_dir) {
            eprintln!(
                "warning: failed to remove preflight temp dir {}: {err}",
                temp_dir.display()
            );
        }
    }

    let status = result?;
    if PREFLIGHT_INTERRUPTED.load(Ordering::SeqCst) {
        bail!(DtError::OperationInterrupted(
            "Preflight was interrupted".to_string()
        ));
    }
    if !status.success() {
        bail!(DtError::PrerequisiteNotMet(format!(
            "Preflight failed with status [{status}]"
        )));
    }
    println!("preflight finished successfully");
    Ok(())
}

fn wait_for_preflight(child: &mut std::process::Child) -> Result<std::process::ExitStatus> {
    let mut signal_forwarded = false;
    loop {
        if let Some(status) = child
            .try_wait()
            .context(format!("failed to check preflight process {}", child.id()))?
        {
            return Ok(status);
        }
        if PREFLIGHT_INTERRUPTED.load(Ordering::SeqCst) && !signal_forwarded {
            let _ = send_signal(child.id(), "INT");
            signal_forwarded = true;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

struct PreflightSignalGuard {
    previous: libc::sighandler_t,
}

impl PreflightSignalGuard {
    fn install() -> Self {
        let previous = unsafe {
            libc::signal(
                libc::SIGINT,
                handle_preflight_interrupt as libc::sighandler_t,
            )
        };
        Self { previous }
    }
}

impl Drop for PreflightSignalGuard {
    fn drop(&mut self) {
        unsafe {
            libc::signal(libc::SIGINT, self.previous);
        }
    }
}

extern "C" fn handle_preflight_interrupt(_: libc::c_int) {
    PREFLIGHT_INTERRUPTED.store(true, Ordering::SeqCst);
}

fn preflight_temp_dir(task_name: &str) -> PathBuf {
    env::temp_dir().join(format!(
        "dtscli-preflight-{task_name}-{}-{}",
        std::process::id(),
        unix_nanos()
    ))
}

pub(crate) fn count_tasks(root: &Path) -> Result<usize> {
    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err).with_context(|| format!("failed to read {}", root.display())),
    };
    let mut count = 0;
    for entry in entries {
        let entry =
            entry.with_context(|| format!("failed to read an entry in {}", root.display()))?;
        if entry
            .file_type()
            .with_context(|| format!("failed to inspect {}", entry.path().display()))?
            .is_dir()
        {
            count += 1;
        }
    }
    Ok(count)
}

pub(crate) fn handle_list() -> Result<()> {
    const MODE_WIDTH: usize = 18;
    let root = task_root()?;
    println!(
        "{:<24} {:<10} {:<8} {:<MODE_WIDTH$} LOG_DIR",
        "TASK", "STATUS", "PID", "MODE"
    );
    if !root.exists() {
        return Ok(());
    }

    for entry in
        fs::read_dir(&root).context(format!("failed to read task directory {}", root.display()))?
    {
        let entry = entry.context(format!(
            "failed to read an entry in task directory {}",
            root.display()
        ))?;
        if !entry
            .file_type()
            .context(format!("failed to inspect {}", entry.path().display()))?
            .is_dir()
        {
            continue;
        }
        let task_dir = entry.path();
        let metadata = read_metadata(&task_dir).ok();
        let task_name = metadata
            .as_ref()
            .map(|m| m.task_name.clone())
            .unwrap_or_else(|| entry.file_name().to_string_lossy().to_string());
        if let Some(metadata) = metadata.as_ref().filter(|m| m.check_mode().is_some()) {
            let run = latest_check_run(&task_dir)?;
            let status = check_status(run.as_deref())?;
            let pid = if status == CheckStatus::Running {
                run.as_deref().and_then(read_pid)
            } else {
                None
            };
            let pid = pid.map_or_else(|| "-".to_string(), |pid| pid.to_string());
            let log_dir = run.as_deref().map(|path| path.to_string_lossy());
            println!(
                "{:<24} {:<10} {:<8} {:<MODE_WIDTH$} {}",
                task_name,
                format!("{status:?}"),
                pid,
                metadata.mode,
                log_dir.as_deref().unwrap_or("-"),
            );
            continue;
        }
        let pid = read_pid(&task_dir);
        let status = pid
            .filter(|pid| process_exists(*pid))
            .map(|_| "Running")
            .unwrap_or("Stopped");
        let pid_text = pid
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".to_string());
        let mode = metadata.as_ref().map(|m| m.mode.as_str()).unwrap_or("-");
        let log_dir = metadata.as_ref().map(|m| m.log_dir.as_str()).unwrap_or("-");
        println!(
            "{:<24} {:<10} {:<8} {:<MODE_WIDTH$} {}",
            task_name, status, pid_text, mode, log_dir
        );
    }
    Ok(())
}

pub(crate) fn handle_start(start: StartArgs) -> Result<()> {
    validate_task_name(&start.task_name)?;
    let task_dir = existing_task_dir(&start.task_name)?;
    let mut metadata = read_metadata(&task_dir)?;

    let cfg = load_cli_config()?;
    let workspace = resolve_workspace(&cfg)?;
    if metadata.check_mode().is_some() {
        let workspace = metadata.workspace.as_deref().unwrap_or(&workspace);
        let dt_main = resolve_workspace_binaries(workspace)
            .dt_main
            .unwrap_or_else(|| workspace.join("dt-main"));
        warn_check_replication_lag(&metadata);
        return launch_check_run(
            Path::new(&metadata.task_dir),
            workspace,
            &dt_main,
            &metadata,
        );
    }
    let dt_main = resolve_dt_main(&cfg)?;
    warn_if_dt_main_version_unsupported(&dt_main);
    restart_persistent_task(&task_dir, &workspace, &dt_main, &mut metadata)
}

pub(crate) fn handle_show(args: ShowArgs) -> Result<()> {
    let task_dir = existing_task_dir(&args.task_name)?;
    let metadata = read_metadata(&task_dir)?;
    if metadata.check_mode().is_some() {
        let run = latest_check_run(&task_dir)?;
        let status = check_status(run.as_deref())?;
        show_task_details(&metadata, &format!("{status:?}"), run.as_deref());
        return show_check_result(run.as_deref(), status);
    }

    let pid = read_pid(&task_dir).filter(|pid| process_exists(*pid));
    let status = if pid.is_some() { "Running" } else { "Stopped" };
    show_task_details(&metadata, status, Some(Path::new(&metadata.log_dir)));
    if let Some(pid) = pid {
        println!("{:<14} {pid}", "PID");
    }
    println!(
        "{:<14} {} ({})",
        "Source", metadata.source_url, metadata.source_db
    );
    println!(
        "{:<14} {} ({})",
        "Target", metadata.target_url, metadata.target_db
    );
    println!("{:<14} {}", "Task dir", metadata.task_dir);
    println!("{:<14} {}", "Log config", metadata.runtime_log4rs_file);
    println!("{:<14} {}", "Engine", metadata.dt_main);
    println!("{:<14} {}", "Created (Unix)", metadata.created_at_unix_secs);
    if let Some(workspace) = &metadata.workspace {
        println!("{:<14} {}", "Workspace", workspace.display());
    }
    Ok(())
}

pub(crate) fn handle_logs(logs: LogsArgs) -> Result<()> {
    let task_dir = existing_task_dir(&logs.task_name)?;
    let mut metadata = read_metadata(&task_dir)?;
    if metadata.check_mode().is_some() {
        let run = latest_check_run(&task_dir)?.context("no check run logs are available")?;
        metadata.task_dir = run.display().to_string();
        metadata.log_dir = metadata.task_dir.clone();
    }
    let log_file = match logs.file.as_deref() {
        Some(file) => resolve_log_file(&metadata, file)?,
        None => select_default_log_file(&metadata)?,
    };

    let printed = print_tail(&log_file, logs.lines)?;
    if !printed {
        println!(
            "no log output found for task '{}' in {}",
            logs.task_name,
            log_file.display()
        );
    }
    if logs.follow {
        follow_file(&log_file)?;
    }
    Ok(())
}

pub(crate) fn handle_stop(stop: StopArgs) -> Result<()> {
    let task_dir = existing_task_dir(&stop.task_name)?;
    if read_metadata(&task_dir).is_ok_and(|metadata| metadata.check_mode().is_some()) {
        if let Some(run) = latest_check_run(&task_dir)? {
            stop_check_run(&stop.task_name, &run, stop.timeout_secs, stop.force)?;
            if check_status(Some(&run))? == CheckStatus::Stopped {
                println!("task '{}' stopped", stop.task_name);
                return Ok(());
            }
        }
        println!("task '{}' is not running", stop.task_name);
        return Ok(());
    }
    let pid = read_pid(&task_dir).or_dt_error(DtError::PrerequisiteNotMet(format!(
        "PID was not found for task [{}]",
        stop.task_name
    )))?;
    if !process_exists(pid) {
        println!("task '{}' is already stopped", stop.task_name);
        return Ok(());
    }

    stop_pid(&stop.task_name, pid, stop.timeout_secs, stop.force)?;
    println!("task '{}' stopped", stop.task_name);
    Ok(())
}

pub(crate) fn handle_delete(delete: DeleteArgs) -> Result<()> {
    let task_dir = existing_task_dir(&delete.task_name)?;

    if read_metadata(&task_dir).is_ok_and(|metadata| metadata.check_mode().is_some()) {
        let run = latest_check_run(&task_dir)?;
        let running = check_status(run.as_deref())? == CheckStatus::Running;
        if running && !delete.force {
            bail!(
                "task '{}' is running; stop it first or use --force",
                delete.task_name
            );
        }
        if !confirm_delete(
            &delete.task_name,
            &mut io::stdin().lock(),
            &mut io::stdout().lock(),
        )? {
            println!("delete cancelled");
            return Ok(());
        }
        if let Some(run) = run {
            stop_check_run(&delete.task_name, &run, 10, true)?;
        }
        delete_task_files(&task_dir, None)?;
        println!("task '{}' deleted", delete.task_name);
        return Ok(());
    }

    if let Some(pid) = read_pid(&task_dir) {
        if process_exists(pid) && !delete.force {
            bail!(DtError::PrerequisiteNotMet(format!(
                "Task [{}] is still running with pid [{pid}]; stop it first or use --force",
                delete.task_name
            )));
        }
    }

    let stdin = io::stdin();
    let mut stdout = io::stdout();
    if !confirm_delete(&delete.task_name, &mut stdin.lock(), &mut stdout)? {
        println!("delete cancelled");
        return Ok(());
    }

    if let Some(pid) = read_pid(&task_dir) {
        if process_exists(pid) {
            stop_pid(&delete.task_name, pid, 10, true)?;
        }
    }

    let metadata = match read_metadata(&task_dir) {
        Ok(metadata) => Some(metadata),
        Err(err) => {
            eprintln!("warning: runtime logs will not be deleted because metadata could not be read: {err}");
            None
        }
    };
    delete_task_files(&task_dir, metadata.as_ref())?;
    println!("task '{}' deleted", delete.task_name);
    Ok(())
}

fn delete_task_files(task_dir: &Path, metadata: Option<&TaskMetadata>) -> Result<()> {
    if let Some(metadata) = metadata {
        delete_runtime_log_dir(metadata)?;
    }

    if task_dir.exists() {
        fs::remove_dir_all(task_dir).context(format!("failed to delete {}", task_dir.display()))?;
    }
    Ok(())
}

fn delete_runtime_log_dir(metadata: &TaskMetadata) -> Result<()> {
    let log_dir = PathBuf::from(&metadata.log_dir);
    if !log_dir.exists() {
        return Ok(());
    }
    if log_dir.file_name().and_then(|name| name.to_str()) != Some(metadata.task_name.as_str()) {
        eprintln!(
            "warning: skipped deleting runtime log dir {} because it is not scoped to task '{}'",
            log_dir.display(),
            metadata.task_name
        );
        return Ok(());
    }
    fs::remove_dir_all(&log_dir).context(format!(
        "failed to delete runtime log dir {}",
        log_dir.display()
    ))?;
    Ok(())
}

fn validate_task_name(task_name: &str) -> Result<()> {
    let mut chars = task_name.chars();
    let Some(first) = chars.next() else {
        bail!(DtError::invalid_config("task_name must not be empty",));
    };
    if task_name.len() > 128 {
        bail!(DtError::invalid_config(
            "task_name must be at most 128 bytes",
        ));
    }
    if !first.is_ascii_alphanumeric() {
        bail!(DtError::invalid_config(
            "task_name must start with an ASCII letter or digit",
        ));
    }
    if !chars.all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.')) {
        bail!(DtError::invalid_config(
            "task_name can only contain ASCII letters, digits, '_', '-', and '.'",
        ));
    }
    Ok(())
}

fn task_root() -> Result<PathBuf> {
    load_cli_config()?.task_root()
}

fn existing_task_dir(task_name: &str) -> Result<PathBuf> {
    validate_task_name(task_name)?;
    let task_dir = task_root()?.join(task_name);
    if !task_dir.is_dir() {
        bail!(DtError::ObjectNotFound(format!(
            "Task [{task_name}] does not exist"
        )));
    }
    Ok(task_dir)
}

fn confirm_delete(
    task_name: &str,
    input: &mut impl BufRead,
    output: &mut impl Write,
) -> Result<bool> {
    confirm(
        task_name,
        &format!("type task name '{task_name}' to confirm deletion: "),
        input,
        output,
    )
}

pub(crate) fn confirm(
    expected: &str,
    prompt: &str,
    input: &mut impl BufRead,
    output: &mut impl Write,
) -> Result<bool> {
    loop {
        write!(output, "{prompt}").context("failed to write the confirmation prompt")?;
        output
            .flush()
            .context("failed to flush the confirmation prompt")?;

        let mut confirmation = String::new();
        if input
            .read_line(&mut confirmation)
            .context("failed to read the confirmation")?
            == 0
        {
            return Ok(false);
        }
        let confirmation = confirmation.trim_end_matches(['\r', '\n']);
        if confirmation == expected {
            return Ok(true);
        }
        writeln!(
            output,
            ">> typed \"{confirmation}\" does not match \"{expected}\""
        )
        .context("failed to write the confirmation result")?;
    }
}

fn resolve_log_dir(cfg: &CliConfig, task_name: &str) -> Result<PathBuf> {
    let log_dir = PathBuf::from(&cfg.log_dir);
    let base = if log_dir.is_absolute() {
        log_dir
    } else {
        resolve_workspace(cfg)?.join(log_dir)
    };
    Ok(clean_path(base.join(task_name)))
}

fn read_metadata(task_dir: &Path) -> Result<TaskMetadata> {
    let metadata_path = task_dir.join("metadata.json");
    let content = fs::read_to_string(&metadata_path)
        .context(format!("failed to read {}", metadata_path.display()))?;
    serde_json::from_str(&content).with_context(|| {
        DtError::InvalidConfig(format!(
            "Failed to parse task metadata [{}]",
            task_dir.join("metadata.json").display()
        ))
    })
}

fn read_pid(task_dir: &Path) -> Option<u32> {
    read_pid_file(&task_dir.join("pid"))
}

fn read_pid_file(path: &Path) -> Option<u32> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}

fn report_task_start(
    task_name: &str,
    pid: u32,
    config_file: &Path,
    runtime_log_dir: &Path,
    child: &mut std::process::Child,
) -> Result<()> {
    std::thread::sleep(std::time::Duration::from_millis(500));
    if let Some(status) = child
        .try_wait()
        .context(format!("failed to check task process {pid}"))?
    {
        if status.success() {
            println!(
                "task '{}' completed quickly, pid={}, status={}, config={}",
                task_name,
                pid,
                status,
                config_file.display()
            );
        } else {
            println!(
                "task '{}' exited immediately, pid={}, status={}, config={}",
                task_name,
                pid,
                status,
                config_file.display()
            );
        }
        println!("check logs with:");
        println!("  dtscli logs {task_name}");
        println!(
            "runtime logs normally use {}; stderr/stdout are fallbacks for early startup failures",
            runtime_log_dir.join("default.log").display()
        );
        return Ok(());
    }

    println!(
        "task '{}' started, pid={}, config={}",
        task_name,
        pid,
        config_file.display()
    );
    Ok(())
}

fn process_exists(pid: u32) -> bool {
    Command::new("kill")
        .arg("-0")
        .arg(pid.to_string())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

fn send_signal(pid: u32, signal: &str) -> Result<()> {
    let status = Command::new("kill")
        .arg(format!("-{signal}"))
        .arg(pid.to_string())
        .status()
        .context(format!("failed to send SIG{signal} to pid {pid}"))?;
    if !status.success() {
        bail!(DtError::WorkerFailed(format!(
            "Failed to send SIG{signal} to pid [{pid}]"
        )));
    }
    Ok(())
}

fn stop_pid(task_name: &str, pid: u32, timeout_secs: u64, force: bool) -> Result<()> {
    stop_process(
        task_name,
        timeout_secs,
        force,
        || Ok(process_exists(pid)),
        |signal| send_signal(pid, signal),
    )
}

fn stop_process(
    task_name: &str,
    timeout_secs: u64,
    force: bool,
    running: impl Fn() -> Result<bool>,
    mut send: impl FnMut(&str) -> Result<()>,
) -> Result<()> {
    let timeout = Duration::from_secs(timeout_secs);
    let poll_interval = Duration::from_millis(100);
    let steps = [
        ("INT", timeout),
        ("TERM", timeout),
        ("KILL", Duration::from_secs(2)),
    ];
    for (signal, timeout) in steps.into_iter().take(if force { 3 } else { 2 }) {
        if !running()? {
            return Ok(());
        }
        send(signal)?;
        let start = Instant::now();
        while start.elapsed() < timeout.max(poll_interval) {
            if !running()? {
                return Ok(());
            }
            thread::sleep(poll_interval);
        }
    }
    ensure!(
        !running()?,
        DtError::WorkerFailed(format!("Task [{task_name}] is still running"))
    );
    Ok(())
}

fn print_tail(path: &Path, lines: usize) -> Result<bool> {
    if !path.exists() {
        bail!(DtError::ObjectNotFound(format!(
            "Log file [{}] does not exist",
            path.display()
        )));
    }
    let file = File::open(path).context(format!("failed to open log file {}", path.display()))?;
    let reader = BufReader::new(file);
    let mut ring = Vec::new();
    for line in reader.lines() {
        ring.push(line.context(format!("failed to read log file {}", path.display()))?);
        if ring.len() > lines {
            ring.remove(0);
        }
    }
    let printed = !ring.is_empty();
    for line in ring {
        println!("{line}");
    }
    Ok(printed)
}

fn resolve_log_file(metadata: &TaskMetadata, file: &str) -> Result<PathBuf> {
    match file {
        "stdout" => Ok(PathBuf::from(&metadata.task_dir).join("stdout.log")),
        "stderr" => Ok(PathBuf::from(&metadata.task_dir).join("stderr.log")),
        "default" | "monitor" | "commit" | "position" | "finished" => {
            Ok(PathBuf::from(&metadata.log_dir).join(format!("{file}.log")))
        }
        other => bail!(DtError::invalid_config(format!(
            "Unsupported log file [{other}]"
        ),)),
    }
}

fn select_default_log_file(metadata: &TaskMetadata) -> Result<PathBuf> {
    let candidates = [
        resolve_log_file(metadata, "default")?,
        resolve_log_file(metadata, "stderr")?,
        resolve_log_file(metadata, "stdout")?,
    ];

    for path in candidates.iter() {
        if path_has_content(path) {
            return Ok(path.clone());
        }
    }
    for path in candidates.iter() {
        if path.exists() {
            return Ok(path.clone());
        }
    }

    bail!(DtError::ObjectNotFound(format!(
        "No log file was found for task [{}]; checked [{}]",
        metadata.task_name,
        candidates
            .iter()
            .map(|path| path.display().to_string())
            .collect::<Vec<_>>()
            .join(", ")
    )))
}

fn path_has_content(path: &Path) -> bool {
    path.metadata().map(|meta| meta.len() > 0).unwrap_or(false)
}

fn follow_file(path: &Path) -> Result<()> {
    let mut file = OpenOptions::new()
        .read(true)
        .open(path)
        .context(format!("failed to open log file {}", path.display()))?;
    file.seek(SeekFrom::End(0))
        .context(format!("failed to seek log file {}", path.display()))?;
    loop {
        let mut buf = String::new();
        let bytes = file
            .read_to_string(&mut buf)
            .context(format!("failed to follow log file {}", path.display()))?;
        if bytes > 0 {
            print!("{buf}");
            io::stdout().flush().context("failed to flush log output")?;
        }
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
}

fn unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub(crate) fn unix_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

const CHECK_POLL_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum CheckStatus {
    Running,
    Completed,
    Failed,
    Stopped,
}

#[derive(Serialize, Deserialize)]
struct CheckOutcome {
    status: CheckStatus,
    exit_code: Option<i32>,
    signal: Option<i32>,
}

#[derive(Deserialize)]
struct CheckSummary {
    is_consistent: bool,
    checked_count: u64,
    miss_count: u64,
    diff_count: u64,
    skip_count: u64,
}

fn read_check_summary(dir: &Path) -> Result<CheckSummary> {
    let path = dir.join("check/summary.log");
    serde_json::from_reader(File::open(&path).with_context(|| format!("open {}", path.display()))?)
        .with_context(|| format!("parse {}", path.display()))
}

fn write_atomic(path: &Path, content: &[u8]) -> Result<()> {
    let temp = path.with_extension(format!("{}.tmp", std::process::id()));
    fs::write(&temp, content)?;
    fs::rename(temp, path)?;
    Ok(())
}

fn latest_check_run(task_dir: &Path) -> Result<Option<PathBuf>> {
    let id = match fs::read_to_string(task_dir.join("current-run")) {
        Ok(id) => id,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    ensure!(
        !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit()),
        "invalid current check run ID"
    );
    Ok(Some(task_dir.join("runs").join(id)))
}

fn read_check_outcome(dir: &Path) -> Result<Option<CheckOutcome>> {
    match fs::read(dir.join("outcome.json")) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn check_status(dir: Option<&Path>) -> Result<CheckStatus> {
    let Some(dir) = dir else {
        return Ok(CheckStatus::Failed);
    };
    if let Some(outcome) = read_check_outcome(dir)? {
        return Ok(outcome.status);
    }

    if check_supervisor_running(dir) || live_check_engine(dir)?.is_some() {
        return Ok(CheckStatus::Running);
    }
    // The supervisor can finish between reading the outcome and checking the PID.
    Ok(read_check_outcome(dir)?.map_or(CheckStatus::Failed, |outcome| outcome.status))
}

fn process_command(pid: u32) -> Result<Option<String>> {
    let output = Command::new("ps")
        .args(["-ww", "-p", &pid.to_string(), "-o", "command="])
        .output()
        .with_context(|| format!("failed to verify the command for PID {pid}"))?;
    Ok(output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).into_owned()))
}

fn check_supervisor_running(dir: &Path) -> bool {
    let Some(pid) = read_pid_file(&dir.join("supervisor.pid")).filter(|pid| process_exists(*pid))
    else {
        return false;
    };
    match process_command(pid) {
        Ok(command) => command
            .is_some_and(|command| command.contains(&format!(" run-check {} ", dir.display()))),
        Err(_) => true,
    }
}

fn live_check_engine(dir: &Path) -> Result<Option<u32>> {
    let Some(pid) = read_pid(dir).filter(|pid| process_exists(*pid)) else {
        return Ok(None);
    };
    // Match the unique run config before signaling an engine whose supervisor has exited.
    let config_arg = format!(" --config {}", dir.join("task_config.ini").display());
    Ok(process_command(pid)?
        .filter(|command| command.trim_end().ends_with(&config_arg))
        .map(|_| pid))
}

fn launch_check_run(
    task_dir: &Path,
    workspace: &Path,
    engine: &Path,
    metadata: &TaskMetadata,
) -> Result<()> {
    ensure!(
        check_status(latest_check_run(task_dir)?.as_deref())? != CheckStatus::Running,
        "task '{}' is already running",
        metadata.task_name
    );
    let mode = metadata
        .check_mode()
        .context("expected a standalone check task")?;
    let mut ini = IniLoader::new(&metadata.config_file)?.ini;
    let id = unix_nanos().to_string();
    let dir = task_dir.join("runs").join(&id);
    config::set_check_run_output(&mut ini, &dir);
    config::validate_check_ini(&ini, &mode)?;
    warn_if_runtime_log4rs_missing(Path::new(&metadata.runtime_log4rs_file));

    fs::create_dir_all(task_dir.join("runs"))?;
    fs::create_dir(&dir)?;
    fs::write(dir.join("task_config.ini"), ini.writes())?;
    let stdout = File::create(dir.join("stdout.log"))?;
    let mut stderr = File::create(dir.join("stderr.log"))?;
    let spawn = Command::new(env::current_exe()?)
        .arg("run-check")
        .arg(&dir)
        .arg(engine)
        .current_dir(workspace)
        .process_group(0)
        .stdin(Stdio::piped())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr.try_clone()?))
        .spawn();
    let current = task_dir.join("current-run");
    match spawn {
        Ok(mut supervisor) => {
            let mut gate = supervisor
                .stdin
                .take()
                .context("missing check startup pipe")?;
            let register = (|| -> Result<()> {
                write_atomic(
                    &dir.join("supervisor.pid"),
                    supervisor.id().to_string().as_bytes(),
                )?;
                write_atomic(&current, id.as_bytes())?;
                gate.write_all(b"1")
                    .context("failed to release the registered check run")
            })();
            drop(gate);
            if register.is_err() {
                supervisor
                    .wait()
                    .context("failed to reap the check supervisor")?;
            }
            register.context("failed to register the check run")?;
        }
        Err(error) => {
            writeln!(stderr, "failed to start the check supervisor: {error}")?;
            save_check_outcome(&dir, CheckStatus::Failed, None)?;
            write_atomic(&current, id.as_bytes())?;
            return Err(error).context("failed to start the check supervisor");
        }
    }
    println!(
        "task '{}' started, run={}, logs={}",
        metadata.task_name,
        id,
        dir.display()
    );
    Ok(())
}

fn save_check_outcome(dir: &Path, status: CheckStatus, exit: Option<ExitStatus>) -> Result<()> {
    let outcome = CheckOutcome {
        status,
        exit_code: exit.and_then(|status| status.code()),
        signal: exit.and_then(|status| status.signal()),
    };
    write_atomic(&dir.join("outcome.json"), &serde_json::to_vec(&outcome)?)
}

pub(crate) fn supervise_check_run(dir: &Path, engine: &Path) -> Result<()> {
    // EOF means the parent could not register this run. The engine has not started.
    let mut start = [0];
    if io::stdin().read_exact(&mut start).is_err() || start != *b"1" {
        eprintln!("check run was not registered; dt-main was not started");
        return save_check_outcome(dir, CheckStatus::Failed, None);
    }

    let mut child = match Command::new(engine)
        .arg("--config")
        .arg(dir.join("task_config.ini"))
        .stdin(Stdio::null())
        .spawn()
    {
        Ok(child) => child,
        Err(error) => {
            eprintln!("failed to start {}: {error}", engine.display());
            return save_check_outcome(dir, CheckStatus::Failed, None);
        }
    };
    if let Err(error) = write_atomic(&dir.join("pid"), child.id().to_string().as_bytes()) {
        eprintln!("failed to record engine PID: {error}");
        child
            .kill()
            .context("failed to kill the unregistered engine")?;
        let exit = child
            .wait()
            .context("failed to reap the unregistered engine")?;
        return save_check_outcome(dir, CheckStatus::Failed, Some(exit));
    }

    let request = dir.join("stop-request");
    let mut last_signal = None;
    let mut stopping = false;
    let exit = loop {
        if let Some(exit) = child.try_wait().context("failed to wait for dt-main")? {
            break exit;
        }
        let signal = match fs::read_to_string(&request).as_deref() {
            Ok("INT") => Some("INT"),
            Ok("TERM") => Some("TERM"),
            Ok("KILL") => Some("KILL"),
            _ => None,
        };
        if let Some(signal) = signal.filter(|signal| Some(*signal) != last_signal) {
            last_signal = Some(signal);
            // The supervisor owns the still-unreaped child, so its PID cannot be reused here.
            if send_signal(child.id(), signal).is_ok() {
                stopping = true;
            }
        }
        thread::sleep(CHECK_POLL_INTERVAL);
    };

    let status = if stopping {
        CheckStatus::Stopped
    } else if !exit.success() {
        eprintln!("dt-main exited with {exit}");
        CheckStatus::Failed
    } else if let Err(error) = read_check_summary(dir) {
        eprintln!("dt-main exited successfully without a valid check summary: {error:#}");
        CheckStatus::Failed
    } else {
        CheckStatus::Completed
    };
    save_check_outcome(dir, status, Some(exit))
}

fn stop_check_run(task_name: &str, dir: &Path, timeout_secs: u64, force: bool) -> Result<()> {
    let mut stopped_orphan = false;
    stop_process(
        task_name,
        timeout_secs,
        force,
        || Ok(check_status(Some(dir))? == CheckStatus::Running),
        |signal| {
            if check_supervisor_running(dir) {
                write_atomic(&dir.join("stop-request"), signal.as_bytes())?;
            } else if let Some(pid) = live_check_engine(dir)? {
                send_signal(pid, signal)?;
                stopped_orphan = true;
            }
            Ok(())
        },
    )?;
    if stopped_orphan && read_check_outcome(dir)?.is_none() {
        save_check_outcome(dir, CheckStatus::Stopped, None)?;
    }
    Ok(())
}

fn show_task_details(metadata: &TaskMetadata, status: &str, log_dir: Option<&Path>) {
    println!("{:<14} {}", "Task", metadata.task_name);
    println!("{:<14} {}", "Mode", metadata.mode);
    println!("{:<14} {status}", "Status");
    if let Some(source) = &metadata.from_task {
        println!("{:<14} {source}", "From task");
    }
    println!("{:<14} {}", "Config", metadata.config_file);
    if let Some(log_dir) = log_dir {
        println!(
            "{:<14} {}",
            "Run log",
            log_dir.join("default.log").display()
        );
    }
}

fn show_check_result(dir: Option<&Path>, status: CheckStatus) -> Result<()> {
    let Some(dir) = dir else { return Ok(()) };
    if status != CheckStatus::Completed {
        return Ok(());
    }

    let summary = read_check_summary(dir)?;
    let result = if summary.miss_count > 0 || summary.diff_count > 0 {
        "Differences found"
    } else if summary.skip_count > 0 {
        "No differences in completed comparisons (items skipped)"
    } else if summary.is_consistent {
        "No differences found"
    } else {
        "Inconsistent"
    };
    println!();
    println!("{:<14} {result}", "Result");
    println!("{:<14} {}", "Checked:", summary.checked_count);
    println!("{:<14} {}", "Missing", summary.miss_count);
    println!("{:<14} {}", "Different", summary.diff_count);
    println!("{:<14} {}", "Skipped", summary.skip_count);
    println!();
    for (label, name) in [
        ("Missing log", "miss.log"),
        ("Difference", "diff.log"),
        ("Repair SQL", "sql.log"),
    ] {
        let path = dir.join("check").join(name);
        if path.is_file() {
            println!("{label:<14} {}", path.display());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existing_task_path_is_reported_as_a_name_conflict() {
        let root = env::temp_dir().join(format!("dtscli-task-conflict-{}", unix_nanos()));
        let task = root.join("orders");
        ensure_task_name_available(&task, "orders").unwrap();
        create_task_directory(&task, "orders", 0o700).unwrap();
        for error in [
            ensure_task_name_available(&task, "orders").unwrap_err(),
            create_task_directory(&task, "orders", 0o700).unwrap_err(),
        ] {
            assert!(matches!(
                error.downcast_ref::<DtError>(),
                Some(DtError::PrerequisiteNotMet(message))
                    if message.contains("Task [orders] already exists")
            ));
        }
        fs::remove_dir_all(root).unwrap();
    }

    fn test_metadata(task_dir: &Path, config_file: &Path, log_dir: &Path) -> TaskMetadata {
        TaskMetadata {
            task_name: "order_sync".to_string(),
            mode: "snapshot".to_string(),
            source_db: "mysql".to_string(),
            target_db: "mysql".to_string(),
            source_url: "mysql://src:3306".to_string(),
            target_url: "mysql://dst:3307".to_string(),
            task_dir: task_dir.display().to_string(),
            config_file: config_file.display().to_string(),
            log_dir: log_dir.display().to_string(),
            runtime_log4rs_file: task_dir.join("log4rs.yaml").display().to_string(),
            dt_main: "/old/dt-main".to_string(),
            pid: None,
            created_at_unix_secs: 1,
            from_task: None,
            workspace: None,
        }
    }

    fn write_fake_dt_main(path: &Path, marker: &Path) {
        fs::write(
            path,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\n",
                marker.display()
            ),
        )
        .unwrap();
        let mut permissions = fs::metadata(path).unwrap().permissions();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            permissions.set_mode(0o755);
        }
        fs::set_permissions(path, permissions).unwrap();
    }

    fn read_marker(marker: &Path) -> String {
        for _ in 0..20 {
            if let Ok(content) = fs::read_to_string(marker) {
                return content;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        panic!("marker was not written: {}", marker.display());
    }

    #[test]
    fn validates_task_name() {
        validate_task_name("order_sync-1.2").unwrap();
        assert!(validate_task_name("_bad").is_err());
        assert!(validate_task_name("bad/name").is_err());
    }

    #[test]
    fn restart_rejects_running_persisted_pid() {
        let root = env::temp_dir().join(format!("dtscli-restart-running-test-{}", unix_nanos()));
        let task_dir = root.join("tasks/order_sync");
        fs::create_dir_all(&task_dir).unwrap();
        fs::write(task_dir.join("pid"), std::process::id().to_string()).unwrap();
        let mut metadata = test_metadata(
            &task_dir,
            &task_dir.join("task_config.ini"),
            &root.join("logs"),
        );

        let err = restart_persistent_task(&task_dir, &root, Path::new("/bin/sh"), &mut metadata)
            .unwrap_err();
        assert!(err
            .root_cause()
            .to_string()
            .contains("already running with pid"));

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn restart_uses_persisted_config_and_updates_pid() {
        let root = env::temp_dir().join(format!("dtscli-restart-test-{}", unix_nanos()));
        let task_dir = root.join("tasks/order_sync");
        let config_file = task_dir.join("task_config.ini");
        let log_dir = root.join("logs/order_sync");
        let marker = root.join("restarted");
        let dt_main = root.join("dt-main");
        fs::create_dir_all(&task_dir).unwrap();
        fs::write(&config_file, "[global]\ntask_id=order_sync\n").unwrap();
        write_fake_dt_main(&dt_main, &marker);
        let mut metadata = test_metadata(&task_dir, &config_file, &log_dir);
        fs::write(
            task_dir.join("metadata.json"),
            serde_json::to_string_pretty(&metadata).unwrap(),
        )
        .unwrap();

        restart_persistent_task(&task_dir, &root, &dt_main, &mut metadata).unwrap();

        let pid = read_pid(&task_dir).unwrap();
        let saved = read_metadata(&task_dir).unwrap();
        assert_eq!(
            read_marker(&marker),
            format!("--config\n{}\n", config_file.display())
        );
        assert_eq!(saved.config_file, config_file.display().to_string());
        assert_eq!(saved.pid, Some(pid));
        assert_eq!(saved.dt_main, dt_main.display().to_string());
        assert_eq!(saved.created_at_unix_secs, 1);

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn create_launches_dt_main_with_config_and_init() {
        let root = env::temp_dir().join(format!("dtscli-create-launch-test-{}", unix_nanos()));
        let task_dir = root.join("tasks/order_sync");
        let config_file = task_dir.join("task_config.ini");
        let log_dir = root.join("logs/order_sync");
        let marker = root.join("created");
        let dt_main = root.join("dt-main");
        fs::create_dir_all(&task_dir).unwrap();
        fs::write(&config_file, "[global]\ntask_id=order_sync\n").unwrap();
        write_fake_dt_main(&dt_main, &marker);
        let mut metadata = test_metadata(&task_dir, &config_file, &log_dir);

        launch_persistent_task(&task_dir, &root, &dt_main, &mut metadata, true).unwrap();

        assert_eq!(
            read_marker(&marker),
            format!("--config\n{}\n--init\n", config_file.display())
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn delete_confirmation_retries_until_exact_task_name() {
        let mut output = Vec::new();
        assert!(confirm_delete("order_sync", &mut "order_sync\n".as_bytes(), &mut output).unwrap());

        output.clear();
        assert!(confirm_delete(
            "order_sync",
            &mut "yes\n order_sync \norder_sync\n".as_bytes(),
            &mut output
        )
        .unwrap());
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains(r#">> typed "yes" does not match "order_sync""#));
        assert!(output.contains(r#">> typed " order_sync " does not match "order_sync""#));
    }

    #[test]
    fn delete_confirmation_cancels_on_eof() {
        let mut output = Vec::new();
        assert!(!confirm_delete("order_sync", &mut "".as_bytes(), &mut output).unwrap());
    }

    #[test]
    fn delete_task_files_removes_task_dir_and_scoped_runtime_logs() {
        let root = env::temp_dir().join(format!("dtscli-delete-test-{}", unix_nanos()));
        let task_dir = root.join("tasks/order_sync");
        let log_dir = root.join("logs/order_sync");
        fs::create_dir_all(&task_dir).unwrap();
        fs::create_dir_all(&log_dir).unwrap();
        fs::write(task_dir.join("metadata.json"), "{}").unwrap();
        fs::write(log_dir.join("default.log"), "runtime log").unwrap();
        let metadata = test_metadata(&task_dir, &task_dir.join("task_config.ini"), &log_dir);

        delete_task_files(&task_dir, Some(&metadata)).unwrap();

        assert!(!task_dir.exists());
        assert!(!log_dir.exists());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn delete_task_files_preserves_unscoped_runtime_log_dir() {
        let root = env::temp_dir().join(format!("dtscli-delete-shared-log-test-{}", unix_nanos()));
        let task_dir = root.join("tasks/order_sync");
        let log_dir = root.join("logs");
        fs::create_dir_all(&task_dir).unwrap();
        fs::create_dir_all(&log_dir).unwrap();
        fs::write(log_dir.join("default.log"), "shared runtime log").unwrap();
        let metadata = test_metadata(&task_dir, &task_dir.join("task_config.ini"), &log_dir);

        delete_task_files(&task_dir, Some(&metadata)).unwrap();

        assert!(!task_dir.exists());
        assert!(log_dir.exists());
        fs::remove_dir_all(root).unwrap();
    }
}
