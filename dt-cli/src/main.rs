use std::{
    env, fs, io,
    path::{Path, PathBuf},
    process::{Command, ExitCode},
};

use anyhow::{bail, Context, Result};
use clap::{error::ErrorKind, Args, CommandFactory, Parser, Subcommand};
use clap_complete::generate;
use dt_common::error::{DtError, DtResultExt, ErrorReport, Stage};
use serde::{Deserialize, Serialize};

mod config;
mod task_handler;

use config::{DbType, Mode};

const APP_NAME: &str = "dtscli";
const ABOUT: &str = "A Command Line Interface for ApeCloud DTS";
const REQUIRED_DTS_VERSION: &str = "v2.0.27";
const BASH_COMPLETION_AFTER_HELP: &str = r#"This script depends on the 'bash-completion' package.
If it is not installed already, you can install it via your OS's package manager.

To load completions in your current shell session:

  source <(dtscli completion bash)

To load completions for every new session, execute once:

Linux:

  dtscli completion bash > /etc/bash_completion.d/dtscli

macOS:

  dtscli completion bash > "$(brew --prefix)/etc/bash_completion.d/dtscli"

You will need to start a new shell for this setup to take effect."#;
const FISH_COMPLETION_AFTER_HELP: &str = r#"To load completions in your current shell session:

  dtscli completion fish | source

To load completions for every new session, execute once:

  dtscli completion fish > "$HOME/.config/fish/completions/dtscli.fish"

You will need to start a new shell for this setup to take effect."#;
const ZSH_COMPLETION_AFTER_HELP: &str = r#"To load completions in your current shell session:

  source <(dtscli completion zsh)

To load completions for every new session, execute once:

Linux:

  dtscli completion zsh > "${fpath[1]}/_dtscli"

macOS:

  dtscli completion zsh > "$(brew --prefix)/share/zsh/site-functions/_dtscli"

You will need to start a new shell for this setup to take effect."#;
const CONFIG_AFTER_HELP: &str = r#"Use 'dtscli config get' to show the effective values and
'dtscli config set --help' to see how to change them.
The CLI reads config.json from APE_DTS_HOME if set, otherwise $HOME/.ape-dts."#;
const CREATE_AFTER_HELP: &str = r#"Examples:
  Minimal snapshot task:
    dtscli create \
      --name order_sync \
      --mode snapshot \
      --source mysql://user:password@127.0.0.1:3306 \
      --target mysql://user:password@127.0.0.1:3307 \
      --do test_db.*

  Run preflight checks for a struct task without starting the task:
    dtscli create \
      --name order_struct_preflight \
      --mode struct \
      --preflight \
      --source mysql://user:password@127.0.0.1:3306 \
      --target mysql://user:password@127.0.0.1:3307 \
      --do test_db.*

  Start a task from an existing task_config.ini:
    dtscli create --name order_from_file --file ./task_config.ini

  Reuse a task configuration in a new migration:
    dtscli create --name copied_snapshot --mode snapshot --from-task order_sync --set pipeline.buffer_size=32000

  Compare database structures or snapshot data:
    dtscli create --name orders_schema --mode struct-check --source mysql://src --target mysql://dst --do shop.*
    dtscli create --name orders_check --mode snapshot-check --from-task order_cdc
    dtscli create --name custom_check --file ./check.ini

  Advanced CDC task with explicit identity, filters, and low-level config overrides:
    dtscli create \
      --name order_cdc \
      --mode cdc \
      --source-db pg \
      --target-db pg \
      --source postgres://127.0.0.1:5432 \
      --source-user repl_user \
      --source-password repl_password \
      --target postgres://127.0.0.1:5433 \
      --target-user app_user \
      --target-password app_password \
      --do public,public.orders,public.order_items \
      --ignore public.tmp_* \
      --do-events insert,update,delete \
      --pg-slot-name ape_dts_order_cdc \
      --set extractor.heartbeat_interval_secs=5 \
      --set parallelizer.parallel_size=8 \
      --set pipeline.buffer_size=64000 \
      --set runtime.log_level=debug \
      --dry-run"#;

fn main() -> ExitCode {
    if let Err(err) = run(env::args().skip(1).collect()) {
        eprintln!("{}", ErrorReport::from_anyhow(&err));
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn run(args: Vec<String>) -> Result<()> {
    if args.is_empty() {
        print_root_help();
        return Ok(());
    }

    if matches!(args[0].as_str(), "-h" | "--help" | "help") {
        print_root_help();
        return Ok(());
    }

    let cli = match Cli::try_parse_from(std::iter::once(APP_NAME.to_string()).chain(args)) {
        Ok(cli) => cli,
        Err(err) => {
            let kind = err.kind();
            if matches!(kind, ErrorKind::MissingRequiredArgument) {
                eprint!("{}", clap_message(&err));
            } else {
                err.print().context("failed to print command-line error")?;
            }
            if matches!(kind, ErrorKind::DisplayHelp | ErrorKind::DisplayVersion) {
                return Ok(());
            }
            std::process::exit(2);
        }
    };
    if command_should_warn_workspace_binaries(&cli.command) {
        warn_if_workspace_binaries_missing_from_config();
    }
    let result = match cli.command {
        Commands::Config(command) => handle_config(command),
        Commands::Create(create) => task_handler::handle_create(create),
        Commands::Start(start) => task_handler::handle_start(start),
        Commands::RunCheck { run_dir, engine } => {
            task_handler::supervise_check_run(&run_dir, &engine)
        }
        Commands::List => task_handler::handle_list(),
        Commands::Show(show) => task_handler::handle_show(show),
        Commands::Logs(logs) => task_handler::handle_logs(logs),
        Commands::Stop(stop) => task_handler::handle_stop(stop),
        Commands::Delete(delete) => task_handler::handle_delete(delete),
        Commands::Completion(args) => {
            handle_completion(args);
            Ok(())
        }
        Commands::Version => print_version(),
    };
    result.stage(Stage::Task)
}

fn clap_message(err: &clap::Error) -> String {
    let rendered = err.to_string();
    rendered
        .strip_prefix("error: ")
        .unwrap_or(&rendered)
        .to_string()
}

fn print_root_help() {
    println!(
        r#"=============================================
  ____ _____ ____        ____ _     ___
 |  _ \_   _/ ___|      / ___| |   |_ _|
 | | | || | \___ \_____| |   | |    | |
 | |_| || |  ___) |_____| |___| |___ | |
 |____/ |_| |____/       \____|_____|___|

=============================================
{ABOUT}

Available Commands:
  config      Manage dtscli defaults.
  create      Create a new DTS task.
  start       Start a stopped DTS task or rerun a check task.
  list        List local DTS tasks.
  logs        Print or follow task logs.
  show        Show task details and the latest check result.
  stop        Stop a running task.
  delete      Delete a stopped task record and local task files.
  completion  Generate shell completion scripts.
  version     Print version information.

Usage:
  dtscli [command] [flags]

Use "dtscli <command> --help" for more information about a given command."#
    );
}

fn print_version() -> Result<()> {
    println!("{} {}", APP_NAME, env!("CARGO_PKG_VERSION"));
    match load_cli_config().and_then(|cfg| resolve_workspace(&cfg)) {
        Ok(workspace) => {
            println!("workspace {}", workspace.display());
            let binaries = resolve_workspace_binaries(&workspace);
            if let Some(cli) = binaries.cli.as_ref() {
                println!("dtscli path {}", cli.display());
            } else {
                println!("dtscli not found under workspace {}", workspace.display());
            }
            match binaries.dt_main {
                Some(dt_main) => match dt_main_version(&dt_main) {
                    Ok(version) => {
                        println!("dt-main {version}");
                        println!("dt-main path {}", dt_main.display());
                        warn_if_dt_main_version_unsupported_value(&version, &dt_main);
                    }
                    Err(err) => {
                        println!(
                            "dt-main unknown: failed to run '{} --version': {err}",
                            dt_main.display(),
                        );
                    }
                },
                None => println!("dt-main not found under workspace {}", workspace.display()),
            }
        }
        Err(err) => println!("dt-main unknown: failed to read dtscli config: {err}"),
    }
    println!("required ape-dts version: {}", REQUIRED_DTS_VERSION);
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CliConfig {
    workspace: String,
    log_dir: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    state_dir: Option<String>,
}

impl CliConfig {
    fn default_effective() -> Self {
        let workspace = ".".to_string();
        Self {
            workspace: workspace.clone(),
            log_dir: "./logs".to_string(),
            state_dir: None,
        }
    }

    fn resolve_state_dir(&self) -> Result<PathBuf> {
        match self.state_dir.as_deref() {
            Some(path) => resolve_path(path),
            None => resolve_path(&cli_home()?.to_string_lossy()),
        }
    }

    fn task_root(&self) -> Result<PathBuf> {
        Ok(self.resolve_state_dir()?.join("tasks"))
    }
}

#[derive(Debug, Parser)]
#[command(name = "dtscli", version, about = ABOUT)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
#[allow(clippy::large_enum_variant)]
enum Commands {
    /// Manage dtscli defaults.
    Config(ConfigCommand),
    /// Create and start a DTS task.
    Create(CreateArgs),
    /// Start a stopped DTS task or rerun a standalone check.
    Start(StartArgs),
    /// List local DTS tasks.
    List,
    /// Print or follow task logs.
    Logs(LogsArgs),
    /// Show task details and the latest standalone check result.
    Show(ShowArgs),
    /// Stop a running task.
    Stop(StopArgs),
    /// Delete a stopped task record and local task files.
    Delete(DeleteArgs),
    /// Generate shell completion scripts.
    Completion(CompletionArgs),
    /// Print version information.
    Version,
    #[command(hide = true)]
    RunCheck { run_dir: PathBuf, engine: PathBuf },
}

#[derive(Debug, Args)]
#[command(after_help = CONFIG_AFTER_HELP)]
struct ConfigCommand {
    #[command(subcommand)]
    command: ConfigSubcommand,
}

#[derive(Debug, Subcommand)]
enum ConfigSubcommand {
    /// Show current dtscli defaults.
    Get,
    /// Set dtscli defaults.
    Set(ConfigSetArgs),
}

#[derive(Debug, Args)]
struct ConfigSetArgs {
    #[arg(
        long,
        help = "Workspace directory containing dt-main and dtscli binaries. Relative paths are resolved from the current directory."
    )]
    workspace: Option<String>,
    #[arg(
        long = "log-dir",
        help = "Base directory for runtime logs of generated migration tasks. Relative paths are resolved under workspace."
    )]
    log_dir: Option<String>,
    #[arg(
        long,
        value_parser = clap::builder::NonEmptyStringValueParser::new(),
        help = "Base directory for saved task records and standalone check runs under tasks/. Defaults to APE_DTS_HOME or $HOME/.ape-dts. Relative paths are resolved from the current directory. Switching away from a directory containing tasks requires confirmation."
    )]
    state_dir: Option<String>,
}

#[derive(Debug, Args, Clone, Default)]
#[command(after_help = CREATE_AFTER_HELP)]
struct CreateArgs {
    #[arg(
        long = "name",
        help = "Required. Task id written to [global].task_id; also used by list/logs/stop. Format: ASCII letter/digit first, then letters/digits/._-, max 128 bytes."
    )]
    task_name: String,
    #[arg(
        short = 'f',
        long = "file",
        value_name = "PATH",
        conflicts_with_all = [
            "mode",
            "preflight",
            "source_url",
            "target_url",
            "source_db",
            "target_db",
            "source_user",
            "source_password",
            "target_user",
            "target_password",
            "filter_do",
            "filter_ignore",
            "do_events",
            "mysql_server_id",
            "pg_slot_name",
            "from_task"
        ],
        help = "Optional. Import a task INI. Standalone check mode is detected automatically. --name is still required for local task tracking."
    )]
    file: Option<String>,
    #[arg(
        long,
        requires = "mode",
        conflicts_with_all = [
            "preflight", "source_url", "target_url", "source_db", "target_db",
            "source_user", "source_password", "target_user", "target_password",
            "filter_do", "filter_ignore", "do_events", "mysql_server_id", "pg_slot_name"
        ],
        help = "Create a task from an existing task configuration using the specified --name, --mode, and optional --set overrides."
    )]
    from_task: Option<String>,
    #[arg(
        long,
        required_unless_present = "file",
        value_enum,
        help = "Required unless --file is provided. Migration or standalone check mode."
    )]
    mode: Option<Mode>,
    #[arg(
        long,
        help = "Optional. Run preflight checks for the selected mode without starting the task."
    )]
    preflight: bool,
    #[arg(
        long = "source",
        required_unless_present_any = ["file", "from_task"],
        help = "Required for direct connections. Source database URL. Must include a supported scheme prefix: mysql://, postgres://, postgresql://, pg://, mongodb://, mongo://, mongodb+srv://, redis://, rediss://, or mssql:// / sqlserver:// (check only). PostgreSQL URLs must include a database when --source-db is omitted."
    )]
    source_url: Option<String>,
    #[arg(
        long = "target",
        required_unless_present_any = ["file", "from_task"],
        help = "Required for direct connections. Target database URL. Must include a supported scheme prefix. PostgreSQL URLs must include a database when --target-db is omitted. Source and target must use the same engine."
    )]
    target_url: Option<String>,
    #[arg(
        long = "source-db",
        value_enum,
        help = "Optional. Source engine override when URL scheme is ambiguous. Usually inferred from --source."
    )]
    source_db: Option<DbType>,
    #[arg(
        long = "target-db",
        value_enum,
        help = "Optional. Target engine override when URL scheme is ambiguous. Usually inferred from --target."
    )]
    target_db: Option<DbType>,
    #[arg(
        long = "source-user",
        help = "Optional. Source username when it is not embedded in --source."
    )]
    source_user: Option<String>,
    #[arg(
        long = "source-password",
        help = "Optional. Source password when it is not embedded in --source."
    )]
    source_password: Option<String>,
    #[arg(
        long = "target-user",
        help = "Optional. Target username when it is not embedded in --target."
    )]
    target_user: Option<String>,
    #[arg(
        long = "target-password",
        help = "Optional. Target password when it is not embedded in --target."
    )]
    target_password: Option<String>,
    #[arg(
        long = "do",
        value_name = "EXPRESSIONS",
        help = "Optional. Databases/schemas or tables/collections to include, comma-separated. Use db or db.table expressions, or db.schema.table for SQL Server."
    )]
    filter_do: Option<String>,
    #[arg(
        long = "ignore",
        value_name = "EXPRESSIONS",
        help = "Optional. Databases/schemas or tables/collections to exclude, comma-separated. Use db or db.table expressions, or db.schema.table for SQL Server. Exclude rules take precedence over include rules."
    )]
    filter_ignore: Option<String>,
    #[arg(
        long = "do-events",
        help = "Optional. CDC events to include, comma-separated. Typical values: insert,update,delete."
    )]
    do_events: Option<String>,
    #[arg(
        long = "mysql-server-id",
        help = "Optional for MySQL CDC. Replication server_id. If omitted, dtscli generates a random value in 10001..=4294836224."
    )]
    mysql_server_id: Option<String>,
    #[arg(
        long = "pg-slot-name",
        help = "Optional for PostgreSQL CDC. Logical replication slot name. If omitted, dtscli derives a valid slot name from --name."
    )]
    pg_slot_name: Option<String>,
    #[arg(
        long = "dry-run",
        help = "Optional. Preview task_config.ini without creating task files or starting dt-main. Check and derived task previews redact credentials."
    )]
    dry_run: bool,
    #[arg(
        long = "set",
        help = "Optional. Override generated or standalone check config with section.key=value. Can be repeated, for example --set parallelizer.parallel_size=8."
    )]
    set: Vec<String>,
}

#[derive(Debug, Args)]
struct LogsArgs {
    #[arg(value_name = "task_name")]
    task_name: String,
    #[arg(short = 'f', long = "follow")]
    follow: bool,
    #[arg(short = 'n', long = "lines", default_value_t = 100)]
    lines: usize,
    #[arg(
        long = "file",
        help = "Optional. Log file to read: default, monitor, commit, position, finished, stdout, stderr. If omitted, dtscli picks default.log when present, otherwise stderr/stdout for startup failures."
    )]
    file: Option<String>,
}

#[derive(Debug, Args)]
struct StartArgs {
    #[arg(value_name = "task_name")]
    task_name: String,
}

#[derive(Debug, Args)]
struct ShowArgs {
    #[arg(value_name = "task_name")]
    task_name: String,
}

#[derive(Debug, Args)]
struct StopArgs {
    #[arg(value_name = "task_name")]
    task_name: String,
    #[arg(long = "timeout", default_value_t = 10)]
    timeout_secs: u64,
    #[arg(long = "force")]
    force: bool,
}

#[derive(Debug, Args)]
struct DeleteArgs {
    #[arg(value_name = "task_name")]
    task_name: String,
    #[arg(
        long = "force",
        help = "Stop the task first if it is still running, then delete local task files."
    )]
    force: bool,
}

#[derive(Debug, Args)]
struct CompletionArgs {
    #[command(subcommand)]
    shell: CompletionShell,
}

#[derive(Debug, Clone, Copy, Subcommand)]
enum CompletionShell {
    /// Generate the autocompletion script for the bash shell.
    #[command(after_help = BASH_COMPLETION_AFTER_HELP)]
    Bash,
    /// Generate the autocompletion script for the fish shell.
    #[command(after_help = FISH_COMPLETION_AFTER_HELP)]
    Fish,
    /// Generate the autocompletion script for the zsh shell.
    #[command(after_help = ZSH_COMPLETION_AFTER_HELP)]
    Zsh,
}

fn handle_config(command: ConfigCommand) -> Result<()> {
    match command.command {
        ConfigSubcommand::Get => print_cli_config(load_cli_config()?),
        ConfigSubcommand::Set(args) => {
            let mut cfg = load_cli_config()?;
            if let Some(workspace) = args.workspace {
                cfg.workspace = workspace;
            }
            if let Some(log_dir) = args.log_dir {
                cfg.log_dir = log_dir;
            }
            if let Some(state_dir) = args.state_dir {
                let state_dir = resolve_path(&state_dir)?;
                if !confirm_state_dir_switch(&cfg.resolve_state_dir()?, &state_dir)? {
                    println!("state directory switch cancelled");
                    return Ok(());
                }
                cfg.state_dir = Some(state_dir.display().to_string());
            }
            save_cli_config(&cfg)?;
            warn_if_workspace_binaries_missing(&cfg);
            print_cli_config(cfg)
        }
    }
}

fn confirm_state_dir_switch(current: &Path, next: &Path) -> Result<bool> {
    if current == next
        || current
            .canonicalize()
            .ok()
            .zip(next.canonicalize().ok())
            .is_some_and(|(current, next)| current == next)
    {
        return Ok(true);
    }

    let count = task_handler::count_tasks(&current.join("tasks"))?;
    if count == 0 {
        return Ok(true);
    }

    println!(
        "The current state directory ({}) contains {count} task(s). Switching to {} will hide those tasks from dtscli. Their files will remain in the current directory.",
        current.display(),
        next.display()
    );
    task_handler::confirm(
        "confirm",
        "type 'confirm' to switch state directories: ",
        &mut io::stdin().lock(),
        &mut io::stdout().lock(),
    )
}

fn print_cli_config(mut cfg: CliConfig) -> Result<()> {
    cfg.state_dir = Some(cfg.resolve_state_dir()?.display().to_string());
    let output = serde_json::to_string_pretty(&cfg).context(DtError::InvariantViolated(
        "Failed to serialize dtscli configuration".to_string(),
    ))?;
    println!("{output}");
    Ok(())
}

fn handle_completion(args: CompletionArgs) {
    let mut command = Cli::command();
    match args.shell {
        CompletionShell::Bash => {
            generate(
                clap_complete::Shell::Bash,
                &mut command,
                APP_NAME,
                &mut io::stdout(),
            );
        }
        CompletionShell::Fish => {
            generate(
                clap_complete::Shell::Fish,
                &mut command,
                APP_NAME,
                &mut io::stdout(),
            );
        }
        CompletionShell::Zsh => {
            generate(
                clap_complete::Shell::Zsh,
                &mut command,
                APP_NAME,
                &mut io::stdout(),
            );
        }
    }
}

fn load_cli_config() -> Result<CliConfig> {
    let path = cli_config_path()?;
    if !path.exists() {
        return Ok(CliConfig::default_effective());
    }
    let content =
        fs::read_to_string(&path).context(format!("failed to read {}", path.display()))?;
    serde_json::from_str(&content)
        .with_context(|| {
            DtError::InvalidConfig(format!(
                "Failed to parse dtscli configuration [{}]",
                path.display()
            ))
        })
        .stage(Stage::Bootstrap)
}

fn save_cli_config(cfg: &CliConfig) -> Result<()> {
    let path = cli_config_path()?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;
    }
    let content = serde_json::to_string_pretty(cfg).context(DtError::InvariantViolated(
        "Failed to serialize dtscli configuration".to_string(),
    ))?;
    fs::write(&path, content).context(format!("failed to write {}", path.display()))?;
    Ok(())
}

fn cli_home() -> Result<PathBuf> {
    if let Ok(home) = env::var("APE_DTS_HOME") {
        return Ok(PathBuf::from(home));
    }
    let home = env::var("HOME")
        .context(DtError::InvalidConfig(
            "HOME is not set and APE_DTS_HOME is not configured".to_string(),
        ))
        .stage(Stage::Bootstrap)?;
    Ok(PathBuf::from(home).join(".ape-dts"))
}

fn cli_config_path() -> Result<PathBuf> {
    Ok(cli_home()?.join("config.json"))
}

fn resolve_workspace(cfg: &CliConfig) -> Result<PathBuf> {
    resolve_path(&cfg.workspace)
}

fn resolve_path(path: &str) -> Result<PathBuf> {
    let raw = PathBuf::from(path);
    if raw.is_absolute() {
        Ok(clean_path(raw))
    } else {
        let current_dir =
            env::current_dir().context("failed to determine the current working directory")?;
        Ok(clean_path(current_dir.join(raw)))
    }
}

fn resolve_workspace_path(workspace: &Path, path: &str) -> PathBuf {
    let raw = PathBuf::from(path);
    if raw.is_absolute() {
        clean_path(raw)
    } else {
        clean_path(workspace.join(raw))
    }
}

fn clean_path(path: PathBuf) -> PathBuf {
    let mut cleaned = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                cleaned.pop();
            }
            _ => cleaned.push(component.as_os_str()),
        }
    }
    cleaned
}

#[derive(Debug)]
struct WorkspaceBinaries {
    cli: Option<PathBuf>,
    dt_main: Option<PathBuf>,
}

fn resolve_workspace_binaries(workspace: &Path) -> WorkspaceBinaries {
    WorkspaceBinaries {
        cli: find_workspace_binary(workspace, &["dtscli"]),
        dt_main: find_workspace_binary(workspace, &["dt-main"]),
    }
}

fn find_workspace_binary(workspace: &Path, names: &[&str]) -> Option<PathBuf> {
    for dir in [workspace.to_path_buf(), workspace.join("bin")] {
        for name in names {
            let path = dir.join(name);
            if path.is_file() {
                return Some(path);
            }
        }
    }
    None
}

fn command_should_warn_workspace_binaries(command: &Commands) -> bool {
    matches!(command, Commands::Create(_) | Commands::Start(_))
}

fn warn_if_workspace_binaries_missing_from_config() {
    match load_cli_config() {
        Ok(cfg) => warn_if_workspace_binaries_missing(&cfg),
        Err(err) => eprintln!("warning: failed to read dtscli config: {err}"),
    }
}

fn warn_if_workspace_binaries_missing(cfg: &CliConfig) {
    match resolve_workspace(cfg) {
        Ok(workspace) => {
            let binaries = resolve_workspace_binaries(&workspace);
            if binaries.cli.is_none() {
                eprintln!(
                    "warning: dtscli binary not found under workspace {}; expected ./dtscli or ./bin/dtscli",
                    workspace.display()
                );
            }
            if binaries.dt_main.is_none() {
                eprintln!(
                    "warning: dt-main binary not found under workspace {}; create/start commands will fail until ./dt-main or ./bin/dt-main exists",
                    workspace.display()
                );
            }
        }
        Err(err) => eprintln!("warning: failed to resolve workspace: {err}"),
    }
}

fn resolve_dt_main(cfg: &CliConfig) -> Result<PathBuf> {
    let workspace = resolve_workspace(cfg)?;
    if let Some(dt_main) = resolve_workspace_binaries(&workspace).dt_main {
        return Ok(dt_main);
    }
    bail!(DtError::MissingConfig(format!(
        "dt-main was not found under workspace [{}]",
        workspace.display()
    )))
}

fn dt_main_version(dt_main: &Path) -> Result<String> {
    let output = Command::new(dt_main)
        .arg("--version")
        .output()
        .context(format!("failed to run '{} --version'", dt_main.display()))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!(DtError::WorkerFailed(format!(
            "dt-main --version failed: {}",
            stderr.trim()
        )));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let version = stdout
        .trim()
        .strip_prefix("dt-main")
        .unwrap_or(stdout.trim())
        .trim();
    if version.is_empty() {
        bail!(DtError::InvariantViolated(
            "dt-main returned an empty version".to_string()
        ));
    }
    Ok(version.to_string())
}

fn warn_if_dt_main_version_unsupported(dt_main: &Path) {
    match dt_main_version(dt_main) {
        Ok(version) => warn_if_dt_main_version_unsupported_value(&version, dt_main),
        Err(err) => eprintln!(
            "warning: failed to check dt-main version at {}: {err}",
            dt_main.display()
        ),
    }
}

fn warn_if_dt_main_version_unsupported_value(version: &str, dt_main: &Path) {
    match version_is_less_than_required(version, REQUIRED_DTS_VERSION) {
        Some(true) => eprintln!(
            "warning: dt-main version {version} at {} is lower than required {REQUIRED_DTS_VERSION}",
            dt_main.display()
        ),
        Some(false) => {}
        None => eprintln!(
            "warning: failed to compare dt-main version {version} with required {REQUIRED_DTS_VERSION}"
        ),
    }
}

fn version_is_less_than_required(version: &str, required: &str) -> Option<bool> {
    Some(parse_version(version)? < parse_version(required)?)
}

fn parse_version(version: &str) -> Option<[u64; 3]> {
    let mut parsed = [0_u64; 3];
    let mut saw_part = false;
    for (index, part) in version
        .trim()
        .trim_start_matches('v')
        .split('.')
        .take(3)
        .enumerate()
    {
        let digits: String = part.chars().take_while(|ch| ch.is_ascii_digit()).collect();
        if digits.is_empty() {
            return None;
        }
        parsed[index] = digits.parse().ok()?;
        saw_part = true;
    }
    saw_part.then_some(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_args_accept_task_name() {
        let cli = Cli::try_parse_from([APP_NAME, "start", "order_sync"]).unwrap();
        let Commands::Start(args) = cli.command else {
            panic!("expected start command");
        };
        assert_eq!(args.task_name, "order_sync");
    }

    #[test]
    fn clap_errors_do_not_start_with_error_prefix() {
        let err = Cli::try_parse_from([APP_NAME, "logs"]).unwrap_err();
        let message = clap_message(&err);
        assert!(!message.starts_with("error:"));
        assert!(message.contains("the following required arguments were not provided"));
    }

    #[test]
    fn non_missing_clap_errors_keep_error_prefix() {
        let err = Cli::try_parse_from([APP_NAME, "unknown"]).unwrap_err();
        assert!(err.to_string().starts_with("error:"));
    }

    #[test]
    fn completion_help_is_specific_to_each_shell() {
        let bash_help = Cli::try_parse_from([APP_NAME, "completion", "bash", "--help"])
            .unwrap_err()
            .to_string();
        assert!(bash_help.contains("source <(dtscli completion bash)"));
        assert!(!bash_help.contains("dtscli completion fish | source"));

        let fish_help = Cli::try_parse_from([APP_NAME, "completion", "fish", "--help"])
            .unwrap_err()
            .to_string();
        assert!(fish_help.contains("dtscli completion fish | source"));
        assert!(!fish_help.contains("source <(dtscli completion zsh)"));

        let zsh_help = Cli::try_parse_from([APP_NAME, "completion", "zsh", "--help"])
            .unwrap_err()
            .to_string();
        assert!(zsh_help.contains("source <(dtscli completion zsh)"));
        assert!(!zsh_help.contains("autoload -Uz compinit"));
    }

    #[test]
    fn create_args_accept_only_combined_filter_flags() {
        let cli = Cli::try_parse_from([
            APP_NAME,
            "create",
            "--name",
            "order_sync",
            "--mode",
            "snapshot",
            "--source",
            "mysql://src:3306",
            "--target",
            "mysql://dst:3307",
            "--do",
            "test_db,`heh.e`.`ta,ble`",
            "--ignore",
            "test_db.tmp_*",
        ])
        .unwrap();

        let Commands::Create(args) = cli.command else {
            panic!("expected create command");
        };
        assert_eq!(args.filter_do.as_deref(), Some("test_db,`heh.e`.`ta,ble`"));
        assert_eq!(args.filter_ignore.as_deref(), Some("test_db.tmp_*"));

        for flag in ["--do-dbs", "--do-tbs", "--ignore-dbs", "--ignore-tbs"] {
            let err = Cli::try_parse_from([
                APP_NAME,
                "create",
                "--name",
                "order_sync",
                "--mode",
                "snapshot",
                "--source",
                "mysql://src:3306",
                "--target",
                "mysql://dst:3307",
                flag,
                "test_db",
            ])
            .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::UnknownArgument);
        }
    }

    #[test]
    fn create_args_accept_file_without_generated_config_flags() {
        let cli = Cli::try_parse_from([
            APP_NAME,
            "create",
            "--name",
            "order_sync",
            "--file",
            "task.ini",
        ])
        .unwrap();

        let Commands::Create(args) = cli.command else {
            panic!("expected create command");
        };
        assert_eq!(args.task_name, "order_sync");
        assert_eq!(args.file.as_deref(), Some("task.ini"));
        assert!(args.mode.is_none());
        assert!(args.source_url.is_none());
        assert!(args.target_url.is_none());
    }

    #[test]
    fn create_file_conflicts_with_generated_config_flags() {
        for args in [
            vec!["--mode", "snapshot"],
            vec!["--source", "mysql://src:3306"],
            vec!["--do", "test_db"],
            vec!["--from-task", "another_task"],
            vec!["--preflight"],
        ] {
            let err = Cli::try_parse_from(
                [
                    APP_NAME,
                    "create",
                    "--name",
                    "order_sync",
                    "--file",
                    "task.ini",
                ]
                .into_iter()
                .chain(args),
            )
            .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ArgumentConflict);
        }
    }

    #[test]
    fn cli_config_ignores_legacy_dt_main_field() {
        let cfg: CliConfig = serde_json::from_str(
            r#"{
                "workspace": "/tmp/ape-dts",
                "log_dir": "./logs",
                "dt_main": "/tmp/ape-dts/dt-main"
            }"#,
        )
        .unwrap();

        assert_eq!(cfg.workspace, "/tmp/ape-dts");
        assert_eq!(cfg.log_dir, "./logs");
        assert_eq!(cfg.state_dir, None);
    }

    #[test]
    fn finds_workspace_binaries_in_root_or_bin_dir() {
        let root = env::temp_dir().join(format!("dtscli-test-{}", task_handler::unix_nanos()));
        let bin = root.join("bin");
        fs::create_dir_all(&bin).unwrap();
        fs::write(root.join("dt-main"), "").unwrap();
        fs::write(bin.join("dtscli"), "").unwrap();

        let binaries = resolve_workspace_binaries(&root);
        assert_eq!(binaries.dt_main.unwrap(), root.join("dt-main"));
        assert_eq!(binaries.cli.unwrap(), bin.join("dtscli"));

        fs::remove_dir_all(root).unwrap();
    }
}
