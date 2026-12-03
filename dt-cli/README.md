# dtscli

`dtscli` is a local command-line helper for creating and managing ApeCloud DTS tasks.
It generates `task_config.ini` files, starts `dt-main`, records local task metadata,
and provides simple commands for task listing, logs, stop, delete, and version checks.

## Installation

The installer installs the `dtscli` binary into `INSTALL_DIR` (`$HOME/.local/bin` by default).
It first looks for `./dtscli` in the current directory. If it is not present, pass the binary path explicitly:

```sh
sh scripts/install.sh /path/to/dtscli
```

After installation, make sure the install directory is in `PATH`.

The installer does not install shell completions automatically. Generate them on demand:

```sh
dtscli completion bash
dtscli completion fish
dtscli completion zsh
```

Enable Bash completion for the current shell:

```sh
source <(dtscli completion bash)
```

Install Bash completion permanently on macOS:

```sh
dtscli completion bash > "$(brew --prefix)/etc/bash_completion.d/dtscli"
```

Enable Fish completion for the current shell:

```fish
dtscli completion fish | source
```

Install Fish completion permanently:

```fish
dtscli completion fish > "$HOME/.config/fish/completions/dtscli.fish"
```

Enable Zsh completion for the current shell:

```zsh
source <(dtscli completion zsh)
```

Install Zsh completion permanently on macOS:

```zsh
dtscli completion zsh > "$(brew --prefix)/share/zsh/site-functions/_dtscli"
```

## Workspace

`dtscli` starts `dt-main` from a configured workspace. The workspace should contain:

```text
dt-main
dtscli
log4rs.yaml
```

Configure it with:

```sh
dtscli config set --workspace /path/to/ape-dts-release
```

Show the current config:

```sh
dtscli config get
```

Set the directory that holds task records and check runs:

```sh
dtscli config set --state-dir /path/to/dts-state
dtscli config get
```

`config get` displays the effective `state_dir`. Task records are stored in
`<state_dir>/tasks/<name>/`. The default state directory is `$HOME/.ape-dts`,
or `$APE_DTS_HOME` when set. An explicit `--state-dir` overrides that default.
Relative state paths passed to `config set` are resolved from the current directory.

The CLI reads `config.json` from `$APE_DTS_HOME` or `$HOME/.ape-dts`. Changing
`state_dir` switches the task directory used by CLI commands. Existing task
records and runs stay in their original directory. To manage them again,
point `state_dir` back to that directory's state root.

## Create a Task

Create and start a task with:

```sh
dtscli create \
  --name order_sync \
  --mode snapshot \
  --source mysql://user:password@127.0.0.1:3306 \
  --target mysql://user:password@127.0.0.1:3307 \
  --do test_db.*
```

Supported modes:

- `struct`
- `snapshot`
- `cdc`
- `struct-check`
- `snapshot-check`

Use `--preflight` to run checks for the selected mode without starting the task:

```sh
dtscli create \
  --name order_struct_preflight \
  --mode struct \
  --preflight \
  --source mysql://user:password@127.0.0.1:3306 \
  --target mysql://user:password@127.0.0.1:3307 \
  --do test_db.*
```

Preflight runs in the foreground, streams output until the process finishes, and
does not create persistent CLI task metadata. Press `Ctrl-C` to stop it.

Preflight generates mode-specific checks:

- `struct`: `do_struct_init=true`, `do_cdc=false`
- `snapshot`: `do_struct_init=false`, `do_cdc=false` (`do_cdc=true` for Redis because snapshot uses PSYNC)
- `cdc`: `do_struct_init=false`, `do_cdc=true`

Supported database URL schemes:

- `mysql://`
- `postgres://`, `postgresql://`, `pg://`
- `mongodb://`, `mongo://`, `mongodb+srv://`
- `redis://`, `rediss://`

Use `--do` and `--ignore` to filter databases/schemas or tables/collections.
Separate expressions with commas. Use `db` for a database/schema and `db.table`
for a table/collection. SQL Server also accepts `db.schema.table`.

```sh
dtscli create ... \
  --do 'test_db,test_db.orders,`heh.e`.`ta,ble`' \
  --ignore 'test_db.tmp_*'
```

Quote the shell argument when escaped identifiers contain backticks or commas.
The generated config keeps escaped expressions intact, for example:

```ini
do_dbs=test_db
do_tbs=test_db.orders,`heh.e`.`ta,ble`
ignore_tbs=test_db.tmp_*
```

Use `--dry-run` to print the generated `task_config.ini` without creating files or starting `dt-main`:

```sh
dtscli create ... --dry-run
```

Use `--set section.key=value` to override generated config values:

```sh
dtscli create ... \
  --set parallelizer.parallel_size=8 \
  --set pipeline.buffer_size=64000
```

Start `dt-main` with an existing `task_config.ini`:

```sh
dtscli create --name order_from_file --file ./task_config.ini
```

`--name` is still required for local task tracking. Configuration-generation
options such as `--mode`, `--source`, `--target`, and `--do` cannot be
combined with `--file`. Only a standalone check INI supports `--set` on import.

## Create from an Existing Task

```sh
dtscli create --name order_snapshot_copy --mode snapshot --from-task order_sync \
  --set pipeline.buffer_size=32000
```

`--from-task` works with all CLI task modes and copies the source task's saved INI
without editing it. `--name` sets the new task ID, `--mode` selects its execution
mode, and `--set` applies explicit changes. A mode change adjusts the execution
settings specific to that mode. Managed logs use the new task name or run ID.
Use `--dry-run` to preview the new configuration with credentials redacted.

When running a derived CDC task alongside its source task, set a distinct MySQL
server ID or PostgreSQL slot name with `--set` as appropriate for the source.

## Standalone Checks

Use `struct-check` for database structure or `snapshot-check` for data. Both
generate `[sinker].sink_type=check` and use the engine's standalone checker.
MySQL, PostgreSQL, MongoDB and SQL Server support both modes. Redis supports
snapshot checks. Use the same engine on both sides.

Create and run a named check using one of these input methods.

```sh
dtscli create --name orders_schema_check --mode struct-check \
  --source 'mysql://source:3306' --target 'mysql://target:3306' --do 'shop.*'

dtscli create --name orders_data_check --mode snapshot-check \
  --from-task orders_cdc --set checker.sample_percent=25

dtscli create --name orders_custom_check --file ./check.ini
```

Direct connections accept the source and target authentication flags and
`--do` / `--ignore`. File imports select the check mode from
`[extractor].extract_type` and `[sinker].sink_type`.

A check derived from a migration starts fresh with its connection, filter, and
routing settings. If the migration uses a Lua processor, supply an explicit
standalone check INI with `--file`. Snapshot checks derived from running CDC
can report temporary differences due to replication lag.

Use `--set` to adjust standalone settings while keeping the selected mode. Use
`--dry-run` to preview the effective INI with credentials redacted.

```sh
dtscli list
dtscli show orders_data_check
dtscli start orders_data_check
dtscli show orders_data_check
```

Each start uses the saved INI and writes a separate run under
`<state_dir>/tasks/<name>/runs/<run-id>/`.
The CLI manages the runtime and checker output paths for that run, including
for imported INIs. `logs` reads the latest run's engine output. `stop` stops
the running check.
Run task commands for the same name sequentially. Concurrent starts can launch
multiple runs, and `list` and `show` follow the last run registered.

`list` and `show` report the latest run's status. `Completed` means the engine
exited successfully and produced a readable summary. It can include differences
or skipped items. An abnormal exit or missing or invalid summary yields
`Failed`. An interrupted run ended by `stop` yields `Stopped`. Once the run
completes, `show` displays its summary counts and the paths of available
difference logs. The engine writes the detailed records in JSON Lines format.

## Manage Tasks

List local tasks:

```sh
dtscli list
```

Show task metadata:

```sh
dtscli show order_sync
```

Print task logs:

```sh
dtscli logs order_sync
dtscli logs order_sync --follow
dtscli logs order_sync --file stderr
```

Start a stopped task with its recorded config file:

```sh
dtscli start order_sync
```

Stop a running task:

```sh
dtscli stop order_sync
```

Delete a stopped task record and local task files:

```sh
dtscli delete order_sync
```

Enter the task name when prompted to confirm deletion.

Use `--force` to stop a running task before deletion:

```sh
dtscli delete order_sync --force
```

## Version

Print the CLI version, configured workspace, detected binaries, and `dt-main` version:

```sh
dtscli version
```

If the detected `dt-main` version is lower than the required ApeCloud DTS version,
`dtscli` prints a warning but does not block execution.
