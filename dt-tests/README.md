# ApeDTS integration tests

[中文](README_ZH.md) · [Commands](#commands) · [Run directories](#run-directories) · [Custom suites](#custom-suites) · [Legacy](#legacy)

## Quick start

Start at the repository root with Python 3.10+, Make, venv and pip (or uv).
Database tests also require Docker Compose v2, the [repository Rust toolchain](../rust-toolchain.toml)
and cargo-nextest. Help only needs the Python standard library.

This example runs the standalone Redis 7.0 suite. Check that host ports 6380 and 6390 are free.

```bash
cd dt-tests/scripts
python3 integration_test.py help
make install
source .venv/bin/activate
make check

python integration_test.py list-runners --json
python integration_test.py list-suites redis_to_redis
python integration_test.py run redis_to_redis --suite redis_7_0_to_redis_7_0 --run-dir demo
python integration_test.py ci-summary redis_to_redis --suite redis_7_0_to_redis_7_0 --run-dir demo
```

`make install` creates `dt-tests/scripts/.venv` and installs dependencies. `make check` verifies
Python, dependencies and all configurations. `make test` runs only the Python unit tests.
The remaining Python examples assume an activated virtual environment in `dt-tests/scripts/`.

A **runner** executes its **suites** serially by default. Each suite selects a topology, a version for each
cluster and nextest filters. Omitting `--suite` runs all enabled suites in that runner.
For example, `python integration_test.py run mock_test_mysql` tests MySQL 5.7 and then 8.0.

## Commands

Use `python integration_test.py COMMAND [RUNNER ...] [OPTIONS]`. You can also specify a runner
with `--runner NAME`. Use `--suite` to narrow a single runner. See `help COMMAND` or
`COMMAND --help` for examples.

| Command | What it does |
| --- | --- |
| `help [COMMAND]` | Show all commands or the usage, options and examples for one command. |
| `list-runners` | List runners with enabled tests, their suites and filters. Add `--json` for an array of names. |
| `list-suites RUNNER` | List runnable suites in a runner. Supports `--json`. |
| `list [RUNNER]` | List all runners and descriptions. Select a runner to inspect topologies, ports, TLS and links, including disabled and environment-only suites. |
| `filter RUNNER` | Print the selected nextest filters joined by OR without compiling. |
| `list-cases RUNNER` | List matching Rust tests with nextest. May compile the binary. Starts no services. |
| `validate [RUNNER]` | Check Compose and task rendering in memory. Defaults to all configured suites. |
| `render` | Print one Compose document to stdout. Select by runner, suite name or `--topo`. |
| `generate [RUNNER]` | Write Compose and task INIs without starting Docker. Defaults to all environments and skips service-free suites. |
| `run RUNNER ...` | Generate, start, wait, test and clean up each suite. `run all` selects every enabled suite. |
| `up RUNNER` | Generate and start one suite. Wait for readiness and leave services running. |
| `wait RUNNER` | Recheck service health and initialization. |
| `test RUNNER` | Test a running suite using saved INIs. Leave services running. |
| `logs RUNNER` | Print and save container logs. `--log-tail` defaults to 200 lines per service. |
| `down RUNNER` | Run `docker compose down -v` on a saved project. Remove containers, the network and volumes while keeping the run directory. |
| `ci-matrix` | Print the GitHub Actions runner matrix as JSON. |
| `ci-summary --run-dir ID` | Print a Markdown results table for each runner. Select the same runner and suite as the run to avoid missing entries. |

### Preview and generate files

Several suites can share a topology. Use `--topo` to look up a topology explicitly and
`--suite` to resolve ambiguity. Use `render` to inspect the document. Use `generate` to
create a runnable file with bind mounts adjusted for its output directory.

```bash
python integration_test.py help render
python integration_test.py list redis_to_redis --suite redis_7_0_to_redis_7_0
python integration_test.py render --topo pg_star
python integration_test.py render redis_4_0_to_redis_7_0
python integration_test.py generate redis_to_redis --suite redis_7_0_to_redis_7_0 --run-dir preview
docker compose -f ../runs/preview/redis_to_redis/redis_7_0_to_redis_7_0/docker-compose.yml config --quiet
```

### Debug a running suite

Use the same runner, suite and run ID throughout. `up` already waits for readiness
(default 120 seconds). Use `wait` to check again. Run `down` even after a failed start.
If Redis Cluster nodes cannot reach the host, set `DT_IT_HOST_IP` to a host IPv4 address
reachable from the containers before startup.

```bash
runner=redis_to_redis
suite=redis_7_0_to_redis_7_0
python integration_test.py up "$runner" --suite "$suite" --run-dir debug --timeout 180
python integration_test.py wait "$runner" --suite "$suite" --run-dir debug
python integration_test.py test "$runner" --suite "$suite" --run-dir debug --show-test-output
python integration_test.py logs "$runner" --suite "$suite" --run-dir debug --log-tail 50
python integration_test.py down "$runner" --suite "$suite" --run-dir debug
```

To run one Rust test, use this command after `up` and before `down`.
`run` and `test` set `APE_DTS_INTEGRATION_TEST_RUN_DIR` automatically. When invoking Cargo
directly, set it to the **absolute directory of one suite**.

```bash
APE_DTS_INTEGRATION_TEST_RUN_DIR="$(cd .. && pwd)/runs/debug/redis_to_redis/redis_7_0_to_redis_7_0" \
  cargo test -p dt-tests --test integration_test -- \
  --exact redis_to_redis::cdc_7_0_tests::test::cdc_basic_test --nocapture
```

- `run --keep-docker` preserves one suite for inspection. Retry with `test` and finish with `down`.
- `run --keep-going` continues after a failure and returns a failing exit status. Cleanup failure always stops the run to avoid port conflicts.
- Both `run` and `test` support `--no-fail-fast` to finish the current suite and `--show-test-output` to include output from passing tests.

`run` and `test` print a final table even on failure. Each row shows the suite, result, duration,
description and reason for failure or skipping. Failures identify setup, container startup, tests
or cleanup. If cleanup also fails, the table shows both errors. See the logs below for details.
Set `NO_COLOR=1` to disable colors in terminals and GitHub Actions.

The machine resource table covers the entire `run` or `test` command, including any container
startup and cleanup. A background thread samples the host every 5 seconds and once at the end.
Average, P80 and P95 are weighted by interval duration. For example, CPU P95 of 82% means CPU
usage was at or below 82% for at least 95% of the sampled time. Peak is the highest observed
value. Short spikes can be missed. Disk space refers to the filesystem containing `dt-tests`.
Disk and network I/O totals include other host activity. Missing metrics do not fail tests.

`run`, `up` and `down` retry failed startup or cleanup up to three times after the first attempt,
waiting 1, 2 and 3 seconds. The readiness timeout (`--timeout`, default 120 seconds) applies to each
startup attempt. These retries do not rerun tests.

## Run directories

Git ignores `dt-tests/runs/`. Pass only the directory name to `--run-dir`.
Start with a letter or digit. Underscores, dots and hyphens are also allowed after the first character.
`generate`, `up` and `run` default to a timestamp. When reusing an environment, omit the ID only
if exactly one saved project matches.

`resources.json` (summary) and `resources.csv` (samples) live in `dt-tests/runs/<run-id>/<runner>/`.
One command spanning multiple runners saves a single pair under `dt-tests/runs/<run-id>/`.
GitHub Actions uploads both in each runner's results artifact and shows host usage after its suite table.

The quick start produces the following layout. One case is shown. Files appear as their respective steps run.

```text
dt-tests/runs/demo/redis_to_redis/redis_7_0_to_redis_7_0/
├── docker-compose.yml
├── tasks/redis_to_redis/cdc/7_0/basic_test/task_config.ini
├── tmp/<pid>/redis_to_redis/cdc/7_0/basic_test/task_config.ini
├── logs/
│   ├── suite.log
│   ├── compose.log
│   ├── nextest.log
│   └── docker.log
└── results/summary.json
```

| Path | When and how it is used |
| --- | --- |
| `docker-compose.yml` | Written by `generate`, `up` or `run`. Keep it in place so relative mounts point to [docker/](docker/). |
| `tasks/` | Mirrors paths under [tests/](tests/). Includes `task_config.ini` and `struct_task_config.ini` for all matching links. `cases` controls which tests execute. |
| `tmp/<pid>/` | Rust modifies a private copy of the INI for runtime settings. SQL and Lua files still come from the repository. |
| `logs/suite.log` | Live plain text output for one suite, including service status, test results and diagnostics. Replaced on each run. |
| `logs/compose.log` | Compose startup and cleanup output, including each retry. Appended on reuse. |
| `logs/nextest.log` | Plain text test output from `run` or `test`. |
| `logs/docker.log` | Written by `logs` or collected on startup or test failure when available. |
| `results/summary.json` | Suite description, status, stage, duration and reason used by `ci-summary`. |

Regenerating in place updates Compose and task files and removes stale INIs. Testing again
overwrites the corresponding test log and result. Project and network names vary by directory,
but container names and host ports can overlap. Stop one environment before starting another.
**Compose files and INIs can contain credentials. Keep the run directory private.**

## Custom suites

| Catalog | Purpose |
| --- | --- |
| [test_suites.yaml](scripts/test_suites.yaml) · `--config` | Each key names a runner. The `suites` list sets the order. Use unique names within a runner. Set `enabled: false` or omit `cases` for manual setup only. |
| [topologies.yaml](scripts/topologies.yaml) · `--topologies` | `images` maps engine versions to Docker images. `topologies` defines cluster roles and directed links. |

Use `--topologies FILE` to supply both sections together. Each version in `images` accepts an image name
or separate `default` and `tls` images. Set `tls: true` on a cluster to enable TLS. Reuse clusters with YAML
anchors. [Jinja2 templates](scripts/templates/) define the port and account fields.

Use an optional one-line `description` on each runner and suite to summarize the versions and test coverage.
Lists, run logs and the CI summary show these descriptions. JSON lists still return names only.

Save the following as `local.yaml`. Quote the version for each cluster. The CLI merges
`overrides` recursively by role. This example changes only the destination port for this
suite and selects one exact test using a nextest expression.

```yaml
redis_local:
  description: Redis 7.0 local replication
  suites:
    - name: redis_7_0_to_redis_7_0_basic
      description: Redis 7.0 standalone CDC smoke test
      topology: redis_to_redis
      versions:
        src: "7.0"
        dst: "7.0"
      overrides:
        dst:
          ports:
            client: 16390
      cases:
        - 'test(=redis_to_redis::cdc_7_0_tests::test::cdc_basic_test)'
```

```bash
python integration_test.py validate --config local.yaml
python integration_test.py render redis_local --config local.yaml
python integration_test.py list-cases redis_local --config local.yaml
python integration_test.py run redis_local --config local.yaml --run-dir basic
```

### Parallel suites

Set `parallel: true` and `concurrency: 2` alongside `suites` on a runner to run up to two suites
at once. Parallel execution is opt-in. The limit defaults to 2 when enabled. Each suite runs
one nextest case at a time. Use the previous CI job's CPU and memory P80/P95 and minimum
free disk space to choose a limit. The CLI uses the saved YAML settings locally and in CI.

The scheduler starts the first available suite in YAML order and reserves its host ports through
cleanup. It can skip ahead while ports are busy. Use `overrides` on each conflicting role to
publish different ports. For example, the MySQL to Kafka suite uses `src.ports.mysql: 3313`
while MySQL to ClickHouse uses 3307. Compose and task INIs use the same overrides.
Parallel runners use project-scoped container names and put default engine logs in each suite's
`runtime/` directory. Check custom fixtures for other shared resources before enabling parallelism.

On failure, active suites finish and clean up. New suites start only with `--keep-going`.
Cleanup failure always stops new starts. The summary retains YAML order.

### Task connections and fixtures

Whole-value placeholders such as `url={mysql_extractor_url}` resolve from the process
environment, then `tests/.env.local`, then `tests/.env`. The renderer updates hosts, ports and
configured credentials while retaining database names and query parameters. When a URL
variable is missing, it builds a URL for the engine.

The CLI matches links using the extractor, sinker or checker `db_type`. Redis also uses
`is_cluster`. Two-way, star and mesh cases use the nodes in `[data_marker]`.
If a task is ambiguous, name the topology in the original INI. Add `src` and `dst` only
when several links still match. They refer to cluster roles. Generated INIs omit `[test]`.

```ini
[test]
topo=mongo_sharding_to_standalone
src=src
dst=dst
```

To add a test, follow the [MySQL CDC fixture](tests/mysql_to_mysql/cdc/basic_test/) and
[Rust entry point](tests/mysql_to_mysql/cdc_tests.rs). The runner executes `src_prepare.sql`
and `dst_prepare.sql`, starts the task, runs `src_test.sql` and optional `dst_test.sql`,
waits for replication and compares both sides. End each SQL statement with a semicolon.
Avoid `--` in strings or JSON because the runner strips inline comments.

### CI execution

The [workflow](../.github/workflows/integration-tests.yml) discovers runners dynamically.
Jobs run independently. Each job uses its runner’s parallelism settings.
Set Docker options on the runner, for example `ci.classic_docker_image_store: true`
for Redis 2.8. The Summary groups results and log downloads by runner and suite.
In **Run integration test suites**, each running suite reports elapsed time every 30 seconds.
After cleanup, expand the suite's log group to see individual test results. The title includes
the description, duration, status and any failure reason. The final table stays visible below the groups.
Local serial runs stream output directly. Parallel runs display each completed suite together.

Use both `pg_to_pg` and `pg_to_pg_cdc_data` for the full PostgreSQL 13 and 17 main test sets.

## Legacy

### Shell runner

Start at the repository root and enter `dt-tests/`. The [shell script](scripts/run-integration-tests.sh)
uses its built-in matrix, [docker-compose.integration.yml](docker-compose.integration.yml)
and fixed ports from `tests/.env`. Keep local overrides in `tests/.env.local`.
Stop any Python-managed environment using the same ports first.

```bash
cd dt-tests
./scripts/run-integration-tests.sh --help
./scripts/run-integration-tests.sh --list-suites
./scripts/run-integration-tests.sh --suite mysql_to_mysql --all
```

`--all` starts, waits and tests the selected suite. On exit or with `--down`, the script removes services
and volumes for the entire legacy Compose project, including other suites. Use `--keep-docker` between debugging steps. For an exact test, the first
`--` passes arguments to nextest and the second introduces the test filter.

```bash
./scripts/run-integration-tests.sh --suite mysql_to_mysql --up --wait --keep-docker
./scripts/run-integration-tests.sh --suite mysql_to_mysql --test --runner nextest --keep-docker
./scripts/run-integration-tests.sh --suite mysql_to_mysql --test --keep-docker -- \
  -- --exact mysql_to_mysql::snapshot_tests::test::snapshot_basic_test
./scripts/run-integration-tests.sh --suite mysql_to_mysql --logs --keep-docker
./scripts/run-integration-tests.sh --suite mysql_to_mysql --down
```

Use `--down-each-suite` to avoid port conflicts and `--keep-going` to continue after failures.
The second command checks startup for all environments without running tests.

```bash
./scripts/run-integration-tests.sh --suite mysql_to_mysql --suite pg_to_pg \
  --all --down-each-suite --keep-going --log-dir /tmp/dt-it-logs
./scripts/run-integration-tests.sh --suite all --up --wait --down-each-suite --keep-going
```

- Tests run serially with cargo-nextest. Use `--show-test-output` for successful output and `--logs-on-failure` to capture Docker logs on failure.
- `RUST_BACKTRACE` and `RUST_LIB_BACKTRACE` default to `1` unless overridden.
- Logs go to `tmp/integration-logs/<timestamp-pid>/` under the repository root. See `run.log` for the whole run, `<suite>.log` for individual steps, `<suite>/tests.log` for test output and `<suite>/docker.log` for captured container logs.

### Manual setup

See [Docker prerequisites](../docs/en/tutorial/prerequisites.md) and the guides for
[MySQL](../docs/en/tutorial/mysql_to_mysql.md), [PostgreSQL](../docs/en/tutorial/pg_to_pg.md),
[MongoDB](../docs/en/tutorial/mongo_to_mongo.md), [Kafka](../docs/en/tutorial/mysql_to_kafka_consumer.md),
[StarRocks](../docs/en/tutorial/mysql_to_starrocks.md), [Doris](../docs/en/tutorial/mysql_to_doris.md)
and [Redis](../docs/en/tutorial/redis_to_redis.md).

Star and mesh [two-way sync tests](../docs/en/cdc/two_way.md) need three instances.
Set `wal_level=logical` on each PostgreSQL instance. For the [EUC_CN test](tests/pg_to_pg/snapshot/charset_euc_cn_test/),
run the following SQL on both source and destination first.

```sql
CREATE DATABASE postgres_euc_cn
  ENCODING 'EUC_CN'
  LC_COLLATE='C'
  LC_CTYPE='C'
  TEMPLATE template0;
```

For manual setup, these examples use StarRocks 2.5.4 and Redis 7.0. Legacy Redis versions
7.0, 6.2, 6.0, 5.0 and 4.0 use source ports 6380–6384 and destination ports 6390–6394,
respectively. If the host cannot run legacy images such as `redis:2.8.22`,
`redislabs/rebloom:2.6.3` or `redislabs/rejson:2.6.4`, see the
[Redis Kubernetes manifests](k8s/redis/).

```bash
docker run -d --name some-starrocks-2.5.4 -p 9031:9030 -p 8031:8030 -p 8041:8040 starrocks/allin1-ubuntu:2.5.4

for pair in src:6380 dst:6390; do
  docker run -d --name "${pair%:*}-redis-7-0" -p "${pair#*:}:6379" redis:7.0 \
    redis-server --requirepass 123456 --save 60 1 --loglevel warning
done
```
