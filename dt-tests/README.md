# English | [中文](README_ZH.md)

# Run tests
```rust
#[tokio::test]
#[serial]
async fn cdc_basic_test() {
    TestBase::run_cdc_test("mysql_to_mysql/cdc/basic_test", 3000, 2000).await;
}
```

```
cargo test --package dt-tests --test integration_test -- mysql_to_mysql::cdc_tests::test::cdc_basic_test --nocapture 
```

- A test contains: 
  - task_config.ini
  - src_prepare.sql
  - dst_prepare.sql
  - src_test.sql
  - dst_test.sql
  - Notes for `*.sql` test files:
    - Multi-statement SQL must be terminated with `;` (the runner splits statements by `;`).
    - Avoid `--` inside string/JSON literals (the runner strips inline `-- ...`).

- Steps for running a test: 
  - 1, execute src_prepare.sql in source database.
  - 2, execute dst_prepare.sql in target database.
  - 3, start data sync task.
  - 4, sleep some milliseconds for task initialization (start_millis, you may change it based on source/target performance).
  - 5, execute src_test.sql in source database.
  - 6, execute dst_test.sql (if exists) in target database.
  - 7, sleep some milliseconds for data sync (parse_millis, change it if needed).
  - 8, compare data of source and target.

# Config
- The full local test matrix is configured in `./tests/.env`.
- `./scripts/run-integration-tests.sh` uses `./tests/.env` plus `./docker-compose.integration.yml` by default.
- `./docker-compose.integration.yml` keeps fixed ports and aligns with the existing local env conventions.
- Local overrides can stay in `./tests/.env.local`.
- task_config.ini files reference these env keys directly.

```
[extractor]
url={mysql_extractor_url}

[sinker]
url={mysql_sinker_url}
```

## Run integration tests with Python

Use Python 3.10+ with venv and pip (or uv). Service management requires Docker
Compose v2. Listing or running Rust tests requires Cargo and cargo-nextest.
From the repository root, this example runs only the standalone Redis 7.0 suite.

```bash
cd dt-tests/scripts
make install
py=.venv/bin/python
batch=redis_to_redis
suite=redis_7_0_to_redis_7_0

"$py" integration_test.py list-batches
"$py" integration_test.py list-suites "$batch" --json
"$py" integration_test.py list "$batch" --suite "$suite"
"$py" integration_test.py list-cases "$batch" --suite "$suite"
"$py" integration_test.py run "$batch" --suite "$suite" --run-dir local-70
```

`list-batches` and `list-suites` show runnable batches and suites. Both support `--json`,
with aliases `--list-batches-json` and `--list-suites-json --batch <name>`.
Suites without `cases` or with `enabled: false` remain available for manual setup and
inspection via `list`. Use `list-cases` to list matching nextest tests without
starting services. Use `filter` to print just the filter expression.

`run` generates configs, starts services, waits for readiness, sets the suite
directory, runs nextest serially and removes containers and volumes. It collects
Docker logs on startup or test failure. Suites without services run nextest directly.
Pass multiple batch names or omit `--suite` to run suites in order, cleaning up
between suites. A cleanup failure stops the run even with `--keep-going`. Use `run all` to explicitly select all enabled suites.

- `--keep-going` continues with later suites after a failure while retaining a failing exit status.
- `--no-fail-fast` continues within the current suite. `--show-test-output` prints successful test output too.
- `run --keep-docker` preserves the environment and requires a single suite.

For debugging, `up` already waits for readiness. Use `wait` to check again.
`test` reuses saved configurations and leaves services running. Finish with
`down` in the same run directory.

```bash
"$py" integration_test.py up "$batch" --suite "$suite" --run-dir debug-70
"$py" integration_test.py wait "$batch" --suite "$suite" --run-dir debug-70
"$py" integration_test.py test "$batch" --suite "$suite" --run-dir debug-70
"$py" integration_test.py logs "$batch" --suite "$suite" --run-dir debug-70 --log-tail 50
"$py" integration_test.py down "$batch" --suite "$suite" --run-dir debug-70
```

### GitHub Actions job tree

Each top-level key in [test_suites.yaml](scripts/test_suites.yaml) is a suite batch.
Each list entry is a suite, and its `cases` are nextest filters. On the Actions
summary, each batch is a separate parent job that validates its configuration.
Its suites can then run in parallel on separate GitHub-hosted runners. Each suite
cleans up its own containers and uploads its logs and results. Suite checks on
the PR are named `batch / suite`.

After adding, renaming, enabling, disabling or removing suites, run
`make -C dt-tests/scripts workflow` from the repository root and commit the
generated [workflow](../.github/workflows/integration-tests.yml). Edit the
[template](scripts/templates/integration-tests.yml.j2) to change the tree or
the [suite action](../.github/actions/integration-suite/action.yml) to change
the test steps. `make -C dt-tests/scripts check-workflow` checks for stale jobs.

### Python script layout

[integration_test.py](scripts/integration_test.py) is the CLI entry point.
In [integration/](scripts/integration/), `cli.py` dispatches commands,
`suites.py` and `topology.py` select suites and resolve topologies, and
`compose.py` and `task_config.py` render configuration files. `docker.py`
manages containers and `runner.py` invokes nextest and records results.

After installing dependencies, run `make -C dt-tests/scripts check test` from
the repository root to validate the configuration and discover and run Python
unit tests in [scripts/tests/](scripts/tests/). This starts no containers.

### Run directories and generated files

From `dt-tests/scripts/`, run `generate` to read [test_suites.yaml](scripts/test_suites.yaml)
by default. Omit batch names for all suites, select one or more batches, or use
`--suite` to select a single suite. The CLI skips `no_services`.

Each `generate` or `up` invocation defaults to a new timestamped directory
such as `20261217-015253-341665`. All suites in that invocation share the
timestamp. Pass the same `--run-dir` to reuse a run. Use a single name that
starts with a letter or digit and may contain underscores, dots and hyphens.
Empty strings and paths are invalid.

```bash
.venv/bin/python integration_test.py generate --config test_suites.yaml
.venv/bin/python integration_test.py generate pg_to_pg redis_to_redis --run-dir test-001
.venv/bin/python integration_test.py generate redis_to_redis --suite redis_7_0_to_redis_7_0 --run-dir test-001
docker compose -f ../runs/test-001/redis_to_redis/redis_7_0_to_redis_7_0/docker-compose.yml config --quiet
```

```text
dt-tests/runs/<run>/<batch>/<suite>/
├── docker-compose.yml
├── logs/
├── tasks/
└── results/
```

Git ignores `dt-tests/runs/`. Compose files and task INIs contain credentials and use mode
`0600`. Keep files in place so relative mounts resolve to `dt-tests/docker/`.
`logs/nextest.log` captures test output. `logs/docker.log` captures container
logs on failure or on request. `results/summary.json` records status, stage and duration.

`up` generates Compose and task files before starting services from the suite directory.
Regenerating updates Compose and the INIs under `tasks/`, removes obsolete task INIs,
and preserves logs and results. Project and network names depend
on the suite directory. Container names and host ports can overlap across runs.
Bring the current suite down before starting another. When starting Redis
Cluster directly with Docker Compose, set `DT_IT_HOST_IP` to a host IPv4
address reachable from the containers.

`down` uses the saved Compose file to remove containers, networks and volumes
and keeps the run directory. Specifying the batch and `--suite` allows teardown
without the original batch configuration. Omit `--run-dir` only when one saved
run matches. With multiple matches, select the directory with `--run-dir`.

### Generate task configurations

`generate` and `up` write `task_config.ini` and `struct_task_config.ini` under
`tasks/`, mirroring the paths under `dt-tests/tests/`. The `validate` command
checks rendering without writing files. Many tests can share a link, so the CLI
generates all matching configurations. The suite's `cases` filters select tests to run.

Most tasks can omit `[test]`. The renderer matches directed `links` against
the `db_type` of `[extractor]` and `[sinker]`. Checkers normally reuse the sinker
connection. The renderer consults `[checker]` only if the destination type is missing.

- Redis uses `is_cluster` on each endpoint. Explicit `true` and `false` must
  match the topology. Missing or empty flags prefer standalone during inference.
  A named topology can select a cluster. Rust still performs runtime detection.
- For two-way, star and mesh cases, the renderer combines the `[data_marker]`
  edges from the case's task subdirectories and matches the full set of links.
- Kafka reads and writes use the endpoint database types. A metadata center uses
  `[metacenter].url`. Dedicated TLS suites use certificate path settings. MySQL
  TLS also distinguishes CDC from other tasks.

Declare `[test]` when connection settings do not identify the topology. For
example, both endpoints use `db_type=mongo` in this sharded-to-standalone task.

```ini
[test]
topo=mongo_sharding_to_standalone
```

Redis modules, direct setup and verification tasks in Kafka cases, and MySQL Lua
tasks using `mysql_with_meta` also name a topology. To disambiguate links, set
`src` and `dst` to role keys in `clusters`. These override `[data_marker]` node IDs.
Invalid or ambiguous explicit bindings raise an error. Generated INIs omit `[test]`.

Whole-value `{placeholders}` resolve from the process environment, `tests/.env.local`,
then `tests/.env`. Within each file the first definition wins, even when empty,
matching the Rust runner. The renderer applies hosts, ports and configured credentials
from the topology merged with suite `overrides`. It preserves URL paths, queries
and fragments, and constructs an engine-specific URL if the variable is missing.

From the repository root, set `APE_DTS_INTEGRATION_TEST_RUN_DIR` to the
**absolute path of one suite** for the test command.

```bash
cli=dt-tests/scripts/integration_test.py
python=dt-tests/scripts/.venv/bin/python
batch=redis_to_redis_cross_version
suite=redis_4_0_to_redis_7_0
"$python" "$cli" up "$batch" --suite "$suite" --run-dir test-001
APE_DTS_INTEGRATION_TEST_RUN_DIR="$PWD/dt-tests/runs/test-001/$batch/$suite" \
  cargo test -p dt-tests --test integration_test redis_to_redis::snapshot_cross_version_tests::test::snapshot_4_0_to_7_0_test -- --exact
"$python" "$cli" down "$batch" --suite "$suite" --run-dir test-001
```

Rust copies the generated INI to the suite's `tmp/<pid>/` for runtime changes.
Missing required files fail the test. SQL and Lua inputs still come from the
repository. When the variable is unset, tests use the original `.env` workflow.

### Render by topology name

`render` prints YAML to stdout without creating files or directories.
Use `--topo` to find a topology across all suites. Select one with `--suite`
when several suites use the same topology. Positional names match batches
first, then topologies, then suites.

```bash
.venv/bin/python integration_test.py render --topo pg_star
.venv/bin/python integration_test.py render --topo redis_to_redis --suite redis_7_0_to_redis_7_0
.venv/bin/python integration_test.py render redis_4_0_to_redis_7_0
```

[topologies.yaml](scripts/topologies.yaml) defines the clusters and links for
each test scenario. The keys under `clusters` are local roles. Each cluster's
`name` is the Compose service name or prefix. Its [Jinja2 template](scripts/templates)
defines the keys under `ports`. Each link goes from source to destination.

Save this example as `local.yaml` and run
`.venv/bin/python integration_test.py render --topologies local.yaml pg_to_pg_check`.

```yaml
pg_to_pg:
  clusters:
    src:
      name: postgres-src
      template: postgres
      ports:
        postgres: 5433
      accounts:
        admin:
          username: tester
          password: "test-only"
    dst:
      name: postgres-dst
      template: postgres
      tls: false
      ports:
        postgres: 5434
  links:
    - [src, dst]

pg_star:
  clusters:
    node1:
      name: postgres-src
      template: postgres
      ports:
        postgres: 5433
      accounts:
        admin:
          username: tester
          password: "test-only"
    node2:
      name: postgres-dst
      template: postgres
      tls: false
      ports:
        postgres: 5434
    node3:
      name: postgres-node3
      template: postgres
      initdb: false
      ports:
        postgres: 5435
  links:
    - [node1, node2]
    - [node2, node1]
    - [node1, node3]
    - [node3, node1]
```

Define each cluster in full within its topology. Changes to `pg_to_pg`
leave `pg_star` unchanged. Within one suite, roles sharing a cluster name must agree on
its configuration and version. The cluster renders once. Different suites
can reuse service names and host ports.

Each cluster's `tls` flag defaults to `false`. Use `overrides` below for
changes specific to one suite.

The `mysql`, `postgres`, `mssql`, `mongo`, `mongo-rs`, `mongo-sharding`,
`redis` and `redis-cluster` templates support TLS. Legacy template names
ending in `-tls` still work. A string in [images.yaml](scripts/images.yaml)
selects the same image for both modes. To use different images, specify
`default` and `tls` under the version, as for PostgreSQL 17.

Use the engine's version keys from `images.yaml` in `versions`, such as
`"8.0"` for MySQL or `"13"` for PostgreSQL. Quote the keys so YAML reads
them as strings.

See `redis_cluster_to_cluster` for per-node `client` and `bus` ports.
Redis Cluster publishes and announces both ports, which can be nonconsecutive.
The plain template accepts three or more nodes. The existing Redis TLS
initializer requires exactly three.

Omit `accounts` to keep the original defaults. PostgreSQL, MongoDB standalone
and replica sets, ClickHouse and MinIO accept `accounts.admin`. MySQL and
SQL Server use the fixed admin names `root` and `sa`. MySQL also accepts
`accounts.user` for the image's initial database user. Plain Redis and Redis
Cluster accept `accounts.default.password` (an empty string disables auth).
The Redis TLS scripts keep their existing credentials.

`render` prints credentials in the Compose document. Use test credentials
and keep local overrides private. `generate`, `up` and `run` use the same
cluster configuration for Compose and the corresponding task connections.

### Select a suite in a batch

Each of `mock_test_mysql`, `mock_test_pg` and `redis_to_redis` groups multiple
versions of the same test scenario. Use `list` to see the suites and `--suite`
to select a version and topology. The shell runner keeps its existing suite names.

Built-in replication batches keep versions in suite names. Append each version
to its engine name, replacing dots with underscores. In `redis_to_redis`,
choose `redis_7_0_to_redis_7_0` for a standalone pair or
`redis_7_0_to_redis_7_0_star` for a star. For cross-version replication,
include both versions, as in `redis_4_0_to_redis_7_0`. The `versions` mapping
still determines which images to use.

Each top-level key in [test_suites.yaml](scripts/test_suites.yaml) names a suite batch.
Each suite defines its own environment. Its `name` must be unique in the batch and defaults to the
topology name. Give repeated uses of the same topology distinct names.
List every role under `versions`, even when versions match. Save the
following as `example.yaml` to reuse a PostgreSQL topology for two version
combinations and select a star separately.

```yaml
pg_to_pg:
  - name: pg_13_to_pg_13
    topology: pg_to_pg
    versions:
      src: "13"
      dst: "13"
    cases:
      - 'test(/^pg_to_pg::snapshot_tests::/)'

  - name: pg_13_to_pg_17
    topology: pg_to_pg
    versions:
      src: "13"
      dst: "17"
    overrides:
      dst:
        tls: true
        ports:
          postgres: 15434
    cases:
      - 'test(/^pg_to_pg::snapshot_tests::/)'

  - name: pg_17_to_pg_17_star
    topology: pg_star
    versions:
      node1: "17"
      node2: "17"
      node3: "17"
    cases:
      - 'test(=pg_to_pg::cdc_tests::test::cycle_star_test)'
```

The CLI merges `overrides` recursively by role for this suite only. For
example, `pg_13_to_pg_17` changes the destination's TLS mode and port while retaining
the source configuration. Set an inherited optional field to `null` to remove
it. You cannot override `name`, `template`, `engine`, `version` or `image`.
Built-in port overrides match existing test URLs. The CLI preserves the source `.env` and INI files.

Each entry in `cases` is a nextest filter expression. Omit `cases` to provision
services only. For tests without services, specify only `cases`. The `filter`
command joins selected expressions with OR. These commands validate, render
and list matching tests without running them.

```bash
.venv/bin/python integration_test.py validate --config example.yaml --topologies local.yaml
.venv/bin/python integration_test.py render --config example.yaml --topologies local.yaml pg_to_pg --suite pg_13_to_pg_17
filters=$(.venv/bin/python integration_test.py filter --config example.yaml pg_to_pg --suite pg_17_to_pg_17_star) &&
  cargo nextest list -p dt-tests --test integration_test -E "$filters"
```

`list` shows suite names, topologies, versions, ports and cases. Run `validate`
without arguments to check all suites independently. Use `--suite` to narrow
`list`, `validate` or `filter`. The `render`, `up` and `down` commands require
one suite. Omit `--suite` for a single-suite batch. Use `--topologies` and
`--images` to select alternative catalogs.

After a failed standalone `up`, run `down` for the same run directory.
`up` waits up to 120 seconds for health checks and initialization after
Compose starts the services. Adjust this with `--timeout`. For Redis Cluster,
set `DT_IT_HOST_IP` if containers cannot reach the detected host address.

## Legacy shell integration runner

```bash
# List available suites
./scripts/run-integration-tests.sh --list-suites

# Run one suite end-to-end
./scripts/run-integration-tests.sh --suite mysql_to_mysql --all

# Start containers and keep them running for later steps
./scripts/run-integration-tests.sh --suite mysql_to_mysql --up --wait --keep-docker

# Check whether each suite's containers can start successfully
./scripts/run-integration-tests.sh --suite all --up --wait --down-each-suite --keep-going

# Run tests against already-started containers
./scripts/run-integration-tests.sh --suite mysql_to_mysql --test --runner nextest --keep-docker

# Show stdout/stderr for successful tests too
./scripts/run-integration-tests.sh --suite mysql_to_mysql --test --show-test-output

# Run one exact test case
./scripts/run-integration-tests.sh --suite mysql_to_mysql --test -- --exact snapshot_tests::test::snapshot_basic_test

# Dump docker logs for the current suite
./scripts/run-integration-tests.sh --suite mysql_to_mysql --logs --keep-docker

# Stop all integration containers
./scripts/run-integration-tests.sh --suite mysql_to_mysql --down

# Dump docker logs automatically when a test step fails
./scripts/run-integration-tests.sh --suite mysql_to_mysql --all --logs-on-failure

# Write logs to a custom directory
./scripts/run-integration-tests.sh --suite mysql_to_mysql --all --log-dir /tmp/dt-it-logs

# Run multiple suites and continue after failures
./scripts/run-integration-tests.sh --suite mysql_to_mysql --suite pg_to_pg --keep-going --all
```

- The suite matrix lives at the top of `./scripts/run-integration-tests.sh`.
- Step flags map directly to CI-style phases: `--up`, `--wait`, `--test`, `--logs`, `--down`.
- The script requires `cargo nextest`.
- Test cases inside a suite are run serially.
- The script enables `RUST_BACKTRACE=1` and `RUST_LIB_BACKTRACE=1` by default unless you override them.
- Script flow logs are written per suite to `../tmp/integration-logs/<timestamp-pid>/<suite>.log`.
- Test runner output is written separately to `../tmp/integration-logs/<timestamp-pid>/<suite>/tests.log`.
- The script cleans up `docker compose` services on exit by default; use `--keep-docker` to skip that cleanup.
- Use `--down-each-suite` when you want to run many suites in one command but avoid service/port conflicts between suites.

# Init test env

- Examples work in docker. [prerequisites](/docs/en/tutorial/prerequisites.md)

# Postgres
[Prepare Postgres instances](/docs/en/tutorial/pg_to_pg.md)

## To run [Two-way data sync](/docs/en/cdc/two_way.md) tests
- pg_to_pg::cdc_tests::test::cycle_

- You need to create 3 Postgres instances, and set wal_level = logical for each one.


## To run [charset tests](../dt-tests/tests/pg_to_pg/snapshot/charset_euc_cn_test)
- Create database "postgres_euc_cn" in both source and target.

```
CREATE DATABASE postgres_euc_cn
  ENCODING 'EUC_CN'
  LC_COLLATE='C'
  LC_CTYPE='C'
  TEMPLATE template0;
```

# MySQL
[Prepare MySQL instances](/docs/en/tutorial/mysql_to_mysql.md)

## To run [Two-way data sync](/docs/en/cdc/two_way.md) tests
- mysql_to_mysql::cdc_tests::test::cycle_

- You need to create 3 Postgres instances

# Mongo
[Prepare Mongo instances](/docs/en/tutorial/mongo_to_mongo.md)

# Kafka
[Prepare Kafka instances](/docs/en/tutorial/mysql_to_kafka_consumer.md)

# StarRocks
[Prepare StarRocks instances](/docs/en/tutorial/mysql_to_starrocks.md)

For old version: 2.5.4

```
docker run -itd --name some-starrocks-2.5.4 \
-p 9031:9030 \
-p 8031:8030 \
-p 8041:8040 \
starrocks/allin1-ubuntu:2.5.4
```

# Doris
[Prepare Doris instances](/docs/en/tutorial/mysql_to_doris.md)

# Redis
[Prepare Redis instances](/docs/en/tutorial/redis_to_redis.md)

## More versions
- Data format varies in different redis versions, we support 2.8 - 7.*, rebloom, rejson.
- redis:7.0
- redis:6.0
- redis:6.2
- redis:5.0
- redis:4.0
- redis:2.8.22
- redislabs/rebloom:2.6.3
- redislabs/rejson:2.6.4
- Can not deploy 2.8,rebloom,rejson on mac, you may deploy them in EKS(amazon)/AKS(azure)/ACK(alibaba), refer to: dt-tests/k8s/redis.

### Source

```
docker run --name src-redis-7-0 \
    -p 6380:6379 \
    -d redis:7.0 redis-server \
    --requirepass 123456 \
    --save 60 1 \
    --loglevel warning

docker run --name src-redis-6-2 \
    -p 6381:6379 \
    -d redis:6.2 redis-server \
    --requirepass 123456 \
    --save 60 1 \
    --loglevel warning

docker run --name src-redis-6-0 \
    -p 6382:6379 \
    -d redis:6.0 redis-server \
    --requirepass 123456 \
    --save 60 1 \
    --loglevel warning

docker run --name src-redis-5-0 \
    -p 6383:6379 \
    -d redis:5.0 redis-server \
    --requirepass 123456 \
    --save 60 1 \
    --loglevel warning

docker run --name src-redis-4-0 \
    -p 6384:6379 \
    -d redis:4.0 redis-server \
    --requirepass 123456 \
    --save 60 1 \
    --loglevel warning
```

### Target

```
docker run --name dst-redis-7-0 \
    -p 6390:6379 \
    -d redis:7.0 redis-server \
    --requirepass 123456 \
    --save 60 1 \
    --loglevel warning

docker run --name dst-redis-6-2 \
    -p 6391:6379 \
    -d redis:6.2 redis-server \
    --requirepass 123456 \
    --save 60 1 \
    --loglevel warning

docker run --name dst-redis-6-0 \
    -p 6392:6379 \
    -d redis:6.0 redis-server \
    --requirepass 123456 \
    --save 60 1 \
    --loglevel warning

docker run --name dst-redis-5-0 \
    -p 6393:6379 \
    -d redis:5.0 redis-server \
    --requirepass 123456 \
    --save 60 1 \
    --loglevel warning

docker run --name dst-redis-4-0 \
    -p 6394:6379 \
    -d redis:4.0 redis-server \
    --requirepass 123456 \
    --save 60 1 \
    --loglevel warning
```
