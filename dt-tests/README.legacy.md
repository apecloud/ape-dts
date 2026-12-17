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

## Start topology batches with Python

Use this CLI to start database services independently of Rust tests. It needs
Python 3.10+ with venv and pip (or uv), plus Docker Compose v2 for `up` and
`down`. From `dt-tests/` run

```bash
cd scripts
make check-python
make install
make check-deps
make check
make test

.venv/bin/python topo.py list
.venv/bin/python topo.py list pg_to_pg
.venv/bin/python topo.py render pg_to_pg_check
.venv/bin/python topo.py validate pg_to_pg_check redis_to_redis
.venv/bin/python topo.py render redis_to_redis --item redis_6_2_to_redis_6_2
.venv/bin/python topo.py list redis_to_redis_cross_version
.venv/bin/python topo.py render redis_to_redis_cross_version --item redis_4_0_to_redis_7_0
.venv/bin/python topo.py up redis_to_redis_cross_version --item redis_4_0_to_redis_7_0 --run-dir test-001
.venv/bin/python topo.py down redis_to_redis_cross_version --item redis_4_0_to_redis_7_0 --run-dir test-001
```

### Run directories and Compose files

From `dt-tests/scripts/`, run `generate` to read [test_suites.yaml](scripts/test_suites.yaml)
by default. Omit suite names for all items, select one or more suites, or use
`--item` to select a single item. The CLI skips `no_services`.

Each `generate` or `up` invocation defaults to a new timestamped directory
such as `20261217-015253-341665`. All items in that invocation share the
timestamp. Pass the same `--run-dir` to reuse a run. Use a single name that
starts with a letter or digit and may contain underscores, dots and hyphens.
Empty strings and paths are invalid.

```bash
.venv/bin/python topo.py generate --config test_suites.yaml
.venv/bin/python topo.py generate pg_to_pg redis_to_redis --run-dir test-001
.venv/bin/python topo.py generate redis_to_redis --item redis_7_0_to_redis_7_0 --run-dir test-001
docker compose -f ../runs/test-001/redis_to_redis/redis_7_0_to_redis_7_0/docker-compose.yml config --quiet
```

```text
dt-tests/runs/<run>/<suite>/<item>/
├── docker-compose.yml
├── logs/
├── tasks/
└── results/
```

Git ignores `dt-tests/runs/`. Compose files contain credentials and use mode
`0600`. Keep files in place so relative mounts resolve to `dt-tests/docker/`.
The CLI reserves `logs/`, `tasks/` and `results/` for a future test runner.
It does not collect logs or run tests.

`up` generates the Compose file and starts services from the item directory.
Regenerating replaces only the Compose file. Project and network names depend
on the item directory. Container names and host ports can overlap across runs.
Bring the current item down before starting another. When starting Redis
Cluster directly with Docker Compose, set `DT_IT_HOST_IP` to a host IPv4
address reachable from the containers.

`down` uses the saved Compose file to remove containers, networks and volumes
and keeps the run directory. Specifying the suite and `--item` allows teardown
without the original suite configuration. Omit `--run-dir` only when one saved
run matches. With multiple matches, select the directory with `--run-dir`.

### Render by topology name

`render` prints YAML to stdout without creating files or directories.
Use `--topo` to find a topology across all suites. Select one with `--item`
when several items use the same topology. Positional names match suites
first, then topologies, then items.

```bash
.venv/bin/python topo.py render --topo pg_star
.venv/bin/python topo.py render --topo redis_to_redis --item redis_7_0_to_redis_7_0
.venv/bin/python topo.py render redis_4_0_to_redis_7_0
```

[topologies.yaml](scripts/topologies.yaml) defines the clusters and links for
each test scenario. The keys under `clusters` are local roles. Each cluster's
`name` is the Compose service name or prefix. Its [Jinja2 template](scripts/templates)
defines the keys under `ports`. Each link goes from source to destination.

Save this example as `local.yaml` and run
`.venv/bin/python topo.py render --topologies local.yaml pg_to_pg_check`.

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
leave `pg_star` unchanged. Within one item, roles sharing a cluster name must agree on
its configuration and version. The cluster renders once. Different items
can reuse service names and host ports.

Each cluster's `tls` flag defaults to `false`. Use `overrides` below for
changes specific to one item.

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
and keep local overrides private. Changes only affect Compose. Keep the
test connection settings in sync separately.

### Select a batch item

Each of `mock_test_mysql`, `mock_test_pg` and `redis_to_redis` groups multiple
versions of the same test scenario. Use `list` to see the items and `--item`
to select a version and topology. The shell runner keeps its existing suite names.

Built-in replication batches keep versions in item names. Append each version
to its engine name, replacing dots with underscores. In `redis_to_redis`,
choose `redis_7_0_to_redis_7_0` for a standalone pair or
`redis_7_0_to_redis_7_0_star` for a star. For cross-version replication,
include both versions, as in `redis_4_0_to_redis_7_0`. The `versions` mapping
still determines which images to use.

Each top-level key in [test_suites.yaml](scripts/test_suites.yaml) names a test suite.
Each item in a suite defines an independent
environment. Its `name` must be unique in the batch and defaults to the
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

The CLI merges `overrides` recursively by role for this item only. For
example, `pg_13_to_pg_17` changes the destination's TLS mode and port while retaining
the source configuration. Set an inherited optional field to `null` to remove
it. You cannot override `name`, `template`, `engine`, `version` or `image`.
Built-in port overrides match existing test URLs. The CLI leaves `.env`,
INI files and the Rust test runner unchanged.

Each entry in `cases` is a nextest filter expression. Omit `cases` to provision
services only. For tests without services, specify only `cases`. The `filter`
command joins selected expressions with OR. These commands validate, render
and list matching tests without running them.

```bash
.venv/bin/python topo.py validate --config example.yaml --topologies local.yaml
.venv/bin/python topo.py render --config example.yaml --topologies local.yaml pg_to_pg --item pg_13_to_pg_17
filters=$(.venv/bin/python topo.py filter --config example.yaml pg_to_pg --item pg_17_to_pg_17_star) &&
  cargo nextest list -p dt-tests --test integration_test -E "$filters"
```

`list` shows item names, topologies, versions, ports and cases. Run `validate`
without arguments to check all items independently. Use `--item` to narrow
`list`, `validate` or `filter`. The `render`, `up` and `down` commands require
one item. Omit `--item` for a single-item batch. Use `--topologies` and
`--images` to select alternative catalogs.

Run `down` for the same run directory even after failed starts.
`up` waits up to 120 seconds for health checks and initialization after
Compose starts the services. Adjust this with `--timeout`. For Redis Cluster,
set `DT_IT_HOST_IP` if containers cannot reach the detected host address.

## Local integration runner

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
