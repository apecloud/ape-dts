# [English](README.md) | 中文

# 运行测试用例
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

- 测试用例包括：
  - task_config.ini
  - src_prepare.sql
  - dst_prepare.sql
  - src_test.sql
  - dst_test.sql
  - `*.sql` 测试文件说明：
    - 多语句必须用 `;` 结束（runner 依赖 `;` 分割语句）。
    - 避免在字符串/JSON 字面量中出现 `--`（runner 会按行截断 `-- ...` 内联注释）。

- 一个典型测试用例的步骤：
  - 1，对源库执行 src_prepare.sql。
  - 2，对目标库执行 dst_prepare.sql。
  - 3，启动 数据同步 任务的线程。
  - 4，停顿若干毫秒（start_millis，根据测试环境的性能和网络状况，你可修改测试用例的预设值），等待任务初始化。
  - 5，对源库执行 src_test.sql。
  - 6，对目标库执行 dst_test.sql（如果有）。
  - 7，停顿若干毫秒（parse_millis，同前，你可根据实际情况修改），等待数据同步完成。
  - 8，对比源和目标数据。

# 配置
- 完整的本地测试矩阵配置在 `./tests/.env`。
- `./scripts/run-integration-tests.sh` 默认使用 `./tests/.env` 和 `./docker-compose.integration.yml`。
- `./docker-compose.integration.yml` 使用固定端口，并与现有本地 env 约定对齐。
- 本地覆盖仍可放在 `./tests/.env.local`。
- 各测试用例的 task_config.ini 直接引用这些 env key。

```
[extractor]
url={mysql_extractor_url}

[sinker]
url={mysql_sinker_url}
```

## 用 Python 批量启动测试拓扑

这个 CLI 只管理数据库环境，不运行 Rust 测试。需要 Python 3.10+ 和 venv、pip
（或 uv），启动和清理服务需要 Docker Compose v2。在 `dt-tests/` 下执行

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

### 运行目录和 Compose 文件

在 `dt-tests/scripts/` 下运行 `generate`，默认读取 [test_suites.yaml](scripts/test_suites.yaml)。
省略套件名时生成全部执行项，也可以选择一个或多个套件，或用 `--item` 限定单个执行项。
`no_services` 没有容器，会跳过。

`generate` 和 `up` 默认每次使用一个新的时间戳目录（例如 `20261217-015253-341665`）。
同一次命令的所有执行项共用该目录。要复用一次运行，请传入相同的 `--run-dir`。
参数只接受单个目录名，以字母或数字开头，可包含下划线、点和连字符。空字符串和路径均无效。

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

Git 忽略整个 `dt-tests/runs/` 目录。Compose 文件包含测试凭据，权限为 `0600`。
挂载路径相对于执行项目录指向 `dt-tests/docker/`，请保留文件位置。
`logs/`、`tasks/` 和 `results/` 预留给测试执行器，CLI 暂不收集日志或运行测试。

`up` 先生成 Compose 文件，再从执行项目录启动服务。重复生成会替换该文件，
保留其他文件。项目名和网络名按执行项目录区分。容器名和宿主机端口仍可能重复，
切换执行项前请先关闭当前环境。直接使用 Docker Compose 启动 Redis Cluster 时，
将 `DT_IT_HOST_IP` 设为容器可访问的宿主机 IPv4 地址。

`down` 使用已保存的 Compose 文件清理容器、网络和数据卷，保留运行目录。
指定套件和 `--item` 后无需读取原套件配置。未指定 `--run-dir` 时，只有一个匹配的
运行目录才会执行清理。若有多个匹配，请用 `--run-dir` 选择要清理的目录。

### 按拓扑名称渲染

`render` 只向终端输出 YAML，不创建文件或目录。用 `--topo` 在所有套件中查找拓扑。
多个执行项使用同一拓扑时，用 `--item` 选择其中一个。直接传入名称时依次匹配套件、
拓扑和执行项。

```bash
.venv/bin/python topo.py render --topo pg_star
.venv/bin/python topo.py render --topo redis_to_redis --item redis_7_0_to_redis_7_0
.venv/bin/python topo.py render redis_4_0_to_redis_7_0
```

[topologies.yaml](scripts/topologies.yaml) 直接定义一个测试场景的集群和链路。
`clusters` 下的键是拓扑内的角色，`name` 是 Compose 服务名或服务名前缀。
`template` 选择 [Jinja2 模板](scripts/templates)，模板决定 `ports` 下的端口名。
`links` 中每一对角色表示一条从源端到目标端的同步链路。

将下例保存为 `local.yaml`，执行
`.venv/bin/python topo.py render --topologies local.yaml pg_to_pg_check` 查看渲染结果。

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

每个拓扑都完整定义自己的集群。修改 `pg_to_pg` 不会影响 `pg_star`。
同一执行项内，同名集群的配置和版本必须一致，多个角色共享的集群只渲染一次。不同执行项可以复用服务名和端口。

每个集群的 `tls` 默认为 `false`。只修改某个执行项时，使用下文的 `overrides`。

支持 TLS 的模板有 `mysql`、`postgres`、`mssql`、`mongo`、`mongo-rs`、
`mongo-sharding`、`redis` 和 `redis-cluster`。旧配置中的 `-tls` 模板名仍可使用。
[images.yaml](scripts/images.yaml) 中的镜像字符串供两种模式共用。如果镜像不同，
在版本下分别填写 `default` 和 `tls`，例如 PostgreSQL 17。

在 `versions` 中填写对应引擎在 `images.yaml` 中的版本键，例如 MySQL 的 `"8.0"`
或 PostgreSQL 的 `"13"`。版本号加引号，避免 YAML 将其解析为数字。

参见 `redis_cluster_to_cluster` 的 `ports`。每个节点分别配置 `client` 和 `bus`，
Redis Cluster 会映射并通告这两个端口，端口号可以不连续。普通 Redis Cluster 模板
支持三个及以上节点，现有 Redis TLS 初始化脚本固定使用三个节点。

省略 `accounts` 时沿用原有默认值。PostgreSQL、MongoDB 单机和副本集、ClickHouse、
MinIO 支持 `accounts.admin`。MySQL 和 SQL Server 的管理员名分别固定为 `root` 和
`sa`。MySQL 还可以通过 `accounts.user` 配置镜像初始化的数据库用户。普通 Redis
单机和集群通过 `accounts.default.password` 设置密码，空字符串表示关闭认证。
Redis TLS 启动脚本仍使用原有凭据。

`render` 输出的 Compose 配置包含账号密码，请使用测试凭据并妥善保管本地配置。
这些设置只影响 Compose，测试用例的连接参数需要另行保持一致。

### 选择一个执行项

同一测试场景的不同版本放在一个批次里。用 `list` 查看 `mock_test_mysql`、
`mock_test_pg` 或 `redis_to_redis` 下的执行项，再用 `--item` 选择版本和拓扑。
原有 shell 脚本的 suite 名称保持不变。

内置同步批次的名称不含版本号。执行项在每个引擎名后写上版本号，用下划线代替小数点。
例如，`redis_to_redis` 下的 Redis 7.0 单机同步用 `redis_7_0_to_redis_7_0`，
星型同步用 `redis_7_0_to_redis_7_0_star`。跨版本同步分别写出两端版本，
如 `redis_4_0_to_redis_7_0`。镜像仍由 `versions` 决定。

[test_suites.yaml](scripts/test_suites.yaml) 的顶层键是测试套件名，数组中的每个执行项对应一次独立的环境部署。
`name` 在批次内唯一，省略时默认使用拓扑名。重复使用同一个拓扑时请分别命名。
`versions` 必须列出每个角色，即使版本相同也要完整填写。下面的 `example.yaml`
使用两种版本组合渲染同一个 PostgreSQL 拓扑，并单独定义星型测试。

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

`overrides` 按角色递归合并配置，只影响当前执行项。例如 `pg_13_to_pg_17` 只修改目标端的
TLS 和端口，保留源端配置。将继承的可选字段设为 `null` 可以移除该字段。
不能覆盖 `name`、`template`、`engine`、`version` 或 `image`。内置批次中的端口覆盖
用于匹配现有测试连接地址，CLI 不修改 `.env`、INI 或 Rust 测试流程。

`cases` 是 nextest 过滤表达式列表，只部署环境可以省略。无需服务的执行项可以
只填写 `cases`。`filter` 用逻辑或合并所选表达式。以下命令只校验、渲染和列出用例。

```bash
.venv/bin/python topo.py validate --config example.yaml --topologies local.yaml
.venv/bin/python topo.py render --config example.yaml --topologies local.yaml pg_to_pg --item pg_13_to_pg_17
filters=$(.venv/bin/python topo.py filter --config example.yaml pg_to_pg --item pg_17_to_pg_17_star) &&
  cargo nextest list -p dt-tests --test integration_test -E "$filters"
```

`list` 查看执行项、拓扑、版本、端口和用例。`validate` 默认独立检查所有执行项。
两者与 `filter` 都可用 `--item` 限定范围。`render`、`up` 和 `down` 一次只处理一个
执行项。只有一个执行项的批次可省略 `--item`。可用 `--topologies` 和 `--images`
指定其他文件。

启动失败后也需使用对应运行目录执行 `down`。`up` 默认等待健康检查和初始化完成 120 秒，可用 `--timeout` 调整。
如果 Redis Cluster 容器无法访问自动探测的宿主机地址，可设置 `DT_IT_HOST_IP`。

## 本地集成测试脚本

```bash
# 列出所有 suite
./scripts/run-integration-tests.sh --list-suites

# 跑完整 suite
./scripts/run-integration-tests.sh --suite mysql_to_mysql --all

# 启动容器并保留，供后续步骤复用
./scripts/run-integration-tests.sh --suite mysql_to_mysql --up --wait --keep-docker

# 批量检查每个 suite 的容器是否能成功启动
./scripts/run-integration-tests.sh --suite all --up --wait --down-each-suite --keep-going

# 针对已启动容器执行测试
./scripts/run-integration-tests.sh --suite mysql_to_mysql --test --runner nextest --keep-docker

# 同时输出成功用例的 stdout/stderr
./scripts/run-integration-tests.sh --suite mysql_to_mysql --test --show-test-output

# 只跑一个精确测试用例
./scripts/run-integration-tests.sh --suite mysql_to_mysql --test -- --exact snapshot_tests::test::snapshot_basic_test

# 导出当前 suite 的 docker 日志
./scripts/run-integration-tests.sh --suite mysql_to_mysql --logs --keep-docker

# 关闭所有集成测试容器
./scripts/run-integration-tests.sh --suite mysql_to_mysql --down

# 测试失败时自动导出 docker 日志
./scripts/run-integration-tests.sh --suite mysql_to_mysql --all --logs-on-failure

# 把日志写到自定义目录
./scripts/run-integration-tests.sh --suite mysql_to_mysql --all --log-dir /tmp/dt-it-logs

# 连跑多个 suite，失败后继续
./scripts/run-integration-tests.sh --suite mysql_to_mysql --suite pg_to_pg --keep-going --all
```

- 测试矩阵直接写在 `./scripts/run-integration-tests.sh` 顶部。
- step flag 和 CI phase 一一对应：`--up`、`--wait`、`--test`、`--logs`、`--down`。
- 脚本依赖 `cargo nextest`。
- 同一个 suite 内的测试用例会串行执行。
- 脚本默认会开启 `RUST_BACKTRACE=1` 和 `RUST_LIB_BACKTRACE=1`，除非你自行覆盖。
- 脚本流程日志会按 suite 分别落到 `../tmp/integration-logs/<timestamp-pid>/<suite>.log`。
- 测试进程输出会单独落到 `../tmp/integration-logs/<timestamp-pid>/<suite>/tests.log`。
- 脚本默认会在退出时清理 `docker compose` 服务；如需保留容器，传 `--keep-docker`。
- 如果想在一条命令里批量跑多个 suite，又避免服务/端口冲突，可使用 `--down-each-suite`。

# 测试环境搭建

- 本文均以 docker 搭建测试环境为例。[参考](/docs/en/tutorial/prerequisites.md)

# Postgres 环境搭建

[创建 Postgres](/docs/en/tutorial/pg_to_pg.md)

## 如要执行 [双向同步](/docs/zh/cdc/two_way.md) 相关测试
- pg_to_pg::cdc_tests::test::cycle_

- 总共需要创建 3 个 Postgres 示例，并按照 [创建 Postgres](/docs/en/tutorial/pg_to_pg.md) 为每个实例都设置 wal_level = logical。

## 如要执行 [charset 相关测试](../dt-tests/tests/pg_to_pg/snapshot/charset_euc_cn_test)
- 在源和目标分别预建数据库 postgres_euc_cn。

```
CREATE DATABASE postgres_euc_cn
  ENCODING 'EUC_CN'
  LC_COLLATE='C'
  LC_CTYPE='C'
  TEMPLATE template0;
```

# MySQL 环境搭建
[创建 MySQL](/docs/en/tutorial/mysql_to_mysql.md)

## 如要执行 [双向同步](/docs/zh/cdc/two_way.md) 相关测试
- mysql_to_mysql::cdc_tests::test::cycle_

- 总共需要创建 3 个 MySQL 示例

# Mongo
[创建 Mongo](/docs/en/tutorial/mongo_to_mongo.md)

# Kafka
[创建 Kafka](/docs/en/tutorial/mysql_to_kafka_consumer.md)

# StarRocks
[创建 StarRocks](/docs/en/tutorial/mysql_to_starrocks.md)

创建老版本 StarRocks: 2.5.4

```
docker run -itd --name some-starrocks-2.5.4 \
-p 9031:9030 \
-p 8031:8030 \
-p 8041:8040 \
starrocks/allin1-ubuntu:2.5.4
```

# Doris
[创建 Doris](/docs/en/tutorial/mysql_to_doris.md)

# Redis
[创建 Redis](/docs/en/tutorial/redis_to_redis.md)

## 更多版本

- redis 不同版本的数据格式差距较大，我们支持 2.8 - 7.*，rebloom，rejson。
- redis:7.0
- redis:6.0
- redis:6.2
- redis:5.0
- redis:4.0
- redis:2.8.22
- redislabs/rebloom:2.6.3
- redislabs/rejson:2.6.4
- mac 上无法部署 2.8，rebloom，rejson 镜像，可在 EKS(amazon)/AKS(azure)/ACK(alibaba) 上部署，参考目录：dt-tests/k8s/redis。

### 源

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

### 目标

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
