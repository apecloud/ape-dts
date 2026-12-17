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

## 使用 Python 运行集成测试

需要 Python 3.10+、venv 和 pip（或 uv）。服务管理需要 Docker Compose v2，
列举或运行 Rust 用例需要 Cargo 和 cargo-nextest。从仓库根目录开始，以下示例只运行 Redis 7.0 单机套件。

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

`list-batches` 和 `list-suites` 只列出可执行的批次和套件，支持 `--json`，也可使用
`--list-batches-json` 和 `--list-suites-json --batch <名称>`。省略 `cases` 的环境和
`enabled: false` 的套件仍可通过 `list` 查看，也可手动启动。
`list-cases` 调用 nextest 列举匹配的测试，不启动服务。要只看过滤表达式，使用 `filter`。

`run` 自动生成配置、启动服务、等待就绪、设置运行目录、串行执行 nextest 并清理容器和数据卷。
服务启动或测试失败时自动收集容器日志。无服务的套件直接运行 nextest。
本地可以传入多个批次名，省略 `--suite` 时按配置顺序执行套件。上一个套件清理成功后才会启动下一个。
只有明确传入 `run all` 才会选择所有启用的批次。

- `--keep-going` 在失败后继续运行后续套件，最终仍返回失败。容器清理失败时立即停止。
- `--no-fail-fast` 继续当前套件内的剩余用例，`--show-test-output` 同时输出成功用例的日志。
- `run --keep-docker` 保留当前套件的容器，只允许选择一个套件。

调试时可以分步操作。`up` 已包含等待就绪，`wait` 可用于复查。
`test` 使用已保存的配置，保留容器供后续使用。最后用同一个运行目录执行 `down`。

```bash
"$py" integration_test.py up "$batch" --suite "$suite" --run-dir debug-70
"$py" integration_test.py wait "$batch" --suite "$suite" --run-dir debug-70
"$py" integration_test.py test "$batch" --suite "$suite" --run-dir debug-70
"$py" integration_test.py logs "$batch" --suite "$suite" --run-dir debug-70 --log-tail 50
"$py" integration_test.py down "$batch" --suite "$suite" --run-dir debug-70
```

### GitHub Actions 任务树

[test_suites.yaml](scripts/test_suites.yaml) 的顶层键是套件批次（suite batch），
每个数组元素是一个套件（suite），`cases` 是该套件的 nextest 筛选条件。
Summary 中每个批次是一个独立的父任务，负责校验配置。通过后，各套件可在独立的
GitHub 托管 runner 上并行运行，分别清理容器、上传日志和结果。
PR 中套件检查以 `batch / suite` 命名。

增删、重命名或启停套件后，在仓库根目录运行 `make -C dt-tests/scripts workflow`，
将生成的[工作流](../.github/workflows/integration-tests.yml) 一并提交。
调整依赖关系时修改[模板](scripts/templates/integration-tests.yml.j2)，调整测试步骤时修改
[套件的共享操作](../.github/actions/integration-suite/action.yml)。
`make -C dt-tests/scripts check-workflow` 可检查生成文件是否与配置一致。

### Python 脚本结构

[integration_test.py](scripts/integration_test.py) 是命令行入口。实现集中在
[integration/](scripts/integration/) 下，`cli.py` 分发命令，`suites.py` 和
`topology.py` 选择套件并解析拓扑，`compose.py` 和 `task_config.py` 渲染配置，
`docker.py` 管理容器，`runner.py` 调用 nextest 并记录结果。

安装依赖后，在仓库根目录执行 `make -C dt-tests/scripts check test`，即可校验配置并
自动运行 [scripts/tests/](scripts/tests/) 下的 Python 单元测试。该命令不会启动容器。

### 运行目录和生成文件

在 `dt-tests/scripts/` 下运行 `generate`，默认读取 [test_suites.yaml](scripts/test_suites.yaml)。
省略批次名时生成全部套件，也可以选择一个或多个批次，或用 `--suite` 限定单个套件。
`no_services` 没有容器，会跳过。

`generate` 和 `up` 默认每次使用一个新的时间戳目录（例如 `20261217-015253-341665`）。
同一次命令的所有套件共用该目录。要复用一次运行，请传入相同的 `--run-dir`。
参数只接受单个目录名，以字母或数字开头，可包含下划线、点和连字符。空字符串和路径均无效。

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

Git 忽略整个 `dt-tests/runs/` 目录。Compose 和任务 INI 包含测试凭据，权限为 `0600`。
挂载路径相对于套件目录指向 `dt-tests/docker/`，请保留文件位置。
`logs/nextest.log` 保存测试输出，`logs/docker.log` 保存失败或手动请求时采集的容器日志。
`results/summary.json` 记录状态、阶段和耗时。

`up` 先生成 Compose 和任务 INI，再从套件目录启动服务。重复生成时会更新
Compose 和 `tasks/` 中的任务配置，清除已不匹配的任务 INI，保留日志和结果。项目名和网络名按套件目录区分。容器名和宿主机端口仍可能重复，
切换套件前请先关闭当前环境。直接使用 Docker Compose 启动 Redis Cluster 时，
将 `DT_IT_HOST_IP` 设为容器可访问的宿主机 IPv4 地址。

`down` 使用已保存的 Compose 文件清理容器、网络和数据卷，保留运行目录。
指定批次和 `--suite` 后无需读取原批次配置。未指定 `--run-dir` 时，只有一个匹配的
运行目录才会执行清理。若有多个匹配，请用 `--run-dir` 选择要清理的目录。

### 为测试用例生成任务配置

`generate` 和 `up` 在 `tasks/` 下保留相对于 `dt-tests/tests/` 的路径，生成
`task_config.ini` 和 `struct_task_config.ini`。`validate` 检查渲染过程，不写文件。
多个用例可能共用一条链路，因此生成所有匹配的配置。套件的 `cases` 仍用于筛选实际运行的测试。

大部分任务可以省略 `[test]`。渲染器根据 `[extractor]` 和 `[sinker]` 的 `db_type`
匹配有向 `links`。校验任务通常复用 `[sinker]` 的目标连接，缺少目标类型时才读取 `[checker]`。

- Redis 两端分别读取 `is_cluster`。显式的 `true` 和 `false` 必须与拓扑一致。
  缺省或留空时，自动匹配优先使用单机，也可以用 `[test].topo` 指定集群。保留 Rust 运行时探测行为。
- 双向、星型和网状用例按同一用例目录下各子任务的 `[data_marker]` 汇总
  `src_node → dst_node`，匹配完整链路集合。
- Kafka 读写任务按数据库类型识别，元数据中心按 `[metacenter].url` 识别。
  专用 TLS 套件根据证书路径配置匹配，MySQL TLS 还区分 CDC 和普通任务。

仅当连接信息不足以区分拓扑时才在用例 INI 中声明 `[test]`。例如，MongoDB
分片到单机的源端和目标端都使用 `db_type=mongo`，只需指定拓扑名。

```ini
[test]
topo=mongo_sharding_to_standalone
```

Redis 模块、Kafka 测试中用于准备和校验的直连任务，以及使用 `mysql_with_meta` 的
MySQL Lua 用例也显式指定拓扑。仍有多条候选链路时，可填写 `src`、`dst`，
值为拓扑 `clusters` 下的角色名，优先于 `[data_marker]` 中的节点名。
无效或有歧义的显式绑定会报错。`[test]` 不写入生成文件。

整项 `{变量名}` 按进程环境、`tests/.env.local`、`tests/.env` 的顺序取值。
同一文件里重复定义的变量取第一次的值（包括空值），与 Rust 一致。再按拓扑与
套件 `overrides` 合并后的集群设置替换主机、端口和已配置的账号密码。
保留 URL 中的库名、查询参数和片段。找不到 URL 变量时按引擎构造连接地址。

从仓库根目录运行以下示例。`APE_DTS_INTEGRATION_TEST_RUN_DIR` 指向**单个套件的绝对路径**。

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

Rust 将生成的 INI 复制到套件的 `tmp/<pid>/` 下再修改运行时参数。缺少所需文件会报错。
SQL 和 Lua 等输入仍从仓库读取。未设置该环境变量时沿用原来的 `.env` 流程。

### 按拓扑名称渲染

`render` 只向终端输出 YAML，不创建文件或目录。用 `--topo` 在所有批次中查找拓扑。
多个套件使用同一拓扑时，用 `--suite` 选择其中一个。直接传入名称时依次匹配批次、
拓扑和套件。

```bash
.venv/bin/python integration_test.py render --topo pg_star
.venv/bin/python integration_test.py render --topo redis_to_redis --suite redis_7_0_to_redis_7_0
.venv/bin/python integration_test.py render redis_4_0_to_redis_7_0
```

[topologies.yaml](scripts/topologies.yaml) 直接定义一个测试场景的集群和链路。
`clusters` 下的键是拓扑内的角色，`name` 是 Compose 服务名或服务名前缀。
`template` 选择 [Jinja2 模板](scripts/templates)，模板决定 `ports` 下的端口名。
`links` 中每一对角色表示一条从源端到目标端的同步链路。

将下例保存为 `local.yaml`，执行
`.venv/bin/python integration_test.py render --topologies local.yaml pg_to_pg_check` 查看渲染结果。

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
同一套件内，同名集群的配置和版本必须一致，多个角色共享的集群只渲染一次。不同套件可以复用服务名和端口。

每个集群的 `tls` 默认为 `false`。只修改某个套件时，使用下文的 `overrides`。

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
`generate`、`up` 和 `run` 会用同一份集群配置生成 Compose 和对应的任务连接参数。

### 选择一个套件

同一测试场景的不同版本放在一个批次里。用 `list` 查看 `mock_test_mysql`、
`mock_test_pg` 或 `redis_to_redis` 下的套件，再用 `--suite` 选择版本和拓扑。
原有 shell 脚本的 suite 名称保持不变。

内置同步批次的名称不含版本号。套件在每个引擎名后写上版本号，用下划线代替小数点。
例如，`redis_to_redis` 下的 Redis 7.0 单机同步用 `redis_7_0_to_redis_7_0`，
星型同步用 `redis_7_0_to_redis_7_0_star`。跨版本同步分别写出两端版本，
如 `redis_4_0_to_redis_7_0`。镜像仍由 `versions` 决定。

[test_suites.yaml](scripts/test_suites.yaml) 的顶层键是测试批次名，数组中的每个套件对应一次独立的环境部署。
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

`overrides` 按角色递归合并配置，只影响当前套件。例如 `pg_13_to_pg_17` 只修改目标端的
TLS 和端口，保留源端配置。将继承的可选字段设为 `null` 可以移除该字段。
不能覆盖 `name`、`template`、`engine`、`version` 或 `image`。内置批次中的端口覆盖
用于匹配现有测试连接地址，CLI 保留源 `.env` 和 INI 文件。

`cases` 是 nextest 过滤表达式列表，只部署环境可以省略。无需服务的套件可以
只填写 `cases`。`filter` 用逻辑或合并所选表达式。以下命令只校验、渲染和列出用例。

```bash
.venv/bin/python integration_test.py validate --config example.yaml --topologies local.yaml
.venv/bin/python integration_test.py render --config example.yaml --topologies local.yaml pg_to_pg --suite pg_13_to_pg_17
filters=$(.venv/bin/python integration_test.py filter --config example.yaml pg_to_pg --suite pg_17_to_pg_17_star) &&
  cargo nextest list -p dt-tests --test integration_test -E "$filters"
```

`list` 查看套件、拓扑、版本、端口和用例。`validate` 默认独立检查所有套件。
两者与 `filter` 都可用 `--suite` 限定范围。`render`、`up` 和 `down` 一次只处理一个
套件。只有一个套件的批次可省略 `--suite`。可用 `--topologies` 和 `--images`
指定其他文件。

单独执行 `up` 失败后也需使用对应运行目录执行 `down`。`up` 默认等待健康检查和初始化完成 120 秒，可用 `--timeout` 调整。
如果 Redis Cluster 容器无法访问自动探测的宿主机地址，可设置 `DT_IT_HOST_IP`。

## 原有 Shell 集成测试脚本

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
