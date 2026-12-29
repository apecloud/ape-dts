# ApeDTS 集成测试

[English](README.md) · [命令速查](#命令速查) · [运行目录](#运行目录) · [自定义套件](#自定义套件) · [Legacy](#legacy)

## 快速开始

从仓库根目录开始。需要 Python 3.10+、Make、venv 和 pip（或 uv）。运行数据库测试还需要
Docker Compose v2、[仓库指定的 Rust 工具链](../rust-toolchain.toml) 和 cargo-nextest。
帮助命令只依赖 Python 标准库。

下面只运行 Redis 7.0 单机同步套件。请先确认宿主机端口 6380 和 6390 可用。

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

`make install` 创建 `dt-tests/scripts/.venv` 并安装依赖。`make check` 检查 Python、依赖和全部配置。
`make test` 只运行 Python 单元测试。后面的 Python 示例都在 `dt-tests/scripts/` 下使用已激活的虚拟环境。

**runner 决定执行顺序，suite 决定测试内容。** 同一 runner 内的 suite 默认串行执行。
每个 suite 指定一套拓扑、各集群的版本和 nextest 筛选表达式。省略 `--suite` 会运行该 runner
下全部启用的套件。例如 `python integration_test.py run mock_test_mysql` 会依次测试 MySQL 5.7 和 8.0。

## 命令速查

基本用法为 `python integration_test.py 命令 [runner ...] [选项]`。位置参数也可写成 `--runner 名称`。
`--suite` 只在一个 runner 内选择套件。可用 `help 命令` 或 `命令 --help` 查看完整示例。

| 命令 | 用途 |
| --- | --- |
| `help [命令]` | 查看命令总览或单个命令的用法、选项和示例。 |
| `list-runners` | 列出有可执行套件的 runner、套件和筛选条件。加 `--json` 只输出名称数组。 |
| `list-suites RUNNER` | 列出这个 runner 中可执行的套件，支持 `--json`。 |
| `list [RUNNER]` | 不带参数列出所有 runner 及描述。指定 runner 查看拓扑、端口、TLS 和链路，包括禁用和仅部署环境的套件。 |
| `filter RUNNER` | 用逻辑或合并并输出 nextest 筛选表达式，无需编译。 |
| `list-cases RUNNER` | 调用 nextest 列出匹配的 Rust 用例。可能触发编译，不启动容器。 |
| `validate [RUNNER]` | 检查 Compose 和任务配置能否渲染。默认检查所有套件，不写文件。 |
| `render` | 将单个套件的 Compose YAML 输出到终端，不落盘。可按 runner、套件名或 `--topo` 选择。 |
| `generate [RUNNER]` | 生成 Compose 和任务 INI，不启动容器。默认生成全部环境，跳过无服务套件。 |
| `run RUNNER ...` | 为每个套件生成配置、启动服务、等待就绪、测试并清理。`run all` 会运行全部启用套件。 |
| `up RUNNER` | 生成并启动一个套件，等待就绪后保留容器。 |
| `wait RUNNER` | 复查已有服务的健康状态和初始化结果。 |
| `test RUNNER` | 在已有环境中使用已保存的 INI 运行测试，保留容器。 |
| `logs RUNNER` | 打印并保存容器日志。`--log-tail` 默认每个服务 200 行。 |
| `down RUNNER` | 对已保存的项目执行 `docker compose down -v`，删除容器、网络和数据卷，保留运行目录。 |
| `ci-matrix` | 输出 GitHub Actions 使用的 runner 矩阵 JSON。 |
| `ci-summary --run-dir ID` | 按 runner 分组，将已保存的结果输出为 Markdown 表格。可指定 runner 和套件，未找到的结果会标记为缺失。 |

### 预览和生成配置

多个套件可能使用同一拓扑。用 `--topo` 明确按拓扑查找，出现多个匹配时加 `--suite`。
`render` 适合检查内容。需要交给 Docker 的文件请用 `generate` 生成，它会按输出目录调整相对挂载路径。

```bash
python integration_test.py help render
python integration_test.py list redis_to_redis --suite redis_7_0_to_redis_7_0
python integration_test.py render --topo pg_star
python integration_test.py render redis_4_0_to_redis_7_0
python integration_test.py generate redis_to_redis --suite redis_7_0_to_redis_7_0 --run-dir preview
docker compose -f ../runs/preview/redis_to_redis/redis_7_0_to_redis_7_0/docker-compose.yml config --quiet
```

### 分步调试

使用同一个 runner、suite 和运行 ID。`up` 已包含等待，默认超时 120 秒，`wait` 用于复查。
若 `up` 中途失败，也请执行 `down` 清理。Redis Cluster 节点无法访问宿主机时，
可在启动前设置 `DT_IT_HOST_IP` 为容器可访问的宿主机 IPv4 地址。

```bash
runner=redis_to_redis
suite=redis_7_0_to_redis_7_0
python integration_test.py up "$runner" --suite "$suite" --run-dir debug --timeout 180
python integration_test.py wait "$runner" --suite "$suite" --run-dir debug
python integration_test.py test "$runner" --suite "$suite" --run-dir debug --show-test-output
python integration_test.py logs "$runner" --suite "$suite" --run-dir debug --log-tail 50
python integration_test.py down "$runner" --suite "$suite" --run-dir debug
```

如需只跑一个 Rust 用例，在 `up` 后、`down` 前执行下面的命令。
`run` 和 `test` 会自动设置 `APE_DTS_INTEGRATION_TEST_RUN_DIR`，直接使用 Cargo 时需指向**单个套件的绝对路径**。

```bash
APE_DTS_INTEGRATION_TEST_RUN_DIR="$(cd .. && pwd)/runs/debug/redis_to_redis/redis_7_0_to_redis_7_0" \
  cargo test -p dt-tests --test integration_test -- \
  --exact redis_to_redis::cdc_7_0_tests::test::cdc_basic_test --nocapture
```

- `run --keep-docker` 只允许选择一个套件。保留现场后可用 `test` 重试，最后用 `down` 清理。
- `run --keep-going` 在失败后继续下一个套件，最终仍返回失败。清理失败时立即停止，避免端口冲突。
- `run` 和 `test` 均支持 `--no-fail-fast` 继续当前套件的剩余用例，`--show-test-output` 显示成功用例的输出。

`run` 和 `test` 在执行结束时打印汇总表，即使失败也会显示。每行包含套件名、结果、耗时、描述及失败或跳过的原因。
失败原因区分配置准备、容器启动、测试和容器清理。如果清理也失败，表中会同时保留两次错误。详细日志位置见下表。
终端和 GitHub Actions 默认使用彩色输出，设置 `NO_COLOR=1` 可关闭颜色。

套件汇总表后显示本次 `run` 或 `test` 的整机资源使用情况，覆盖命令内的容器启停和测试过程。
后台线程每 5 秒采样一次，结束时补采一次。平均值、P80 和 P95 按实际采样间隔加权。
例如 CPU P95 为 82%，表示至少 95% 的采样时长内 CPU 使用率不超过 82%。
峰值取采样最大值，可能遗漏短时尖峰。磁盘空间指 `dt-tests` 所在文件系统，磁盘和网络 I/O 总量包含机器上其他进程的活动。
采集失败不影响测试结果。

`run`、`up` 和 `down` 的容器启动或清理首次失败后，分别等待 1、2、3 秒再重试，最多重试 3 次。
每次启动独立计算就绪超时（`--timeout`，默认 120 秒）。此机制不会重跑测试用例。

## 运行目录

运行产物写入 `dt-tests/runs/`，Git 已忽略该目录。
`--run-dir` 只接受一个以字母或数字开头的目录名，可包含 `_`、`-`、`.`。
`generate`、`up` 和 `run` 默认创建时间戳目录。复用已有环境时，只有唯一匹配才可省略运行 ID。

资源汇总 `resources.json` 和采样明细 `resources.csv` 保存在 `dt-tests/runs/<run-id>/<runner>/`。
一次命令运行多个 runner 时，只在 `dt-tests/runs/<run-id>/` 保存一份整机统计。
GitHub Actions 将两个文件上传到各 runner 的结果归档，并在对应的套件汇总表后展示资源统计。

下面是快速开始示例的目录，展示了一个用例的文件。部分文件只在相应步骤完成后出现。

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

| 路径 | 写入时机和内容 |
| --- | --- |
| `docker-compose.yml` | `generate`、`up` 或 `run` 生成，挂载路径指向 [docker/](docker/)。请保留原位置。 |
| `tasks/` | 保留相对于 [tests/](tests/) 的路径。生成所有匹配链路的 `task_config.ini` 和 `struct_task_config.ini`，实际执行范围由 `cases` 决定。 |
| `tmp/<pid>/` | Rust 使用任务 INI 的进程私有副本修改运行参数。SQL 和 Lua 等文件仍从仓库读取。 |
| `logs/suite.log` | 实时记录单个套件的容器状态、用例结果和诊断信息，纯文本格式，每次运行覆盖。 |
| `logs/compose.log` | 容器启动、清理及每次重试的详细输出，复用目录时追加写入。 |
| `logs/nextest.log` | `run` 或 `test` 的纯文本测试输出。 |
| `logs/docker.log` | `logs` 手动采集，或测试、启动失败时由测试流程尝试采集。 |
| `results/summary.json` | 套件描述、状态、阶段、耗时和原因，供 `ci-summary` 汇总。 |

重新生成同一目录会更新 Compose 和任务配置，移除失效的任务 INI。再次测试会覆盖同名测试日志和结果。
不同目录的项目名和网络名不同，容器名和宿主机端口仍可能相同。切换环境前先清理。
**Compose 和 INI 可能含有凭据，请勿公开整个运行目录。**

## 自定义套件

| 配置 | 作用 |
| --- | --- |
| [test_suites.yaml](scripts/test_suites.yaml) · `--config` | 顶层键为 runner 名。`suites` 按顺序列出套件，`name` 在组内唯一。`enabled: false` 或省略 `cases` 可保留手动部署环境。 |
| [topologies.yaml](scripts/topologies.yaml) · `--topologies` | `images` 按引擎和版本选择 Docker 镜像，`topologies` 定义集群角色和有方向的同步链路。 |

使用 `--topologies FILE` 指定同时包含这两部分的文件。`images` 中的每个版本可以直接填写镜像名，
也可以分别配置 `default` 和 `tls` 镜像。在集群中设置 `tls: true` 开启 TLS。集群可以用 YAML 锚点复用，
端口名和账号字段由 [Jinja2 模板](scripts/templates/) 决定。

runner 和 suite 都可使用单行 `description` 简述版本和测试范围。列表、运行日志和 CI Summary
会展示这些描述，`--json` 列表仍只返回名称。

将下面的内容保存为 `local.yaml`。为每个集群填写带引号的版本号。`overrides` 按角色递归合并，
这里只修改当前套件的目标端口。`cases` 使用 nextest 筛选语法，示例精确匹配一个用例。

```yaml
redis_local:
  description: Redis 7.0 本地同步测试
  suites:
    - name: redis_7_0_to_redis_7_0_basic
      description: Redis 7.0 单机 CDC 基础用例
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

### 并行运行套件

在 runner 的 `suites` 同级设置 `parallel: true` 和 `concurrency: 2`，即可同时运行最多两个套件。
默认串行，启用并行后并发度默认为 2。每个套件内部的 nextest 用例仍串行执行。
可参考上轮 CI 的 CPU、内存 P80/P95 和最低可用磁盘空间选择并发度。本地和 CI 都使用 YAML 中的配置。

调度器按 YAML 顺序优先启动端口可用的套件。端口保留到容器清理完成，等待期间可先启动后面没有冲突的套件。
可用 `overrides` 修改冲突角色的映射端口。例如 MySQL 到 Kafka 的套件将 `src.ports.mysql` 改为 3313，
与使用 3307 的 MySQL 到 ClickHouse 套件并行。Compose 和任务 INI 使用相同的端口配置。
启用并行后，Compose 根据各套件的项目名生成容器名，引擎默认日志写到各套件的 `runtime/` 目录。
自定义用例若依赖其他共享资源，开启并行前也需要做好隔离。

测试失败后，已启动的套件继续执行并清理。只有指定 `--keep-going` 才会继续启动新套件。
容器清理失败时始终停止调度新套件。汇总表保持 YAML 顺序。

### 任务连接与测试用例

任务 INI 中的整值占位符（如 `url={mysql_extractor_url}`）按进程环境、`tests/.env.local`、
`tests/.env` 的优先级解析。随后用集群配置替换主机、端口和已配置的账号密码，保留 URL 的库名和查询参数。
缺少 URL 变量时按引擎构造地址。

通常根据 extractor、sinker 或 checker 的 `db_type` 匹配链路。Redis 还读取 `is_cluster`，
双向、星型和网状拓扑通过 `[data_marker]` 的节点关系识别。无法自动区分时，在原始 INI 中注明拓扑。
只有多条链路仍有歧义时才需要 `src` 和 `dst`，值为集群角色名。生成的 INI 会移除 `[test]`。

```ini
[test]
topo=mongo_sharding_to_standalone
src=src
dst=dst
```

新增用例可参考 [MySQL CDC 示例](tests/mysql_to_mysql/cdc/basic_test/) 和 [Rust 入口](tests/mysql_to_mysql/cdc_tests.rs)。
测试先执行 `src_prepare.sql` 和 `dst_prepare.sql`，启动同步任务后执行 `src_test.sql` 和可选的
`dst_test.sql`，等待同步后比较两端数据。多条 SQL 以分号结尾，避免在字符串或 JSON 中使用 `--`，
测试脚本会将其后的内容当作注释。

### CI 执行方式

[集成测试工作流](../.github/workflows/integration-tests.yml) 动态发现 runner。不同 job 可并行，
组内按 runner 配置调度，每个套件结束后独立清理。特殊 Docker 设置写在 runner 级别，例如 Redis 2.8 的
`ci.classic_docker_image_store: true`。Summary 按 runner 和 suite 展示结果及日志下载链接。
在 **Run integration test suites** 步骤中，每个套件执行期间每 30 秒报告一次耗时。
清理结束后，展开对应的日志分组即可查看各用例结果。分组标题包含描述、耗时、状态和失败原因。
汇总表在分组外直接展示。本地串行运行时终端实时显示日志，并行运行时按套件完成顺序整组输出。

完整的 PostgreSQL 13 主测试分布在 `pg_to_pg` 和 `pg_to_pg_cdc_data` 两组。

## Legacy

### 旧版 Shell 脚本

从仓库根目录进入 `dt-tests/`。[旧脚本](scripts/run-integration-tests.sh) 使用内置矩阵、
[docker-compose.integration.yml](docker-compose.integration.yml) 和 `tests/.env` 中的固定端口。
本地覆盖可放在 `tests/.env.local`。请先关闭占用相同端口的 Python 测试环境。

```bash
cd dt-tests
./scripts/run-integration-tests.sh --help
./scripts/run-integration-tests.sh --list-suites
./scripts/run-integration-tests.sh --suite mysql_to_mysql --all
```

`--all` 对所选 suite 执行启动、等待和测试。脚本默认在退出时或执行 `--down` 时清理整个旧 Compose 项目的服务和卷，其他套件也会受影响。
分步调试时加 `--keep-docker`。下面的精确用例示例中，第一个 `--` 将参数传给 nextest，第二个将参数传给测试筛选器。

```bash
./scripts/run-integration-tests.sh --suite mysql_to_mysql --up --wait --keep-docker
./scripts/run-integration-tests.sh --suite mysql_to_mysql --test --runner nextest --keep-docker
./scripts/run-integration-tests.sh --suite mysql_to_mysql --test --keep-docker -- \
  -- --exact mysql_to_mysql::snapshot_tests::test::snapshot_basic_test
./scripts/run-integration-tests.sh --suite mysql_to_mysql --logs --keep-docker
./scripts/run-integration-tests.sh --suite mysql_to_mysql --down
```

多套件运行可用 `--down-each-suite` 避免端口冲突，`--keep-going` 在失败后继续。
第二条命令只检查全部环境能否启动。

```bash
./scripts/run-integration-tests.sh --suite mysql_to_mysql --suite pg_to_pg \
  --all --down-each-suite --keep-going --log-dir /tmp/dt-it-logs
./scripts/run-integration-tests.sh --suite all --up --wait --down-each-suite --keep-going
```

- 测试通过 cargo-nextest 串行执行。`--show-test-output` 打印成功输出，`--logs-on-failure` 在失败时采集 Docker 日志。
- 默认设置 `RUST_BACKTRACE=1` 和 `RUST_LIB_BACKTRACE=1`，可用环境变量覆盖。
- 默认日志目录为仓库根目录下的 `tmp/integration-logs/<timestamp-pid>/`。`run.log` 为总日志，`<suite>.log` 为流程日志，`<suite>/tests.log` 为测试输出，`<suite>/docker.log` 为采集的容器日志。

### 手动搭建旧环境

参阅 [Docker 准备](../docs/en/tutorial/prerequisites.md)、[MySQL](../docs/en/tutorial/mysql_to_mysql.md)、
[PostgreSQL](../docs/en/tutorial/pg_to_pg.md)、[MongoDB](../docs/en/tutorial/mongo_to_mongo.md)、
[Kafka](../docs/en/tutorial/mysql_to_kafka_consumer.md)、[StarRocks](../docs/en/tutorial/mysql_to_starrocks.md)、
[Doris](../docs/en/tutorial/mysql_to_doris.md) 和 [Redis](../docs/en/tutorial/redis_to_redis.md)。

[双向同步](../docs/zh/cdc/two_way.md) 中的星型和网状用例需要三个实例。PostgreSQL 各实例需设置
`wal_level=logical`。运行 [EUC_CN 字符集用例](tests/pg_to_pg/snapshot/charset_euc_cn_test/) 前，在源端和目标端分别执行以下 SQL。

```sql
CREATE DATABASE postgres_euc_cn
  ENCODING 'EUC_CN'
  LC_COLLATE='C'
  LC_CTYPE='C'
  TEMPLATE template0;
```

以下为 StarRocks 2.5.4 和 Redis 7.0 的手动启动示例。旧版 Redis 7.0、6.2、6.0、5.0、4.0
的源端口依次为 6380–6384，目标端口依次为 6390–6394。若本机无法运行 `redis:2.8.22`、
`redislabs/rebloom:2.6.3` 或 `redislabs/rejson:2.6.4` 等旧镜像，可参考 [Redis Kubernetes 配置](k8s/redis/)。

```bash
docker run -d --name some-starrocks-2.5.4 -p 9031:9030 -p 8031:8030 -p 8041:8040 starrocks/allin1-ubuntu:2.5.4

for pair in src:6380 dst:6390; do
  docker run -d --name "${pair%:*}-redis-7-0" -p "${pair#*:}:6379" redis:7.0 \
    redis-server --requirepass 123456 --save 60 1 --loglevel warning
done
```
