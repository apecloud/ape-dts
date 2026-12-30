# 配置详情

不同任务类型需要不同的参数，详情请参考 [任务模版](/docs/templates/) 和 [教程](/docs/en/tutorial/)。

版本之间的配置变化请参考 [配置变更记录](/docs/zh/config_changelog.md)。

# [extractor]

| 配置                 | 作用                                                                                                   | 示例                                                                                                 | 默认                                                                                   |
| :------------------- | :----------------------------------------------------------------------------------------------------- | :--------------------------------------------------------------------------------------------------- | :------------------------------------------------------------------------------------- |
| db_type              | 源端数据库类型                                                                                         | mysql                                                                                                | 必填                                                                                   |
| extract_type         | 拉取类型，支持值由 `db_type` 决定                                                                      | snapshot                                                                                             | 必填                                                                                   |
| url                  | 数据库 URL；账号密码可写入 URL，也可单独配置                                                           | `mysql://127.0.0.1:3307`                                                                             | 空                                                                                     |
| username             | 数据库连接账号                                                                                         | root                                                                                                 | 空                                                                                     |
| password             | 数据库连接密码                                                                                         | password                                                                                             | 空                                                                                     |
| ssl_mode             | MySQL/PostgreSQL/MSSQL/Redis/MongoDB TLS 模式，可选 `disable`、`require`、`verify_ca`、`verify_full`。 | verify_ca                                                                                            | 不设置                                                                                 |
| ssl_ca_path          | MySQL/PostgreSQL/MSSQL/Redis/MongoDB TLS 校验使用的 CA 证书路径                                        | /etc/ssl/certs/ca.pem                                                                                | 空                                                                                     |
| ssl_client_cert_path | 客户端证书 PEM 路径；MongoDB 使用证书和私钥合并的 PEM 文件；MSSQL 不支持                               | /etc/ssl/client.crt                                                                                  | 空                                                                                     |
| ssl_client_key_path  | 客户端私钥 PEM 路径；为空时从 ssl_client_cert_path 指定的合并 PEM 读取；MongoDB 必须使用合并文件       | /etc/ssl/client.key                                                                                  | 空                                                                                     |
| max_connections      | 源端连接池最大连接数                                                                                   | 10                                                                                                   | 10                                                                                     |
| batch_size           | 批量拉取行数；使用 chunk 切分时，也作为源端目标 chunk 大小                                             | 10000                                                                                                | `[pipeline].buffer_size / 有效 snapshot 并发数。为0的话直接使用[pipeline].buffer_size` |
| max_rps              | 源端每秒最大记录数，`0` 表示不限制                                                                     | 1000                                                                                                 | 0                                                                                      |
| max_mbps             | 源端每秒最大 MiB，`0` 表示不限制                                                                       | 100                                                                                                  | 0                                                                                      |
| app_name             | 连接应用名，当前用于 MongoDB                                                                           | APE_DTS                                                                                              | APE_DTS                                                                                |
| parallel_type        | 全量拉取并发策略                                                                                       | table                                                                                                | table                                                                                  |
| parallel_size        | 源端 snapshot worker 上限                                                                              | 4                                                                                                    | 1；兼容回退到 `[runtime].tb_parallel_size`                                             |
| partition_cols       | MySQL/PostgreSQL 全量同步的数据切分列，每张表只支持一列                                                | json:[{"db":"db_1","tb":"tb_1","partition_col":"id"},{"db":"db_2","tb":"tb_2","partition_col":"id"}] | 空                                                                                     |
| is_direct_connection | MongoDB driver 的 `directConnection` 选项                                                              | true                                                                                                 | 不设置（使用 driver 默认行为）                                                         |
| is_cluster           | Redis snapshot/CDC/snapshot-and-CDC 是否使用集群模式                                                   | true                                                                                                 | 不设置或空（根据实际连接的 Redis 节点自动判断）                                        |
| rdb_split_threshold_mb | Redis 快照拆分阈值（十进制 MB）。DUMP 大小达到阈值时拆分支持的 key，设为 `0` 时拆分所有支持的 key | 10 | 512 |

## url 转义

- 如果用户名/密码中包含特殊字符，需要对相应部分进行通用的 url 百分号转义，如：

```
create user user1@'%' identified by 'abc%$#?@';
对应的 url 为：
url=mysql://user1:abc%25%24%23%3F%40@127.0.0.1:3307?ssl-mode=disabled
```

通过 `username`、`password` 单独配置的账号密码会由 DTS 做百分号编码后合并进 URL。设置
`ssl_mode` 后，`ssl_ca_path` 仍是可选项；是否必须提供 CA 取决于校验模式和服务端 TLS 配置。

## MySQL 和 PostgreSQL TCP keepalive

SQLx 连接默认在空闲 90 秒后发送首次探测。探测未收到响应时，每隔 75 秒再次探测，重试次数为 9。
PostgreSQL URL 可通过 `keepalives_idle`、`keepalives_interval` 和 `keepalives_count` 分别覆盖默认值，
也可通过 `keepalives=0` 关闭探测。这些设置不影响 CDC 复制流。

## TLS 配置

`ssl_mode` 控制客户端对 TLS 连接及服务端证书的要求：

- `disable`：明文，不使用 TLS。
- `require`：只加密，不验证服务端证书和主机名。
- `verify_ca`：加密，并通过受信任 CA 校验服务端证书链。
- `verify_full`：在 `verify_ca` 基础上，再校验 URL 主机名/IP 是否匹配证书 SAN。

客户端证书认证由服务端独立配置。任意加密模式都可以提供客户端证书；
`verify_full` 本身不要求客户端证书。

MySQL、PostgreSQL、Redis 通过 `ssl_client_cert_path` 和 `ssl_client_key_path` 配置 PEM 客户端身份，
适用于元数据、checkpoint 等连接。MySQL CDC 例外：当前 binlog 驱动仅支持 `disable`/`require`，
不支持客户端证书；遇到不支持的配置直接报错，不降级。私钥路径为空时，从证书路径指定的合并 PEM 中读取。
MongoDB 必须在 `ssl_client_cert_path` 指定证书和私钥合并的 PEM，`ssl_client_key_path` 留空。
MSSQL 不支持客户端证书，配置这些输入会报错。

`verify_ca` 的驱动限制：

- Redis、PostgreSQL CDC 跳过主机名校验，但仍验证证书链。
- 当前 SQLx rustls 驱动映射了 `verify_ca`，但未处理新版 rustls 的
  `NotValidForNameContext` 错误，因此 MySQL/PostgreSQL 普通查询连接在此模式下仍会拒绝主机名不匹配。
- MongoDB rustls 后端和 MSSQL Tiberius 驱动没有独立的主机名开关，
  所以它们的 `verify_ca` 目前与 `verify_full` 执行相同的服务端校验。

MSSQL 支持四种模式，两种验证模式都必须配置 `ssl_ca_path`；显式 SSL 配置优先于
URL、ADO.NET、JDBC 中的加密和证书信任选项。

### 任务支持情况

下表描述当前分支中本次涉及的五个引擎；`verify_ca` 的驱动限制见上文。

| 引擎       | ssl_mode                                         | struct | snapshot | CDC                         | checker    |
| ---------- | ------------------------------------------------ | ------ | -------- | --------------------------- | ---------- |
| MySQL      | `disable`、`require`                             | 支持   | 支持     | 支持                        | 支持       |
| MySQL      | `verify_ca`、`verify_full`                       | 支持   | 支持     | 不支持（binlog 驱动限制）   | 支持       |
| PostgreSQL | `disable`、`require`、`verify_ca`、`verify_full` | 支持   | 支持     | 支持                        | 支持       |
| MSSQL      | `disable`、`require`、`verify_ca`、`verify_full` | 支持   | 支持     | 不支持                      | 全量、结构校验 |
| Redis      | `disable`、`require`、`verify_ca`、`verify_full` | 不支持 | 支持     | 支持（含 snapshot-and-CDC） | 不支持     |
| MongoDB    | `disable`、`require`、`verify_ca`、`verify_full` | 支持   | 支持     | 支持                        | 支持       |

TLS 测试和 fixture 统一放在 `dt-tests/tests/tls/`，引擎、架构和版本目录同级排列
（如 `mongo_shard`、`redis_cluster_6_2`），目录内按任务类型组织 fixture；公共测试 harness
切换 SSL 参数，各级别复用同一套 prepare 数据。集成测试脚本分别使用
`tls`（MySQL/PostgreSQL/MSSQL）、`mongo_to_mongo_tls`、`redis_to_redis_tls` 三个 suite。
`tls` suite 覆盖上表 MySQL/PostgreSQL/MSSQL 的所有可用组合。Redis TLS 测试覆盖
snapshot-and-CDC，包括集群只加密场景；MongoDB TLS 测试覆盖 `require` 的 snapshot/struct/CDC
及分片场景，同时包含 `verify_full` snapshot。MongoDB checker、验证级别的集群工作流
复用相同的客户端配置映射，但本次没有专门的 TLS E2E 用例。

支持客户端证书的 TLS 任务账号和服务端均强制验证可信客户端证书。MySQL CDC
使用独立的源端/目标端容器，只要求加密，不要求客户端证书；MSSQL 不支持 TLS 客户端证书。

## Redis TLS

- Redis URL 支持 `redis://` 和 `rediss://`。未设置 `ssl_mode` 时，`redis://` 使用明文，`rediss://` 使用 TLS 但不校验服务端证书。
- Redis 支持 `disable`、`require`、`verify_ca` 和 `verify_full`。两种校验模式都必须配置 `ssl_ca_path`：`verify_ca` 校验 CA 信任链，`verify_full` 还校验 URL 主机名/IP 是否匹配证书 SAN。
- 显式 `ssl_mode` 的优先级高于 URL scheme 和 fragment。两种校验模式都会把 DNS URL host 作为 SNI 发送。
- 上述规则同时应用于普通 Redis 命令连接和 PSYNC 复制流连接，也会保留到自动发现的 Redis Cluster 节点 URL。
- Redis Cluster 使用任一校验模式时，每个节点都必须提供由配置 CA 签发的证书；使用 `verify_full` 时，自动发现的每个节点主机名/IP 还必须匹配该节点证书的 SAN。

## MongoDB TLS

- MongoDB 使用驱动的 rustls 后端。未设置 `ssl_mode` 时，TLS 配置由 MongoDB URI 决定，包括驱动对 `mongodb+srv://` 的默认行为。
- `disable` 关闭 TLS；`require` 只加密，不校验服务端证书和主机名，无需 CA 文件。
- `verify_ca` 和 `verify_full` 都必须配置 `ssl_ca_path`，rustls 会同时校验证书信任链和主机名。两者在 MongoDB 中行为相同：URI 中的主机名或 IP 必须匹配服务端证书 SAN。
- 显式 `ssl_mode` 会替换 URI 中的 TLS 配置。这些设置适用于 extractor、sinker 和数据库 checkpoint 连接，支持副本集和分片集群。

## extractor.parallel_type

- `table`：把全量并发度分配给多张表。若 `parallel_size=4`，则最多可同时拉取 4 张表。
- `chunk`：把全量并发度分配给单表内部的 chunk 切分。若 `parallel_size=4`，则单张表最多可同时运行 4 个 chunk worker。
- 当 `parallel_type=chunk` 时，`[extractor].batch_size` 也作为目标 chunk 大小。chunk 边界会受实际数据分布影响，因此实际行数可能有偏差，但 extractor 会尽量让每个 chunk 接近 `batch_size`。
- 这两种模式下，真正控制并发上限的都是 `parallel_size`。
- MySQL 和 PostgreSQL 的 snapshot extractor 同时支持 `table` 与 `chunk`。
- MongoDB 的 snapshot extractor 当前只支持 `table`，不支持 `chunk`。
- 废弃兼容说明：`[runtime] tb_parallel_size` 仅作为旧配置兼容 fallback 保留，只有在未设置 `[extractor] parallel_size` 时才会生效。

## Redis 源端集群模式

- `[extractor].url` 可以指向源端集群中任意可访问的节点。DTS 会通过 `CLUSTER NODES` 发现所有源端 master 节点，并为每个 master 启动一个 PSYNC extractor。
- `[extractor].is_cluster` 默认留空。留空时，DTS 会连接 `[extractor].url` 对应的 Redis 节点，并根据节点实际返回的 cluster 状态自动判断是否使用 Redis Cluster 模式。
- `[extractor].is_cluster=true` 时，DTS 强制按 Redis Cluster 模式处理，会发现并同步整个源端集群。
- `[extractor].is_cluster=false` 时，DTS 强制按单节点 Redis 处理，只对 `[extractor].url` 指向的节点执行 PSYNC。该模式可用于源端实际是 Redis Cluster，但只希望同步其中一个节点的场景。

## Mongo 源端连接模式

- `[extractor].is_direct_connection` 会映射到 MongoDB driver 的 `directConnection` 选项。
- 省略该配置时，由 driver 根据 URL 自动推断拓扑。Replica set 和 sharded cluster 场景推荐保持省略。
- 只有明确需要直连某个 MongoDB 节点时才设置该参数。连接 sharded cluster 的 `mongos`
  执行 CDC 或 snapshot 时，不要设置为 `true`。

# [sinker]

| 配置                           | 作用                                                                                                              | 示例                     | 默认                                                        |
| :----------------------------- | :---------------------------------------------------------------------------------------------------------------- | :----------------------- | :---------------------------------------------------------- |
| db_type                        | 目标数据库类型                                                                                                    | mysql                    | 除 `sink_type=dummy` 外必填                                 |
| sink_type                      | 目标端操作类型，支持值由 `db_type` 决定                                                                           | write                    | 有 `[sinker]` 时为 write；standalone checker 省略时为 dummy |
| url                            | 数据库 URL；账号密码可写入 URL，也可单独配置                                                                      | `mysql://127.0.0.1:3307` | 空                                                          |
| username                       | 数据库连接账号                                                                                                    | root                     | 空                                                          |
| password                       | 数据库连接密码                                                                                                    | password                 | 空                                                          |
| ssl_mode                       | MySQL/PostgreSQL/MSSQL/Redis/MongoDB TLS 模式，可选 `disable`、`require`、`verify_ca`、`verify_full`。            | verify_ca                | 不设置                                                      |
| ssl_ca_path                    | MySQL/PostgreSQL/MSSQL/Redis/MongoDB TLS 校验使用的 CA 证书路径                                                   | /etc/ssl/certs/ca.pem    | 空                                                          |
| ssl_client_cert_path           | 客户端证书 PEM 路径；MongoDB 使用证书和私钥合并的 PEM 文件；MSSQL 不支持                                          | /etc/ssl/client.crt      | 空                                                          |
| ssl_client_key_path            | 客户端私钥 PEM 路径；为空时从 ssl_client_cert_path 指定的合并 PEM 读取；MongoDB 必须使用合并文件                  | /etc/ssl/client.key      | 空                                                          |
| batch_size                     | 批量写入行数，必须大于 `0`                                                                                        | 200                      | 200                                                         |
| max_connections                | 目标端连接池最大连接数                                                                                            | 10                       | 10                                                          |
| max_rps                        | 目标端每秒最大记录数，`0` 表示不限制                                                                              | 1000                     | 0                                                           |
| max_mbps                       | 目标端每秒最大 MiB，`0` 表示不限制                                                                                | 100                      | 0                                                           |
| replace                        | 插入冲突时是否替换已有行，适用于 MySQL/PostgreSQL 全量及增量任务                                                  | false                    | true                                                        |
| disable_foreign_key_checks     | 写入 MySQL/PostgreSQL 时是否禁用外键检查                                                                          | true                     | true                                                        |
| transaction_isolation          | MySQL/TiDB 目标端事务隔离级别：`default`、`read_uncommitted`、`read_committed`、`repeatable_read`、`serializable` | read_committed           | default                                                     |
| conflict_policy                | 结构迁移冲突策略：`interrupt` 或 `ignore`                                                                         | interrupt                | interrupt                                                   |
| app_name                       | 连接应用名，当前用于 MongoDB                                                                                      | APE_DTS                  | APE_DTS                                                     |
| is_direct_connection           | MongoDB driver 的 `directConnection` 选项                                                                         | true                     | 不设置（使用 driver 默认行为）                              |
| is_cluster                     | Redis 是否使用集群模式                                                                                            | true                     | 不设置或空（根据实际连接的 Redis 节点自动判断）             |
| method | Redis 快照写入兼容配置。`rewrite` 强制拆分所有支持的 key，`restore` 沿用抽取端阈值 | restore | restore |
| ttl_tolerance_ms               | 仅用于 Redis 独立 snapshot check：到期时间比较允许的误差（毫秒）                                                  | 1000                     | 10000                                                       |
| mongo_require_shard_key_filter | MongoDB update/delete/upsert filter 缺少完整目标 shard key 时是否提前失败                                         | true                     | true                                                        |

## Redis 快照写入

`[extractor].rdb_split_threshold_mb` 适用于 `snapshot`、`snapshot_file` 和 `snapshot_and_cdc` 的快照阶段。阈值默认为 512 MB（512,000,000 字节）。DUMP 大小包含类型、编码后的值、版本和校验和。

- 小于阈值的 key 使用一条 `RESTORE` 写入。
- 达到或超过阈值时，抽取端拆分支持的 String、List、Set、ZSet、Hash 和 Stream，写入端使用 Redis 命令重建。
- 设置 `rdb_split_threshold_mb=0` 可拆分所有支持的 key。为兼容旧配置，Redis 写入任务设置 `[sinker].method=rewrite` 时，实际拆分阈值固定为 `0`，即使已显式配置其他阈值。独立校验不受 `method` 影响。CDC 命令和 RDB 中的 `SCRIPT LOAD` 原样写入。

请使用相同版本的 Redis，或迁移到更高版本。向低版本迁移时，如果目标端缺少改写所需的命令或参数，例如设置 Hash 字段过期时间的 `HPEXPIREAT`，任务可能在执行 `DEL` 后失败。Module 和包含命令无法还原的元数据（例如已删除但仍待确认的消息）的 Stream 始终使用 `RESTORE`。目标端需要支持相应的序列化格式并安装所需模块。

重建 Stream 消费者会重置其空闲时间。对于没有待确认消息的消费者，写入端在 Redis 6.2 及以上使用 `XGROUP CREATECONSUMER`。在 Redis 5.0 和 6.0 上，写入端使用 `XREADGROUP GROUP <group> <consumer> STREAMS <key> 0` 读取消费者的空历史记录，不推进消费组进度。主从切换或 AOF 重放后，隐式创建的消费者可能丢失。

每条快照写入命令对应一条队列记录，按记录数限流时单独计数。每个拆分的 key 末尾还有一条元数据记录，写入端会跳过它。改写集合时，抽取端先将删除操作放入队列，再依次放入成员数据。写入端根据目标 Redis 版本构造写入命令，按顺序执行同一 key 的命令，每批最多写入 `batch_size` 条。改写字符串时用一条 `SET` 覆盖。有过期时间的 key 最后用 `PEXPIREAT` 设置源端的绝对毫秒时间戳。

改写 List、Set、ZSet 和 Hash 时，抽取端按需读取成员并逐个入队。打包或压缩的节点仍需在内存中容纳当前数据块。抽取端在达到阈值前同时保留原始编码和已解析的成员。确定改写后释放原始编码，先输出已解析的成员，再继续读取。未拆分的 key 同时携带原始编码和解析对象。Stream 仍需完整解析后才能决定是否改写。队列的字节限制不包含各分片的解析缓冲区。

重建期间可以读到部分数据。如果后续成员解析失败，任务会报错，先前发出的命令可能已经生效。解析失败或任务中断都可能留下未设置 TTL 的不完整 key。重新执行快照时会从头重建该 key。如果源 key 在下次快照前已消失，目标端可能留有残值。

Redis 独立快照校验复用 `[extractor].rdb_split_threshold_mb`（默认 512 MB）。未拆分的 key 沿用完整内容校验。对于拆分的 key，仅校验是否存在、类型、key 的 TTL 和逻辑长度。String 比较解码后的字节数，Hash 比较字段数，List、Set 和 ZSet 比较成员数，Stream 比较未删除的消息数。设为 `0` 时所有可拆分的 key 都仅按长度比较内容，可能漏掉等长的内容、顺序、分数或消息 ID 差异。校验不支持 Hash 字段过期时间。

## Redis 目标端集群模式

- `[sinker].url` 可以指向目标端集群中任意可访问的节点。DTS 会通过 `CLUSTER NODES` 发现所有目标端 master 节点，并按 key slot 将 Redis 命令路由到对应节点。
- Redis 目标端集群模式下，DTS 会按目标端 master 节点创建 sinker，不会用 `[parallelizer].parallel_size` 限制 sinker 数量。
- `[sinker].is_cluster` 默认留空。留空时，DTS 会连接 `[sinker].url` 对应的 Redis 节点，并根据节点实际返回的 cluster 状态自动判断是否使用 Redis Cluster 模式。
- `[sinker].is_cluster=true` 时，DTS 强制按 Redis Cluster 模式写入目标端集群。
- `[sinker].is_cluster=false` 时，DTS 强制按单节点 Redis 写入，只写入 `[sinker].url` 指向的节点。

## Mongo 目标端连接和 shard key 模式

- `[sinker].is_direct_connection` 会映射到 MongoDB driver 的 `directConnection` 选项。省略该配置时，
  由 driver 根据 URL 自动推断拓扑。目标端是 sharded cluster 时，应通过 `mongos` 连接，不要设置为 `true`。
- `[sinker].mongo_require_shard_key_filter=true` 是默认行为。目标 collection 是 sharded collection 时，
  DTS 会检查 update/delete/upsert 的 filter 是否包含完整目标 shard key，缺少 shard key 字段时提前失败。
- 普通迁移建议保持 `mongo_require_shard_key_filter=true`。只有明确接受 MongoDB 服务端路由行为时，
  才建议设置为 `false`，例如在兼容 MongoDB 版本上进行受控的 best-effort 迁移。

# [checker]

通用的数据/结构校验参数。该 section 对应以下模式：

- standalone snapshot/struct/check-log：设置 `[sinker].sink_type=check`。目标连接、认证、TLS、
  连接数以及数据库专属参数全部沿用 `[sinker]` 配置。
- inline snapshot：使用 `extract_type=snapshot`、`[sinker].sink_type=write`，并增加
  `[checker]` section。每次 sink 成功后同步执行校验。
- inline CDC：使用 `extract_type=cdc`、`[sinker].sink_type=write`，并设置
  `[checker_cdc].is_enabled=true`。写入后通过 CDC checker queue 异步校验。

| 配置                    | 作用                                                  | 示例  | 默认                  |
| :---------------------- | :---------------------------------------------------- | :---- | :-------------------- |
| batch_size              | 单次 checker 查询的最大行数                           | 200   | 200                   |
| sample_percent          | snapshot/CDC 校验的百分比抽样                         | 25    | 空（校验全部行/变更） |
| recheck_count           | 临时不一致的重试次数                                  | 4     | 0                     |
| recheck_interval_secs   | 重试间隔（秒）                                        | 5     | 0                     |
| recheck_queue_size      | 待重试行数上限          | 10000 | 10000                 |
| recheck_queue_memory_mb | 待重试数据内存上限（MiB） | 256   | 256                   |

说明：

- checker 仅支持 `[pipeline].pipeline_type=basic`。
- `sample_percent` 有效范围为 `1..=100`，只适用于 snapshot check 和 inline CDC check。
  Standalone snapshot 对 MySQL、PostgreSQL、MSSQL、MongoDB 源端在抽取阶段采样。Redis 完整读取 RDB，在比较时按 DB/key hash 采样。inline snapshot/CDC 会完整写入，再在 fetch 目标数据前按
  key hash 确定性采样。
- Standalone snapshot check 支持 MySQL、PostgreSQL、MSSQL、MongoDB、Redis；standalone struct check
  支持 MySQL、PostgreSQL、MSSQL、MongoDB。
- Inline snapshot check 支持 MySQL、PostgreSQL、MSSQL、MongoDB 写入目标。
- MSSQL snapshot 校验开启 `[checker_output].output_revise_sql=true` 后，将修复用的 INSERT 和 UPDATE 写入 `sql.log`。只有计算列或标识列存在差异时，仅记录差异日志。
- inline CDC reconciliation 不使用 `recheck_count` 和 `recheck_interval_secs`。
- MySQL/PostgreSQL/MongoDB 行数据校验的 retry buffer 达到行数或内存上限时，不会丢弃结果；
  新发现的不一致会跳过重试并立即输出。Redis 重试保留当前输入批次，不使用这两个配置。

## Standalone 目标示例

```ini
[extractor]
db_type=mysql
extract_type=snapshot
url=mysql://source-host:3306

[sinker]
db_type=mysql
sink_type=check
url=mysql://target-host:3306
username=root
password=target-password
max_connections=8

[checker]
batch_size=200
sample_percent=25
recheck_count=4
recheck_interval_secs=5
recheck_queue_size=10000
recheck_queue_memory_mb=256
```

# [checker_output]

校验结果输出配置。省略该 section 时，默认写入 `runtime.log_dir/check` 下的本地日志。

| 配置                  | 作用                                             | 示例        | 默认                               |
| :-------------------- | :----------------------------------------------- | :---------- | :--------------------------------- |
| output_type           | 输出介质：`logs` 或 `s3`                         | logs        | logs                               |
| output_full_row       | diff 日志是否包含完整源端/目标端行               | false       | false                              |
| output_revise_sql     | 是否生成修复语句到 `sql.log`                     | true        | false                              |
| revise_match_full_row | 生成修复语句时是否用完整行作为匹配条件           | false       | false                              |
| check_log_dir         | 本地校验日志目录                                 | /tmp/check  | 空（使用 `runtime.log_dir/check`） |
| check_log_file_size   | `diff.log`、`miss.log`、`sql.log` 单文件大小上限 | 100mb       | 100mb                              |
| check_log_max_rows    | `diff.log`/`miss.log` 最大行数                   | 1000        | 1000                               |
| s3_bucket             | S3 bucket，`output_type=s3` 时必填               | my-bucket   | -                                  |
| s3_access_key_id      | S3 access key                                    | AKIA...     | 空                                 |
| s3_secret_access_key  | S3 secret key                                    | \*\*\*\*    | 空                                 |
| s3_region             | S3 region                                        | us-east-1   | 空                                 |
| s3_endpoint           | 自定义 S3 endpoint                               | https://... | 空                                 |
| s3_root_dir           | S3 helper 使用的本地/挂载根目录                  | /tmp/check  | 空                                 |
| s3_root_url           | S3 helper 使用的根 URL                           | s3://bucket | 空                                 |
| s3_key_prefix         | 上传日志的 key prefix                            | task1/check | 空                                 |

`output_type=s3` 仅支持 standalone snapshot check 和 inline CDC check。S3 模式仍会使用配置的
本地滚动日志目录和限制，再执行上传。Struct check、check-log review 和 inline snapshot check
只支持 `output_type=logs`。

# [checker_cdc]

仅用于 CDC 异步校验的配置。

| 配置                    | 作用                           | 示例 | 默认  |
| :---------------------- | :----------------------------- | :--- | :---- |
| is_enabled              | 启用 inline CDC check          | true | false |
| queue_size              | 待处理 CDC checker batch 数    | 200  | 200   |
| check_log_interval_secs | CDC 校验结果周期输出间隔（秒） | 30   | 30    |

Inline CDC check 还要求：

- `[extractor].extract_type=cdc`
- `[sinker].sink_type=write`，目标为 MySQL/PostgreSQL
- `[parallelizer].parallel_type=rdb_merge`
- `[resumer].resume_type=from_target` 或 `from_db`

CDC checker queue 用于主动与迁移 pipeline 解耦；队列满时淘汰最旧的待处理 batch，不阻塞写入。
Checker 处理/输出失败只记录日志，不让主 CDC 写入链路失败。Snapshot 和 struct check 不使用该队列。

# [source.]

通过这些配置选择需要同步的数据，排除指定对象，或修改目标库、表、列和 Kafka topic。

| 配置段                                   | 用途                                             |
| ---------------------------------------- | ------------------------------------------------ |
| `[source.db]`                            | MySQL 等数据库、MongoDB 数据库或 Redis 库编号    |
| `[source.key]`                           | Redis Key 过滤                                   |
| `[source.schema]`                        | PostgreSQL schema；SQL Server 的 `数据库.schema` |
| `[source.table]` / `[source.collection]` | 表或 MongoDB 集合                                |
| `[source.column]`                        | 数据列的选择、排除和名称映射                     |
| `[filter].do_events`                     | insert、update、delete 事件                      |
| `[filter].do_ddls` / `[filter].do_dcls`  | DDL / DCL 类型                                   |
| `[filter].do_structures`                 | 结构迁移的对象类型                               |
| `[filter].ignore_cmds`                   | Redis 命令                                       |

```ini
[source.db]
include=inventory
route=inventory:archive

[source.table]
exclude=inventory.tmp*
where_conditions=inventory.orders:"id > 100"
route=inventory.orders:archive.order_history
```

上例选择 `inventory`，排除 `tmp` 开头的表，将数据写入 `archive`。其中 `orders` 写入 `order_history`；全量迁移或全量校验时仅查询 `id > 100` 的行。

`include` / `exclude` 支持 `*`、`?` 和正则；`route` 使用精确名称。

`to_<kind>` 表示分发映射，决定数据发送到目标端的哪个资源；`<kind>` 是接收资源的类型，`to_topic` 是分发到 Kafka topic 的特例。分发映射放在源资源对应的配置段下，例如 `[source.table]`。`route` 修改数据中的资源名称，分发映射选择接收位置。完整的 MySQL → Kafka → MySQL 拓扑、生产/消费任务配置及落表结果见[分发示例](rules.md#拓扑示例mysql--kafka--mysql)。

完整字段、匹配优先级和各数据库用例见[过滤与路由配置](rules.md)。已有 `[filter]` / `[router]` 文件的维护与迁移见 [Legacy config](legacy_config.md)。

## Redis Key 过滤

Key 过滤仅在读取 RDB 时生效，适用于 Redis 快照迁移、RDB 文件导入和独立快照校验。规则写成 `db.key`，与 MySQL 的 `db.table` 一致。要校验所有库并跳过 5 号库中的 [CDC 心跳](cdc/heartbeat.md)，在校验任务中配置以下规则。

```ini
[source.db]
include=*

[source.key]
exclude=5.ape_dts_heartbeat_key
```

其他库中的同名 Key 仍会参与校验。Redis Cluster 会为每个源端主节点的心跳 Key 追加哈希标签。若心跳配置为 `0.ape_dts_heartbeat_key`，使用 `exclude=0.ape_dts_heartbeat_key{*}`。

- `[source.key]` 使用 `include` 和 `exclude`，每条规则都需要库前缀，匹配区分大小写。精确匹配含冒号、点号或逗号的 Key 时加双引号，例如 `0."user:1"`。匹配 0 号库的 `user:` 前缀可用 `0.r#user:.*#`。
- 仅排除部分 Key 时，用 `[source.db].include` 选择库。[旧版配置](legacy_config.md#redis-key-过滤)可以直接使用 `[filter]` 下的 `do_tbs` 和 `ignore_tbs`，无需添加 `[source.*]`。
- 空 Key、非 UTF-8 Key 和以 `hex:` 开头的 Key 在匹配时由抽取端转成 `hex:` 加原始字节的小写十六进制表示。例如 `0."hex:ff00"` 匹配字节 `FF 00`。原始 Key 字节保持不变。

使用 `snapshot_and_cdc` 时，请显式指定需要同步的库。CDC 阶段只按库和命令过滤。快照阶段排除的 Key 仍可能被后续增量写入目标端。

# [pipeline]

| 配置                     | 作用                                                                                                 | 示例  | 默认                                        |
| :----------------------- | :--------------------------------------------------------------------------------------------------- | :---- | :------------------------------------------ |
| buffer_size              | 内存中最多缓存数据的条数，数据同步采用多线程 & 批量写入，故须配置此项                                | 16000 | 16000                                       |
| buffer_memory_mb         | 可选，队列内存额度。额度用尽时阻塞入队。单条数据超过额度时允许独占全部额度，实际内存可超出配置值。设为 `0` 时关闭 | 200   | 0                                           |
| checkpoint_interval_secs | 任务当前状态（统计数据，同步位点信息等）写入日志的频率，单位：秒                                     | 10    | 10                                          |
| batch_sink_interval_secs | 非空写入批次的最大等待时间，单位：秒                                                                 | 1     | 0                                           |
| counter_time_window_secs | 监控统计信息的时间窗口                                                                               | 10    | 和 [pipeline] checkpoint_interval_secs 一致 |
| counter_max_sub_count    | 子计数器数量上限                                                                                     | 1000  | 1000                                        |
| pipeline_type            | pipeline 实现类型，当前仅支持 `basic`                                                                | basic | basic                                       |

# [parallelizer]

| 配置                                | 作用                                                | 示例     | 默认                |
| :---------------------------------- | :-------------------------------------------------- | :------- | :------------------ |
| parallel_type                       | 并发类型                                            | snapshot | serial              |
| parallel_size                       | 并发线程数                                          | 8        | 1                   |
| rebalance_strategy                  | snapshot chunk 写入阶段 rebalance 策略              | none     | none                |
| rebalance_cost                      | rebalance 判断 partition 大小的成本口径             | rows     | rows                |
| rebalance_max_partitions_per_sinker | 每个有效 sinker 最多拆出的 partition 数             | 2        | 2                   |
| rebalance_min_partition_rows        | snapshot insert chunk 拆分后单个 partition 最小行数 | 200      | [sinker].batch_size |
| rebalance_split_skew_ratio          | auto_split 策略下判定最大 partition 明显倾斜的阈值  | 1.0      | 1.0                 |

## parallel_type 类型

| 类型      | 并行策略                                                                                                                            | 适用任务                            | 优点 | 缺点                                         |
| :-------- | :---------------------------------------------------------------------------------------------------------------------------------- | :---------------------------------- | :--- | :------------------------------------------- |
| snapshot  | 缓存中的数据分成 parallel_size 份，多线程并行，且批量写入目标                                                                       | mysql/pg/mongo 全量                 | 快   |                                              |
| serial    | 单线程，依次单条写入目标                                                                                                            | 所有                                |      | 慢                                           |
| rdb_merge | 将缓存中的行级变更整合成适合写入的 insert + delete 批次，再按 parallel_size 并行下发；用于 MySQL/PG CDC、check、review、revise 链路 | mysql/pg 增量、校验、review、revise | 快   | 最终一致性，破坏源端事务在目标端重放的完整性 |
| mongo     | merge parallelizer 的 Mongo 版，也用于 standalone MongoDB check 和 review 链路                                                      | mongo 增量、校验、review            |      |                                              |
| redis     | 单线程，批量/串行（由 sinker 的 batch_size 决定）写入                                                                               | redis 全量/增量                     |      |                                              |

## snapshot chunk rebalance

当 `[parallelizer].parallel_type=snapshot` 时，snapshot parallelizer 会使用 chunk partitioner 对下游写入队列做 rebalance。它主要用于 snapshot 写入阶段，缓解目标端 sinker 的长尾问题；不会改变源端 extractor 并发，也不会修改 checkpoint 中的 chunk id。

默认行为：

```ini
[parallelizer]
parallel_type=snapshot
parallel_size=8
rebalance_strategy=none
rebalance_cost=rows
```

默认 `rebalance_strategy=none` 会在 logical chunk 分组后保持顺序，不额外做目标端排序或拆分。如果写入阶段长尾明显，可以使用 `rebalance_strategy=auto_split`。如果希望按表做 rows-only 分片，可以使用 `table_min_rows` 或 `table_even`。行宽接近时使用默认 `rebalance_cost=rows`；如果存在大 JSON、LOB、宽字符串等行宽差异明显的场景，可以使用 `rebalance_cost=bytes`。如果目标端请求成本高，或不希望拆分 logical chunk，可以使用 `rebalance_strategy=chunk_largest_first`。

更多场景化配置建议见 [Snapshot Chunk Partitioner Rebalance](/docs/zh/snapshot/chunk_partitioner_rebalance.md)。

# [runtime]

| 配置                     | 作用                          | 示例                        | 默认          |
| :----------------------- | :---------------------------- | :-------------------------- | :------------ |
| log_level                | 日志级别                      | info/warn/error/debug/trace | info          |
| log4rs_file              | log4rs 配置地点，通常不需要改 | ./log4rs.yaml               | ./log4rs.yaml |
| log_dir                  | 日志输出目录                  | ./logs                      | ./logs        |
| check_result_stdout_only | stdout 仅输出校验结果日志     | true/false                  | false         |

通常不需要修改。

需要注意的是，日志文件中包含了该任务的进度信息，这些信息可用于任务 [断点续传](/docs/zh/snapshot/resume.md)。所以如果你有多个任务，**请为每个任务设置独立的日志目录**。

# [global]

| 配置    | 作用           | 示例       | 默认 |
| :------ | :------------- | :--------- | :--- |
| task_id | 任务唯一标识符 | cdc_task_1 |      |

在某些场景下，task_id 用于区分任务的唯一性，例如使用数据库断点续传时。默认情况下，它将根据关键配置信息自动生成。

# [resumer]

| 配置                 | 作用                                                                                                              | 示例                                   | 默认                |
| :------------------- | :---------------------------------------------------------------------------------------------------------------- | :------------------------------------- | :------------------ |
| resume_type          | `dummy`、`from_log`、`from_target` 或 `from_db`                                                                   | from_target                            | dummy               |
| log_dir              | `from_log` 使用的日志目录                                                                                         | ./logs                                 | `[runtime].log_dir` |
| config_file          | `from_log` 使用的可选 resume 配置文件                                                                             | ./resume.config                        | 空                  |
| url                  | `from_db` 使用的数据库 URL                                                                                        | `mysql://127.0.0.1:3306`               | `from_db` 时必填    |
| db_type              | `from_db` 使用的数据库类型                                                                                        | mysql                                  | `from_db` 时必填    |
| username             | `from_db` 使用的数据库账号                                                                                        | root                                   | 空                  |
| password             | `from_db` 使用的数据库密码                                                                                        | password                               | 空                  |
| ssl_mode             | `from_db` 使用的 MySQL/PostgreSQL/Redis/MongoDB TLS 模式，可选 `disable`、`require`、`verify_ca`、`verify_full`。 | verify_ca                              | 不设置              |
| ssl_ca_path          | `from_db` 使用的 MySQL/PostgreSQL/Redis/MongoDB CA 证书路径                                                       | /etc/ssl/certs/ca.pem                  | 空                  |
| ssl_client_cert_path | 客户端证书 PEM 路径；MongoDB 使用证书和私钥合并的 PEM 文件；MSSQL 不支持                                          | /etc/ssl/client.crt                    | 空                  |
| ssl_client_key_path  | 客户端私钥 PEM 路径；为空时从 ssl_client_cert_path 指定的合并 PEM 读取；MongoDB 必须使用合并文件                  | /etc/ssl/client.key                    | 空                  |
| is_direct_connection | `from_db` 使用的 MongoDB driver `directConnection` 选项                                                           | true                                   | 不设置              |
| table_full_name      | `from_db` 或 `from_target` 保存断点状态的目标表                                                                   | apecloud_metadata.apedts_task_position | 空                  |
| max_connections      | resumer 连接池最大连接数                                                                                          | 5                                      | 5                   |

详情请参考断点续传文档：[断点续传](/docs/zh/snapshot/resume.md)。

`resume_type=from_target` 会复用已解析的 sinker 目标；standalone checker 使用 dummy 或省略
sinker 时，会复用 checker 目标。旧配置 `resume_from_log`、`resume_log_dir`、
`resume_config_file` 会直接报错，请分别迁移到 `resume_type=from_log`、`log_dir`、`config_file`。

# [tracing]

| 配置              | 作用                               | 示例   | 默认   |
| :---------------- | :--------------------------------- | :----- | :----- |
| task_summary_mode | trace 聚合模式：`task` 或 `marker` | marker | marker |
| output_format     | trace 输出格式：`plain` 或 `json`  | json   | plain  |

runtime trace 摘要会按 `pipeline.checkpoint_interval_secs` 周期输出到 runtime trace 日志，
并在任务结束时做最后一次输出，因此长时间运行的 CDC 任务也能持续获得诊断信息。同时开启
`metrics` 和 `tracing` feature 时，还会在 Prometheus `/metrics` 端点暴露按 marker 聚合的
task counter，以及跨所有 marker 聚合的 wait point counter（`runtime_trace_*`）。
在 `task` 汇总模式下，已完成 task 的明细会在下一次输出后释放；marker 汇总和
Prometheus counter 仍保持累计语义。

# [metacenter]

该可选 section 用于 MySQL `dbengine` 元数据中心模式。

| 配置                 | 作用                                                                                             | 示例                     | 默认      |
| :------------------- | :----------------------------------------------------------------------------------------------- | :----------------------- | :-------- |
| type                 | 元数据中心类型：`basic` 或 `dbengine`                                                            | dbengine                 | basic     |
| url                  | 元数据库 URL，MySQL `dbengine` 模式下必填                                                        | `mysql://127.0.0.1:3306` | 必填      |
| username             | 元数据库账号                                                                                     | root                     | 空        |
| password             | 元数据库密码                                                                                     | password                 | 空        |
| ssl_mode             | MySQL TLS 模式，可选 `disable`、`require`、`verify_ca`、`verify_full`。                          | verify_full              | 不设置    |
| ssl_ca_path          | CA 证书路径                                                                                      | /etc/ssl/certs/ca.pem    | 空        |
| ssl_client_cert_path | 客户端证书 PEM 路径；MongoDB 使用证书和私钥合并的 PEM 文件；MSSQL 不支持                         | /etc/ssl/client.crt      | 空        |
| ssl_client_key_path  | 客户端私钥 PEM 路径；为空时从 ssl_client_cert_path 指定的合并 PEM 读取；MongoDB 必须使用合并文件 | /etc/ssl/client.key      | 空        |
| ddl_conflict_policy  | DDL 冲突策略：`interrupt` 或 `ignore`                                                            | interrupt                | interrupt |

元数据中心 URL 必须与 extractor URL 及实际目标端 URL 不同。

# [data_marker]

存在该 section 时，会加载拓扑 marker 配置。

| 配置         | 作用         | 默认 |
| :----------- | :----------- | :--- |
| topo_name    | 拓扑名称     | 必填 |
| topo_nodes   | 拓扑节点列表 | 空   |
| src_node     | 源节点       | 必填 |
| dst_node     | 目标节点     | 必填 |
| do_nodes     | 包含的节点   | 必填 |
| ignore_nodes | 排除的节点   | 空   |
| marker       | marker 值    | 必填 |

# [processor]

| 配置          | 作用                          | 默认 |
| :------------ | :---------------------------- | :--- |
| lua_code_file | DTS 加载的 Lua processor 文件 | 空   |

# [metrics]

只有使用 `metrics` feature 构建 DTS 时才支持该 section。

| 配置      | 作用                            | 示例          | 默认    |
| :-------- | :------------------------------ | :------------ | :------ |
| http_host | metrics HTTP 监听地址           | 0.0.0.0       | 0.0.0.0 |
| http_port | metrics HTTP 端口               | 9090          | 9090    |
| workers   | metrics HTTP worker 数量        | 2             | 2       |
| labels    | 逗号分隔的 `key=value` 指标标签 | env=prod,az=a | 空      |
