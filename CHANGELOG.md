# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Versions follow the project-specific numbering scheme described in the 2.0.27 release notes.

---

## [Unreleased]

### Added

#### Redis

- [[653]](https://github.com/apecloud/ape-dts/pull/653) - split supported Redis snapshot keys when their DUMP size reaches `[extractor].rdb_split_threshold_mb` (default 512 MB). To split all supported keys, set the threshold to `0`. For writes, the legacy setting `[sinker].method=rewrite` forces the threshold to `0`. Standalone snapshot checks compare split values by logical length and may miss equal-length differences.

---

## [2.0.27] - 2026-12-04

Maintenance release based on `release-2.0.26`. Versions now use Cargo-compatible `<super_major_version>.<major_version>.<minor_version>` numbering: `2.0.27` for a minor update, `2.1.xx` for substantial new features, and `3.0.xx` for major architectural changes.

### Breaking Changes

#### MongoDB

- [[637]](https://github.com/apecloud/ape-dts/pull/637) - honor `do_structures` when copying secondary indexes.
  - **Before** — `do_structures=collection` copied collections and their secondary indexes.
  - **After** — `do_structures=collection` copies collections and skips secondary indexes. Use `do_structures=collection,index` to copy both, or keep the default `*` to copy all structure types.

### Added

#### General and Platform

- [[648]](https://github.com/apecloud/ape-dts/pull/648) - add standalone structure and snapshot checks to `dtscli`, with INI-file imports and separate logs for each run. Redis supports snapshot checks.

#### MySQL

- [[5fde911e]](https://github.com/apecloud/ape-dts/commit/5fde911e004ffdd34e215a0c53a28039e9f02547) - upgrade `mysql-binlog-connector-rust` to 0.3.5 for MySQL 8.4 binlog status queries, tagged GTID events/resume, and newer heartbeat events
- [[5fde911e]](https://github.com/apecloud/ape-dts/commit/5fde911e004ffdd34e215a0c53a28039e9f02547) - support empty-password binlog connections with `mysql_native_password` and `caching_sha2_password`

#### MongoDB

- [[638]](https://github.com/apecloud/ape-dts/pull/638) - support standalone structure checks for collections, secondary indexes, and shard keys

#### Redis

- [[645]](https://github.com/apecloud/ape-dts/pull/645) - add read-only snapshot checks for standalone Redis and Redis Cluster targets, comparing key types, values, and expiration times

### Changed

#### General and Platform

- [[648]](https://github.com/apecloud/ape-dts/pull/648) - add `dtscli create --from-task` to derive migration and check tasks, a configurable task state directory, and credential redaction in check dry runs
- [[648]](https://github.com/apecloud/ape-dts/pull/648) - enable checkpoint-based resume by default for MongoDB and Redis snapshot and CDC tasks generated from connection flags in `dtscli`, using `resume_type=from_target` as for MySQL and PostgreSQL

#### MySQL

- [[5fde911e]](https://github.com/apecloud/ape-dts/commit/5fde911e004ffdd34e215a0c53a28039e9f02547) - reduce binlog event-body and decoded-value copies

#### Redis

- [[645]](https://github.com/apecloud/ape-dts/pull/645) - move Redis snapshot TTL calculation from source-side RDB parsing to the sinker just before it sends `RESTORE`. This reduces the delay in target key expiration caused by time spent processing and buffering entries. Keys that have expired by write time are skipped.

### Fixed

#### General and Platform

- [[619]](https://github.com/apecloud/ape-dts/pull/619) - treat MySQL/PostgreSQL tables without a primary key as unkeyed when any unique index contains expressions; preserve DML order in `rdb_merge`
  - Requires `binlog_row_image=FULL` (MySQL) or `REPLICA IDENTITY FULL` (PostgreSQL) for CDC. Restart snapshots whose old checkpoints used incomplete expression-index keys. Unkeyed processing may reduce throughput.
- [[621]](https://github.com/apecloud/ape-dts/pull/621) - report contextual errors instead of panicking on empty MySQL/PostgreSQL column metadata
- [[634]](https://github.com/apecloud/ape-dts/pull/634) - fix MySQL/PostgreSQL DDL comment filtering to preserve quoted literals and identifiers and correctly handle PostgreSQL dollar quoting and nested block comments

#### MySQL

- [[619]](https://github.com/apecloud/ape-dts/pull/619) - preserve expression index key parts during structure migration
- [[619]](https://github.com/apecloud/ape-dts/pull/619) - keep the configured sinker isolation level effective across transactions on reused connections
- [[634]](https://github.com/apecloud/ape-dts/pull/634) - fix CDC replication of `CREATE TABLE ... AS SELECT` by removing the internal `START TRANSACTION` table option and deferring transactional DDL checkpoint advancement until commit
- [[649]](https://github.com/apecloud/ape-dts/pull/649) - preserve composite foreign keys and their column order during structure migration and standalone structure checks

#### PostgreSQL

- [[619]](https://github.com/apecloud/ape-dts/pull/619) - use `ON CONFLICT DO NOTHING` for derived inserts on unkeyed expression-index tables with `sinker.replace=true`; conflicting rows are not updated
- [[619]](https://github.com/apecloud/ape-dts/pull/619) - preserve empty strings instead of decoding them as `NULL` in CDC
- [[627]](https://github.com/apecloud/ape-dts/pull/627) - fix unkeyed UPDATE/DELETE matching on `json` and `xml` columns using text comparison with `C` collation

#### MongoDB

- [[639]](https://github.com/apecloud/ape-dts/pull/639) - fix snapshot resume when a saved `_id` value begins with a dollar sign

#### Redis

- [[615]](https://github.com/apecloud/ape-dts/pull/615) - restore metrics collection for `snapshot_and_cdc` tasks
- [[630]](https://github.com/apecloud/ape-dts/pull/630) - report Redis Cluster progress using the slowest node's heartbeat timestamp while retaining per-node checkpoints
- [[631]](https://github.com/apecloud/ape-dts/pull/631) - stabilize Redis Cluster checkpoint and heartbeat keys across restarts to prevent missing resume keys

---

## [2.0.26.1] - 2026-09-29

This release builds on 2.0.26 with fixes and features we believe needed to be delivered promptly.

### Added

#### Redis

- [[587]](https://github.com/apecloud/ape-dts/pull/587), [[593]](https://github.com/apecloud/ape-dts/pull/593) - support TLS connections with CA and hostname verification for command connections, PSYNC replication streams, and automatically discovered Redis Cluster nodes
- [[564]](https://github.com/apecloud/ape-dts/pull/564) - support RDB stream type 26 (`RDB_TYPE_STREAM_LISTPACKS_4`), including parsing the trailing IDMP section; IDMP deduplication state is not migrated

#### MongoDB

- [[593]](https://github.com/apecloud/ape-dts/pull/593) - support explicit TLS configuration for task and checkpoint connections, with integration coverage for replica sets and sharded clusters; `verify_ca` and `verify_full` both verify the certificate chain and hostname/IP with the current driver backend

### Changed

#### General and Platform

- [[588]](https://github.com/apecloud/ape-dts/pull/588) - add source schema/table fields and routed target locations to structure-check logs and table summaries while preserving the existing string keys
- [[588]](https://github.com/apecloud/ape-dts/pull/588) - ignore standalone structure objects that exist only on the target; target-only child objects under source-selected tables, such as indexes, remain differences
- [[568]](https://github.com/apecloud/ape-dts/pull/568), [[588]](https://github.com/apecloud/ape-dts/pull/588) - extend `check_log_max_rows` limits to non-CDC `diff.log` and `miss.log` output

### Fixed

#### General and Platform

- [[606]](https://github.com/apecloud/ape-dts/pull/606) - avoid false data-check differences when integer values are equal but their widths or signedness differ
- [[568]](https://github.com/apecloud/ape-dts/pull/568) - report missing target objects as missing results in snapshot and structure checks instead of aborting on missing target metadata; CDC checks retain error propagation
- [[575]](https://github.com/apecloud/ape-dts/pull/575) - preserve the `is_origin` marker when merging relational UPDATE events
- [[572]](https://github.com/apecloud/ape-dts/pull/572) - enable TCP keepalive for MySQL and PostgreSQL SQLx connections, including shared connection pools and DDL sinker connections

#### MySQL

- [[598]](https://github.com/apecloud/ape-dts/pull/598) - fix incorrect quoting of `CURRENT_TIMESTAMP(n)` defaults on `DATETIME(n)` and `TIMESTAMP(n)` columns during structure migration

#### Redis

- [[564]](https://github.com/apecloud/ape-dts/pull/564) - fail on unsupported RDB type bytes instead of continuing with a desynchronized parser and silently producing partial data
- [[603]](https://github.com/apecloud/ape-dts/pull/603) - return descriptive errors instead of panicking when Redis Cluster slot-to-node or node-to-sinker mappings are missing

---

## [2.0.26] - 2026-08-03

Data replication involves inherently complex and diverse workloads. Over the past several releases, we have continued to strengthen the foundation of Ape-DTS across three key areas: observability, through clearer metrics, error reporting, and runtime logs; controllability, through explicit resource configuration and the elimination of black-box behaviors that can unexpectedly amplify resource consumption; and usability, through streamlined configuration and CLI-based tooling. Alongside these foundational improvements, we have focused on making replication for four widely adopted open-source database engines—MySQL, PostgreSQL, MongoDB, and Redis—more stable and reliable across real-world workloads:

### Added

#### General and Platform

- [[471]](https://github.com/apecloud/ape-dts/pull/471) - add configurable RPS and bandwidth limits for extractors and sinkers, and memory limits for pipeline buffers
- [[460]](https://github.com/apecloud/ape-dts/pull/460) - add inline CDC consistency checking
- [[490]](https://github.com/apecloud/ape-dts/pull/490) - add sampled consistency checking for snapshot and CDC workloads
- [[500]](https://github.com/apecloud/ape-dts/pull/500) - add `dts-cli` for configuration validation and database connectivity diagnostics
- [[456]](https://github.com/apecloud/ape-dts/pull/456) - support separate username and password fields when credentials contain URL-sensitive characters
- [[544]](https://github.com/apecloud/ape-dts/pull/544) - add busy-sinker metrics for worker utilization and scheduling visibility
- [[525]](https://github.com/apecloud/ape-dts/pull/525) - add profiling and Tokio Console image builds
- [[530]](https://github.com/apecloud/ape-dts/pull/530) - add runtime tracing for task scheduling and resource usage diagnostics

#### MySQL

- [[450]](https://github.com/apecloud/ape-dts/pull/450) - support parallel snapshot extraction using automatically selected or user-defined partition columns
- [[483]](https://github.com/apecloud/ape-dts/pull/483) - support TLS/SSL connections through configuration or URL parameters; certificate verification is not yet supported

#### PostgreSQL

- [[450]](https://github.com/apecloud/ape-dts/pull/450) - support parallel snapshot extraction using integer, floating-point, string, decimal, and other partition column types
- [[475]](https://github.com/apecloud/ape-dts/pull/475) - support selected user-defined functions and types, including enums, ranges, domains, and composite types, in structure migration
- [[477]](https://github.com/apecloud/ape-dts/pull/477) - support unchanged TOAST columns in CDC updates
- [[483]](https://github.com/apecloud/ape-dts/pull/483) - support TLS/SSL connections through configuration or URL parameters; certificate verification is not yet supported

#### Redis

- [[508]](https://github.com/apecloud/ape-dts/pull/508) - add Redis Cluster extraction support
- [[511]](https://github.com/apecloud/ape-dts/pull/511) - add database routing from source databases to target databases
- [[520]](https://github.com/apecloud/ape-dts/pull/520) - add Redis Cluster support to precheck and `dts-cli`

#### MongoDB

- [[515]](https://github.com/apecloud/ape-dts/pull/515) - support MongoDB 6.0+ Change Stream DDL replication
- [[515]](https://github.com/apecloud/ape-dts/pull/515) - support structure and CDC replication for sharded collections and shard keys
- [[505]](https://github.com/apecloud/ape-dts/pull/505) - support all valid MongoDB `_id` field types
- [[520]](https://github.com/apecloud/ape-dts/pull/520) - add MongoDB sharded-cluster support to precheck and `dts-cli`

### Changed

#### General and Platform

- [[553]](https://github.com/apecloud/ape-dts/pull/553) - separate checker target connections, snapshot and CDC checks, and output settings into dedicated configuration sections
- [[439]](https://github.com/apecloud/ape-dts/pull/439) - improve checker difference logs, summary logs, and revision SQL output
- [[442]](https://github.com/apecloud/ape-dts/pull/442) - add consistency rechecking and improve review workflows
- [[488]](https://github.com/apecloud/ape-dts/pull/488) - replace snapshot multi-task fan-out with a single runtime task and internal scheduling
- [[497]](https://github.com/apecloud/ape-dts/pull/497) - add configurable snapshot chunk rebalancing based on row count or data size
- [[538]](https://github.com/apecloud/ape-dts/pull/538) - optimize sinker batch query construction and parameter binding
- [[486]](https://github.com/apecloud/ape-dts/pull/486) - expand integration and regression testing for supported databases and checker workflows

#### Redis

- [[519]](https://github.com/apecloud/ape-dts/pull/519) - automatically detect Redis Cluster mode instead of requiring explicit configuration

### Breaking Changes

- [[527]](https://github.com/apecloud/ape-dts/pull/527) - remove the HTTP client/consumer and unmaintained Foxlake integrations to clarify product scope

### Fixed

#### General and Platform

- [[459]](https://github.com/apecloud/ape-dts/pull/459) - fix failures when concurrent queues reach capacity
- [[496]](https://github.com/apecloud/ape-dts/pull/496) - fix a potential deadlock in task monitoring
- [[521]](https://github.com/apecloud/ape-dts/pull/521) - avoid duplicate pipeline capacity limiters
- [[464]](https://github.com/apecloud/ape-dts/pull/464) - fix DDL parsing when database or table names contain reserved keywords
- [[509]](https://github.com/apecloud/ape-dts/pull/509) - release metadata caches after table-level snapshot tasks and fix related routing issues
- [[503]](https://github.com/apecloud/ape-dts/pull/503) - fix RDB merge behavior when an update changes a unique key
- [[530]](https://github.com/apecloud/ape-dts/pull/530) - reduce high-frequency Tokio runtime polling and unnecessary wakeups
- [[492]](https://github.com/apecloud/ape-dts/pull/492) - fix validation failures caused by the default dummy-sinker configuration

#### MySQL

- [[489]](https://github.com/apecloud/ape-dts/pull/489) - fix large-packet transfers being restricted by the client's default packet limit
- [[502]](https://github.com/apecloud/ape-dts/pull/502) - fix compatibility with binary collations such as `utf8_bin`
- [[469]](https://github.com/apecloud/ape-dts/pull/469) - fix snapshot compatibility for certain time-related data types

#### PostgreSQL

- [[473]](https://github.com/apecloud/ape-dts/pull/473) - fix writes for custom types outside the search path or with duplicate names across schemas
- [[472]](https://github.com/apecloud/ape-dts/pull/472) - fix structure migration when comments contain single quotes or other special characters
- [[474]](https://github.com/apecloud/ape-dts/pull/474) - fix unique-index detection in metadata
- [[476]](https://github.com/apecloud/ape-dts/pull/476) - fix CDC pullback and concurrent merge behavior when primary or unique keys change
- [[478]](https://github.com/apecloud/ape-dts/pull/478) - fix CDC updates and deletes for tables without primary or unique keys
- [[481]](https://github.com/apecloud/ape-dts/pull/481) - fix parameter binding when an update condition contains `NULL` on a table without a primary key
- [[550]](https://github.com/apecloud/ape-dts/pull/550) - fix missing `TRUNCATE` events in CDC
- [[467]](https://github.com/apecloud/ape-dts/pull/467) - fix snapshot handling for `"char"` and other PostgreSQL data types

#### Redis

- [[468]](https://github.com/apecloud/ape-dts/pull/468) - fix PSYNC recovery positions not being restored correctly from logs
- [[522]](https://github.com/apecloud/ape-dts/pull/522) - fix handling of an empty `is_cluster` configuration value

#### MongoDB

- [[547]](https://github.com/apecloud/ape-dts/pull/547) - defer BSON parsing with `RawDocumentBuf` to handle invalid UTF-8 data and reduce extraction CPU usage

---

## [2.0.25.1] - 2026-07-14

### Fixed

- [[526]](https://github.com/apecloud/ape-dts/pull/526) - fix: avoid busy-yield in dt queue
- [[534]](https://github.com/apecloud/ape-dts/pull/534) - fix: reduce high CPU usage in idle pipelines

---

## [2.0.25] - 2025-12-11

### Added

- [[386]](https://github.com/apecloud/ape-dts/pull/386) - feat: [MySQL] add basic DCL support in CDC
- [[388]](https://github.com/apecloud/ape-dts/pull/388) - feat: [PG] add RBAC migration support in struct step
- [[391]](https://github.com/apecloud/ape-dts/pull/391) - feat: [Redis] add support for Redis 7.4 & 8.0 with restore method
- [[397]](https://github.com/apecloud/ape-dts/pull/397) - feat: add Prometheus-style metrics API for HTTP server
- [[411]](https://github.com/apecloud/ape-dts/pull/411) - feat: add raw regex string support for filters
- [[436]](https://github.com/apecloud/ape-dts/pull/436) - feat: add batch extraction for multi-PK/UK tables
- [[431]](https://github.com/apecloud/ape-dts/pull/431) - feat: [PG] && [MySQL] add resume from database support
- [[440]](https://github.com/apecloud/ape-dts/pull/440) - feat: [MySQL] add transaction isolation level setting for sinker

### Changed

- [[385]](https://github.com/apecloud/ape-dts/pull/385) - improve: [MySQL] aggregate B-tree indexes in ALTER TABLE statements
- [[393]](https://github.com/apecloud/ape-dts/pull/393) - improve: replace std crates with tokio crates in async functions
- [[389]](https://github.com/apecloud/ape-dts/pull/389) - chore: adjust project compilation configuration
- [[412]](https://github.com/apecloud/ape-dts/pull/412) - improve: add concurrency control options for struct tasks
- [[428]](https://github.com/apecloud/ape-dts/pull/428) - improve: enable connection pool sharing across multiple tasks
- [[438]](https://github.com/apecloud/ape-dts/pull/438) - improve: use yield instead of sleep

### Fixed

- [[372]](https://github.com/apecloud/ape-dts/pull/372) - fix: structure migration from MySQL to StarRocks/Doris
- [[375]](https://github.com/apecloud/ape-dts/pull/375) - fix: column case-sensitivity issue when migrating data from MySQL to Doris/StarRocks
- [[379]](https://github.com/apecloud/ape-dts/pull/379) - fix: char/varchar type length handling in MySQL table structure migration
- [[384]](https://github.com/apecloud/ape-dts/pull/384) - fix: [StarRocks] sinker connection closing issue
- [[384]](https://github.com/apecloud/ape-dts/pull/384) - fix: rdb_merger support for MySQL to StarRocks/Doris
- [[437]](https://github.com/apecloud/ape-dts/pull/437) - fix: [MySQL] binlog dump socket keepalive support
- [[413]](https://github.com/apecloud/ape-dts/pull/413) - fix: [PG] bytea handling for invalid UTF-8 characters
- [[420]](https://github.com/apecloud/ape-dts/pull/420) - fix: [MySQL] BLOB/TEXT B-tree index in table structure migration
- [[422]](https://github.com/apecloud/ape-dts/pull/422) - fix: [PG] index creation failure when using WHERE clause
- [[400]](https://github.com/apecloud/ape-dts/pull/400) - fix: [Redis] decode username and password fields in Redis client authentication
- [[403]](https://github.com/apecloud/ape-dts/pull/403) - fix: [MySQL] CURRENT_TIMESTAMP handling in table structure
- [[407]](https://github.com/apecloud/ape-dts/pull/407) - fix: [PG] OID fetch SQL handling for special characters in table names
- [[443]](https://github.com/apecloud/ape-dts/pull/443) - fix: [MySQL] parallel extractor infinite loop
