# Redis -> Redis templates

Refer to [config details](/docs/en/config.md) for explanations of common fields.

ape-dts uses PSYNC to synchronize Redis data.

- Snapshot: only migrates the snapshot, which is the RDB returned by PSYNC.
- Snapshot + CDC: migrates the snapshot and synchronizes incremental data, including the RDB and AOF.
- CDC: receive but discard RDB (if PSYNC returns RDB), only synchronizes the AOF.

## TLS

Redis source and target URLs support `redis://` and `rediss://`. An explicit `ssl_mode` overrides
the URL scheme:

- `ssl_mode=disable`: plaintext.
- `ssl_mode=require`: TLS encryption without server certificate verification.
- `ssl_mode=verify_ca`: TLS with CA chain verification, without hostname/IP verification.
- `ssl_mode=verify_full`: TLS with CA chain and hostname/IP verification against the certificate SAN.

For client-certificate authentication, set `ssl_client_cert_path` and `ssl_client_key_path`.
This is independent of `ssl_mode`: any encrypted mode can present a client certificate,
and `verify_full` does not require one unless the server does.

`ssl_ca_path` is required for `verify_ca` and `verify_full`. Without an explicit `ssl_mode`, `rediss://` selects
`require`. An explicit mode overrides the URL scheme and `#insecure` fragment. The same settings
protect the source PSYNC replication stream and ordinary command connections. In Cluster mode,
both verification modes require each node's certificate to be signed by the configured CA;
`verify_full` also requires each discovered node hostname or IP to match its certificate SAN.

Example:

```ini
[extractor]
db_type=redis
extract_type=snapshot_and_cdc
url=redis://:123456@redis-source.example.com:6380
ssl_mode=verify_ca
ssl_ca_path=/etc/ssl/certs/redis-ca.pem

[sinker]
db_type=redis
sink_type=write
url=rediss://:123456@redis-target.example.com:6390
ssl_mode=verify_ca
ssl_ca_path=/etc/ssl/certs/redis-ca.pem
```

# Snapshot
```
[extractor]
db_type=redis
extract_type=snapshot
repl_port=10008
url=redis://:123456@127.0.0.1:6380

[source.db]
include=*
exclude=1,2

[sinker]
db_type=redis
sink_type=write
url=redis://:123456@127.0.0.1:6390
batch_size=200

[pipeline]
buffer_size=16000
checkpoint_interval_secs=10

[parallelizer]
parallel_type=redis
parallel_size=8

[runtime]
log_level=info
log4rs_file=./log4rs.yaml
log_dir=./logs
```

- [extractor]

| Config | Description | Example | Default |
| :-------- | :-------- | :-------- | :-------- |
| repl_port | ape_dts uses PSYNC to pull Redis data, repl_port is used in "replconf listening-port [port]" command | 10008 | 10008 |

With the following settings in `[sinker]`, the sinker rebuilds supported snapshot keys whose DUMP size is at least 512 MB (512,000,000 bytes). Smaller keys use `RESTORE`.

```ini
method=restore
force_rewrite_threshold_mb=512
batch_size=200
```

The default threshold is 512 MB. Set `force_rewrite_threshold_mb=0` to always use `RESTORE` with `method=restore`. Use `method=rewrite` to rebuild all supported keys regardless of size. See [Redis snapshot writes](/docs/en/config.md#redis-snapshot-writes) for replay behavior and limitations.

# Snapshot + CDC
```
[extractor]
db_type=redis
extract_type=snapshot_and_cdc
repl_port=10008
url=redis://:123456@127.0.0.1:6380

[source.db]
include=*
exclude=1,2

[sinker]
db_type=redis
sink_type=write
method=restore
url=redis://:123456@127.0.0.1:6390
batch_size=200

[filter]
ignore_cmds=flushall,flushdb

[pipeline]
buffer_size=16000
checkpoint_interval_secs=10

[parallelizer]
parallel_type=redis
parallel_size=8

[runtime]
log_level=info
log4rs_file=./log4rs.yaml
log_dir=./logs
```

# CDC
```
[extractor]
db_type=redis
extract_type=cdc
repl_port=10008
url=redis://:123456@127.0.0.1:6380

[source.db]
include=*
exclude=1,2

[sinker]
db_type=redis
sink_type=write
method=restore
url=redis://:123456@127.0.0.1:6390
batch_size=200

[filter]
ignore_cmds=flushall,flushdb

[pipeline]
buffer_size=16000
checkpoint_interval_secs=10

[parallelizer]
parallel_type=redis
parallel_size=8

[runtime]
log_level=info
log4rs_file=./log4rs.yaml
log_dir=./logs
```
