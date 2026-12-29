---
description: "Configure HyperbyteDB: config.toml and HYPERBYTEDB__ environment variables, every setting with its default, and runtime SET commands."
---

# Configuration Reference

HyperbyteDB loads configuration in this order (later sources override earlier):

1. **Built-in defaults**
2. **TOML config file** (path from `--config` / `-c` flag; defaults to `./config.toml`)
3. **Environment variables** with prefix `HYPERBYTEDB__`

---

## Environment Variable Format

```
HYPERBYTEDB__<SECTION>__<KEY>=value
```

Double underscores (`__`) separate the section name and key. For nested sections, add another level:

```bash
HYPERBYTEDB__SERVER__PORT=9090
HYPERBYTEDB__STORAGE__WAL_DIR=/var/lib/hyperbytedb/wal
HYPERBYTEDB__CLUSTER__PEERS="node2:8086,node3:8086"
```

---

## [server]

HTTP server settings.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `bind_address` | string | `"0.0.0.0"` | Network interface to bind to |
| `port` | integer | `8086` | HTTP listen port |
| `max_body_size_bytes` | integer | `26214400` | Maximum request body size for client `/write` (25 MB). Also used when `[cluster] replicate_body_limit_bytes = 0` to compute the auto replicate HTTP cap (see [cluster](#cluster)). |
| `request_timeout_secs` | integer | `30` | HTTP request timeout |
| `query_timeout_secs` | integer | `30` | TimeseriesQL query execution timeout |
| `max_concurrent_queries` | integer | `0` | Max concurrent TimeseriesQL executions; `0` = unlimited (bounded by work-stealing / resources). Use with single chDB session. |
| `tls_enabled` | boolean | `false` | Enable HTTPS with TLS |
| `tls_cert_path` | string | `""` | Path to PEM certificate file |
| `tls_key_path` | string | `""` | Path to PEM private key file |

---

## [storage]

Local directories for the write-ahead log and metadata store. Time-series data lives in embedded chDB MergeTree tables under `[chdb].session_data_path`.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `wal_dir` | string | `"./wal"` | Write-ahead log directory (RocksDB) |
| `meta_dir` | string | `"./meta"` | Metadata directory (RocksDB) |
| `wal_format` | string | `"bincode"` | Durable WAL value encoding: `bincode` or `arrow_ipc` (Arrow IPC stream + embedded legacy entry for peer sync) |
| `wal_compression` | bool | `true` | Compress `bincode` WAL entries with zstd. Releases before 1.0 cannot read compressed entries: to downgrade, set `false` and wait until every entry written before is truncated, not only flushed (a cluster keeps flushed entries until peers acknowledge them, and a sharded node keeps a byte margin of them) |

---

## [flush]

Controls the background WAL-to-chDB flush pipeline.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `interval_secs` | integer | `10` | How often the flush service runs (seconds) |
| `max_points_per_batch` | integer | `50000` | Max points per chDB insert batch (server clamps to 10k–500k; `0` uses the same default) |
| `wal_batch_size` | integer | `64` | WAL group-commit: max entries to coalesce per write batch; `0` = disabled |
| `wal_batch_delay_us` | integer | `200` | WAL group-commit: max microseconds to wait for more entries before flushing |
| `arrow_wal_enabled` | boolean | `true` | Keep chDB-ready Arrow `RecordBatch`es in an in-memory WAL cache for zero-copy flush |

---

## [chdb]

Embedded ClickHouse (chDB) query engine settings.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `session_data_path` | string | `"./chdb_data"` | chDB session state directory |
| `query_pool_size` | integer | CPUs + 1 | chDB connections reserved for queries (`ChdbQueryAdapter`). Each connection has its own client mutex, so concurrent `spawn_blocking` query tasks overlap when > 1. Clamped to 1–128. For best overlap, set `server.max_concurrent_queries` ≥ `query_pool_size`. Change it at run time with `SET query_pool_size = <n>`. |
| `write_pool_size` | integer | `4` | chDB connections reserved for ingest/flush (`ChdbNativeAdapter`), isolated from the query pool so heavy queries do not block inserts. Clamped to 1–128. |
| `pool_size` | integer | `0` (unused) | **Legacy.** When non-zero and `query_pool_size` / `write_pool_size` are unset, applies the same size to both pools. Prefer explicit `query_pool_size` and `write_pool_size`. |
| `schema_cache_max_entries` | integer | `10000` | Max `(db, rp, measurement)` entries in the chDB native adapter schema and series caches. Oldest entries are evicted (LRU). |
| `insert_max_threads` | integer | `4` | ClickHouse `max_threads` for Arrow bulk inserts. Match CPU cores on the node. |
| `insert_min_insert_block_size_rows` | integer | `0` (unset) | ClickHouse `min_insert_block_size_rows` for Arrow bulk inserts. Set to ~`max_points_per_batch` to avoid many small parts. `0` = engine default. |
| `insert_max_insert_block_size` | integer | `0` (unset) | ClickHouse `max_insert_block_size` for Arrow bulk inserts (bytes). Caps part size for wide measurements. `0` = engine default. |
| `tag_low_cardinality_max` | integer | *(linked)* | Max distinct tag values per key before DDL uses plain `String` instead of `LowCardinality(String)`. When unset, uses `[cardinality].max_tag_values_per_measurement`. High-cardinality tags (trace IDs, request IDs) should stay as plain `String`. |

---

## [auth]

Authentication configuration.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `false` | Enable authentication on `/write` and `/query` |
| `allow_query_param_credentials` | boolean | `false` | Accept InfluxDB v1-style `?u=` / `?p=` credentials on the query string |
| `cluster_token` | string | none | Shared secret nodes and the operator send on internal routes (`x-hyperbytedb-cluster-token`). **Required** for a cluster with auth on. Set it from a Secret (`HYPERBYTEDB__AUTH__CLUSTER_TOKEN`), not the config file. Printable ASCII, no spaces or newlines |
| `admin_username` / `admin_password` | string | none | An admin user each node creates at startup if no user has that name. An existing user and its password are left alone |

When enabled, `/write` and `/query` require valid credentials. By default, credentials must be sent via HTTP headers (`Authorization: Basic` or `Authorization: Token`); query-string passwords are disabled because they can leak into access logs, reverse-proxy logs, browser history, and `Referer` headers. Set `allow_query_param_credentials = true` only when you need InfluxDB v1 URL compatibility and accept that risk.

Health/metrics and other public routes, plus **admin-only** internal/cluster APIs, are documented in **[Authentication](authentication.md)**.

---

## [cardinality]

Limits to prevent unbounded series growth from high-cardinality data.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `max_tag_values_per_measurement` | integer | `100000` | Max distinct tag values per tag key per measurement |
| `max_measurements_per_database` | integer | `10000` | Max measurements per database |

If a write exceeds these limits, it returns HTTP 422 with a `cardinality limit exceeded` error.

---

## [cluster]

Master-master peer-to-peer clustering with Raft consensus for schema mutations.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `false` | Enable cluster mode |
| `node_id` | integer | `1` | Unique node identifier |
| `cluster_addr` | string | `"127.0.0.1:8086"` | Address other nodes use to reach this node |
| `peers` | string | `""` | Optional seed list; when empty, use operator/HTTP membership APIs. See [Deep Dive: Clustering](../deep-dive/deep-dive-clustering.md). |
| `heartbeat_interval_secs` | integer | `2` | How often to send heartbeats |
| `heartbeat_miss_threshold` | integer | `5` | Missed heartbeats before marking a peer disconnected |
| `anti_entropy_enabled` | boolean | `false` | **Deprecated.** No effect; logs a warning if set |
| `anti_entropy_interval_secs` | integer | `60` | **Deprecated.** No effect |
| `replication_log_dir` | string | `"./replication_log"` | RocksDB directory for replication tracking |
| `raft_dir` | string | `"./raft"` | RocksDB directory for Raft consensus state |
| `replication_max_retries` | integer | `5` | Max retries for failed replications |
| `replication_queue_depth` | integer | `8192` | Bounded outbound replication queue (ingest-sized batches) |
| `replication_max_inflight_batches` | integer | `8` | Max concurrent outbound replication fan-out rounds |
| `replication_max_coalesce_body_bytes` | integer | `8388608` | Max bytes for coalescing consecutive WAL batches (same db/rp/precision) |
| `replicate_body_limit_bytes` | integer | `0` (auto) | Max HTTP body size for `/internal/replicate` and `/internal/replicate-mutation`. When `0`, resolves to `max(4 × replication_max_coalesce_body_bytes, server.max_body_size_bytes)` at startup (default **33554432** / 32 MiB with stock settings). Must be ≥ `replication_max_coalesce_body_bytes` or coalesced peer batches may receive HTTP 413. |
| `replicate_receiver_queue_depth` | integer | `1024` | Bounded apply queue on the replicate receiver |
| `replicate_receiver_workers` | integer | `1` | **Ignored.** Receiver uses a single ordered worker |
| `replication_truncate_stale_peer_multiplier` | integer | `2` | When >0, peers with ack 0 and stale heartbeats are omitted from truncate barrier (× heartbeat interval) |
| `raft_heartbeat_interval_ms` | — | *unset* | Raft heartbeat (ms); a third of `raft_election_timeout_ms` if omitted. Must be below it, or the node refuses to start |
| `raft_election_timeout_ms` | — | *unset* | Optional Raft election timeout (ms) |
| `raft_snapshot_threshold` | — | *unset* | Optional log entries before Raft snapshot |

### [cluster.replication]

Per-node coordinator replication behavior. If the whole block is omitted, mode is `async` (fire-and-forget fan-out, same as legacy).

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `mode` | string | `"async"` | `"async"` or `"sync_quorum"` (await W peer acks before client response) |
| `ack_timeout_ms` | integer | `5000` | For `sync_quorum`: max wait for peer acks; on timeout, HTTP 504 and hinted handoff for unacked peers |
| `sync_quorum.min_acks` | string or int | `"majority"` | Peer acks required: `"majority"` (of cluster, excluding self) or explicit count |

---

## [logging]

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `level` | string | `"info"` | Log level: `trace`, `debug`, `info`, `warn`, `error` |
| `format` | string | `"text"` | Output format: `"text"` or `"json"` (structured, for Loki and similar) |

---

## [statement_summary]

Query statement tracking for debugging and observability.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `true` | Enable statement summary tracking |
| `max_entries` | integer | `1000` | Max recent statements kept in the ring buffer |
| `require_auth` | boolean | `true` | Require auth for `GET`/`DELETE` `/api/v1/statements` when `[auth] enabled = true` |

When enabled, recently executed statements are accessible via `GET /api/v1/statements`. Password literals in stored query samples are redacted.

---

## [disk]

Periodic free-space checks on WAL, metadata, and chDB data directories. When free space drops below `readonly_threshold_mb`, the node enters **read-only mode**: `/write` returns HTTP 507 and `/health` reports unavailable until space recovers.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `true` | Run the background disk monitor |
| `check_interval_secs` | integer | `60` | Seconds between checks |
| `warn_threshold_mb` | integer | `1024` | Log a warning when free space on any data path falls below this (also checked once at startup) |
| `readonly_threshold_mb` | integer | `256` | Enter read-only mode when free space on any data path falls below this |

Prometheus metrics: `hyperbytedb_disk_free_bytes{path}`, `hyperbytedb_disk_readonly_events_total`.

---

## [hinted_handoff]

Hinted handoff stores writes destined for unreachable peers and replays them when the peer recovers.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `true` | Enable hinted handoff (cluster mode only) |
| `max_hints_per_peer` | integer | `100000` | Hints queued per unreachable peer. Once full, new writes are not held for that peer (`hyperbytedb_hinted_handoff_rejected_total`); queued hints are kept. `0`: no limit |
| `max_hint_age_secs` | integer | `3600` | **Ignored.** Accepted for config compatibility; hints do not expire |

---

## [rate_limit]

HTTP rate limiting for `/write` and `/query`. See **[Rate limiting](rate-limiting.md)** for behavior, tuning, and client guidance.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `false` | Enable per-endpoint request rate limiting |
| `max_requests_per_second` | integer | `0` | Max requests per second **per endpoint** (`/write` and `/query` each get this budget); `0` = unlimited when enabled (set a positive value to enforce) |

Rejected requests increment `hyperbytedb_rate_limit_denied_total` (documented in [Administration](administration.md#monitoring)).

---

## [retention]

Controls the background retention enforcement loop. Per-policy `duration` values are stored in metadata (`CREATE/ALTER RETENTION POLICY`).

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `true` | When `false`, expired rows are not deleted automatically |
| `interval` | string | `"12h"` | How often retention scans run (`humantime` duration, e.g. `1m`, `1h`) |

---

## Example: Minimal Single-Node

```toml
[server]
bind_address = "0.0.0.0"
port = 8086

[storage]
wal_dir = "./wal"
meta_dir = "./meta"

[flush]
interval_secs = 10

[chdb]
session_data_path = "./chdb_data"
query_pool_size = 4
write_pool_size = 4

[logging]
level = "info"
```

## Example: Production Cluster Node

```toml
[server]
bind_address = "0.0.0.0"
port = 8086
query_timeout_secs = 60
max_concurrent_queries = 32
tls_enabled = true
tls_cert_path = "/etc/hyperbytedb/cert.pem"
tls_key_path = "/etc/hyperbytedb/key.pem"

[storage]
wal_dir = "/var/lib/hyperbytedb/wal"
meta_dir = "/var/lib/hyperbytedb/meta"

[flush]
interval_secs = 10

[chdb]
session_data_path = "/var/lib/hyperbytedb/chdb"
query_pool_size = 32
write_pool_size = 4
schema_cache_max_entries = 10000

[cluster]
enabled = true
node_id = 1
cluster_addr = "10.0.0.1:8086"
replication_log_dir = "/var/lib/hyperbytedb/replication_log"
raft_dir = "/var/lib/hyperbytedb/raft"

[auth]
enabled = true

[cardinality]
max_tag_values_per_measurement = 100000
max_measurements_per_database = 10000

[logging]
level = "info"
format = "json"
```

## Example: Environment Variable Overrides

```bash
export HYPERBYTEDB__SERVER__PORT=9090
export HYPERBYTEDB__SERVER__QUERY_TIMEOUT_SECS=60
export HYPERBYTEDB__STORAGE__WAL_DIR=/var/lib/hyperbytedb/wal
export HYPERBYTEDB__STORAGE__META_DIR=/var/lib/hyperbytedb/meta
export HYPERBYTEDB__CHDB__SESSION_DATA_PATH=/var/lib/hyperbytedb/chdb
export HYPERBYTEDB__SERVER__MAX_CONCURRENT_QUERIES=32
export HYPERBYTEDB__LOGGING__LEVEL=debug
export HYPERBYTEDB__LOGGING__FORMAT=json
export HYPERBYTEDB__RETENTION__INTERVAL=5m
export HYPERBYTEDB__SHARDING__ENABLED=false
```

---

## [sharding]

Automatic `series_id` range sharding across cluster nodes (experimental). Requires `[cluster] enabled = true`. When disabled, cluster nodes use full-copy master-master replication.

| Key | Default | Description |
|-----|---------|-------------|
| `enabled` | `false` | Master switch for series sharding |
| `replication_factor` | `3` | Target replica count per shard region |
| `region_split_series` | `100000` | Target series per region before split |
| `region_max_series` | `150000` | Hard split threshold (~1.5× target) |
| `region_merge_series` | `20000` | Merge when adjacent regions fall below |
| `bootstrap_regions_per_node` | `0` | Regions per node a new measurement starts with; `0` is one region that splits as it grows. Also `SET bootstrap_regions_per_node` |
| `split_merge_interval_secs` | `3600` | Cooldown between split/merge on a region |
| `schedule_limit` | `4` | Max concurrent split/move/merge operators |
| `heartbeat_interval_secs` | `10` | Region stats report interval |
| `bootstrap_timeout_ms` | `5000` | Sync bootstrap RPC timeout |
| `primary_failover_after_secs` | `60` | Seconds before Raft leader proposes `TransferPrimary` for an unhealthy primary |
| `scatter_peer_timeout_ms` | `5000` | Per-peer HTTP timeout for sharded query/write/metadata scatter |
| `scatter_max_peer_attempts` | `3` | Max Active peers tried per region per scatter request |
| `peer_heal_enabled` | `true` | Replace permanently-inactive region peers with healthy members (replica-set healing) |
| `load_split_qps_threshold` | `0` | Load-based split QPS threshold; `0` = disabled |
| `max_regions_per_measurement` | `128` | Hard cap on regions per measurement (safety guard) |

Writes are routed to exactly one node per region — the region primary. If the primary is down, writes to that region fail fast until the Raft leader promotes a new primary (`primary_failover_after_secs`), instead of being accepted by a replica.

Environment example: `HYPERBYTEDB__SHARDING__ENABLED=true`

### Example: Sharded cluster node

```toml
[cluster]
enabled = true
node_id = 1
cluster_addr = "10.0.0.1:8086"
peers = "10.0.0.2:8086,10.0.0.3:8086"

[sharding]
enabled = true
replication_factor = 3
primary_failover_after_secs = 60
scatter_peer_timeout_ms = 5000
scatter_max_peer_attempts = 3
```

Enable sharding on **every** node in the cluster before ingesting data. See [Deep Dive: Clustering](../deep-dive/deep-dive-clustering.md#15-series-sharding-experimental) for behavior and limitations.

---

## See Also

- [Installation](installation.md) — Deployment methods
- [Administration](administration.md) — Operational tuning
- [Authentication](authentication.md) — Enabling auth, credentials, admin for internal routes
- [Advanced features](advanced-features.md) — Clustering, TLS, S3
