---
description: "HyperbyteDB's advanced features: clustering and sharding, continuous queries, materialized views, TLS, tracing, and columnar ingest."
---

# Advanced features

Clustering, continuous queries, TLS, tracing, and optional columnar ingest. See [Authentication](authentication.md) for credential setup.


## Clustering

HyperbyteDB supports **master-master replication** where every node in the cluster accepts both reads and writes. Data writes are replicated asynchronously to all peers. Schema mutations (CREATE/DROP DATABASE, DELETE, etc.) use Raft consensus for consistent ordering.

### How it works

1. A client writes to any node.
2. That node persists to its local WAL and returns `204` to the client.
3. The node fans out the write via HTTP to all peers.
4. A header (`X-Hyperbytedb-Replicated: true`) prevents infinite replication loops.

### Configuration

Each node needs a unique `node_id` and must list all other nodes as `peers`:

**Node 1:**
```toml
[cluster]
enabled = true
node_id = 1
cluster_addr = "node1.example.com:8086"
peers = "node2.example.com:8086,node3.example.com:8086"
```

**Node 2:**
```toml
[cluster]
enabled = true
node_id = 2
cluster_addr = "node2.example.com:8086"
peers = "node1.example.com:8086,node3.example.com:8086"
```

No initialization step is required. Nodes begin replicating as soon as they start.

### Cluster endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/cluster/metrics` | GET | Cluster mode, node address, peer list |
| `/cluster/nodes` | GET | All nodes with a `self` flag |

### Important considerations

- Replication is **asynchronous and best-effort**. If a peer is down, the write succeeds locally but the peer misses it until anti-entropy or hinted handoff delivers it.
- There is no distributed query fan-out **unless series sharding is enabled** (`[sharding] enabled = true`). With the default full-copy cluster, each node queries its own embedded chDB tables.
- Schema mutations (CREATE DATABASE, DROP DATABASE, DELETE, etc.) are replicated via Raft for consistent ordering.
- Hinted handoff stores writes for unreachable peers and replays them on reconnection.

### Series sharding (experimental)

When `[sharding] enabled = true` on all cluster nodes, measurements are partitioned by `series_id` into regions with primary/replica peers. Any Active node can accept reads and writes — the coordinator scatters queries and forwards writes to region owners. This replaces full-copy write replication for sharded measurements with region-scoped replication.

**Requirements:** enable on a **new** cluster before ingesting data; `[cluster] enabled = true`; identical sharding config on every node. Materialized views are supported on sharded clusters (see [Materialized Views](#materialized-views) below).

See [Configuration — sharding](configuration.md#sharding) and [Deep Dive: Clustering — Series Sharding](../deep-dive/deep-dive-clustering.md#15-series-sharding-experimental).

---

## Continuous Queries

Continuous queries (CQs) automatically downsample data on a schedule, writing aggregated results to a target measurement.

### Create a continuous query

```sql
CREATE CONTINUOUS QUERY "cq_cpu_1h" ON "mydb"
BEGIN
  SELECT mean("usage_idle") AS "mean_usage_idle"
  INTO "cpu_1h"
  FROM "cpu"
  GROUP BY time(1h), *
END
```

### With resample control

```sql
CREATE CONTINUOUS QUERY "cq_cpu_1h" ON "mydb"
RESAMPLE EVERY 30m FOR 2h
BEGIN
  SELECT mean("usage_idle") INTO "cpu_1h" FROM "cpu" GROUP BY time(1h), *
END
```

- `RESAMPLE EVERY 30m` — execute every 30 minutes (instead of every `resample_every_secs` default).
- `FOR 2h` — look back 2 hours on each execution.

Unaliased columns are written under their InfluxQL names (`mean("usage_idle")` → field `mean`), as in InfluxDB. Continuous queries created before this release keep writing the fields they always did (`mean_usage_idle`).

### Manage continuous queries

```sql
SHOW CONTINUOUS QUERIES
DROP CONTINUOUS QUERY "cq_cpu_1h" ON "mydb"
```

CQ definitions are stored in metadata and survive restarts. The background scheduler evaluates CQs every 10 seconds.

---

## Materialized Views

Materialized views downsample data incrementally using ClickHouse `MATERIALIZED VIEW` objects. Each new flush to the source measurement triggers aggregation into the destination measurement — no background scheduler.

### Create a materialized view

```sql
CREATE MATERIALIZED VIEW "mv_cpu_1h" ON "mydb"
AS SELECT mean("usage_idle") AS "mean_usage_idle" INTO "cpu_1h" FROM "cpu" GROUP BY time(1h), *
```

Every column must be named with `AS "<name>"`: the destination stores columns under these names, so they must not depend on defaults. Views created before this rule keep the names they were created with (`mean_usage_idle`).

By default, `CREATE` installs the destination tables and ClickHouse materialized views only — rollups begin with the next write to the source. Historical backfill is **disabled by default** because it can scan the entire source measurement and take minutes on large datasets.

To also aggregate existing source history on create, add `WITH BACKFILL`:

```sql
CREATE MATERIALIZED VIEW "mv_cpu_1h" ON "mydb" WITH BACKFILL
AS SELECT mean("usage_idle") AS "mean_usage_idle" INTO "cpu_1h" FROM "cpu" GROUP BY time(1h), *
```

A `WHERE time > ...` clause in the SELECT limits the backfill scan when `WITH BACKFILL` is used.

Requirements (same as `SELECT INTO` / continuous queries):

- `INTO` destination measurement is required
- `GROUP BY time(<interval>)` is required
- Single concrete source measurement (no regex `FROM` in v1)

On `CREATE`, HyperbyteDB:

1. Registers the destination measurement in metadata
2. Creates destination MergeTree tables in chDB
3. Installs fact and series ClickHouse materialized views
4. Backfills historical data from the source **only when `WITH BACKFILL` is specified**

### Manage materialized views

```sql
SHOW MATERIALIZED VIEWS
DROP MATERIALIZED VIEW "mv_cpu_1h" ON "mydb"
```

`DROP MATERIALIZED VIEW` removes the ClickHouse MV objects and metadata. The destination measurement and its data are kept.

### Continuous queries vs materialized views

| | Continuous Query | Materialized View |
|--|------------------|-------------------|
| Trigger | 10s scheduler | Each flush to source |
| Latency | Up to resample interval | Near real-time |
| Backfill | Re-scans window each run | Opt-in on CREATE (`WITH BACKFILL`); then incremental |
| Engine | WAL writeback | ClickHouse MV |

### Materialized views with series sharding

When `[sharding] enabled = true`, `CREATE MATERIALIZED VIEW` is supported with the same TimeseriesQL syntax as non-sharded clusters. Behavior differences:

- **Incremental rollups** fire on each node's locally ingested source writes (writes are already region-scoped by `series_id` routing).
- **Queries against a materialized destination** scatter to **all regions** and merge partial rollup rows on the coordinator. This is required for correct global aggregates, including tag-subset `GROUP BY` (for example `GROUP BY time(1m), "host"` when the source has additional tags).
- **`WITH BACKFILL`** scans each source region separately (via `/internal/shard/mv-backfill`) before installing ClickHouse MV objects, so historical data from every region is included.
- Both source and destination measurements are registered in the shard map on create.

Use minute-aligned timestamps in tests and queries when grouping by `time(1m)` — the destination stores bucket start times, not raw point timestamps.

See [Deep Dive: Clustering — Materialized views](../deep-dive/deep-dive-clustering.md#materialized-views) for implementation details.

---

### User authentication

Enable `[auth] enabled = true` to require credentials on `/write` and `/query`. How credentials are sent, which HTTP paths stay public, and when **admin** is required for cluster/internal APIs are all covered in **[Authentication](authentication.md)**.

---

## TLS / HTTPS

Enable encrypted connections:

```toml
[server]
tls_enabled = true
tls_cert_path = "/etc/hyperbytedb/cert.pem"
tls_key_path = "/etc/hyperbytedb/key.pem"
```

HyperbyteDB uses `rustls` (no OpenSSL dependency). Both files must be PEM-encoded. When TLS is enabled, the server only accepts HTTPS connections — there is no mixed HTTP+HTTPS mode.

### Generate a self-signed certificate (testing only)

```bash
openssl req -x509 -newkey rsa:4096 -keyout key.pem -out cert.pem \
  -days 365 -nodes -subj '/CN=hyperbytedb'
```

---

## Columnar MessagePack Ingest

Columnar MessagePack ingest is enabled in default builds (`columnar-ingest` feature). It accepts columnar data encoded as MessagePack, reducing parse overhead compared to line protocol for bulk imports.

Disable with `cargo build --no-default-features` if you need a slimmer binary.

This adds support for `Content-Type: application/x-msgpack` on the `/write` endpoint.

---

## Statement summary

```toml
[statement_summary]
enabled = true
max_entries = 1000
```

```bash
curl -sS 'http://localhost:8086/api/v1/statements'
```

Each entry includes the normalized query text, digest, execution time, and error status.

---

## See Also

- [Authentication](authentication.md) — User auth, public routes, admin for internal APIs
- [Configuration](configuration.md) — Full reference for all settings
- [Administration](administration.md) — Backup, monitoring, cluster operations
- [Common workflows](common-workflows.md) — Migration, Grafana integration
