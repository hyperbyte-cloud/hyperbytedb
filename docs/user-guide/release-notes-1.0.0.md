---
description: "HyperbyteDB 1.0.0: up to 60% faster ingest, queries that deduplicate only overwritten ranges, and replicas that agree whatever order writes arrive in."
---

# HyperbyteDB 1.0.0

The first stable release. Large queries no longer deduplicate every row
(double-groupby is 9x faster than 0.9.5-beta), ingest is about 50% faster
than a week ago, and replicas store the same values whatever order a
point's writes reach them in. The
[changelog](https://github.com/hyperbyte-cloud/hyperbytedb/blob/main/CHANGELOG.md)
lists every change.

## Performance

TSBS `cpu-only`, each database alone in a 4 CPU / 16 GB pod on one host,
the same datasets and loaders for every database. Ingest is rows per second
with 8 loader workers; queries are median milliseconds over 100 runs at
4,000 hosts (lower is better).

| | HyperbyteDB 1.0.0 | 0.9.5-beta | QuestDB | VictoriaMetrics | TimescaleDB | InfluxDB 1.8 | InfluxDB 3 |
|---|---|---|---|---|---|---|---|
| ingest, 4k hosts | 391k | — | 529k | 419k | 415k | 142k | 80k |
| ingest, 100k hosts | **353k** | — | 371k | 250k | 249k | 81k | 80k |
| ingest, 1M hosts | **324k** | — | 416k | 122k | 186k | — | 80k |
| single-groupby-1-1-1 | 8.7 | 10 | 7.0 | 0.5 | 3.3 | 0.8 | 23.1 |
| single-groupby-5-1-12 | 13.7 | 17 | 42.4 | 2.1 | 22.4 | 24.5 | 181.1 |
| cpu-max-all-8 | 24.5 | 90 | — | 5.8 | 44.2 | 22.8 | 744.2 |
| high-cpu-1 | 23.1 | 31 | 6.6 | — | 12.4 | 5.2 | 231.4 |
| double-groupby-1 | 697 | 6,331 | — | 312 | 4,070 | 1,691 | 889 |
| lastpoint | 93 | fails | 12.8 | — | 45.9 | 779 | 348 |
| groupby-orderby-limit | 111 | 499 | 1.8 | — | 21.9 | 8,042 | 367 |

"—": not measured, or the database's TSBS suite has no such query. 0.9.5-beta
was measured with the same harness on 2026-12-24 (lastpoint ran out of
memory at 4 workers). lastpoint and groupby-orderby-limit vary several-fold
from run to run while merges run after the load. Ingest at 4k / 100k / 1M
hosts was 246k / 233k / 223k rows/s on 2026-12-28, before the WAL changes;
at 100k and 1M hosts HyperbyteDB now ingests faster than every database here
but QuestDB.

What changed since 0.9.5-beta:

- **Overwrite log instead of read-time dedup.** Each insert is screened, rows
  that overwrite a stored point are logged, and reads deduplicate only the
  logged ranges. A table nobody overwrites is read raw.
- **Latest-row table.** The last point of every series comes from a small
  table kept current at insert, not a scan of the fact table.
- **Compressed WAL entries and a dedicated WAL writer.** The WAL writer was
  the ingest bottleneck: it now writes zstd-compressed entries, encoded on
  the request tasks, from a thread of its own.
- **Less per-point work.** Runs of same-shaped points check their schema once,
  and coalescing reuses each point's series id.

## Fixed

- **Replicas could keep different values for one point** when its writes
  arrived in different orders: a merged row stamped every field with its own
  version. Each field set by another write now keeps that write's version.
- **A partial write lost the earlier write's fields** when ClickHouse merged
  the two rows; the stored fields are now merged in at insert.
- **Retention trimmed only the Raft leader's rows**; every node now trims its
  own.
- A point written twice in one batch, duplicate delete tombstones from 0.9.4
  and earlier, and aggregates over a range given as time strings (stamped
  1970) are fixed too.

## Upgrade notes

- Fact tables gain a `__hb_fseq` column, added at startup (metadata only).
- **Rolling back to 0.9.x:** WAL entries are now compressed and 0.9.x cannot
  read them. Set `storage.wal_compression = false`, then wait until every
  entry written before is truncated, not only flushed (a cluster keeps
  flushed entries until peers acknowledge them, and a sharded node keeps a
  byte margin of them).
- Each measurement gets `<fact>__hb_latest` and `<fact>__hb_overwrites`
  tables, backfilled on first use; `HYPERBYTEDB_DISABLE_FACT_EXTRAS=1` turns
  them off.
