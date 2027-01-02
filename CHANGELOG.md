# Changelog

All notable changes to HyperbyteDB are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **Aggregates over several fields.** `mean(*)`, `last(*)`, `count(*)` and
  regex forms like `max(/usage_/)` give one column per field, named as
  InfluxDB names them (`mean_usage_user`). `last(*)` and `max(*)` failed
  before, and `count(*)` returned a single count.

### Fixed

- **Retention deleted every row, not only expired ones.** A retention policy
  with a finite duration emptied its measurements on each sweep (at startup and
  every 12 hours by default), or failed. It now deletes only rows older than the
  duration. Rows already deleted are not recovered. Until upgrading, set
  `retention.enabled = false`.
- **Deduplicating reads were about 40x slower** with the per-field versions
  column: its map keys are now `String` (converted at startup).
- **A write covering more than 100 days stopped flushing.** ClickHouse refused
  the insert, and the node retried it forever with every later write waiting
  behind it in the WAL. Backfills of any span are now stored; a node stuck on
  one recovers when it starts on this version.
- **Reads after a restart** deduplicated every range where parts overlap
  until the next write; they now use the stored overwrite log.

## [1.0.0] - 2026-12-29

### Upgrade notes

- **Per-field versions column.** Fact tables gain a `__hb_fseq` column; tables
  made by earlier releases get it when the node starts (metadata only, no
  rewrite). A start fails if the column cannot be added.
- **Compressed WAL entries.** WAL entries are zstd-compressed
  (`storage.wal_compression`, on by default), and earlier releases cannot read
  them. To roll back, set it to `false` and wait until every entry written
  before is truncated, not only flushed: a cluster keeps flushed entries until
  peers acknowledge them, and a sharded node keeps a byte margin of them.
- **Fact table companions.** Each measurement gets a latest-row table
  (`<fact>__hb_latest`) and an overwrite log (`<fact>__hb_overwrites`). Tables
  from earlier releases are backfilled on first use, and their existing days
  read as possibly overwritten until checked. `HYPERBYTEDB_DISABLE_FACT_EXTRAS=1`
  turns both off.
- **WAL format.** Columnar writes are stored as `HBWC` entries, which earlier
  releases cannot read: before rolling a node back, let it flush its WAL.
- **Adding nodes.** A new node copies its rows from an upgraded peer: upgrade
  the cluster before scaling it up. Nodes added by an earlier release are not
  repaired; replace their volumes, one at a time, to have them copied. A node
  that cannot copy, for lack of an upgraded peer, keeps refusing queries.

### Performance

- Ingest is about 50% faster: WAL entries are compressed where they are
  encoded, and the WAL writer runs on a thread of its own instead of waiting
  for a runtime worker twice per batch. On TSBS (4 CPU) ingest went from
  246k / 233k / 223k rows/s at 4k / 100k / 1M hosts to 391k / 353k / 324k
  (see the release notes for the comparison with other databases).
- A write batch of same-shaped points (one measurement, the same fields and
  tags, as TSBS and Telegraf send) checks its schema once per run of points,
  and coalescing reuses each point's series id: another 10% of ingest.

- Queries over a large time range no longer deduplicate every row: each insert
  is screened, rows that overwrite a stored point are logged, and reads
  deduplicate only the logged ranges. On TSBS (4,000 hosts, 4 CPU)
  `double-groupby-1` went from 6.3 s to 0.7 s.
- The last point of every series comes from the latest-row table:
  `lastpoint` went from failing (out of memory at 4 workers) to under 0.2 s.
- `GROUP BY time(...), <tag>` aggregates each series before joining its tags,
  and `ORDER BY time DESC LIMIT n` reads only the buckets it can return.
- Column codecs (`Delta` + `ZSTD` for `time` and `ingest_seq`): a 4,000-host
  TSBS table went from 0.63 GB to 0.21 GB.
- A flush inserts a backlog in WAL order, not close to reverse time order.

### Fixed

- Replicas that receive a point's writes in different orders store the same
  values. An overwrite merged the stored fields into the new row under the new
  row's version, so a write arriving late could lose a field it should win.
  Each field set by another write now keeps that write's version.

- A partial write of a point (some of its fields) no longer loses the fields
  of the earlier write when ClickHouse merges the two rows: the stored fields
  are merged into the new row at insert. Tables with user materialized views
  are not merged, so their rollups still count each write once.
- A point written twice in one insert batch is folded into one row: raw reads
  returned it twice, and a later partial write could take a stale field.
- Retention trims every node's own rows. Only the Raft leader's expired rows
  were deleted, so followers kept theirs.
- Duplicate delete tombstones left by 0.9.4 and earlier are removed when
  metadata opens.
- Aggregates over a range given with time strings are stamped with the range
  start, not 1970.
- A columnar write acknowledged before a crash survives it, and reaches a peer
  that catches up from the WAL. Its rows were only in memory until the next
  flush.
- `DELETE` and `DROP SERIES` flush the WAL at once instead of waiting up to
  15 s for the next flush, and return an error if that fails. They answered
  200 with the unflushed rows still to come.
- A write taken before a `DELETE` or `DROP SERIES` that reaches a replica after
  it no longer brings the deleted rows back there.
- Without sharding, a node added to a cluster, or back on an empty volume,
  copies the rows its peers store. It got only what their WALs still held and
  reported itself in sync without anything flushed before it came. Until the
  copy is done it answers queries with 503, and hyperbytedb-proxy sends it no
  traffic.
- With sharding, a node that applies a `DELETE` late, such as a new node
  replaying the Raft log, no longer repeats it on the other nodes, where it
  removed rows written since.

### Changed

- A start logs how much WAL RocksDB replays and how long it took, so a slow or
  memory-killed start can be told from a hang.
- The configuration docs now say what hinted handoff does: when a peer's queue
  is full, new hints are refused and queued ones kept, and
  `max_hint_age_secs` is ignored (hints do not expire).

## [0.9.5-beta] - 2026-12-20

Releases 0.9.1-beta to 0.9.4-beta are described in their release notes
(`docs/user-guide/release-notes-*.md`). This release covers the changes since
0.9.4-beta: the work found and fixed with the deterministic simulation rig
(`hyperbytedb-sim`), merged with the 0.9.4 code-health refactors. Summary:
`docs/user-guide/release-notes-0.9.5-beta.md`.

### Upgrade notes

- **WAL format.** WAL entries now carry a row version and are stored as
  `HBW2` + version + the bincode entry. This release reads entries written by
  earlier releases, but earlier releases cannot read entries this release
  writes: after upgrading, do not roll a node back to 0.9.4-beta or older
  without first letting it flush its WAL.
- **Replication wire.** Replicated batches append row versions and the
  origin's applied Raft index after the existing fields; a receiver from an
  earlier release ignores them. Run every node on this release before relying
  on replica convergence for overwrites.

### Added

- A member that comes back on an empty volume (pod recreated, PVC deleted)
  under its old node id refuses Raft votes until the leader removes it, adds
  it back as a learner and promotes it once caught up. Two-voter clusters
  admit the replaced partner directly. New endpoint
  `POST /internal/raft/admitted`; `/cluster/raft/metrics` reports
  `lost_raft_state`; metrics `hyperbytedb_raft_votes_refused_lost_state_total`
  and `hyperbytedb_raft_lost_state_resets_total`.
- Write catch-up gate: with Raft, a client write (and `SELECT ... INTO`) waits
  until the node has applied the cluster's commit index, read from the leader
  (`GET /internal/raft/read-index`); it is refused with `503` after 2 s
  (`hyperbytedb_write_refused_behind_total`).
- Row versions chosen by the originating node, stored as `ingest_seq` on
  every replica, so replicas resolve overwrites of one point the same way.
- Durable outbox for async replication sends in the replication log: a crash
  between the local append and the send no longer loses the replica's copy.
- Sharded clusters share a measurement schema with new keys with every peer
  (`POST /internal/schema`, `hyperbytedb_schema_announcements_total`), and a
  coordinator without the schema asks the region owners.
- Writes for a region peer that is down are held as hints instead of being
  left out (`hyperbytedb_replication_held_for_absent_peer_total`).
- Simulation seams: `#[cfg(madsim)]` environment seams and zero-cost trait
  seams (`HttpClientPort`, `ServeTransport`, adapter overrides) so the
  simulation rig runs real nodes; production builds are unchanged
  (`docs/developer-guide/dst-seams.md`).
- `AppliedLog` port for the write paths' view of the applied Raft log;
  `PeerRpc::raft_read_index` and `ConsensusPort::confirm_caught_up`.

### Changed

- All peer HTTP, including the `PeerRpc` adapter, goes through
  `PeerHttpClient`; `PeerHttp` is a port again (`ports/peer_http.rs`).
- The ingest schema cache and the physical-name guard reset on one
  `MetadataPort::registration_epoch`, bumped after a drop completes on every
  exit path (replaces `drop_generation`).
- `DroppedDatabases` moved to the domain layer (`domain/cluster/dropped.rs`).

### Fixed

- A node whose volume was replaced, flagged `needs_sync`, was never resynced:
  peers now record the flag from its `/health`, and the leader triggers the
  sync until it clears.
- Node 1 whose volume was replaced no longer bootstraps a second Raft group.
- A Raft learner left behind by an interrupted add-node is promoted.
- `DROP MEASUREMENT` purges the measurement's unflushed WAL points, drops its
  materialized views on every node, and a replica drops the table too; late
  writes taken before a drop are discarded (database and measurement).
- Replicated writes apply in order with `DROP DATABASE`; queued forwards and
  held forwards for dropped databases and measurements are dropped.
- Metadata sync no longer restores a database or user this node dropped after
  the peer's snapshot, and imports a peer's tombstone under the peer's id
  instead of adding a copy on every resync.
- `CREATE DATABASE` on an existing database keeps its retention policies.
- Sharded `first()`/`last()` take the value from the oldest/newest row that
  has the field; a region with no rows in the window never wins the merge.
- Sharded `sync_quorum` writes are no longer acked while a failed forward is
  held.
- Hinted writes are kept until the peer has them, and replay to a reachable
  peer that is not yet Active.
- Shard transfer keeps each row's source version and never exports a
  materialized view destination's rollup partials.
- Flush merges partial rows only within one write.
- The shard map version persists on an op that changes no space.
- Bootstrap places a new measurement's regions only on nodes that hold
  placement.
- Writes no longer queue on the catch-up gate's lock.
- During a rolling upgrade, a node whose Raft leader still runs 0.9.4-beta
  (no read-index endpoint, `404`) takes writes without the catch-up wait
  instead of refusing them all
  (`hyperbytedb_write_gate_skipped_old_leader_total`).

## [0.8.3] - 2025-06-01

### Added

- chDB connection pool for parallel flush inserts and concurrent queries.
- Arrow WAL zero-copy flush path.
- InfluxQL parity improvements ([#52](https://github.com/hyperbyte-cloud/hyperbytedb/pull/52)).
- Advanced CLI completion and REPL enhancements ([#51](https://github.com/hyperbyte-cloud/hyperbytedb/pull/51)).

### Fixed

- Materialized view pipeline bugs ([#55](https://github.com/hyperbyte-cloud/hyperbytedb/pull/55), [#58](https://github.com/hyperbyte-cloud/hyperbytedb/pull/58)).
- Continuous query `GROUP BY` handling ([#10](https://github.com/hyperbyte-cloud/hyperbytedb/pull/10)).

## [0.8.0] - 2025-05-01

### Added

- Initial public release: InfluxDB v1 API, embedded chDB, RocksDB WAL, clustering with Raft schema consensus.
- `hyperbytedb-cli` interactive shell ([#8](https://github.com/hyperbyte-cloud/hyperbytedb/pull/8)).
- Materialized views ([#11](https://github.com/hyperbyte-cloud/hyperbytedb/pull/11)).

[Unreleased]: https://github.com/hyperbyte-cloud/hyperbytedb/compare/v1.0.0...HEAD
[1.0.0]: https://github.com/hyperbyte-cloud/hyperbytedb/compare/v0.9.5-beta...v1.0.0
[0.9.5-beta]: https://github.com/hyperbyte-cloud/hyperbytedb/compare/v0.9.4-beta...v0.9.5-beta
[0.8.3]: https://github.com/hyperbyte-cloud/hyperbytedb/compare/v0.8.0...v0.8.3
[0.8.0]: https://github.com/hyperbyte-cloud/hyperbytedb/releases/tag/v0.8.0
