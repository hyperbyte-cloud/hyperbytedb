---
description: "HyperbyteDB 0.9.5-beta: simulation-found cluster fixes. Replicas agree on overwrites, empty-volume nodes rejoin safely, and drops stay dropped."
---

# HyperbyteDB 0.9.5-beta

Fixes for clusters, found with the deterministic simulation rig: replicas now
agree on overwrites, a node back on an empty volume rejoins safely, and drops
stay dropped. Single-node behaviour is unchanged apart from the fixes listed
below. The [changelog](https://github.com/hyperbyte-cloud/hyperbytedb/blob/main/CHANGELOG.md)
lists every change.

## Fixed

- **Replicas could keep different values for the same point.** When a point
  was overwritten, each replica numbered rows itself, so they could disagree
  on which write was newest. The node that takes a write now gives it a
  version, and every replica stores that version.
- **A write acked just before a crash could miss its replica.** Async
  replication sends are now kept in a durable outbox until they are sent.
- **A node back on an empty volume** (pod recreated, PVC deleted) under its
  old node id could vote in Raft with no history, and node 1 could start a
  second Raft group. It now refuses votes until the leader removes it, adds it
  back as a learner and promotes it once it has caught up. A node flagged
  `needs_sync` is now resynced by the leader instead of staying stale.
- **A write taken by a node that was behind could be purged** by a
  `DROP DATABASE` it applied afterwards. With Raft, a write now waits until the
  node has applied everything the cluster had committed (at most 2 s, then
  `503`).
- **Drops:** `DROP MEASUREMENT` now removes unflushed rows and materialized
  views on every node; metadata sync no longer brings back a dropped database
  or user; replicated writes apply in order with `DROP DATABASE`.
- **Sharded clusters:** `first()`/`last()` pick the right row across regions;
  `sync_quorum` writes are not acked while a forward is still held; hinted
  writes are kept until the peer has them; new measurements' schemas reach
  every peer.
- `CREATE DATABASE` on an existing database keeps its retention policies.
- A flush merges partial rows (same series and time, different fields) only
  within one write, so an older write's fields can no longer beat a newer one.

## Upgrading

- Upgrade nodes one at a time, as usual. Mixed 0.9.4/0.9.5 clusters work
  during the upgrade: an upgraded node whose Raft leader still runs 0.9.4
  takes writes without the catch-up wait (counted in
  `hyperbytedb_write_gate_skipped_old_leader_total`).
- **No rollback once a node has written to its WAL.** WAL entries now carry a
  version. 0.9.5 reads entries written by older releases, but 0.9.4 and older
  cannot read entries written by 0.9.5. To roll a node back, let it flush its
  WAL first.
- Replicas resolve overwrites the same way only once every node runs 0.9.5.
- Finish the upgrade before replacing a node's volume: the rejoin steps above
  need a 0.9.5 leader.

## Known limits

Those of [0.9.3-beta](release-notes-0.9.3-beta.md#known-limits).
