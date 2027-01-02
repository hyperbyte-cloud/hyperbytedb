---
description: "How HyperbyteDB clusters work: node states, bootstrap, Raft for schema and membership, replication, catch-up, and nodes that return on empty volumes."
---

# Deep Dive: Clustering

This document describes HyperbyteDB's clustering subsystem: node state machine, cluster bootstrap, startup and reconnect sync, Raft consensus for schema mutations, write replication, the replication log, and graceful drain.

## Table of Contents

1. [Architecture Overview](#1-architecture-overview)
2. [Node State Machine](#2-node-state-machine)
3. [Cluster Bootstrap](#3-cluster-bootstrap)
4. [Startup Sync](#4-startup-sync)
5. [Reconnect Sync](#5-reconnect-sync)
6. [Raft Consensus](#6-raft-consensus)
7. [Write Replication](#7-write-replication)
8. [Mutation Replication](#8-mutation-replication)
9. [Replication Log](#9-replication-log)
10. [Cluster Convergence](#10-cluster-convergence)
11. [Graceful Drain](#11-graceful-drain)
12. [Peer Internal Endpoints](#12-peer-internal-endpoints)
13. [Cluster Configuration](#13-cluster-configuration)
14. [Metrics](#14-metrics)
15. [Series Sharding (Experimental)](#15-series-sharding-experimental)

---

## 1. Architecture Overview

HyperbyteDB uses a **hybrid replication model**:

- **Data writes** are replicated to all peers (master-master). Each node independently accepts writes and fans them out via HTTP. The fan-out is **per-node configurable** as either `async` (fire-and-forget; default) or `sync_quorum` (await W-of-N peer acks before responding to the client). See [Section 7 -- Write Replication](#7-write-replication).
- **Schema mutations** (CREATE/DROP DATABASE, DELETE, user management, CQ management) are routed through **Raft consensus** (via `openraft`) to ensure consistent ordering across the cluster. Schema replication uses a separate code path and is not affected by the data replication mode.

```
            +---------+     +---------+     +---------+
            | Node 1  |<--->| Node 2  |<--->| Node 3  |
            +---------+     +---------+     +---------+
               |                |                |
               v                v                v
          Write repl.      Write repl.      Write repl.
          (async HTTP)     (async HTTP)     (async HTTP)
               |                |                |
               +-------+-------+-------+--------+
                       |               |
                  Raft (schema mutations)
                       |
              openraft consensus
```

### Key properties

- **Every node is readable and writable** -- clients can connect to any node.
- **Write replication is fire-and-forget** -- local write succeeds immediately; replication is best-effort with retries.
- **Schema mutations are consistent** -- Raft ensures all nodes apply mutations in the same order.
- **Self-healing** via WAL catch-up and metadata sync on startup/reconnect (see sections 4–5).
- **Graceful drain** ensures no data loss when removing a node.

---

## 2. Node State Machine

**File:** `src/domain/cluster/membership.rs`

Each node in the cluster transitions through the following states:

```
  Joining --> Syncing --> Active --> Draining --> Leaving
                 ^           |
                 |           v
                 +---- Disconnected
```

### States

| State | Description | Accepts Writes | Accepts Queries |
|-------|-------------|---------------|-----------------|
| `Joining` | Node is requesting to join the cluster | No | No |
| `Syncing` | Node is synchronizing data from a peer | No | No |
| `Active` | Node is fully operational | Yes | Yes |
| `Disconnected` | Node has missed heartbeats | No | Yes (stale) |
| `Draining` | Node is preparing to leave (flushing WAL, waiting for acks) | No | Yes |
| `Leaving` | Node has completed drain and is shutting down | No | No |

### State transitions

- **Joining -> Syncing:** After sending a join request to an active peer.
- **Syncing -> Active:** After successful data synchronization.
- **Active -> Disconnected:** When heartbeat misses exceed `heartbeat_miss_threshold`.
- **Disconnected -> Syncing:** When the node reconnects and needs to catch up.
- **Active -> Draining:** When a graceful shutdown is initiated.
- **Draining -> Leaving:** After the drain procedure completes.

### ClusterMembership

```rust
pub struct ClusterMembership {
    pub version: u64,                      // Monotonic version counter
    pub nodes: HashMap<u64, NodeInfo>,     // node_id -> NodeInfo
}

pub struct NodeInfo {
    pub node_id: u64,
    pub addr: String,
    pub state: NodeState,
    pub joined_at: i64,
    pub last_heartbeat: i64,
    pub needs_sync: bool,
}
```

- `version` is bumped on every mutation (`add_node`, `remove_node`, `set_state`).
- `SharedMembership = Arc<RwLock<ClusterMembership>>` provides thread-safe shared access.

### Key methods

| Method | Description |
|--------|-------------|
| `active_peers(exclude_id)` | Returns nodes with `state == Active`, excluding the given node |
| `all_peers(exclude_id)` | Returns all nodes except the given one |
| `next_node_id()` | Returns `max(node_ids) + 1` for assigning new node IDs |
| `set_needs_sync(node_id, bool)` | Marks a node for re-synchronization |

---

## 3. Cluster Bootstrap

**File:** `src/composition/bootstrap.rs`

### `ClusterBootstrap::init(config)`

Called during application startup when `cluster.enabled = true`.

1. **Create replication log directory** if it doesn't exist.
2. **Open `ReplicationLog`** -- RocksDB-backed store for WAL and mutation ack tracking.
3. **Initialize membership** -- create `ClusterMembership` with the local node as `Active`.
4. **Build `PeerClient`** -- HTTP client for replication, configured with the peer list.
5. **Derive `peer_addrs`** from `config.cluster.peers` (comma-separated).

### `start_raft(config, metadata)`

1. Open `RaftStore` (RocksDB with `meta`, `logs`, `state` column families) in `config.raft_dir`.
2. Build Raft `Network` (HTTP transport).
3. Build `openraft::Raft<TypeConfig>` with configured heartbeat interval, election timeout, and snapshot threshold.
4. **If `node_id == 1`:** Initialize the Raft cluster with the local node as the sole voter, unless the raft directory's bootstrap marker shows this node formed a cluster before (its volume was replaced: it must rejoin, not found a second Raft group).
5. If the Raft store opened empty and this node is not node 1 forming a new cluster, mark it *suspect*: it refuses Raft votes until a leader admits it (see [A member back on an empty volume](#a-member-back-on-an-empty-volume)).
6. Return `HyperbytedbRaft`.

### `run_startup_sync(config, metadata, wal, data_dir)`

1. Set node state to `Syncing`.
2. Build a `CatchUpService`.
3. Determine if this is a new node (no existing data) or reconnect:
   - **New node:** Call `catch_up.join_and_sync()`.
   - **Existing node:** Call `catch_up.reconnect_sync()`.
4. Retry up to 5 times on failure.
5. On success: set state to `Active`.
6. On failure after retries: set state to `Active` with `needs_sync = true` (allows the node to operate but flags it for later re-sync).

An operator-driven node that knows no peers yet (no static peers, nothing in
membership) cannot sync at startup. It goes `Active` and, when it is new and
has nothing to lose, sets `needs_sync = true` — also node 1 when its volume
was replaced. Peers record that self-reported flag from its `/health` body,
and the Raft leader's replication monitor triggers a sync on any peer
flagged so, every pass, until the peer reports the flag clear.

### A node without the cluster's rows

Without sharding every node stores every row, and peers trim their WALs as they
flush, so a WAL alone cannot fill an empty node. A node that starts with no
databases and an empty WAL (any but node 1 forming a new cluster) therefore
owes itself a copy, recorded in `<data>/rows-copy-pending` so that a restart
part way does not forget it. It stays flagged `needs_sync` until the copy is
done. Every sync trigger runs `copy_rows_from_peers()` while it is owed:

1. Pick a peer whose manifest does not say `rows_copy_pending`, and import its
   metadata. When every peer answers and all are as new, the cluster has just
   formed and there is nothing to copy; a peer that does not answer fails the
   attempt.
2. Read every peer's retained WAL.
3. Page through each measurement's stored rows (`POST /internal/sync/rows`)
   and insert them straight into chDB, each under the version it has on the
   peer, so a row that also arrives by replication counts once and an older
   copy never hides a newer write.
4. Read what the source's WAL gained meanwhile, and continue the local WAL
   sequence at the source's.

A page carries the Raft index it was read at. The node waits until it has
applied that index, and leaves out rows that a later drop or `DELETE` it has
applied covers.

A failed copy starts again from the first page at the next trigger. A
materialized view on the node can count a row twice when the row reached it
both ways.

Until the copy is done the node answers every `/query` with 503 and
`Retry-After`, statements that change the schema included. It still takes
writes. `/health` stays 200, because the operator admits only a Ready pod and
the copy needs the node admitted, and says `"rows_copy_pending": true`.
hyperbytedb-proxy reads that and sends the node nothing, neither reads nor
writes. Clients that reach the nodes without the proxy have to retry the 503.

The nodes of a cluster that is just forming, all but node 1, refuse queries
too, until the leader's first sync finds that there is nothing to copy.

---

## 4. Startup Sync

**File:** `src/application/cluster/catch_up.rs` (`CatchUpService`; it reaches peers through the `PeerRpc` port, `src/adapters/cluster/http_peer_rpc.rs`)

### `join_and_sync()` -- Full join flow for new nodes

1. **Pick a sync peer** via `pick_sync_peer()`:
   - First active peer from membership.
   - If none, probe fallback addresses from config.
2. **Send join request** -- `POST /internal/membership/join` with `JoinRequest { node_id, addr }`.
3. **Get manifest** — `GET /internal/sync/manifest` from the peer.
   - Returns `SyncManifest { node_id, wal_last_seq, databases }` with database/RP/measurement definitions.
4. **Sync metadata** — `GET /internal/sync/metadata`:
   - Imports databases, measurements, users, tombstones, and CQ definitions.
5. **WAL catchup** — `GET /internal/sync/wal`:
   - Stream WAL entries from the peer starting from the local sequence.
   - Append each entry to the local WAL; flush builds local MergeTree tables.
6. Set state to `Active`.

---

## 5. Reconnect Sync

**File:** `src/application/cluster/catch_up.rs` (`CatchUpService`; it reaches peers through the `PeerRpc` port, `src/adapters/cluster/http_peer_rpc.rs`)

### `reconnect_sync()` -- For existing nodes reconnecting after downtime

The reconnect strategy is chosen based on the WAL sequence gap between the local node and the peer:

```
Gap Analysis:
  local_wal_seq vs peer_wal_seq
       |
       v
  +-------------------+
  | gap == 0          | --> nothing to do
  | gap <= 10,000     | --> WAL catchup via /internal/sync/wal
  | gap > 10,000      | --> Full metadata sync + WAL catchup
  +-------------------+
```

### Gap == 0 (no missed writes)

No action required.

### Small gap (<= 10,000 entries)

WAL catchup from the peer (`GET /internal/sync/wal`), then mark `Active`.

### Large gap (> 10,000 entries)

Full metadata sync plus WAL catchup (same metadata/WAL endpoints as startup join).

---

## 6. Raft Consensus

**Files:** `src/adapters/cluster/raft/`

HyperbyteDB integrates `openraft` for schema mutation consensus.

### Type configuration

```rust
// src/adapters/cluster/raft/mod.rs
struct TypeConfig;
impl openraft::RaftTypeConfig for TypeConfig {
    type D = ClusterRequest;     // Log entry data
    type R = ClusterResponse;    // Apply result
    type NodeId = u64;
    type Node = BasicNode;
    type SnapshotData = Cursor<Vec<u8>>;
    type AsyncRuntime = TokioRuntime;
}

pub type HyperbytedbRaft = openraft::Raft<TypeConfig>;
```

### Cluster request types

```rust
// src/domain/cluster/raft_request.rs (re-exported by src/adapters/cluster/raft/types.rs)
pub enum ClusterRequest {
    SetNodeState { node_id: u64, state: NodeState },
    SchemaMutation(Box<MutationRequest>),
    ShardMapMutation(Box<ShardMapOp>),  // when [sharding] enabled
}

pub struct ClusterResponse {
    pub ok: bool,
    pub message: String,
}
```

### RaftStore (log storage)

**File:** `src/adapters/cluster/raft/log_store.rs`

RocksDB-backed storage with three column families:

| Column Family | Purpose |
|---------------|---------|
| `meta` | Raft vote state, last purged log ID |
| `logs` | Raft log entries (key: log ID as big-endian u64) |
| `state` | State machine: last applied, membership, cluster data |

Implements `RaftStorage`, `RaftLogReader`, and `RaftSnapshotBuilder`.

### State machine application

**File:** `src/adapters/cluster/raft/state_machine.rs`

When a `ClusterRequest` is committed by Raft:

- **`SetNodeState`:** Updates the local `SharedMembership`.
- **`SchemaMutation`:** Calls the appropriate `MetadataPort` method:
  - `CreateDatabase` -> `metadata.create_database()`
  - `DropDatabase` -> `metadata.drop_database()`
  - `Delete` -> `metadata.store_tombstone()`
  - `CreateUser` -> `metadata.create_user()`
  - etc.
- **`ShardMapMutation`:** Applies a `ShardMapOp` to the local shard map (bootstrap, split, merge, `TransferPrimary`, `MovePeer`, etc.). See [Section 15](#15-series-sharding-experimental).

### Raft-to-membership synchronization

`sync_raft_membership_to_shared()` propagates Raft membership changes to the local `SharedMembership`. Raft voters are mapped to `Active` or `Syncing` states.

### Network transport

**File:** `src/adapters/cluster/raft/network.rs`

Raft messages are exchanged via HTTP:

| Endpoint | Purpose |
|----------|---------|
| `POST /internal/raft/append` | AppendEntries RPC |
| `POST /internal/raft/vote` | RequestVote RPC |
| `POST /internal/raft/snapshot` | InstallSnapshot RPC |
| `POST /cluster/raft/change-membership` | Membership change |

### A member back on an empty volume

**Files:** `src/application/cluster/lost_raft_state.rs` (decisions),
`src/composition/lost_raft_state.rs` (the leader's task)

A pod recreated on an empty volume comes back under its old node id with no
vote and no log while the voters still list it. It no longer knows whose
candidacy it granted in the current term, so it could vote twice and let two
leaders share a term. The operator sees a member it knows and sends no
add-node.

Such a node starts *suspect*: `POST /internal/raft/vote` answers `503`
(`hyperbytedb_raft_votes_refused_lost_state_total`) and
`/cluster/raft/metrics` reports `"lost_raft_state": true`. The leader checks
every member every 3 s. A suspect learner is told it is admitted
(`POST /internal/raft/admitted`). A suspect voter that is still suspect on
the next pass is removed, added back as a learner, admitted, and promoted
back to voter once it has caught up to the log
(`hyperbytedb_raft_lost_state_resets_total`). add-node and static-peer
formation admit a new node themselves.

With exactly two voters and no leader, the surviving voter admits its
partner directly: with two voters every committed entry is on both, so the
survivor holds everything committed and is the only node that can win.

Its data comes back through the normal sync: it reports `needs_sync`, and
the leader triggers the sync (see [Cluster Bootstrap](#3-cluster-bootstrap)).

### Configuration

| Parameter | Default | Description |
|-----------|---------|-------------|
| `raft_heartbeat_interval_ms` | 1000 | Raft heartbeat interval |
| `raft_election_timeout_ms` | 1000 | Raft election timeout |
| `raft_snapshot_threshold` | 1000 | Log entries before snapshot |

---

## 7. Write Replication

**Files:** `src/application/peer_ingestion_service.rs`, `src/adapters/cluster/peer_client.rs`

### Per-node modes

`[cluster.replication]` selects this node's **coordinator** behavior. Receivers always serve both styles from the same `/internal/replicate` endpoint, so any combination of modes across the cluster is safe.

| Mode | Coordinator behavior |
|------|----------------------|
| `async` (default) | Fire-and-forget HTTP fan-out. Returns to the client immediately after the local WAL append. Failures retry and trip hinted handoff. |
| `sync_quorum` | Fan out with `X-Hyperbytedb-Sync: true` and await `W` peer acks before returning to the client. `W = sync_quorum.min_acks.resolve(active_peers)` -- self is never counted. |

### Async flow (`mode = "async"`)

1. Client writes to any node.
2. `PeerIngestionService::ingest()`:
   - Parse line protocol, register metadata, append to local WAL.
   - Dispatch to `PeerClient::replicate_write()` (spawns background task).
   - Return `204 No Content` to the client.
3. `PeerClient::replicate_write()`:
   - Push the batch onto the bounded outbound coalescer.
   - The outbound loop coalesces consecutive batches with the same `(db, rp, precision)` and contiguous `wal_seq` (up to `replication_max_coalesce_body_bytes`).
   - For each peer, spawn a task that POSTs to `/internal/replicate` with the line-protocol body, `X-Hyperbytedb-*` routing headers, and `X-Hyperbytedb-Replicated: true`.
   - On success (2xx): `replication_log.set_wal_ack(peer_id, wal_seq)`.
   - On failure: retry with exponential backoff; on exhaustion, push to hinted handoff.

Async sends are kept in a durable outbox in the replication log until every
target has them, so a crash between the local append and the send does not
lose the replicated copy. Each write also carries a row **version** chosen by
the node that took it (nanoseconds, kept ahead of every version seen from a
peer); every replica stores the origin's version as `ingest_seq`, so replicas
resolve two writes of one point the same way. WAL entries with a version are
stored as `HBW2` + version + the bincode entry; entries written before
versions still decode.

### Sync quorum flow (`mode = "sync_quorum"`)

1. Client writes to any node. `PeerIngestionService::ingest()` parses, registers metadata, and appends to the local WAL.
2. Resolve `required = min_acks.resolve(active_peers().len())`. If `required == 0` (single-node cluster), return `Ok(())` immediately.
3. Acquire one shared inflight permit from `batch_semaphore` (sync and async share the same backpressure budget).
4. Spawn one per-peer task; each sets `X-Hyperbytedb-Sync: true` and parses the peer's `200 OK` body for `ack_seq`. Per-peer retry/backoff is identical to the async path.
5. Coordinator awaits acks via a `select_all` loop with deadline `ack_timeout_ms`:
   - Once `required` peers ack, return `204 No Content` to the client.
   - On timeout, return `504 Gateway Timeout` (`ReplicationQuorumTimeout`) -- but the in-flight peer tasks **continue** so durability still ratchets forward in the background.
6. Receiver: same `ReplicationApplyQueue` as the async path; the only difference is the handler awaits the apply oneshot before responding (see `handle_replicate_write` in `src/adapters/http/peer_handlers.rs`).

### Retry behavior (both modes)

- Base delay: 1 second.
- Max delay: 30 seconds.
- Max retries: `replication_max_retries` (default 5).
- Backoff: `min(delay * 2, 30s)`.
- On exhaustion: push to hinted handoff (when configured) and return failure.

### Mixed-mode and rolling restart

The mode is **per-node coordinator config**. Receivers ignore the mode entirely and react only to `X-Hyperbytedb-Sync`. Concretely:

- `[A=sync_quorum, B=async, C=async]`: A's writes await acks from B and C; B and C's writes are async as today. Safe.
- Rolling-restart node A out of `sync_quorum`: B and C in `sync_quorum` recompute `required` against the smaller `active_peers()` count and continue serving (e.g. 1 required peer ack instead of 2 in a 3-node cluster).
- A new `sync_quorum` coordinator talking to an old binary that ignores `X-Hyperbytedb-Sync` still works -- the old peer 200s on success, which counts as one ack.

### Writes on a node that is behind

With Raft, a client write first waits until this node has applied
everything the cluster had committed when the write arrived (a Raft read
index from the leader, `GET /internal/raft/read-index`). A write taken into
a stale view would otherwise be purged by a `DROP DATABASE` the node applies
afterwards. Concurrent writes share one request. When the node cannot
confirm it is caught up within 2 s, the write is refused with
`503 ClusterUnavailable` (`hyperbytedb_write_refused_behind_total`).
A leader from 0.9.4-beta or older answers the read-index request with `404`;
the write then passes without the wait, so a rolling upgrade does not refuse
writes (`hyperbytedb_write_gate_skipped_old_leader_total`).
Replicated writes carry the applied index of their origin, and a replica
drops a write for a database or measurement it dropped after that index.

### Loop prevention

The receiving node checks for `X-Hyperbytedb-Replicated: true`. If present, it:
- Persists the write locally (WAL + metadata).
- Does NOT re-replicate to other peers.

---

## 8. Mutation Replication

**File:** `src/adapters/cluster/peer_client.rs`

### With Raft

When Raft is configured, schema mutations are routed through Raft consensus:

```rust
raft.client_write(ClusterRequest::SchemaMutation(mutation_request)).await
```

Raft ensures all nodes apply the mutation in the same order.

### Without Raft (fallback)

Mutations are broadcast directly to all peers:

1. Append to the local replication log: `replication_log.append_mutation(request)` -> returns `seq`.
2. For each active peer:
   - `POST /internal/replicate-mutation` with `MutationReplicateRequest { seq, origin_node_id, mutation }`.
   - On success: `replication_log.set_mutation_ack(peer_id, seq)`.
   - On failure: retry with exponential backoff.

### MutationRequest variants

```rust
pub enum MutationRequest {
    CreateDatabase(String),
    DropDatabase(String),
    CreateRetentionPolicy { db: String, rp: RetentionPolicy },
    CreateUser { username: String, password_hash: String, admin: bool },
    DropUser(String),
    Delete { database: String, measurement: String, predicate_sql: String },
    CreateContinuousQuery { database: String, name: String, definition: ContinuousQueryDef },
    DropContinuousQuery { database: String, name: String },
}
```

### Deduplication

The receiving node calls `replication_log.check_and_record_mutation(origin_node_id, seq)`. This returns `true` only if `seq` is greater than the last applied sequence for that origin, preventing duplicate application.

---

## 9. Replication Log

**File:** `src/adapters/cluster/replication_log.rs`

The replication log is a RocksDB-backed store that tracks WAL and mutation acknowledgements from peers.

### Key layout

| Key Pattern | Value | Purpose |
|-------------|-------|---------|
| `repl_ack:{peer_id}` | `u64` (big-endian) | Last WAL sequence acked by peer |
| `mutation_log:{seq:016x}` | Serialized `MutationReplicateRequest` | Mutation log entry |
| `mutation_ack:{peer_id}` | `u64` (big-endian) | Last mutation seq acked by peer |

### Key operations

| Method | Description |
|--------|-------------|
| `set_wal_ack(peer_id, seq)` | Record WAL ack (only moves forward) |
| `get_wal_ack(peer_id)` | Get last WAL ack for a peer |
| `min_wal_ack()` | Minimum WAL ack across all peers (for safe truncation) |
| `append_mutation(request)` | Append mutation, return sequence number |
| `read_mutations_from(from_seq, max)` | Read mutation log entries |
| `set_mutation_ack(peer_id, seq)` | Record mutation ack |
| `check_and_record_mutation(origin_id, seq)` | Dedup: apply only if `seq > last` for origin |
| `truncate_mutations_before(seq)` | Delete old mutation log entries |
| `remove_peer(peer_id)` | Clear all ack keys for a peer |

### Safe WAL truncation

The flush service uses `min_wal_ack()` to determine how far the WAL can be safely truncated:

```
safe_truncate = min(chunk_max_seq, min_wal_ack_across_peers)
```

This ensures peers that are catching up can still read needed WAL entries.

---

## 10. Cluster Convergence

Peers stay aligned through three mechanisms:

1. **Write replication** — after local WAL append, the coordinator fans out line protocol to peers (`ReplicationPort` / `PeerClient`).
2. **Startup and reconnect sync** — `CatchUpService` exchanges metadata snapshots and WAL tail entries via `/internal/sync/{manifest,metadata,wal}`, and fills a node that starts empty from a peer's stored rows (`/internal/sync/rows`).
3. **Local flush** — each peer replays its WAL (including replicated entries) into local MergeTree tables via `PointsSinkPort`.

There is no separate file-repair loop. chDB storage on each node is derived from the shared WAL + metadata contract.

## 11. Graceful Drain

**File:** `src/application/cluster/drain.rs`

The drain procedure ensures no data loss when removing a node from the cluster.

### `DrainService::drain()`

```
Step 1: Set node state to Draining
        (HTTP write handler starts rejecting writes with 503)
        |
Step 2: Flush all WAL entries to chDB MergeTree tables
        (flush_service.drain() via FlushPort -- loops until WAL is empty)
        |
Step 3: Wait for replication acks (up to 60 seconds)
        (loop: check if all peers have acked local WAL seq
         and mutation seq, sleep 2s between checks)
        |
Step 4: Notify peers of leave
        (POST /internal/membership/leave to all active peers)
        |
Step 5: Set node state to Leaving
```

(There is no Merkle verify step. Any tail divergence is reconciled by per-file CRC diff repair on the remaining peers.)

### Step details

**Step 1 -- Reject writes:** The HTTP write handler checks node state and returns `503 Service Unavailable` with an optional `X-Hyperbytedb-Redirect` header for `Draining`, `Leaving`, `Syncing`, or `Joining` states.

**Step 2 -- Flush WAL:** `flush_service.drain()` repeatedly calls `flush()` until no WAL entries remain. This ensures all ingested data is persisted in native MergeTree tables.

**Step 3 -- Wait for acks:** Polls `replication_log.get_wal_ack(peer_id)` and `get_mutation_ack(peer_id)` for each active peer. Waits until all peers have acked up to the local WAL and mutation sequence numbers. Times out after 90 seconds with a warning.

**Step 4 -- Notify peers:** Sends `POST /internal/membership/leave` to all active peers so they remove this node from their membership.

**Step 5 -- Set Leaving:** Final state transition. The node can be safely shut down.

---

## 12. Peer Internal Endpoints

**Files:** `src/adapters/http/peer_handlers.rs`, `src/adapters/http/raft_handlers.rs`

### Replication endpoints

| Endpoint | Method | Purpose |
|----------|--------|---------|
| `/internal/replicate` | POST | Receive replicated write data |
| `/internal/replicate-mutation` | POST | Receive replicated schema mutation |

### Membership endpoints

| Endpoint | Method | Purpose |
|----------|--------|---------|
| `/internal/membership/join` | POST | Handle join request from new node |
| `/internal/membership/leave` | POST | Handle leave notification |
| `/ping` | GET | Lightweight liveness probe used by the heartbeat updater (no body, just `200 OK`) |

### Sync endpoints

| Endpoint | Method | Purpose |
|----------|--------|---------|
| `/internal/sync/manifest` | GET | Sync manifest (metadata + WAL tail summary) |
| `/internal/sync/metadata` | GET | Metadata snapshot for joiners |
| `/internal/sync/wal` | GET | WAL entries for catch-up (`from_seq`, `max_entries`) |
| `/internal/sync/trigger` | POST | Trigger reconnect sync on a peer |

**Cluster consistency after replication:** WAL replication plus metadata/WAL sync on join/reconnect. Each peer builds local MergeTree tables by flushing replicated WAL entries.

### Raft endpoints

| Endpoint | Method | Purpose |
|----------|--------|---------|
| `/internal/raft/append` | POST | Raft AppendEntries RPC |
| `/internal/raft/vote` | POST | Raft RequestVote RPC |
| `/internal/raft/snapshot` | POST | Raft InstallSnapshot RPC |
| `/internal/raft/membership` | POST | Raft membership change |
| `/internal/raft/read-index` | GET | The leader's commit index, confirmed by a quorum |
| `/internal/raft/admitted` | POST | Tells a node that lost its Raft store that it is admitted as a learner |

### Drain endpoint

| Endpoint | Method | Purpose |
|----------|--------|---------|
| `/internal/drain` | POST | Trigger drain procedure |

### Shard endpoints (when `[sharding] enabled = true`)

| Endpoint | Method | Purpose |
|----------|--------|---------|
| `/internal/shard/bootstrap` | POST | Register a measurement region on the Raft leader |
| `/internal/shard/write` | POST | Apply forwarded line protocol for a region |
| `/internal/shard/query` | POST | Execute translated ClickHouse SQL for a region |
| `/internal/shard/metadata` | POST | Region-scoped SHOW TAG KEYS/VALUES/SERIES |
| `/internal/shard/delete` | POST | Physical delete cleanup for a region |
| `/internal/shard/transfer` | POST | Receive WAL export during region transfer |
| `/internal/shard/mv-backfill` | POST | Apply region-scoped MV historical backfill SQL |
| `/internal/shard/heartbeat` | POST | Region stats report to the Raft leader |
| `/internal/shard/map` | GET | Read-only shard map snapshot |
| `/internal/schema` | POST | A measurement schema with keys new to the sender, shared once with every peer |

Shard handlers validate `region_id`, `epoch`, and local peer membership before applying data-plane work. Stale epochs return `409 Conflict`.

---

## 13. Cluster Configuration

**File:** `src/config.rs` -- `ClusterConfig`

| Parameter | Default | Description |
|-----------|---------|-------------|
| `enabled` | `false` | Enable cluster mode |
| `node_id` | `1` | Unique node identifier |
| `cluster_addr` | `"127.0.0.1:8086"` | Address other nodes use to reach this node |
| `peers` | `""` | Comma-separated list of peer addresses |
| `heartbeat_interval_secs` | `2` | How often to send heartbeats |
| `heartbeat_miss_threshold` | `5` | Missed heartbeats before marking disconnected |
| `anti_entropy_interval_secs` | `60` | **Ignored.** Accepted for config compatibility; has no effect |
| `replication_log_dir` | `"./replication_log"` | RocksDB directory for replication tracking |
| `raft_dir` | `"./raft"` | RocksDB directory for Raft state |
| `sync_max_concurrent_files` | `4` | Max concurrent file downloads during sync |
| `replication_max_retries` | `5` | Max retries for failed replications |
| `raft_heartbeat_interval_ms` | `1000` | Raft heartbeat interval (milliseconds) |
| `raft_election_timeout_ms` | `1000` | Raft election timeout (milliseconds) |
| `raft_snapshot_threshold` | `1000` | Log entries before Raft snapshot |
| `replication.mode` | `"async"` | Coordinator replication mode: `"async"` (default) or `"sync_quorum"` |
| `replication.ack_timeout_ms` | `5000` | `sync_quorum` worst-case latency budget; on timeout client gets `504` and unacked peers fall back to hinted handoff |
| `replication.sync_quorum.min_acks` | `"majority"` | Required PEER acks for `sync_quorum`. `"majority"` resolves to `floor(N/2)` peer acks at request time; integers are clamped to `active_peers().len()` |

---

## 14. Metrics

### Replication metrics

| Metric | Type | Description |
|--------|------|-------------|
| `hyperbytedb_replication_writes_total` | counter | Write replication attempts |
| `hyperbytedb_replication_errors_total` | counter | Failed write replications |
| `hyperbytedb_replication_duration_seconds` | histogram | Replication latency |
| `hyperbytedb_replication_mutations_total` | counter | Mutation replication attempts |
| `hyperbytedb_replication_mode{mode}` | gauge | `1` for the currently configured coordinator mode, `0` for the others (`mode` ∈ {`async`, `sync_quorum`}) |
| `hyperbytedb_replication_sync_acks_total{outcome}` | counter | Outcome of `sync_quorum` quorum waits (`outcome` ∈ {`ok`, `timeout`, `error`}) |
| `hyperbytedb_replication_sync_duration_seconds` | histogram | `sync_quorum` time from coordinator-accept to required-acks-received |
| `hyperbytedb_replication_sync_peer_ack_seconds{peer}` | histogram | Per-peer ack RTT in `sync_quorum` mode (helps spot the straggler) |
| `hyperbytedb_replication_sync_required_acks` | gauge | Currently resolved `required` peer-ack count (tracks membership changes) |
| `hyperbytedb_replication_sync_apply_received_total` | counter | Receiver count of inbound `sync_quorum` requests (where `X-Hyperbytedb-Sync: true`) |
| `hyperbytedb_replication_sync_apply_errors_total` | counter | Receiver errors while applying a `sync_quorum` request (returned as `500` to coordinator) |
| `hyperbytedb_replication_held_for_absent_peer_total` | counter | Writes held as hints for a region peer that is down, instead of being left out |
| `hyperbytedb_write_refused_behind_total` | counter | Client writes refused because this node could not confirm it had applied the cluster's commit index |
| `hyperbytedb_write_gate_skipped_old_leader_total` | counter | Client writes let through without the catch-up wait because the leader predates the read-index endpoint (mixed-version upgrade) |
| `hyperbytedb_schema_announcements_total` | counter | Schemas with new keys shared with peers (sharded clusters) |

### Cluster state metrics

| Metric | Type | Description |
|--------|------|-------------|
| `hyperbytedb_cluster_node_state` | gauge | Current node state (0=Joining, 1=Syncing, 2=Active, 3=Disconnected, 4=Draining, 5=Leaving) |
| `hyperbytedb_drain_total` | counter | Drain procedures initiated |
| `hyperbytedb_cluster_peers_active` | gauge | Number of active peers |
| `hyperbytedb_uptime_seconds` | gauge | Node uptime in seconds |
| `hyperbytedb_raft_votes_refused_lost_state_total` | counter | Raft votes refused because this node's Raft store was empty at startup and it is not admitted yet |
| `hyperbytedb_raft_lost_state_resets_total` | counter | Voters the leader removed and re-added as learners after they lost their Raft store |

---

## 15. Series Sharding (Experimental)

When `[sharding] enabled = true` (requires `[cluster] enabled = true`), HyperbyteDB partitions each measurement's series space by `series_id` into **regions** covering `[0, u64::MAX)`. Each region has a primary and replica peers; data is not fully replicated to every cluster node.

```
Client /write or /query (any node)
        |
        v
+----------------------------------+
| Coordinator (local node)         |
|  - Resolve region via shard map  |
|  - Local peer: apply directly    |
|  - Remote region: scatter HTTP   |
+----------------------------------+
        |
        +--> /internal/shard/write   (writes)
        +--> /internal/shard/query   (SELECT)
        +--> /internal/shard/metadata (SHOW *)
        +--> /internal/shard/delete  (DELETE cleanup)
```

Configuration keys are documented in [Configuration Reference](../user-guide/configuration.md#sharding).

### Control plane

- **Shard map** is stored in RocksDB (`RocksDBShardMap`) and replicated via Raft (`ClusterRequest::ShardMapMutation`).
- The **Raft leader** runs a **shard scheduler** (`ShardScheduler`) that evaluates region heartbeats and proposes split, merge, rebalance, and primary-transfer operations.
- Split/merge respect `split_merge_interval_secs` cooldown and `schedule_limit` concurrent ops.
- **`max_regions_per_measurement`** caps runaway splits; **`load_split_qps_threshold`** optionally triggers load-based splits when non-zero.
- **`region_id` is globally unique** across all measurements in the shard map. Bootstrap allocates via monotonic `next_region_id` (`build_bootstrap_op` in `shard_routing.rs`); splits allocate the right-hand child the same way. `apply_shard_map_op` rejects duplicate IDs on bootstrap and split; `MeasurementShardSpace::validate` rejects duplicates within a space; `ShardMap::validate_global_region_ids` checks the full map. Heartbeats, epoch CAS, and `lookup_region_by_id` all assume this invariant — reusing an ID causes endless `stale_epoch` rejections.

### Data plane — writes

- Incoming points are bucketed by `series_id` using `ShardLocationCache`.
- Points for regions where this node is an **Active** peer are written locally (WAL + region-scoped replication).
- Other regions are forwarded via `scatter_to_region_peers` to `/internal/shard/write` (primary first, then other Active replicas).
- Region-scoped replication sets `target_node_ids` on outbound batches so only Active region peers receive WAL fan-out.

### Data plane — queries

- **SELECT** queries translate TimeseriesQL to ClickHouse SQL, select overlapping regions, inject per-region `series_id` range predicates, then scatter to Active peers via `/internal/shard/query`. Results are merged on the coordinator.
- **SHOW TAG KEYS/VALUES/SERIES** scatter via `/internal/shard/metadata` and merge on the coordinator.
- **DELETE / DropSeries / DropMeasurement** store a logical tombstone once, then fan out physical cleanup via `/internal/shard/delete` (primary-only; skipped until primary is Active or failovered).

### Scatter and down-node avoidance

**File:** `src/application/shard_routing.rs`, `src/application/shard_peer_resolution.rs`

`scatter_to_region_peers` is the shared retry loop for queries, metadata, and write forwards:

1. Build an ordered candidate list: **self** (if Active and in `region.peers`) → **primary** (if Active) → **other Active peers**.
2. Exclude non-`Active` membership states (`Disconnected`, `Draining`, etc.).
3. Truncate to `scatter_max_peer_attempts` remote tries (self is handled separately on the coordinator).
4. For each candidate, invoke the caller's HTTP callback with `scatter_peer_timeout_ms`.
5. On success after the first remote candidate, increment `hyperbytedb_shard_scatter_fallback_total{kind}`.
6. **`StaleShardEpoch`** aborts immediately without trying further peers (map changed underfoot).
7. If all candidates fail, return `PeerUnreachable`.

Cluster heartbeats probe `/health` (readiness) in addition to `/ping`; peers that fail readiness are marked non-Active and drop out of scatter routing.

Replica reads are **eventually consistent** — a scatter query may succeed against a replica while the primary is down, but lagging replicas can return slightly stale data until replication catches up.

### Primary failover

When a region primary stays non-Active longer than `primary_failover_after_secs`, the Raft leader's scheduler proposes `TransferPrimary` to the next Active peer in the region. Metrics: `hyperbytedb_shard_primary_failover_total` and `hyperbytedb_shard_primary_failover_skipped_total{reason}`.

Remote DELETE cleanup waits for an Active primary; use drain or wait for automatic failover before expecting cross-node delete cleanup during a primary outage.

### Transfer and lifecycle

Region transfers move vacated `series_id` ranges **before** split/map mutations commit so clients never read an empty new owner:

1. **Push** — source exports WAL tail + flushed chDB rows in chunked `/internal/shard/transfer` payloads (`transfer_id`, `seq`, `done`).
2. **Split / rebalance / merge** — Raft commits the shard-map change (epoch CAS on Split/Merge).
3. **Ack** — source sends Ack to the destination primary. Materialized-view rollups are left alone: each row is rolled up only on the node that ingested it, so moved rows are not rolled up again.
4. **Drop** — source deletes range-scoped series metadata and issues chDB `DELETE` for the vacated fact/series tables.

The scheduler holds a **per-region operator lock** while split/merge/rebalance/failover/transfer runs; `schedule_limit` counts live operators, not per-tick slots.

- **Drain** performs transfer, `TransferPrimary`, then `MovePeer` (re-reads epoch after primary transfer).
- **Sync manifests** include per-region WAL watermarks; failover prefers the most caught-up Active peer (leader eligible).

### Split-transfer debt

Splits are metadata-only: a split child keeps its parent's primary and peers,
so no rows move and no transfer is owed. The `transfer_verified` and
`transfer_first_seen` fields on a region, and the `ClearVerified` shard-map op,
remain because:

- placement skips a flagged region, splits and merges refuse one, and
  applying `AddPeer` checks the flag;
- nodes must keep decoding older Raft logs that contain `ClearVerified`.

Nothing sets the flag any more, and nothing clears it: the post-commit
reconciliation queue that retried flagged transfers and proposed
`ClearVerified` has been removed. A region flagged by an older version stays
flagged, so placement, splits and merges keep skipping it.
`[sharding] transfer_clear_proposals_enabled` is still accepted in config
files and has no effect.

### Membership self-truth (`/health` body)

Every `/health` response (200 and 503 alike) carries machine-readable
self-readiness fields:

```json
{"status": "...", "message": "...", "state": "active", "needs_sync": false}
```

Cluster peers parse these fields in their periodic probes and converge their
local membership view toward each peer's **self-reported state**: a peer
recorded `Syncing` is promoted to `Active` exactly when it reports
`state=active && needs_sync=false` (caught up and accepting data), and demoted
back when it reports `syncing`. Without sharding, peers also record the
reported `needs_sync`, which is what the leader's replication monitor acts on
to resync that node. Overall HTTP status never drives membership
transitions — a wedged WAL batcher fails `/health` without changing what peers
believe about regional catch-up. Peers that do not answer at all transition to
`Disconnected` (the crash detector); responses without parseable bodies
(legacy binaries) carry no information in either direction.

### Region heartbeats

Store nodes report to the Raft leader via `/internal/shard/heartbeat`:

| Field | Meaning |
|-------|---------|
| `region_id` | Region being reported |
| `node_id` | Reporting store node (region peer, not necessarily Raft leader) |
| `series_count` | Series metadata rows in `[start, end)` on this node |
| `approx_bytes` | Cheap chDB row-count × size estimate for load rebalance |
| `write_qps` | Local ingest rate since last report |
| `epoch` | Stale heartbeats (epoch mismatch) are dropped |

### Distributed aggregate support

Multi-region fan-out rewrites SELECT into per-region partial aggregations, then merges on the coordinator:

| Aggregate | Multi-region behavior |
|-----------|----------------------|
| `sum`, `count`, `min`, `max` | Merge partials additively |
| `mean` | Partial `sum` + `count`, finalize `sum/count` |
| `first` / `last` | Carry bucket time; pick min/max time across regions |
| `distinct`, `count(distinct)`, `stddev` | Set / moment partial merge |
| `percentile`, `median`, `mode`, `spread` | **Error** — not supported across regions yet |
| `top`, `bottom`, `sample` | Each region returns its own N points per group; the coordinator ranks the union again (exact for `top`/`bottom`), then applies `LIMIT`/`OFFSET` |

Global **LIMIT**, **OFFSET**, and **ORDER BY** apply on the coordinator after merging (per-region SQL fetches `limit+offset` rows).

- After split, the scheduler runs **region transfer** before proposing the map change.
- **Drain** performs transfer + `TransferPrimary` + `MovePeer` for regions where the draining node is primary.
- **Sync manifests** include per-region WAL watermarks; join sync pulls from region primaries where the joining node is a peer.

### Materialized views

When sharding is enabled, materialized views use the same per-node ClickHouse MV model as non-sharded clusters, with three extra behaviors:

1. **Incremental triggers stay local.** Source writes are already routed by `series_id` region, so each node installs fact + series ClickHouse MVs that fire on locally ingested source rows. No cross-region predicate is injected into MV SQL.

2. **Destination queries fan out to all regions and all Active peers in each region.** Materialized destination measurements store **region-local partial rollups**. Coordinators select every region in the dest shard map (no `series_id` predicate), query every Active peer in each region via `/internal/shard/query`, then merge partial rows with SummingMergeTree semantics (`merge_materialized_rollup_results`). Tag-subset `GROUP BY` (for example `GROUP BY time(1m), "host"`) relies on this merge at read time.

3. **`WITH BACKFILL` scatters before MV DDL.** On `CREATE MATERIALIZED VIEW ... WITH BACKFILL`, the leader ensures dest schema, inserts historical fact + series rows per source region through `/internal/shard/mv-backfill` (with region `series_id` predicates), then installs ClickHouse MV objects without dropping the backfilled destination tables.

On create, both source and destination measurements are bootstrapped into the shard map. MV definitions replicate through Raft like other schema mutations; each node reconciles local ClickHouse MV objects on startup.

After a **region transfer**, rollups stay on the nodes that made them. Moved rows keep the id of the node that ingested them, and a view rolls up only rows ingested on its own node, so they count once.

### Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `hyperbytedb_shard_regions` | gauge | Regions tracked in the local shard map |
| `hyperbytedb_shard_splits_total` | counter | Split operations proposed |
| `hyperbytedb_shard_merges_total` | counter | Merge operations proposed |
| `hyperbytedb_shard_rebalances_total` | counter | Primary transfer / rebalance ops |
| `hyperbytedb_shard_transfers_total` | counter | Completed region transfers |
| `hyperbytedb_shard_transfer_bytes` | counter | Bytes moved by transfer |
| `hyperbytedb_shard_forwarded_writes_applied_total` | counter | Writes applied via `/internal/shard/write` |
| `hyperbytedb_shard_delete_applied_total` | counter | Region delete cleanups applied |
| `hyperbytedb_shard_region_lag_wal_seq` | gauge | Per-region WAL lag vs primary (leader monitor) |
| `hyperbytedb_shard_query_regions_total` | gauge | Regions in shard map for a measurement query |
| `hyperbytedb_shard_query_regions_selected` | gauge | Regions selected for a specific query |
| `hyperbytedb_shard_scatter_fallback_total{kind}` | counter | Scatter succeeded via non-first peer (`kind` ∈ {`query`, `metadata`, `write`}) |
| `hyperbytedb_shard_scatter_peer_attempts` | histogram | Peer attempts per scatter request |
| `hyperbytedb_shard_primary_failover_total` | counter | Automatic `TransferPrimary` on unhealthy primary |
| `hyperbytedb_shard_primary_failover_skipped_total{reason}` | counter | Failover skipped |
| `hyperbytedb_shard_mv_backfill_regions_total` | counter | Source regions backfilled during sharded MV create |

### Clean cluster runbook (kind, 6-node)

Use this sequence before sharding acceptance runs (e2e G0–G9) or any test that depends on a pristine shard map. **Do not** enable sharding on PVCs that already contain bootstrapped measurements — leftover regions pollute G0/G1 and mask bootstrap bugs.

1. **Fresh storage** — `./deploy/kind/setup.sh hdb-down --sharded` (or `hdb-reset --sharded`) deletes the `HyperbytedbCluster` CR, lets the operator garbage-collect StatefulSet/services/config, then removes PVCs. Do **not** scale the operator to 0 or hand-patch `hyperbytedb-config`.
2. **Deploy 6-node cluster** — `./deploy/kind/setup.sh up --sharded` creates a 6-worker kind cluster and applies `hyperbytedb-cr-6node-sharded.yaml` with `spec.sharding`. For an existing kind cluster: `./deploy/kind/setup.sh hdb-reset --sharded`.
3. **Operator drives Raft** — keep `hyperbytedb-operator` at 1 replica; it calls `/cluster/membership/add-node` as pods become Ready. Wait until `/cluster/nodes` reports **6 active** members (setup script polls this).
4. **Settle** — wait **≥60s** after pods are Ready and Raft is complete so shard heartbeats stabilize. `hdb-up --sharded` sleeps 60s by default (`SHARDED_SETTLE_SECS`).
5. **Acceptance** — run `deploy/kind/run-sharding-e2e.sh` (in-cluster Job).

### Limitations

- Enable sharding only on **new clusters**; in-place conversion from full-copy replication is not supported.
- **Proxy** load balancing is not shard-aware; any Active node can coordinate scatter-gather queries and write forwards.
- **sync_quorum** on forwarded writes: `/internal/shard/write` honors the configured replication mode; SyncQuorum fails the request when region peer acks do not meet quorum.
- Split keys prefer the **median local `series_id`** in the region (metadata catalog scan), falling back to range midpoint when empty.
- `percentile`, `median`, `mode`, and `spread` are rejected on multi-region fan-out until a merge strategy exists.
