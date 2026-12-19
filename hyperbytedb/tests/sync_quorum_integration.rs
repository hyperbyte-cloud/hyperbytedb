//! Integration tests for the per-node `sync_quorum` replication mode.
//!
//! These spin up real 3-node mini-clusters bound to localhost, talking to
//! each other over real HTTP via the production [`PeerClient`] and the
//! production `/internal/replicate` handler. They exercise:
//!
//! 1. **`async`** baseline: write returns immediately and replicates to
//!    peers (existing behavior, verified for parity).
//! 2. **`sync_quorum`** happy path: write blocks until W-of-N peers ack,
//!    then returns; all peers' WAL contents converge.
//! 3. **`sync_quorum` mixed-mode**: A is sync, B+C are async; A's writes
//!    still complete because the receiver always honors the
//!    `X-Hyperbytedb-Sync` header regardless of its own coordinator mode.
//! 4. **Quorum timeout**: pointing A at an unreachable peer for at least
//!    one slot in `min_acks` causes the foreground call to return `504`
//!    after `ack_timeout_ms` (the in-flight peer task continues to retry
//!    in the background and will trip hinted-handoff).

// Real chDB, TCP listeners or reqwest: not built under `cfg(madsim)`;
// simulation tests live in `madsim_*` test crates.
#![cfg(not(madsim))]

use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use hyperbytedb::adapters::chdb::native_adapter::ChdbNativeAdapter;
use hyperbytedb::adapters::chdb::query_adapter::ChdbQueryAdapter;
use hyperbytedb::adapters::chdb::session::SharedSession;
use hyperbytedb::adapters::cluster::peer_client::PeerClient;
use hyperbytedb::adapters::cluster::replication_log::ReplicationLog;
use hyperbytedb::adapters::http::router::{AppState, build_router};
use hyperbytedb::adapters::metadata::rocksdb_meta::RocksDbMetadata;
use hyperbytedb::adapters::wal::rocksdb_wal::RocksDbWal;
use hyperbytedb::application::ingest_metadata::IngestCardinalityLimits;
use hyperbytedb::application::materialized_view_service::MaterializedViewService;
use hyperbytedb::application::peer_ingestion_service::PeerIngestionService;
use hyperbytedb::application::peer_query_service::PeerQueryService;
use hyperbytedb::application::query_service::QueryServiceImpl;
use hyperbytedb::application::replication_apply::ReplicationApplyQueue;
use hyperbytedb::config::{
    ReplicationConfig, ReplicationMode, SyncQuorumConfig, SyncQuorumMinAcks,
};
use hyperbytedb::domain::cluster::membership::{
    ClusterMembership, NodeInfo, NodeState, new_shared,
};
use hyperbytedb::ports::points_sink::PointsSinkPort;
use hyperbytedb::ports::wal::WalPort;
use serial_test::serial;

struct TestNode {
    url: String,
    #[allow(dead_code)]
    addr: String,
    #[allow(dead_code)]
    node_id: u64,
    wal: Arc<RocksDbWal>,
    membership: hyperbytedb::domain::cluster::membership::SharedMembership,
    _handle: tokio::task::JoinHandle<()>,
}

#[derive(Clone)]
struct PeerSpec {
    node_id: u64,
    addr: String,
}

/// Spin up a single cluster node on a pre-bound listener. Pre-binding lets
/// callers learn each node's address before any of them start, so a 3-node
/// cluster can wire each membership with the others' real addresses without
/// needing a restart dance.
async fn start_node_on(
    dir: &std::path::Path,
    node_id: u64,
    listener: tokio::net::TcpListener,
    peers: &[PeerSpec],
    replication: ReplicationConfig,
    chdb: SharedSession,
) -> TestNode {
    let wal_dir = dir.join(format!("wal-{node_id}"));
    let meta_dir = dir.join(format!("meta-{node_id}"));
    let repl_dir = dir.join(format!("repl-{node_id}"));
    for p in [&wal_dir, &meta_dir, &repl_dir] {
        std::fs::create_dir_all(p).unwrap();
    }

    let chdb_path_str = chdb.data_path().to_owned();

    let wal = Arc::new(RocksDbWal::open(&wal_dir).unwrap());
    let metadata = Arc::new(RocksDbMetadata::open(&meta_dir).unwrap());
    let shared = chdb;
    let chdb = Arc::new(ChdbQueryAdapter::from_shared(shared.clone(), 0));
    let sink: Arc<dyn PointsSinkPort> = Arc::new(ChdbNativeAdapter::new(shared));

    let addr = listener.local_addr().unwrap().to_string();
    let url = format!("http://{}", addr);

    let replication_log = Arc::new(ReplicationLog::open(&repl_dir).unwrap());

    let mut membership = ClusterMembership::new();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    membership.add_node(NodeInfo {
        node_id,
        addr: addr.clone(),
        state: NodeState::Active,
        joined_at: now,
        last_heartbeat: now,
        needs_sync: false,
        consecutive_misses: 0,
    });
    for p in peers {
        membership.add_node(NodeInfo {
            node_id: p.node_id,
            addr: p.addr.clone(),
            state: NodeState::Active,
            joined_at: now,
            last_heartbeat: now,
            needs_sync: false,
            consecutive_misses: 0,
        });
    }
    let shared_membership = new_shared(membership);
    let membership_handle = shared_membership.clone();

    let peer_client = Arc::new(PeerClient::new(
        node_id,
        addr.clone(),
        shared_membership.clone(),
        replication_log,
        // Keep retries low so quorum-timeout tests don't spend their entire
        // budget retrying the unreachable peer in the background.
        2,
        8192,
        8,
        8 * 1024 * 1024,
        Default::default(),
    ));

    let replication_apply = Some(ReplicationApplyQueue::with_defaults(
        metadata.clone(),
        wal.clone(),
    ));

    let base_query: Arc<dyn hyperbytedb::adapters::http::router::QueryService> =
        Arc::new(QueryServiceImpl::new(
            chdb.clone(),
            metadata.clone(),
            wal.clone(),
            30,
            sink.clone(),
        ));

    let ingestion: Arc<dyn hyperbytedb::ports::ingestion::IngestionPort> =
        Arc::new(PeerIngestionService::with_replication(
            wal.clone(),
            metadata.clone(),
            peer_client.clone(),
            node_id,
            IngestCardinalityLimits::default(),
            0,
            replication,
        ));

    let query: Arc<dyn hyperbytedb::adapters::http::router::QueryService> =
        Arc::new(PeerQueryService::new(
            base_query,
            metadata.clone(),
            peer_client.clone(),
            peer_client.cluster_auth(),
        ));

    let app_state = Arc::new(AppState {
        ingestion,
        query,
        query_port: chdb.clone(),
        metadata: metadata.clone(),
        wal: wal.clone(),
        points_sink: sink.clone(),
        mv_service: Arc::new(MaterializedViewService::new(
            metadata.clone(),
            chdb.clone(),
            sink.clone(),
        )),
        auth: Arc::new(hyperbytedb::adapters::auth::MetadataAuthAdapter::new(
            metadata.clone(),
        )),
        peer_client: Some(peer_client),
        membership: Some(shared_membership),
        replication_log: None,
        drain_service: None,
        raft: None,
        auth_enabled: false,
        runtime_settings: Default::default(),
        cluster_auth: Default::default(),
        auth_allow_query_param_credentials: false,
        prometheus_handle: None,
        statement_summary: None,
        statement_summary_require_auth: true,
        replication_apply,
        chdb_session_data_path: chdb_path_str,
        node_id,
        max_body_size_bytes: 25 * 1024 * 1024,
        replicate_body_limit_bytes: 32 * 1024 * 1024,
        max_points_per_request: 0,
        request_timeout_secs: 30,
        rate_limiter: None,
        write_admission: None,
        shard_write_admission: None,
        wal_batcher_alive: None,
        disk_read_only: None,

        sharding_enabled: false,
        schema_gossip: None,
        shard_map: None,
        shard_location_cache: Arc::new(hyperbytedb::domain::sharding::ShardLocationCache::new()),
        shard_routing: None,
        shard_scheduler: None,
        ingest_cardinality: IngestCardinalityLimits::default(),
        ingest_schema_cache: Default::default(),
        sync_trigger_in_progress: Default::default(),
        catch_up: Default::default(),
        dropped_databases: Default::default(),
        lost_raft_state: Default::default(),
        rollup_wait_since: Default::default(),
        cluster_replication: ReplicationConfig::default(),
    });

    let app = build_router(app_state);
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    TestNode {
        url,
        addr,
        node_id,
        wal,
        membership: membership_handle,
        _handle: handle,
    }
}

/// Reserve an ephemeral TCP port by binding a listener and returning it.
/// The caller hands the listener back to `start_node_on` so the port is
/// never released between bind and serve.
async fn bind_ephemeral() -> tokio::net::TcpListener {
    tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap()
}

/// Build a 3-node cluster where every node knows about the others. Each
/// node gets the supplied [`ReplicationConfig`] (one per node — pass the
/// same config to all nodes for a uniform cluster, or different ones for
/// mixed-mode tests).
async fn start_three_node_cluster(
    dir: &std::path::Path,
    cfgs: [ReplicationConfig; 3],
) -> [TestNode; 3] {
    // libchdb is process-global; only one data path may be bound while sessions
    // are alive — share one SharedSession across all peers in this process.
    let chdb_dir = dir.join("chdb-shared");
    std::fs::create_dir_all(&chdb_dir).unwrap();
    let chdb_shared = SharedSession::new_eager(chdb_dir.to_str().unwrap(), 1).unwrap();

    let l1 = bind_ephemeral().await;
    let l2 = bind_ephemeral().await;
    let l3 = bind_ephemeral().await;
    let a1 = l1.local_addr().unwrap().to_string();
    let a2 = l2.local_addr().unwrap().to_string();
    let a3 = l3.local_addr().unwrap().to_string();

    let n1 = start_node_on(
        dir,
        1,
        l1,
        &[
            PeerSpec {
                node_id: 2,
                addr: a2.clone(),
            },
            PeerSpec {
                node_id: 3,
                addr: a3.clone(),
            },
        ],
        cfgs[0].clone(),
        chdb_shared.clone(),
    )
    .await;
    let n2 = start_node_on(
        dir,
        2,
        l2,
        &[
            PeerSpec {
                node_id: 1,
                addr: a1.clone(),
            },
            PeerSpec {
                node_id: 3,
                addr: a3.clone(),
            },
        ],
        cfgs[1].clone(),
        chdb_shared.clone(),
    )
    .await;
    let n3 = start_node_on(
        dir,
        3,
        l3,
        &[
            PeerSpec {
                node_id: 1,
                addr: a1.clone(),
            },
            PeerSpec {
                node_id: 2,
                addr: a2.clone(),
            },
        ],
        cfgs[2].clone(),
        chdb_shared.clone(),
    )
    .await;

    [n1, n2, n3]
}

/// Convenience wrapper for tests that need a single isolated node with a
/// specific peer set (peers may include an unreachable address for negative
/// tests). The node binds an ephemeral localhost port.
async fn start_solo_node(
    dir: &std::path::Path,
    node_id: u64,
    peers: &[PeerSpec],
    replication: ReplicationConfig,
) -> TestNode {
    let chdb_dir = dir.join(format!("chdb-{node_id}"));
    std::fs::create_dir_all(&chdb_dir).unwrap();
    let chdb = SharedSession::new_eager(chdb_dir.to_str().unwrap(), 1).unwrap();
    let listener = bind_ephemeral().await;
    start_node_on(dir, node_id, listener, peers, replication, chdb).await
}

fn async_cfg() -> ReplicationConfig {
    ReplicationConfig {
        mode: ReplicationMode::Async,
        ..Default::default()
    }
}

fn sync_cfg(min_acks: usize, ack_timeout_ms: u64) -> ReplicationConfig {
    ReplicationConfig {
        mode: ReplicationMode::SyncQuorum,
        ack_timeout_ms,
        sync_quorum: SyncQuorumConfig {
            min_acks: SyncQuorumMinAcks::Count(min_acks),
        },
    }
}

async fn create_db(client: &reqwest::Client, url: &str, db: &str) {
    let resp = client
        .get(format!("{url}/query"))
        .query(&[("q", format!("CREATE DATABASE {db}").as_str())])
        .send()
        .await
        .unwrap();
    if resp.status() == StatusCode::INTERNAL_SERVER_ERROR {
        // Local DDL may have applied before peer replication failed.
        wait_for_database(client, url, db).await;
        return;
    }
    assert_eq!(resp.status(), StatusCode::OK, "create db should succeed");
}

async fn wait_for_database(client: &reqwest::Client, url: &str, db: &str) {
    for _ in 0..100 {
        let resp = client
            .get(format!("{url}/query"))
            .query(&[("q", "SHOW DATABASES")])
            .send()
            .await
            .unwrap();
        if resp.status().is_success() {
            let body = resp.text().await.unwrap_or_default();
            if body.contains(db) {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("database {db} did not appear on {url}");
}

async fn show_databases_contains(client: &reqwest::Client, url: &str, db: &str) -> bool {
    let resp = client
        .get(format!("{url}/query"))
        .query(&[("q", "SHOW DATABASES")])
        .send()
        .await
        .unwrap();
    resp.status().is_success() && resp.text().await.unwrap_or_default().contains(db)
}

#[tokio::test]
#[serial(chdb)]
async fn create_database_on_one_node_replicates_to_all_peers() {
    let dir = tempfile::tempdir().unwrap();
    let nodes = start_three_node_cluster(dir.path(), [async_cfg(), async_cfg(), async_cfg()]).await;
    let client = reqwest::Client::new();

    create_db(&client, &nodes[1].url, "repldb").await;
    for node in &nodes {
        wait_for_database(&client, &node.url, "repldb").await;
    }

    create_db(&client, &nodes[0].url, "leaderdb").await;
    for node in &nodes {
        wait_for_database(&client, &node.url, "leaderdb").await;
    }

    assert!(show_databases_contains(&client, &nodes[0].url, "repldb").await);
    assert!(show_databases_contains(&client, &nodes[2].url, "leaderdb").await);
}

async fn write_one(client: &reqwest::Client, url: &str, db: &str, line: &str) -> reqwest::Response {
    client
        .post(format!("{url}/write"))
        .query(&[("db", db)])
        .body(line.to_string())
        .send()
        .await
        .unwrap()
}

/// Writes reach a peer that this node has as `Syncing` (or `Draining`): a
/// restarting peer passes through both. They were neither sent nor hinted,
/// so the peer never got them, and over one rolling restart of three nodes
/// the replicas fell 643, 1,825 and 1,051 of 3,204 acknowledged writes short.
#[tokio::test]
#[serial(chdb)]
async fn writes_reach_a_peer_that_is_syncing_or_draining() {
    let dir = tempfile::tempdir().unwrap();
    let nodes =
        start_three_node_cluster(dir.path(), [sync_cfg(1, 5000), async_cfg(), async_cfg()]).await;
    let client = reqwest::Client::new();
    create_db(&client, &nodes[0].url, "rdb").await;
    for node in &nodes[1..] {
        wait_for_database(&client, &node.url, "rdb").await;
    }
    {
        let mut m = nodes[0].membership.write().await;
        m.set_state(2, NodeState::Syncing);
        m.set_state(3, NodeState::Draining);
    }
    let resp = write_one(
        &client,
        &nodes[0].url,
        "rdb",
        "cpu,host=a value=1.0 1000000000",
    )
    .await;
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    for (i, node) in nodes[1..].iter().enumerate() {
        let mut got = 0;
        for _ in 0..100 {
            got = node.wal.last_sequence().await.unwrap();
            if got >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            got >= 1,
            "peer {} must have the write (WAL seq {got})",
            i + 2
        );
    }
}

#[tokio::test]
#[serial(chdb)]
async fn sync_quorum_blocks_until_peer_acks_and_converges() {
    let dir = tempfile::tempdir().unwrap();
    // Node 1 in sync_quorum requiring 1 peer ack; nodes 2 and 3 in async.
    // Either peer's ack satisfies the quorum.
    let nodes =
        start_three_node_cluster(dir.path(), [sync_cfg(1, 5000), async_cfg(), async_cfg()]).await;
    let client = reqwest::Client::new();

    create_db(&client, &nodes[0].url, "syncdb").await;
    for node in &nodes[1..] {
        wait_for_database(&client, &node.url, "syncdb").await;
    }

    let resp = write_one(
        &client,
        &nodes[0].url,
        "syncdb",
        "cpu,host=a value=1.0 1000000000",
    )
    .await;
    assert_eq!(
        resp.status(),
        StatusCode::NO_CONTENT,
        "sync_quorum write should succeed once a peer acks"
    );

    // The local WAL has the entry already; at least one peer's WAL must too.
    let local_seq = nodes[0].wal.last_sequence().await.unwrap();
    assert!(
        local_seq >= 1,
        "coordinator's WAL must have appended (got {local_seq})"
    );

    // Poll briefly for the peer-side WAL — sync_quorum guarantees at least
    // ONE of the two peers has applied before the client returned, but we
    // don't know which without inspecting per-peer state, so check that at
    // least one is at sequence >= 1.
    let mut peer_acked = false;
    for _ in 0..50 {
        let s2 = nodes[1].wal.last_sequence().await.unwrap();
        let s3 = nodes[2].wal.last_sequence().await.unwrap();
        if s2 >= 1 || s3 >= 1 {
            peer_acked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(peer_acked, "at least one peer WAL must have the write");
}

#[tokio::test]
#[serial(chdb)]
async fn sync_quorum_returns_immediately_when_no_peers() {
    let dir = tempfile::tempdir().unwrap();
    // Single-node cluster (peers=[]) in sync_quorum mode. With zero peers
    // `required` resolves to 0 and the call must return immediately.
    let node = start_solo_node(
        dir.path(),
        1,
        &[],
        sync_cfg(/* min_acks = */ 3, /* ack_timeout_ms = */ 100),
    )
    .await;
    let client = reqwest::Client::new();

    create_db(&client, &node.url, "soloDB").await;

    let start = std::time::Instant::now();
    let resp = write_one(
        &client,
        &node.url,
        "soloDB",
        "cpu,host=a value=1.0 1000000000",
    )
    .await;
    let elapsed = start.elapsed();

    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert!(
        elapsed < Duration::from_millis(500),
        "single-node sync_quorum write should not wait (took {elapsed:?})"
    );
}

#[tokio::test]
#[serial(chdb)]
async fn sync_quorum_times_out_when_peer_unreachable() {
    let dir = tempfile::tempdir().unwrap();

    // Reserve an address but never bind a server there; this peer is
    // permanently unreachable. We pick a high port unlikely to be in use,
    // since we need it to STAY unbound for the whole test.
    let dead_addr = "127.0.0.1:1".to_string();

    // Single live coordinator with min_acks=1 and ONE configured peer
    // (the dead one). The quorum cannot be satisfied within ack_timeout_ms.
    let node = start_solo_node(
        dir.path(),
        1,
        &[PeerSpec {
            node_id: 99,
            addr: dead_addr.clone(),
        }],
        sync_cfg(/* min_acks = */ 1, /* ack_timeout_ms = */ 300),
    )
    .await;
    let client = reqwest::Client::new();

    create_db(&client, &node.url, "tdb").await;

    let start = std::time::Instant::now();
    let resp = write_one(&client, &node.url, "tdb", "cpu,host=a value=1.0 1000000000").await;
    let elapsed = start.elapsed();

    assert_eq!(
        resp.status(),
        StatusCode::GATEWAY_TIMEOUT,
        "expected 504 on quorum timeout"
    );
    // Local WAL must still hold the entry (we always append before fan-out).
    let seq = node.wal.last_sequence().await.unwrap();
    assert!(seq >= 1, "local WAL append must precede fan-out");
    // We should hit the timeout quickly — give some slack for HTTP overhead
    // and the connect-retry inside reqwest, but it must not block forever.
    assert!(
        elapsed < Duration::from_secs(5),
        "timeout should fire near ack_timeout_ms (took {elapsed:?})"
    );
}

/// Async writes reach every peer through the batched replication path, and
/// the peer's `/internal/replicate-batch` route applies a multi-part request
/// and answers per part. The direct POST pins the route: a missing route
/// would still converge (the sender falls back to one request per part) and
/// hide that the batch path never ran.
#[tokio::test]
#[serial(chdb)]
async fn async_writes_replicate_through_the_batch_endpoint() {
    use hyperbytedb::domain::cluster::replication_wire::{
        REPLICATE_BATCH_MEDIA_TYPE_V1, ReplicateBatchPart, ReplicateBatchRequest,
        ReplicateBatchResponse, ReplicatePartOutcome,
    };

    let dir = tempfile::tempdir().unwrap();
    let nodes = start_three_node_cluster(dir.path(), [async_cfg(), async_cfg(), async_cfg()]).await;
    let client = reqwest::Client::new();
    create_db(&client, &nodes[0].url, "batchdb").await;
    for node in &nodes {
        wait_for_database(&client, &node.url, "batchdb").await;
    }

    for i in 0..20 {
        let resp = write_one(
            &client,
            &nodes[0].url,
            "batchdb",
            &format!("cpu,host=h{i} value={i} {}", 1_000_000_000 + i),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    }
    let origin_seq = nodes[0].wal.last_sequence().await.unwrap();
    for node in &nodes[1..] {
        let mut seq = 0;
        for _ in 0..200 {
            seq = node.wal.last_sequence().await.unwrap();
            if seq >= 20 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(seq >= 20, "peer WAL at {seq}, origin at {origin_seq}");
    }

    let before = nodes[2].wal.last_sequence().await.unwrap();
    let part = |line: &str| ReplicateBatchPart {
        database: "batchdb".into(),
        retention_policy: "autogen".into(),
        precision: None,
        region_id: None,
        body: line.as_bytes().to_vec(),
        version: 0,
        applied_index: 0,
    };
    let req = ReplicateBatchRequest {
        origin_node: 1,
        parts: vec![
            part("cpu,host=x value=1 2000000000"),
            part("cpu,host=y value=2 2000000001"),
        ],
    };
    let resp = client
        .post(format!("{}/internal/replicate-batch", nodes[2].url))
        .header("Content-Type", REPLICATE_BATCH_MEDIA_TYPE_V1)
        .body(bincode::serialize(&req).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let out: ReplicateBatchResponse = bincode::deserialize(&resp.bytes().await.unwrap()).unwrap();
    assert_eq!(out.results, vec![ReplicatePartOutcome::Accepted; 2]);
    let mut after = before;
    for _ in 0..200 {
        after = nodes[2].wal.last_sequence().await.unwrap();
        if after > before {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        after > before,
        "the two parts apply as one job: WAL {before} -> {after}"
    );
}
