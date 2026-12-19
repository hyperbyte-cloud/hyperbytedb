// Real chDB, TCP listeners or reqwest: not built under `cfg(madsim)`;
// simulation tests live in `madsim_*` test crates.
#![cfg(not(madsim))]

use hyperbytedb::config::ReplicationConfig;
use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use hyperbytedb::adapters::chdb::native_adapter::ChdbNativeAdapter;
use hyperbytedb::adapters::chdb::query_adapter::ChdbQueryAdapter;
use hyperbytedb::adapters::chdb::session::SharedSession;
use hyperbytedb::adapters::cluster::peer_client::PeerClient;
use hyperbytedb::adapters::cluster::raft::HyperbytedbRaft;
use hyperbytedb::adapters::cluster::replication_log::ReplicationLog;
use hyperbytedb::adapters::http::router::{AppState, build_router};
use hyperbytedb::adapters::metadata::rocksdb_meta::RocksDbMetadata;
use hyperbytedb::adapters::wal::rocksdb_wal::RocksDbWal;
use hyperbytedb::application::flush_service::FlushServiceImpl;
use hyperbytedb::application::ingest_metadata::IngestCardinalityLimits;
use hyperbytedb::application::materialized_view_service::MaterializedViewService;
use hyperbytedb::application::peer_ingestion_service::PeerIngestionService;
use hyperbytedb::application::peer_query_service::PeerQueryService;
use hyperbytedb::application::query_service::QueryServiceImpl;
use hyperbytedb::application::replication_apply::ReplicationApplyQueue;
use hyperbytedb::composition::bootstrap::ClusterBootstrap;
use hyperbytedb::domain::cluster::membership::{
    ClusterMembership, NodeInfo, NodeState, new_shared,
};
use hyperbytedb::ports::points_sink::PointsSinkPort;
use serial_test::serial;

struct ClusterTestNode {
    url: String,
    addr: String,
    /// Set for nodes started with Raft.
    raft: Option<HyperbytedbRaft>,
    flush: Arc<FlushServiceImpl>,
    _handle: tokio::task::JoinHandle<()>,
}

async fn start_cluster_node_with_listener(
    dir: &std::path::Path,
    node_id: u64,
    all_nodes: &[(u64, String)],
    listener: tokio::net::TcpListener,
    chdb: SharedSession,
    with_raft: bool,
) -> ClusterTestNode {
    let wal_dir = dir.join("wal");
    let meta_dir = dir.join("meta");

    std::fs::create_dir_all(&wal_dir).unwrap();
    std::fs::create_dir_all(&meta_dir).unwrap();

    let wal = Arc::new(RocksDbWal::open(&wal_dir).unwrap());
    let metadata = Arc::new(RocksDbMetadata::open(&meta_dir).unwrap());
    let shared = chdb;
    let chdb_path = shared.data_path().to_string();
    let chdb = Arc::new(ChdbQueryAdapter::from_shared(shared.clone(), 0));
    let sink: Arc<dyn PointsSinkPort> = Arc::new(ChdbNativeAdapter::new(shared));

    let listener_addr = listener.local_addr().unwrap();
    let url = format!("http://{}", listener_addr);

    let repl_dir = dir.join("repl");
    std::fs::create_dir_all(&repl_dir).unwrap();
    let replication_log = Arc::new(ReplicationLog::open(&repl_dir).unwrap());

    let mut membership = ClusterMembership::new();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    for (id, peer_addr) in all_nodes {
        membership.add_node(NodeInfo {
            node_id: *id,
            addr: peer_addr.clone(),
            state: NodeState::Active,
            joined_at: now,
            last_heartbeat: now,
            needs_sync: false,
            consecutive_misses: 0,
        });
    }
    let shared_membership = new_shared(membership);

    let peer_client = Arc::new(PeerClient::new(
        node_id,
        listener_addr.to_string(),
        shared_membership.clone(),
        replication_log.clone(),
        5,
        8192,
        8,
        8 * 1024 * 1024,
        Default::default(),
    ));

    let replication_apply = Some(ReplicationApplyQueue::with_workers_and_sink(
        1024,
        8,
        metadata.clone(),
        wal.clone(),
        Some(sink.clone()),
        IngestCardinalityLimits::default(),
        0,
        false,
        node_id,
        Some(shared_membership.clone()),
    ));

    let flush = Arc::new(FlushServiceImpl::new(wal.clone(), 0, sink.clone()));

    let base_query_service: Arc<dyn hyperbytedb::adapters::http::router::QueryService> =
        Arc::new(QueryServiceImpl::new(
            chdb.clone(),
            metadata.clone(),
            wal.clone(),
            30,
            sink.clone(),
        ));

    let ingestion_service: Arc<dyn hyperbytedb::ports::ingestion::IngestionPort> =
        Arc::new(PeerIngestionService::new(
            wal.clone(),
            metadata.clone(),
            peer_client.clone(),
            node_id,
            IngestCardinalityLimits::default(),
        ));

    let peer_query =
        PeerQueryService::new(base_query_service, metadata.clone(), peer_client.clone());
    let raft = if with_raft {
        let mut cfg = hyperbytedb::config::HyperbytedbConfig::load(None)
            .unwrap()
            .cluster;
        cfg.enabled = true;
        cfg.node_id = node_id;
        cfg.cluster_addr = listener_addr.to_string();
        cfg.replication_log_dir = dir.join("raft-repl").to_string_lossy().into();
        cfg.raft_dir = dir.join("raft").to_string_lossy().into();
        cfg.raft_heartbeat_interval_ms = Some(100);
        cfg.raft_election_timeout_ms = Some(500);
        cfg.raft_rpc_timeout_secs = 1;
        let bootstrap =
            ClusterBootstrap::init(&cfg, 1000, Default::default(), Default::default()).unwrap();
        let mv = Arc::new(MaterializedViewService::new(
            metadata.clone(),
            chdb.clone(),
            sink.clone(),
        ));
        let raft = bootstrap
            .start_raft(
                &cfg,
                metadata.clone(),
                mv,
                sink.clone(),
                wal.clone(),
                None,
                None,
            )
            .await
            .unwrap();
        peer_query.set_consensus(Arc::new(
            hyperbytedb::adapters::cluster::raft::consensus::RaftConsensus::new(
                raft.clone(),
                Arc::new(
                    hyperbytedb::adapters::cluster::http_peer_rpc::HttpPeerRpc::new(
                        peer_client.clone(),
                    ),
                ),
                None,
            ),
        ));
        Some(raft)
    } else {
        None
    };
    let query_service: Arc<dyn hyperbytedb::adapters::http::router::QueryService> =
        Arc::new(peer_query);

    let app_state = Arc::new(AppState {
        ingestion: ingestion_service,
        query: query_service,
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
        replication_log: Some(replication_log),
        drain_service: None,
        raft: raft.clone(),
        auth_enabled: false,
        runtime_settings: Default::default(),
        cluster_auth: Default::default(),
        auth_allow_query_param_credentials: false,
        prometheus_handle: None,
        statement_summary: None,
        statement_summary_require_auth: true,
        replication_apply,
        chdb_session_data_path: chdb_path,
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

    // Give the server a moment to start
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    ClusterTestNode {
        url,
        addr: listener_addr.to_string(),
        raft,
        flush,
        _handle: handle,
    }
}

async fn start_cluster_node(
    dir: &std::path::Path,
    node_id: u64,
    peer_addrs: Vec<String>,
) -> ClusterTestNode {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let self_addr = listener.local_addr().unwrap().to_string();
    let mut all_nodes = vec![(node_id, self_addr)];
    for (i, peer_addr) in peer_addrs.iter().enumerate() {
        all_nodes.push((node_id + 1 + i as u64, peer_addr.clone()));
    }
    let chdb_dir = dir.join("chdb");
    std::fs::create_dir_all(&chdb_dir).unwrap();
    let chdb = SharedSession::new_eager(chdb_dir.to_str().unwrap(), 1).unwrap();
    start_cluster_node_with_listener(dir, node_id, &all_nodes, listener, chdb, false).await
}

/// Stop serving and leave Raft, as a crashed member would.
async fn kill(node: &ClusterTestNode) {
    node._handle.abort();
    node.raft.as_ref().unwrap().shutdown().await.unwrap();
}

async fn query(client: &reqwest::Client, node: &ClusterTestNode, q: &str) -> serde_json::Value {
    let resp = client
        .post(format!("{}/query", node.url))
        .query(&[("q", q)])
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "{q}");
    resp.json().await.unwrap()
}

async fn write(client: &reqwest::Client, node: &ClusterTestNode) -> StatusCode {
    client
        .post(format!("{}/write", node.url))
        .query(&[("db", "testdb")])
        .body("cpu,host=server01 value=1 1000000000")
        .send()
        .await
        .unwrap()
        .status()
}

/// `DROP DATABASE` needs no more than a quorum, a live follower refuses the
/// database's writes straight after, and a node that cannot confirm it is up
/// to date refuses writes altogether.
#[tokio::test]
#[serial(chdb)]
async fn test_drop_database_succeeds_with_a_member_down() {
    let dir = tempfile::tempdir().unwrap();
    let chdb_dir = dir.path().join("chdb");
    std::fs::create_dir_all(&chdb_dir).unwrap();
    let chdb = SharedSession::new_eager(chdb_dir.to_str().unwrap(), 1).unwrap();

    let mut listeners = Vec::new();
    let mut all_nodes = Vec::new();
    for id in 1..=3u64 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        all_nodes.push((id, listener.local_addr().unwrap().to_string()));
        listeners.push(listener);
    }
    let mut nodes = Vec::new();
    for (id, listener) in (1..=3u64).zip(listeners) {
        let node_dir = dir.path().join(format!("node-{id}"));
        nodes.push(
            start_cluster_node_with_listener(
                &node_dir,
                id,
                &all_nodes,
                listener,
                chdb.clone(),
                true,
            )
            .await,
        );
    }

    let leader = nodes[0].raft.clone().unwrap();
    leader
        .wait(Some(Duration::from_secs(10)))
        .current_leader(1, "node 1 leads")
        .await
        .unwrap();
    for (id, node) in (2..=3u64).zip(&nodes[1..]) {
        leader
            .add_learner(id, openraft::BasicNode::new(node.addr.clone()), true)
            .await
            .unwrap();
    }
    leader
        .change_membership(std::collections::BTreeSet::from([1, 2, 3]), false)
        .await
        .unwrap();

    let client = reqwest::Client::new();
    query(&client, &nodes[0], "CREATE DATABASE testdb").await;
    assert_eq!(write(&client, &nodes[1]).await, StatusCode::NO_CONTENT);

    kill(&nodes[2]).await;
    let dropped = query(&client, &nodes[0], "DROP DATABASE testdb").await;
    assert!(
        dropped["results"][0].get("error").is_none(),
        "DROP DATABASE with a member down: {dropped}"
    );
    assert_eq!(write(&client, &nodes[1]).await, StatusCode::NOT_FOUND);

    // Node 2 alone: no quorum, so no one can confirm it is up to date.
    query(&client, &nodes[0], "CREATE DATABASE testdb").await;
    kill(&nodes[0]).await;
    assert_eq!(
        write(&client, &nodes[1]).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
#[serial(chdb)]
async fn test_single_node_cluster_write() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_cluster_node(dir.path(), 1, vec![]).await;
    let client = reqwest::Client::new();

    // Create database
    let resp = client
        .get(format!("{}/query", node.url))
        .query(&[("q", "CREATE DATABASE testdb")])
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Write data
    let resp = client
        .post(format!("{}/write", node.url))
        .query(&[("db", "testdb")])
        .body("cpu,host=server01 value=42.5 1000000000")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    node.flush.flush().await.unwrap();

    // Verify data is visible in metadata
    let resp = client
        .get(format!("{}/query", node.url))
        .query(&[("q", "SHOW MEASUREMENTS"), ("db", "testdb")])
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.text().await.unwrap();
    assert!(body.contains("cpu"), "Expected 'cpu' measurement: {body}");
}

#[tokio::test]
#[serial(chdb)]
async fn test_cluster_metrics_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_cluster_node(dir.path(), 1, vec!["fake-peer:8086".into()]).await;
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{}/cluster/metrics", node.url))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["mode"], "master-master");
    assert_eq!(body["peer_count"], 1);
}

#[tokio::test]
#[serial(chdb)]
async fn test_cluster_nodes_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_cluster_node(
        dir.path(),
        1,
        vec!["peer1:8086".into(), "peer2:8086".into()],
    )
    .await;
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{}/cluster/nodes", node.url))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = resp.json().await.unwrap();
    let nodes = body["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 3, "Should have self + 2 peers");
}

#[tokio::test]
#[serial(chdb)]
async fn test_drain_endpoint_without_drain_service() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_cluster_node(dir.path(), 1, vec![]).await;
    let client = reqwest::Client::new();

    // Drain endpoint should return BAD_REQUEST when drain_service is None
    let resp = client
        .post(format!("{}/internal/drain", node.url))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
#[serial(chdb)]
async fn test_cluster_endpoints_without_peers() {
    let dir = tempfile::tempdir().unwrap();
    let wal_dir = dir.path().join("wal");
    let meta_dir = dir.path().join("meta");
    let chdb_dir = dir.path().join("chdb");

    std::fs::create_dir_all(&wal_dir).unwrap();
    std::fs::create_dir_all(&meta_dir).unwrap();
    std::fs::create_dir_all(&chdb_dir).unwrap();

    let wal = Arc::new(RocksDbWal::open(&wal_dir).unwrap());
    let metadata = Arc::new(RocksDbMetadata::open(&meta_dir).unwrap());
    let shared = SharedSession::new_eager(chdb_dir.to_str().unwrap(), 1).unwrap();
    let chdb = Arc::new(ChdbQueryAdapter::from_shared(shared.clone(), 0));
    let sink: Arc<dyn PointsSinkPort> = Arc::new(ChdbNativeAdapter::new(shared));

    let ingestion_service: Arc<dyn hyperbytedb::ports::ingestion::IngestionPort> = Arc::new(
        hyperbytedb::application::ingestion_service::IngestionServiceImpl::new(
            wal.clone(),
            metadata.clone(),
            100_000,
            10_000,
            0,
        ),
    );
    let query_service: Arc<dyn hyperbytedb::adapters::http::router::QueryService> =
        Arc::new(QueryServiceImpl::new(
            chdb.clone(),
            metadata.clone(),
            wal.clone(),
            30,
            sink.clone(),
        ));

    let app_state = Arc::new(AppState {
        ingestion: ingestion_service,
        query: query_service,
        query_port: chdb.clone(),
        metadata: metadata.clone(),
        wal,
        points_sink: sink.clone(),
        mv_service: Arc::new(MaterializedViewService::new(
            metadata.clone(),
            chdb.clone(),
            sink.clone(),
        )),
        auth: Arc::new(hyperbytedb::adapters::auth::MetadataAuthAdapter::new(
            metadata,
        )),
        peer_client: None,
        membership: None,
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
        replication_apply: None,
        chdb_session_data_path: chdb_dir.to_string_lossy().into_owned(),
        node_id: 1,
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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("http://{}", addr);
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let client = reqwest::Client::new();

    // Cluster routes should not be registered when peer_client is None
    let resp = client
        .get(format!("{url}/cluster/metrics"))
        .send()
        .await
        .unwrap();
    assert_ne!(resp.status(), StatusCode::OK);
}

#[tokio::test]
#[serial(chdb)]
async fn test_materialized_view_replicates_to_peer() {
    let dir = tempfile::tempdir().unwrap();
    let dir_a = dir.path().join("node_a");
    let dir_b = dir.path().join("node_b");
    std::fs::create_dir_all(&dir_a).unwrap();
    std::fs::create_dir_all(&dir_b).unwrap();

    // libchdb is process-global; share one session across peers in this test.
    let chdb_dir = dir.path().join("chdb-shared");
    std::fs::create_dir_all(&chdb_dir).unwrap();
    let chdb_shared = SharedSession::new_eager(chdb_dir.to_str().unwrap(), 1).unwrap();

    let listener_a = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = listener_a.local_addr().unwrap().to_string();
    let addr_b = listener_b.local_addr().unwrap().to_string();
    let nodes = [(1u64, addr_a.clone()), (2u64, addr_b.clone())];

    let node_b =
        start_cluster_node_with_listener(&dir_b, 2, &nodes, listener_b, chdb_shared.clone(), false)
            .await;
    let node_a =
        start_cluster_node_with_listener(&dir_a, 1, &nodes, listener_a, chdb_shared, false).await;

    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{}/query", node_a.url))
        .query(&[("q", "CREATE DATABASE mvdb")])
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    tokio::time::sleep(tokio::time::Duration::from_millis(300)).await;

    let t1 = 1_700_000_000_000_000_000i64;
    let t2 = t1 + 60_000_000_000;
    let resp = client
        .post(format!("{}/write", node_a.url))
        .query(&[("db", "mvdb"), ("precision", "ns")])
        .body(format!(
            "cpu,host=h1 value=10 {t1}\ncpu,host=h1 value=20 {t2}"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    node_a.flush.flush().await.unwrap();
    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
    node_b.flush.flush().await.unwrap();

    let create_mv = r#"CREATE MATERIALIZED VIEW "mv_cpu_5m" ON "mvdb" AS SELECT mean("value") AS "mean_value" INTO "cpu_5m" FROM "cpu" GROUP BY time(5m), *"#;
    let resp = client
        .get(format!("{}/query", node_a.url))
        .query(&[("q", create_mv), ("db", "mvdb")])
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.text().await.unwrap();
    assert!(
        !body.contains("\"error\":") || body.contains("\"error\":null"),
        "create MV on node_a failed: {body}"
    );

    let mut peer_has_mv = false;
    for _ in 0..50 {
        let resp = client
            .get(format!("{}/query", node_b.url))
            .query(&[("q", "SHOW MATERIALIZED VIEWS"), ("db", "mvdb")])
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.text().await.unwrap();
        if body.contains("mv_cpu_5m") {
            peer_has_mv = true;
            break;
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    }
    assert!(peer_has_mv, "peer node_b did not receive MV metadata");

    let chdb_sql = "SELECT name FROM system.tables WHERE database = 'default' AND name LIKE '%mv_cpu_5m%' FORMAT TabSeparated";
    let mut peer_has_chdb_mv = false;
    let mut last_chdb_body = String::new();
    for _ in 0..50 {
        let resp = client
            .post(format!("{}/api/v1/chdb", node_b.url))
            .json(&serde_json::json!({ "q": chdb_sql }))
            .send()
            .await
            .unwrap();
        if resp.status() == StatusCode::OK {
            let body = resp.text().await.unwrap();
            last_chdb_body = body.clone();
            if body.contains("mv_cpu_5m") {
                peer_has_chdb_mv = true;
                break;
            }
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    }
    assert!(
        peer_has_chdb_mv,
        "peer node_b missing chDB materialized view object (last body: {last_chdb_body})"
    );
}
