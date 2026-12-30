use std::sync::Arc;

use crate::adapters::cluster::hinted_handoff::HintedHandoff;
use crate::adapters::cluster::peer_client::PeerClient;
use crate::adapters::cluster::raft::{HyperbytedbRaft, TypeConfig};
use crate::adapters::cluster::replication_log::ReplicationLog;
use crate::application::cluster::catch_up::CatchUpService;
use crate::config::ClusterConfig;
use crate::domain::cluster::membership::{
    ClusterMembership, NodeInfo, NodeState, SharedMembership,
};
use crate::ports::metadata::MetadataPort;
use crate::ports::points_sink::PointsSinkPort;
use crate::ports::wal::WalPort;

pub struct ClusterBootstrap {
    pub peer_client: Arc<PeerClient>,
    pub membership: SharedMembership,
    pub replication_log: Arc<ReplicationLog>,
    pub hinted_handoff: Arc<HintedHandoff>,
    pub peer_addrs: Vec<String>,
    /// This node's runtime settings, for `SET`s that arrive by Raft or sync.
    pub runtime_settings: Arc<crate::application::runtime_settings::RuntimeSettings>,
    /// Filled by the Raft store as it applies `DROP DATABASE`.
    pub dropped_databases: crate::adapters::cluster::raft::state_machine::DroppedDatabases,
    /// Set by [`Self::start_raft`] when this node came back with an empty
    /// Raft store; see [`crate::application::cluster::lost_raft_state`].
    pub lost_raft_state: crate::application::cluster::lost_raft_state::LostRaftState,
    /// Set by [`Self::run_startup_sync`] when this node starts without data.
    pub rows_copy: crate::application::cluster::rows_copy::RowsCopy,
}

impl ClusterBootstrap {
    pub fn init(
        config: &ClusterConfig,
        max_hints_per_peer: u64,
        cluster_auth: crate::adapters::cluster::cluster_auth::ClusterAuth,
        runtime_settings: Arc<crate::application::runtime_settings::RuntimeSettings>,
    ) -> anyhow::Result<Self> {
        std::fs::create_dir_all(&config.replication_log_dir)?;
        let repl_log = Arc::new(
            ReplicationLog::open(&config.replication_log_dir)
                .map_err(|e| anyhow::anyhow!("failed to open replication log: {e}"))?,
        );

        let now = chrono::Utc::now().timestamp();
        let mut cluster_membership = ClusterMembership::new();
        cluster_membership.add_node(NodeInfo {
            node_id: config.node_id,
            addr: config.cluster_addr.clone(),
            state: NodeState::Active,
            joined_at: now,
            last_heartbeat: now,
            needs_sync: false,
            consecutive_misses: 0,
        });

        let shared_membership = crate::domain::cluster::membership::new_shared(cluster_membership);

        let peer_addrs: Vec<String> = config
            .peer_list()
            .into_iter()
            .filter(|p| p != &config.cluster_addr)
            .collect();

        if !peer_addrs.is_empty() {
            tracing::warn!(
                "cluster.peers is set; this is deprecated. Prefer driving \
                 membership via the /cluster/membership/add-node API \
                 (the Kubernetes operator does this automatically)."
            );
        }

        tracing::info!(
            node_id = config.node_id,
            cluster_addr = %config.cluster_addr,
            peer_addrs = ?peer_addrs,
            "initializing cluster (raft-managed membership)"
        );

        let hh = Arc::new(
            HintedHandoff::new(repl_log.db().clone(), max_hints_per_peer)
                .map_err(|e| anyhow::anyhow!("failed to create hinted handoff store: {e}"))?,
        );

        let pc = Arc::new(
            PeerClient::new(
                config.node_id,
                config.cluster_addr.clone(),
                shared_membership.clone(),
                repl_log.clone(),
                config.replication_max_retries,
                config.replication_queue_depth,
                config.replication_max_inflight_batches,
                config.replication_max_coalesce_body_bytes,
                cluster_auth,
            )
            .with_hinted_handoff(hh.clone())
            .with_http2_connections(config.internal_http2_connections),
        );

        Ok(Self {
            peer_client: pc,
            membership: shared_membership,
            replication_log: repl_log,
            hinted_handoff: hh,
            peer_addrs,
            runtime_settings,
            dropped_databases: Default::default(),
            lost_raft_state: Default::default(),
            rows_copy: crate::application::cluster::rows_copy::RowsCopy::open(&config.raft_dir),
        })
    }

    pub async fn run_startup_sync(
        &self,
        config: &ClusterConfig,
        metadata: &Arc<dyn MetadataPort>,
        wal: &Arc<dyn WalPort>,
        points_sink: Option<Arc<dyn PointsSinkPort>>,
        max_points_per_request: usize,
        shard_map: Option<Arc<dyn crate::ports::sharding::ShardMapPort>>,
    ) -> anyhow::Result<()> {
        {
            let mut m = self.membership.write().await;
            m.set_state(config.node_id, NodeState::Syncing);
        }
        metrics::gauge!("hyperbytedb_cluster_node_state").set(3.0);

        tracing::info!("startup phase: syncing with cluster before accepting traffic");

        let mut sync_client = CatchUpService::with_points_sink(
            config.node_id,
            config.cluster_addr.clone(),
            self.membership.clone(),
            metadata.clone(),
            wal.clone(),
            points_sink,
            max_points_per_request,
            self.peer_addrs.clone(),
            Arc::new(
                crate::adapters::cluster::http_peer_rpc::HttpPeerRpc::with_client({
                    use crate::ports::peer_http::PeerHttp;
                    let auth = self.peer_client.cluster_auth();
                    auth.client(crate::ports::peer_http::PeerClientOptions::default())
                }),
            ),
        );
        sync_client = sync_client
            .with_runtime_settings(self.runtime_settings.clone())
            .with_dropped_databases(self.dropped_databases.clone());
        let sharded = shard_map.is_some();
        if let Some(map) = shard_map {
            sync_client = sync_client.with_shard_map(map);
        }

        let dbs = metadata.list_databases().await?;
        let has_data = !dbs.is_empty();
        let wal_seq = wal.last_sequence().await?;

        const MAX_RETRIES: u32 = 5;
        let is_new_node = !has_data && wal_seq == 0;
        // Bootstrap node (id 1) starts empty by design and is the source of
        // truth, unless it formed the cluster before: then its volume was
        // replaced and its peers hold what it lost.
        let lacks_cluster_data =
            is_new_node && (config.node_id != 1 || cluster_already_bootstrapped(&config.raft_dir));
        // With sharding a node gets rows when it is given regions.
        if lacks_cluster_data
            && !sharded
            && crate::application::cluster::rows_copy::volume_is_new(&config.raft_dir)
        {
            self.rows_copy.owe()?;
        }
        let owes_rows = !sharded && self.rows_copy.is_pending();

        // When the cluster is operator-driven, this node may start up with no
        // knowledge of any peers — neither in static config nor in shared
        // membership (Raft hasn't propagated membership yet because we have
        // not been added as a learner). In that case there's nothing to sync
        // from. Mark Active+needs_sync so /health passes (allowing the
        // operator to discover us and add us as a Raft learner) and rely on
        // the leader's replication monitor to trigger a re-sync once we are
        // visible in the membership.
        let known_peer_count = {
            let m = self.membership.read().await;
            m.all_peers(config.node_id).len()
        };
        if self.peer_addrs.is_empty() && known_peer_count == 0 {
            let mut m = self.membership.write().await;
            m.set_state(config.node_id, NodeState::Active);
            if lacks_cluster_data || owes_rows {
                m.set_needs_sync(config.node_id, true);
            }
            metrics::gauge!("hyperbytedb_cluster_node_state").set(1.0);
            tracing::info!(
                node_id = config.node_id,
                "no peers known yet (operator-driven cluster); marking node Active and waiting to be added by leader"
            );
            return Ok(());
        }

        if is_new_node {
            tracing::info!("new node detected, attempting initial sync from cluster");
        } else {
            tracing::info!(
                wal_seq = wal_seq,
                "existing data detected, attempting reconnect sync"
            );
        }

        let mut sync_succeeded = false;
        for attempt in 1..=MAX_RETRIES {
            let result = if is_new_node {
                sync_client.join_and_sync().await
            } else {
                sync_client.reconnect_sync().await
            };

            match result {
                Ok(true) => {
                    tracing::info!(attempt = attempt, "sync completed successfully");
                    sync_succeeded = true;
                    break;
                }
                Ok(false) => {
                    tracing::debug!(
                        attempt = attempt,
                        "no sync needed (first node or already current)"
                    );
                    sync_succeeded = true;
                    break;
                }
                Err(e) => {
                    if attempt == MAX_RETRIES {
                        tracing::error!(
                            error = %e,
                            attempts = MAX_RETRIES,
                            "startup sync failed after all retries, node may have incomplete data"
                        );
                        metrics::counter!("hyperbytedb_startup_sync_failures_total").increment(1);
                    } else {
                        let backoff = std::time::Duration::from_secs(2u64.pow(attempt));
                        tracing::warn!(
                            error = %e,
                            attempt = attempt,
                            max_retries = MAX_RETRIES,
                            backoff_secs = backoff.as_secs(),
                            "startup sync attempt failed, retrying"
                        );
                        tokio::time::sleep(backoff).await;
                    }
                }
            }
        }

        {
            let mut m = self.membership.write().await;
            if sync_succeeded {
                m.set_state(config.node_id, NodeState::Active);
                // The copy needs Raft, which starts after this: the leader
                // triggers it.
                if owes_rows {
                    m.set_needs_sync(config.node_id, true);
                }
                metrics::gauge!("hyperbytedb_cluster_node_state").set(1.0);
                tracing::info!("startup phase: sync complete, node is Active");
            } else {
                // Transition to Active but flag for leader-driven re-sync.
                // Staying in Syncing forever would block readiness and
                // prevent the leader from reaching us to trigger a re-sync.
                m.set_state(config.node_id, NodeState::Active);
                m.set_needs_sync(config.node_id, true);
                metrics::gauge!("hyperbytedb_cluster_node_state").set(1.0);
                tracing::warn!(
                    "startup phase: sync failed, node is Active but flagged for re-sync"
                );
            }
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn start_raft(
        &self,
        config: &ClusterConfig,
        metadata: Arc<dyn MetadataPort>,
        mv_service: Arc<crate::application::materialized_view_service::MaterializedViewService>,
        points_sink: Arc<dyn PointsSinkPort>,
        wal: Arc<dyn WalPort>,
        shard_map: Option<(
            Arc<crate::adapters::sharding::rocksdb_shard_map::RocksDbShardMap>,
            Arc<crate::domain::sharding::ShardLocationCache>,
        )>,
    ) -> anyhow::Result<HyperbytedbRaft> {
        use crate::adapters::cluster::raft::log_store::RaftStore;
        use crate::adapters::cluster::raft::network::Network;
        use openraft::Config as RaftConfig;
        use openraft::storage::Adaptor;

        let mut raft_store = RaftStore::open(&config.raft_dir, self.membership.clone())
            .map_err(|e| anyhow::anyhow!("failed to open raft store: {e}"))?
            .with_metadata(metadata)
            .with_mv_service(mv_service)
            .with_points_sink(points_sink)
            .with_wal(wal)
            .with_runtime_settings(self.runtime_settings.clone())
            .with_dropped_databases(self.dropped_databases.clone());
        if let Some((map, cache)) = shard_map {
            raft_store = raft_store.with_shard_map(map, cache);
        }
        // Push the persisted Raft membership into the data-plane SharedMembership
        // BEFORE handing the store to openraft. Without this, a restarted leader's
        // log is fully applied so no Membership entries replay during catch-up
        // and the SharedMembership stays empty, silently turning every /write
        // into a no-op for replication fan-out.
        raft_store
            .hydrate_shared_membership_from_state_machine()
            .await;
        let forms_cluster = config.node_id == 1 && !cluster_already_bootstrapped(&config.raft_dir);
        let store_empty = raft_store.is_empty();
        let suspect = crate::application::cluster::lost_raft_state::starts_suspect(
            store_empty,
            forms_cluster,
        );
        self.lost_raft_state.set_suspect(suspect);
        if suspect {
            tracing::warn!(
                node_id = config.node_id,
                "raft store is empty: not voting until the leader admits this node as a learner"
            );
        }
        let (log_store, state_machine) = Adaptor::<TypeConfig, RaftStore>::new(raft_store);

        let network = Network::new(
            config.raft_rpc_timeout_secs,
            config.control_port,
            self.peer_client.cluster_auth(),
        );

        let (heartbeat_ms, election_ms) = config.raft_timing_ms();
        let raft_config = Arc::new(
            (RaftConfig {
                heartbeat_interval: heartbeat_ms,
                election_timeout_min: election_ms,
                election_timeout_max: election_ms * 2,
                snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(
                    config.raft_snapshot_threshold.unwrap_or(1000) as u64,
                ),
                ..Default::default()
            })
            .validate()
            .map_err(|e| anyhow::anyhow!("invalid raft config: {e}"))?,
        );

        // On the control runtime: `Raft::new` spawns the Raft core, its
        // state-machine worker and (as leader) its replication tasks on the
        // runtime it runs on. Left on the main runtime they queued behind
        // write tasks under saturation, and heartbeats arrived late enough
        // to trigger elections (~70 in a one-minute run on n3).
        let node_id = config.node_id;
        let raft = Box::pin(crate::application::runtime::control::on_control(
            async move {
                HyperbytedbRaft::new(node_id, raft_config, network, log_store, state_machine).await
            },
        ))
        .await
        .map_err(|e| anyhow::anyhow!("failed to initialize raft: {e}"))?;

        tracing::info!(
            node_id = config.node_id,
            "raft consensus engine initialized"
        );

        // Node 1 forms the cluster on a genuinely empty install. A pod that
        // comes back on a new PVC has an empty log too, and initializing
        // again makes a second one-voter group. The marker lives beside the
        // data directory, so deleting the volume does not delete it.
        if config.node_id == 1 && !cluster_already_bootstrapped(&config.raft_dir) {
            use std::collections::BTreeMap;
            let mut members = BTreeMap::new();
            members.insert(
                config.node_id,
                openraft::BasicNode::new(config.cluster_addr.clone()),
            );
            if let Err(e) = raft.initialize(members).await {
                tracing::debug!(error = %e, "raft already initialized (expected on restart)");
            } else if let Err(e) = remember_cluster_bootstrapped(&config.raft_dir) {
                tracing::warn!(error = %e, "could not record that this cluster has been bootstrapped");
            }
        }

        Ok(raft)
    }
}

/// `raft_dir` is `<data>/raft`. The marker is `<data>.bootstrapped`, beside
/// the data directory, so a wiped volume leaves it in place.
pub(crate) fn bootstrap_marker(raft_dir: &str) -> Option<std::path::PathBuf> {
    let raft = std::path::Path::new(raft_dir);
    let data = raft.parent()?;
    let root = data.parent()?;
    let name = data.file_name()?.to_str()?;
    if name.is_empty() {
        return None;
    }
    Some(root.join(format!("{name}.bootstrapped")))
}

fn cluster_already_bootstrapped(raft_dir: &str) -> bool {
    bootstrap_marker(raft_dir).is_some_and(|path| path.is_file())
}

fn remember_cluster_bootstrapped(raft_dir: &str) -> std::io::Result<()> {
    let Some(path) = bootstrap_marker(raft_dir) else {
        return Ok(());
    };
    std::fs::write(path, b"1")
}

#[cfg(test)]
mod bootstrap_marker_tests {
    use super::{ClusterBootstrap, bootstrap_marker, remember_cluster_bootstrapped};
    use std::sync::Arc;

    /// Start node 1 with no data in a cluster it formed before; whether it
    /// then owes a copy of its peers' rows.
    async fn owes_a_copy(has_raft_store: bool) -> bool {
        use crate::adapters::cluster::raft::log_store::RaftStore;
        use crate::ports::{metadata::MetadataPort, wal::WalPort};

        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let path = |name: &str| data.join(name).to_string_lossy().into_owned();
        let mut config = crate::config::HyperbytedbConfig::load(None)
            .unwrap()
            .cluster;
        config.node_id = 1;
        config.cluster_addr = "127.0.0.1:1".into();
        config.peers = String::new();
        config.raft_dir = path("raft");
        config.replication_log_dir = path("replication");
        let cluster =
            ClusterBootstrap::init(&config, 1000, Default::default(), Default::default()).unwrap();
        remember_cluster_bootstrapped(&config.raft_dir).unwrap();
        if has_raft_store {
            drop(RaftStore::open(&config.raft_dir, cluster.membership.clone()).unwrap());
        }
        let metadata: Arc<dyn MetadataPort> = Arc::new(
            crate::adapters::metadata::rocksdb_meta::RocksDbMetadata::open(path("meta")).unwrap(),
        );
        let wal: Arc<dyn WalPort> =
            Arc::new(crate::adapters::wal::rocksdb_wal::RocksDbWal::open(path("wal")).unwrap());
        cluster
            .run_startup_sync(&config, &metadata, &wal, None, 1000, None)
            .await
            .unwrap();
        cluster.rows_copy.is_pending()
    }

    /// Restarted before anything was written, it refused every query for
    /// want of rows that no peer had.
    #[tokio::test]
    async fn only_a_replaced_volume_owes_a_copy_not_a_restart_without_data() {
        assert!(owes_a_copy(false).await);
        assert!(!owes_a_copy(true).await);
    }

    #[test]
    fn the_marker_is_outside_the_data_directory() {
        let path = bootstrap_marker("/var/lib/hyperbytedb/raft").unwrap();
        assert_eq!(
            path,
            std::path::PathBuf::from("/var/lib/hyperbytedb.bootstrapped")
        );
    }
}
