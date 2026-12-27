use crate::adapters::auth::MetadataAuthAdapter;
use crate::adapters::chdb::catalog;
use crate::adapters::chdb::native_adapter::ChdbNativeAdapter;
use crate::adapters::chdb::query_adapter::ChdbQueryAdapter;
use crate::adapters::chdb::session::SharedSession;
use crate::adapters::http::rate_limit;
use crate::adapters::http::router::AppState;
use crate::adapters::metadata::rocksdb_meta::RocksDbMetadata;
use crate::adapters::sharding::rocksdb_shard_map::RocksDbShardMap;
use crate::adapters::wal::batching_wal::BatchingWal;
use crate::adapters::wal::rocksdb_wal::{RocksDbWal, RocksDbWalOptions};
use crate::application::cluster::drain::DrainService;
use crate::application::disk_monitor::{self, DiskMonitorPaths};
use crate::application::flush_service::FlushServiceImpl;
use crate::application::ingest_metadata::IngestCardinalityLimits;
use crate::application::ingestion_service::IngestionServiceImpl;
use crate::application::query_service::QueryServiceImpl;
use crate::application::raft_leader_callbacks::{RaftLeaderCallbacks, SharedRaftLeaderCallbacks};
use crate::application::replication_apply::ReplicationApplyQueue;
use crate::application::runtime::RegionWriteStats;
use crate::application::runtime_settings as rs;
use crate::application::shard_routing::ShardRoutingContext;
use crate::application::statement_summary::StatementSummary;
use crate::composition::bootstrap::ClusterBootstrap;
use crate::config::HyperbytedbConfig;
use crate::domain::sharding::ShardLocationCache;
use crate::ports::metadata::MetadataPort;
use crate::ports::points_sink::PointsSinkPort;
use crate::ports::query::{QueryPort, QueryService};
use crate::ports::sharding::{DisabledShardMap, ShardMapPort};
use crate::ports::wal::WalFormat;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// All constructed services returned by [`build_services`].
pub struct BootstrappedApp {
    pub app_state: AppState,
    pub flush_service: Arc<FlushServiceImpl>,
    pub cluster: Option<ClusterBootstrap>,
    pub peer_query_service: Option<Arc<crate::application::peer_query_service::PeerQueryService>>,
    pub prometheus_handle: metrics_exporter_prometheus::PrometheusHandle,
    pub disk_paths: DiskMonitorPaths,
    pub disk_config: crate::config::DiskConfig,
    pub disk_read_only: Option<Arc<AtomicBool>>,
    pub raft_leader_callbacks: Option<SharedRaftLeaderCallbacks>,
    pub rocks_shard_map: Option<Arc<RocksDbShardMap>>,
}

/// Adapters that replace the ones [`build_services`] would build from
/// config. The simulation rig injects its own storage engine this way;
/// production passes none.
#[derive(Default, Clone)]
pub struct AdapterOverrides {
    pub points_sink: Option<Arc<dyn PointsSinkPort>>,
    pub query_port: Option<Arc<dyn QueryPort>>,
    /// Every request to a peer (replication, Raft, forwarding, probes,
    /// sync, shard moves) goes through this instead of `reqwest`: it is
    /// handed to [`ClusterAuth`], which every peer client comes from.
    ///
    /// [`ClusterAuth`]: crate::adapters::cluster::cluster_auth::ClusterAuth
    pub http_client: Option<Arc<dyn crate::ports::http_client::HttpClientPort>>,
}

impl AdapterOverrides {
    /// Both chDB ports are replaced, so chDB is never opened.
    fn replaces_chdb(&self) -> bool {
        self.points_sink.is_some() && self.query_port.is_some()
    }
}

/// Construct all adapters and application services from config.
///
/// This is the composition root of the application.  `main.rs` calls
/// this, then runs the HTTP server and background tasks using the
/// returned handles.
pub async fn build_services(config: &HyperbytedbConfig) -> anyhow::Result<BootstrappedApp> {
    build_services_with(config, AdapterOverrides::default()).await
}

/// [`build_services`] with some adapters supplied by the caller. When both
/// `points_sink` and `query_port` are given, no chDB session is opened and
/// `chdb.session_data_path` is never created; the chDB-only startup steps
/// (on-disk catalog prep and attach, pool settings appliers, the native
/// adapter's series and materialization caches) are skipped, and the
/// schema-cache warm goes through [`PointsSinkPort::refresh_schema_cache`].
/// Everything else -- WAL recovery through the flush service, MV DDL
/// reconciliation -- runs through the supplied ports unchanged.
pub async fn build_services_with(
    config: &HyperbytedbConfig,
    overrides: AdapterOverrides,
) -> anyhow::Result<BootstrappedApp> {
    let replaces_chdb = overrides.replaces_chdb();
    config.validate().map_err(anyhow::Error::msg)?;
    // Every peer client sends it and every internal route checks it.
    let cluster_auth = crate::adapters::cluster::cluster_auth::ClusterAuth::new_with(
        config.auth.cluster_token.as_deref(),
        overrides.http_client.clone(),
    )?;
    if config.auth.enabled && config.cluster.enabled && config.auth.cluster_token.is_none() {
        tracing::warn!(
            "auth is on in a cluster without auth.cluster_token: nodes cannot call each \
             other's internal routes"
        );
    }

    let prometheus_handle = {
        let builder = metrics_exporter_prometheus::PrometheusBuilder::new();
        let recorder = builder.build_recorder();
        let handle = recorder.handle();
        // Ignore AlreadySet: in-process restarts (e.g. e2e backup/restore) reuse the process.
        let _ = metrics::set_global_recorder(recorder);
        handle
    };

    tracing::info!("Hyperbytedb v{} starting up", env!("CARGO_PKG_VERSION"));

    let version_label = env!("CARGO_PKG_VERSION").to_string();
    let node_id_label = if config.cluster.enabled {
        config.cluster.node_id.to_string()
    } else {
        "standalone".to_string()
    };
    metrics::gauge!("hyperbytedb_info", "version" => version_label, "node_id" => node_id_label)
        .set(1.0);

    for dir in [
        &config.storage.wal_dir,
        &config.storage.meta_dir,
        &config.chdb.session_data_path,
    ] {
        if replaces_chdb && dir == &config.chdb.session_data_path {
            continue;
        }
        std::fs::create_dir_all(dir)?;
    }

    if config.cluster.enabled {
        tracing::info!(
            "cluster enabled: replicated durability is via shared WAL/metadata sync; embedded \
             chDB state is rebuilt from the WAL on each peer"
        );
        let replicate_limit = config
            .cluster
            .effective_replicate_body_limit_bytes(config.server.max_body_size_bytes);
        if config.cluster.replication_max_coalesce_body_bytes > replicate_limit {
            tracing::warn!(
                coalesce_bytes = config.cluster.replication_max_coalesce_body_bytes,
                replicate_body_limit_bytes = replicate_limit,
                "replication_max_coalesce_body_bytes exceeds replicate_body_limit_bytes; \
                 outbound coalesced batches may be rejected by peers (HTTP 413)"
            );
        }
    }

    // -- Infrastructure adapters --

    let raw_wal = Arc::new(RocksDbWal::open_with_options(
        &config.storage.wal_dir,
        RocksDbWalOptions {
            wal_format: WalFormat::from_config(&config.storage.wal_format),
            arrow_wal_enabled: config.flush.arrow_wal_enabled,
        },
    )?);
    let wal: Arc<dyn crate::ports::wal::WalPort>;
    let wal_batcher_alive: Option<Arc<std::sync::atomic::AtomicBool>>;
    if config.flush.wal_batch_size > 0 {
        tracing::info!(
            batch_size = config.flush.wal_batch_size,
            batch_delay_us = config.flush.wal_batch_delay_us,
            "WAL group-commit enabled"
        );
        let batching = BatchingWal::new(
            raw_wal,
            config.flush.wal_batch_size * 4,
            config.flush.wal_batch_size,
            std::time::Duration::from_micros(config.flush.wal_batch_delay_us),
            config.flush.wal_enqueue_timeout_ms,
        );
        wal_batcher_alive = Some(batching.writer_alive());
        wal = batching;
    } else {
        wal_batcher_alive = None;
        wal = raw_wal;
    };

    let disk_paths = DiskMonitorPaths {
        wal: config.storage.wal_dir.clone(),
        meta: config.storage.meta_dir.clone(),
        // No chDB directory exists when chDB is replaced; watch the
        // metadata volume in its place rather than warn on every check.
        chdb: if replaces_chdb {
            config.storage.meta_dir.clone()
        } else {
            config.chdb.session_data_path.clone()
        },
    };
    if config.disk.enabled {
        disk_monitor::startup_disk_warning(&disk_paths, config.disk.warn_threshold_mb);
    }
    let disk_read_only = config
        .disk
        .enabled
        .then(|| Arc::new(AtomicBool::new(false)));
    let metadata = Arc::new(RocksDbMetadata::open(&config.storage.meta_dir)?);

    let shard_location_cache = Arc::new(ShardLocationCache::new());
    let rocks_shard_map: Option<Arc<RocksDbShardMap>> = if config.sharding.enabled {
        Some(Arc::new(RocksDbShardMap::open(
            std::path::Path::new(&config.storage.meta_dir),
            true,
        )?))
    } else {
        None
    };
    let shard_map: Arc<dyn ShardMapPort> = if let Some(ref m) = rocks_shard_map {
        m.clone()
    } else {
        Arc::new(DisabledShardMap)
    };

    match metadata.warm_tag_value_counts().await {
        Ok(tag_counters) => {
            tracing::info!(tag_counters, "warmed tag value count cache from metadata")
        }
        Err(e) => tracing::warn!(
            error = %e,
            "failed to warm tag value count cache; counts rebuild on demand"
        ),
    }
    if let Err(e) = ensure_admin(metadata.as_ref(), &config.auth).await {
        tracing::warn!(error = %e, "failed to create the configured admin user");
    }
    match metadata.warm_series().await {
        Ok(series) => tracing::info!(series, "warmed series dedup cache from metadata"),
        Err(e) => tracing::warn!(
            error = %e,
            "failed to warm series cache; series re-register on demand"
        ),
    }

    let query_pool_size = config.chdb.resolved_query_pool_size();
    let write_pool_size = config.chdb.resolved_write_pool_size();
    // This node's runtime settings: SET overrides, fallbacks and appliers.
    let runtime_settings = Arc::new(rs::RuntimeSettings::default());
    runtime_settings.set_config_fallbacks(config);
    {
        let source = if config.chdb.query_pool_size.is_some() || config.chdb.pool_size > 0 {
            rs::Source::Config
        } else {
            rs::Source::Auto
        };
        let int = |n: usize| rs::SettingValue::Int(i64::try_from(n).unwrap_or(i64::MAX));
        runtime_settings.set_fallback(rs::QUERY_POOL_SIZE, int(query_pool_size), source);
        runtime_settings.set_fallback(
            rs::WRITE_POOL_SIZE,
            int(write_pool_size),
            rs::Source::Config,
        );
    }
    let (chdb, points_sink): (Arc<dyn QueryPort>, Arc<dyn PointsSinkPort>) =
        match (overrides.query_port, overrides.points_sink) {
            (Some(query_port), Some(points_sink)) => {
                tracing::info!("chDB ports supplied by the caller; no chDB session opened");
                if let Err(e) = points_sink.refresh_schema_cache().await {
                    tracing::warn!(
                        error = %e,
                        "failed to warm the points sink's schema cache from metadata"
                    );
                }
                (query_port, points_sink)
            }
            (query_port, points_sink) => {
                let (chdb, native) = open_chdb(
                    config,
                    &metadata,
                    &runtime_settings,
                    query_pool_size,
                    write_pool_size,
                )
                .await?;
                (query_port.unwrap_or(chdb), points_sink.unwrap_or(native))
            }
        };

    let auth: Arc<dyn crate::ports::auth::AuthPort> =
        Arc::new(MetadataAuthAdapter::new(metadata.clone()));

    let cluster = if config.cluster.enabled {
        Some(ClusterBootstrap::init(
            &config.cluster,
            config.hinted_handoff.max_hints_per_peer,
            cluster_auth.clone(),
            runtime_settings.clone(),
        )?)
    } else {
        None
    };

    let peer_client = cluster.as_ref().map(|c| c.peer_client.clone());
    let membership = cluster.as_ref().map(|c| c.membership.clone());
    let replication_log_arc = cluster.as_ref().map(|c| c.replication_log.clone());

    if let Some(ref m) = membership {
        let member = m.read().await;
        metrics::gauge!("hyperbytedb_cluster_peers")
            .set((member.nodes.len().saturating_sub(1)) as f64);
    } else {
        metrics::gauge!("hyperbytedb_cluster_peers").set(0.0);
    }

    let max_points_per_request = config.server.max_points_per_request;

    let ingest_cardinality = IngestCardinalityLimits::new(
        config.cardinality.max_tag_values_per_measurement,
        config.cardinality.max_measurements_per_database,
    );
    // SET reaches these limits, and only these: transfers, replicas and
    // sync use their own unlimited ones.
    {
        let limits = ingest_cardinality.clone();
        runtime_settings.register_applier(
            rs::MAX_TAG_VALUES_PER_MEASUREMENT,
            rs::usize_applier(move |n| limits.set_max_tag_values_per_measurement(n)),
        );
        let limits = ingest_cardinality.clone();
        runtime_settings.register_applier(
            rs::MAX_MEASUREMENTS_PER_DATABASE,
            rs::usize_applier(move |n| limits.set_max_measurements_per_database(n)),
        );
    }

    let shard_routing = if config.sharding.enabled {
        match (peer_client.as_ref(), rocks_shard_map.clone()) {
            (Some(pc), Some(shard_map)) => Some(Arc::new(ShardRoutingContext {
                shard_map,
                location_cache: shard_location_cache.clone(),
                config: config.sharding.clone(),
                node_id: config.cluster.node_id,
                peer_rpc: Arc::new(crate::adapters::cluster::http_peer_rpc::HttpPeerRpc::new(
                    pc.clone(),
                )),
                membership: pc.membership().clone(),
                region_write_stats: Arc::new(RegionWriteStats::new()),
                forward_coalescer: Default::default(),
                runtime_settings: runtime_settings.clone(),
                applied: pc.clone(),
            })),
            _ => None,
        }
    } else {
        None
    };

    let raft_leader_callbacks: Option<SharedRaftLeaderCallbacks> =
        if config.sharding.enabled && peer_client.is_some() {
            Some(Arc::new(RaftLeaderCallbacks::new(
                config.cluster.node_id,
                membership.clone(),
                Some(config.cluster.cluster_addr.clone()),
            )))
        } else {
            None
        };

    let mv_service = {
        let mut svc = crate::application::materialized_view_service::MaterializedViewService::new(
            metadata.clone(),
            chdb.clone(),
            points_sink.clone(),
        );
        if let (Some(sr), Some(callbacks)) =
            (shard_routing.as_ref(), raft_leader_callbacks.as_ref())
        {
            let cb_leader = callbacks.clone();
            let cb_addr = callbacks.clone();
            svc = svc.with_sharding(
                sr.clone(),
                Arc::new(move || cb_leader.is_leader()),
                Arc::new(move || cb_addr.leader_addr()),
            );
        }
        Arc::new(svc)
    };
    match mv_service.reconcile_all().await {
        Ok(n) if n > 0 => tracing::info!(
            reconciled = n,
            "reconciled materialized view DDL from metadata"
        ),
        Ok(_) => {}
        Err(e) => tracing::warn!(
            error = %e,
            "failed to reconcile materialized views from metadata"
        ),
    }

    let base_query_service: Arc<dyn QueryService> = {
        let mut qs = QueryServiceImpl::new(
            chdb.clone(),
            metadata.clone(),
            wal.clone(),
            config.server.query_timeout_secs,
            points_sink.clone(),
        )
        .with_runtime_settings(runtime_settings.clone())
        .with_max_points_per_request(max_points_per_request);
        if let Some(ref pc) = peer_client {
            qs = qs.with_cluster_replication(
                pc.clone(),
                config.cluster.node_id,
                config.cluster.replication.clone(),
            );
        }
        if let (Some(sr), Some(callbacks)) =
            (shard_routing.as_ref(), raft_leader_callbacks.as_ref())
        {
            let cb_leader = callbacks.clone();
            let cb_addr = callbacks.clone();
            qs = qs.with_materialized_view_sharding(
                sr.clone(),
                Arc::new(move || cb_leader.is_leader()),
                Arc::new(move || cb_addr.leader_addr()),
            );
        } else if let Some(sr) = shard_routing.as_ref() {
            qs = qs.with_sharding(sr.clone());
        }
        Arc::new(qs)
    };

    let ingestion_service: Arc<dyn crate::ports::ingestion::IngestionPort> = if let Some(ref pc) =
        peer_client
    {
        let mut svc =
            crate::application::peer_ingestion_service::PeerIngestionService::with_replication_and_sink(
                wal.clone(),
                Some(points_sink.clone()),
                metadata.clone(),
                pc.clone(),
                config.cluster.node_id,
                ingest_cardinality.clone(),
                max_points_per_request,
                config.cluster.replication.clone(),
            );
        if let (Some(sr), Some(callbacks)) = (shard_routing.as_ref(), raft_leader_callbacks.clone())
        {
            let cb_leader = callbacks.clone();
            let cb_addr = callbacks;
            svc = svc.with_sharding(
                sr.clone(),
                Arc::new(move || cb_leader.is_leader()),
                Arc::new(move || cb_addr.leader_addr()),
            );
            // The queue shares the replication log's RocksDB, next to
            // hinted handoff.
            use crate::ports::forward_queue::ForwardQueuePort;
            let queue = crate::adapters::cluster::forward_queue::ForwardQueue::new(
                pc.replication_log().db().clone(),
            )?;
            if !queue.is_empty() {
                tracing::info!(
                    entries = queue.len(),
                    "forward queue has writes from a previous run; delivering them"
                );
            }
            svc = svc.with_forward_queue(Arc::new(queue));
        }
        let svc = Arc::new(svc);
        svc.spawn_forward_drainer();
        svc
    } else {
        Arc::new(IngestionServiceImpl::with_sink(
            wal.clone(),
            Some(points_sink.clone()),
            metadata.clone(),
            ingest_cardinality.clone(),
            max_points_per_request,
        ))
    };

    let replication_apply = if cluster.is_some() {
        Some(ReplicationApplyQueue::with_sink_and_sharding(
            config.cluster.replicate_receiver_queue_depth,
            metadata.clone(),
            wal.clone(),
            Some(points_sink.clone()),
            ingest_cardinality.clone(),
            max_points_per_request,
            config.sharding.enabled,
            config.cluster.node_id,
            membership.clone(),
        ))
    } else {
        None
    };

    let peer_query_service_ref = peer_client.as_ref().map(|pc| {
        Arc::new(
            crate::application::peer_query_service::PeerQueryService::new(
                base_query_service.clone(),
                metadata.clone(),
                pc.clone(),
            ),
        )
    });

    let query_service: Arc<dyn QueryService> = if let Some(ref pqs) = peer_query_service_ref {
        pqs.clone()
    } else {
        base_query_service
    };

    let flush_service = {
        let mut fs = FlushServiceImpl::new(
            wal.clone(),
            config.flush.max_points_per_batch,
            points_sink.clone(),
        )
        .with_runtime_settings(runtime_settings.clone());
        if let Some(ref rl) = replication_log_arc {
            fs = fs.with_replication_log(rl.clone());
        }
        if let Some(ref m) = membership {
            fs = fs
                .with_membership(config.cluster.node_id, m.clone())
                .with_truncate_heartbeat_policy(
                    config.cluster.heartbeat_interval_secs,
                    config.cluster.heartbeat_miss_threshold,
                    config.cluster.replication_truncate_stale_peer_multiplier,
                );
        }
        if config.sharding.enabled {
            fs = fs.with_sharding(true, Some(shard_map.clone()), config.cluster.node_id);
        }
        Arc::new(fs)
    };

    let drain_service = if let (Some(m), Some(rl)) = (&membership, &replication_log_arc) {
        let flush_for_drain: Arc<dyn crate::ports::flush::FlushPort> = flush_service.clone();
        Some(Arc::new(DrainService::new(
            config.cluster.node_id,
            m.clone(),
            flush_for_drain,
            rl.clone(),
            wal.clone(),
        )))
    } else {
        None
    };

    let statement_summary = if config.statement_summary.enabled {
        Some(Arc::new(StatementSummary::new(
            config.statement_summary.max_entries,
        )))
    } else {
        None
    };

    let inflight_writes = crate::config::resolve_max_inflight_writes(
        config.server.max_inflight_writes,
        std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get),
    );

    let rate_limiter = Arc::new(rate_limit::EndpointRateLimiters::new(
        if config.rate_limit.enabled {
            config.rate_limit.max_requests_per_second
        } else {
            0
        },
    ));
    let write_admission = Arc::new(crate::adapters::http::router::Admission::new(
        inflight_writes,
    ));
    // KiB of forwarded body in flight: the same number of client-sized
    // batches, measured in what they actually carry.
    let shard_write_admission = Arc::new(crate::adapters::http::router::Admission::new(
        inflight_writes * crate::config::SHARD_WRITE_KIB_PER_SLOT,
    ));
    runtime_settings.set_fallback(
        rs::MAX_INFLIGHT_WRITES,
        rs::SettingValue::Int(i64::try_from(inflight_writes).unwrap_or(i64::MAX)),
        if config.server.max_inflight_writes > 0 {
            rs::Source::Config
        } else {
            rs::Source::Auto
        },
    );
    {
        let (client, shard) = (
            Arc::downgrade(&write_admission),
            Arc::downgrade(&shard_write_admission),
        );
        runtime_settings.register_applier(
            rs::MAX_INFLIGHT_WRITES,
            rs::usize_applier(move |n| {
                if let Some(a) = client.upgrade() {
                    a.resize(n);
                }
                if let Some(a) = shard.upgrade() {
                    a.resize(n * crate::config::SHARD_WRITE_KIB_PER_SLOT);
                }
            }),
        );
        let limiter = Arc::downgrade(&rate_limiter);
        runtime_settings.register_applier(
            rs::RATE_LIMIT_PER_SECOND,
            rs::usize_applier(move |n| {
                if let Some(l) = limiter.upgrade() {
                    l.set_rate(n as u64);
                }
            }),
        );
    }

    // Sharded nodes store a schema only from rows that land on them, so new
    // keys are shared with every peer (see `schema_gossip`).
    let schema_gossip = match peer_client.as_ref() {
        Some(pc) if config.sharding.enabled => {
            let gossip = crate::adapters::cluster::schema_gossip::SchemaGossip::new(
                config.cluster.node_id,
                pc.membership().clone(),
                pc.http_client().clone(),
            );
            metadata.set_schema_listener(Arc::new(gossip.clone()));
            Some(gossip)
        }
        _ => None,
    };

    let app_state = AppState {
        ingestion: ingestion_service,
        query: query_service,
        query_port: chdb.clone(),
        metadata: metadata.clone(),
        wal: wal.clone(),
        points_sink: points_sink.clone(),
        mv_service: mv_service.clone(),
        auth,
        peer_client,
        membership: membership.clone(),
        replication_log: replication_log_arc,
        drain_service,
        raft: None,
        auth_enabled: config.auth.enabled,
        runtime_settings: runtime_settings.clone(),
        cluster_auth,
        auth_allow_query_param_credentials: config.auth.allow_query_param_credentials,
        prometheus_handle: Some(prometheus_handle.clone()),
        statement_summary,
        statement_summary_require_auth: config.statement_summary.require_auth,
        replication_apply,
        chdb_session_data_path: config.chdb.session_data_path.clone(),
        node_id: config.cluster.node_id,
        max_body_size_bytes: config.server.max_body_size_bytes,
        replicate_body_limit_bytes: config
            .cluster
            .effective_replicate_body_limit_bytes(config.server.max_body_size_bytes),
        max_points_per_request: config.server.max_points_per_request,
        request_timeout_secs: config.server.request_timeout_secs,
        // Always present so `SET rate_limit_per_second` can turn it on; at
        // rate 0 it lets everything through.
        rate_limiter: Some(rate_limiter),
        write_admission: Some(write_admission),
        shard_write_admission: Some(shard_write_admission),
        wal_batcher_alive,
        disk_read_only: disk_read_only.clone(),
        sharding_enabled: config.sharding.enabled,
        schema_gossip,
        shard_map: Some(shard_map),
        shard_location_cache,
        shard_routing,
        shard_scheduler: None,
        ingest_cardinality,
        ingest_schema_cache: Default::default(),
        sync_trigger_in_progress: Default::default(),
        catch_up: Default::default(),
        dropped_databases: Default::default(),
        lost_raft_state: Default::default(),
        rows_copy: Default::default(),
        rollup_wait_since: Default::default(),
        cluster_replication: config.cluster.replication.clone(),
    };

    Ok(BootstrappedApp {
        app_state,
        flush_service,
        cluster,
        peer_query_service: peer_query_service_ref,
        prometheus_handle,
        disk_paths,
        disk_config: config.disk.clone(),
        disk_read_only,
        raft_leader_callbacks,
        rocks_shard_map,
    })
}

/// Open the chDB query and write sessions and build the chDB query port and
/// native points sink, with their settings appliers and startup warmups.
async fn open_chdb(
    config: &HyperbytedbConfig,
    metadata: &Arc<RocksDbMetadata>,
    runtime_settings: &Arc<rs::RuntimeSettings>,
    query_pool_size: usize,
    write_pool_size: usize,
) -> anyhow::Result<(Arc<dyn QueryPort>, Arc<dyn PointsSinkPort>)> {
    if let Err(e) =
        catalog::prepare_cold_start_metadata(std::path::Path::new(&config.chdb.session_data_path))
    {
        tracing::warn!(
            error = %e,
            "failed to prepare chDB metadata before session open"
        );
    }
    let query_chdb = SharedSession::new_eager(&config.chdb.session_data_path, query_pool_size)?;
    let write_chdb = SharedSession::new_eager(&config.chdb.session_data_path, write_pool_size)?;
    // Weak: libchdb takes one data path per process, and tests open a
    // new one per case, so the registry must not keep an old pool open.
    for (name, pool) in [
        (rs::QUERY_POOL_SIZE, query_chdb.pool()?),
        (rs::WRITE_POOL_SIZE, write_chdb.pool()?),
    ] {
        let pool = Arc::downgrade(&pool);
        runtime_settings.register_applier(
            name,
            Arc::new(move |v| {
                let n = v.as_i64().and_then(|n| usize::try_from(n).ok());
                match (pool.upgrade(), n) {
                    (Some(pool), Some(n)) => pool.resize(n).map(|_| ()),
                    _ => Ok(()),
                }
            }),
        );
    }
    tracing::info!(
        query_pool_size = query_chdb.pool()?.pool_size(),
        write_pool_size = write_chdb.configured_pool_size(),
        path = %config.chdb.session_data_path,
        "chDB query and write connection pools ready"
    );
    match catalog::reload_persisted_tables(&write_chdb).await {
        Ok(attached) => tracing::info!(
            attached,
            "attached restored chDB tables from on-disk metadata"
        ),
        Err(e) => tracing::warn!(
            error = %e,
            "failed to attach restored chDB tables from on-disk metadata"
        ),
    }
    let chdb_adapter = Arc::new(ChdbQueryAdapter::from_shared(
        query_chdb,
        config.server.max_concurrent_queries,
    ));
    {
        let adapter = Arc::downgrade(&chdb_adapter);
        runtime_settings.register_applier(
            rs::MAX_CONCURRENT_QUERIES,
            rs::usize_applier(move |n| {
                if let Some(a) = adapter.upgrade() {
                    a.set_concurrency_limit(n);
                }
            }),
        );
    }
    let chdb: Arc<dyn QueryPort> = chdb_adapter;

    let native_sink = ChdbNativeAdapter::with_metadata_and_cache_limit(
        write_chdb,
        Some(metadata.clone()),
        config.chdb.schema_cache_max_entries,
        config.chdb.insert_options(),
        config
            .chdb
            .resolved_tag_low_cardinality_max(&config.cardinality),
    );
    match native_sink.warm_schemas_from_metadata().await {
        Ok(tables) => tracing::info!(
            tables,
            "warmed chDB native schema cache from measurement metadata"
        ),
        Err(e) => tracing::warn!(
            error = %e,
            "failed to warm chDB native schema cache from metadata; schemas rebuild on flush"
        ),
    }
    match native_sink.warm_series_from_metadata().await {
        Ok(series) => tracing::info!(series, "warmed chDB native series cache from metadata"),
        Err(e) => tracing::warn!(
            error = %e,
            "failed to warm chDB native series cache from metadata; series re-register on flush"
        ),
    }
    native_sink.spawn_overwrite_tidier();
    match native_sink.sync_materialized_from_engine().await {
        Ok(tables) => tracing::info!(
            tables,
            "synced chDB native schema materialization flags from engine catalog"
        ),
        Err(e) => tracing::warn!(
            error = %e,
            "failed to sync chDB materialization flags from engine catalog"
        ),
    }
    Ok((chdb, Arc::new(native_sink)))
}

/// Create `auth.admin_username` as an admin if no user has that name. Each
/// node does it for itself from the same config, so it needs no Raft leader.
pub async fn ensure_admin(
    metadata: &dyn MetadataPort,
    auth: &crate::config::AuthConfig,
) -> Result<(), crate::error::HyperbytedbError> {
    let (Some(name), Some(password)) = (&auth.admin_username, &auth.admin_password) else {
        return Ok(());
    };
    if name.is_empty() || password.is_empty() || metadata.get_user(name).await?.is_some() {
        return Ok(());
    }
    let hash = crate::adapters::http::auth_middleware::hash_password(password)?;
    metadata.create_user(name, &hash, true).await?;
    tracing::info!(user = %name, "created the configured admin user");
    Ok(())
}
