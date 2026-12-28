//! The `serve` process: build the services, start the background tasks and
//! the HTTP listeners, and shut them down in order. Top-level wiring, like
//! [`crate::bootstrap`], so the application layer does not build routers.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::{JoinError, JoinHandle};

use crate::adapters::cluster::hinted_handoff_watcher;
use crate::adapters::cluster::http_peer_rpc::HttpPeerRpc;
use crate::adapters::cluster::raft::HyperbytedbRaft;
use crate::adapters::http::router::{AppState, build_control_router, build_router};
use crate::adapters::sharding::rocksdb_shard_map::RocksDbShardMap;
use crate::application::cluster::heartbeat;
use crate::application::continuous_query_service::ContinuousQueryService;
use crate::application::disk_monitor;
use crate::application::flush_service::FlushServiceImpl;
use crate::application::retention_service::RetentionService;
use crate::application::runtime::shard_heartbeat;
use crate::bootstrap::{AdapterOverrides, BootstrappedApp, build_services_with};
use crate::composition::bootstrap::ClusterBootstrap;
use crate::composition::leader_monitor;
use crate::composition::raft_formation;
use crate::config::{HyperbytedbConfig, RetentionConfig};
use crate::ports::consensus::ConsensusPort;
use crate::ports::leadership::LeadershipPort;
use crate::ports::metadata::MetadataPort;
use crate::ports::peer_http::{PeerClientOptions, PeerHttp};
use crate::ports::peer_rpc::SharedPeerRpc;
use crate::ports::points_sink::PointsSinkPort;
use crate::ports::serve_transport::{ListenerKind, ServeTransport};
use crate::ports::wal::WalPort;

/// Run the server on TCP listeners until SIGINT/SIGTERM. `log_level` lets
/// `SET log_level` replace the process's log filter.
#[cfg(not(madsim))]
pub async fn serve(
    config: HyperbytedbConfig,
    log_level: Option<crate::telemetry::LogLevel>,
) -> anyhow::Result<()> {
    use crate::adapters::http::tcp_serve_transport::TcpServeTransport;
    use crate::application::runtime::control;

    // The control runtime lives exactly as long as the server: installed
    // before Raft starts, stopped after everything else has shut down.
    if config.cluster.enabled {
        control::install()?;
    }
    // `TcpServeTransport` installs the SIGINT/SIGTERM handler when the API
    // listener comes up, and flips this.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let transport = Arc::new(TcpServeTransport::new(&config.server, shutdown_tx));
    let result = run_node(
        config,
        log_level,
        AdapterOverrides::default(),
        transport,
        shutdown_rx,
    )
    .await;
    control::shutdown();
    result
}

/// Simulation (`cfg(madsim)`): there are no TCP listeners or unix signals;
/// the rig calls [`run_node`] with its own [`ServeTransport`].
#[cfg(madsim)]
pub async fn serve(
    _config: HyperbytedbConfig,
    _log_level: Option<crate::telemetry::LogLevel>,
) -> anyhow::Result<()> {
    anyhow::bail!(
        "serve binds TCP listeners; under cfg(madsim) call run_node with a ServeTransport"
    )
}

/// Background tasks [`run_node`] waits for once the services are told to
/// stop, in the order they were spawned.
#[derive(Default)]
struct Background(Vec<JoinHandle<()>>);

impl Background {
    fn spawn(&mut self, task: impl Future<Output = ()> + Send + 'static) {
        self.0.push(tokio::spawn(task));
    }

    async fn join(self) -> Result<(), JoinError> {
        for h in self.0 {
            h.await?;
        }
        Ok(())
    }
}

/// Run one node: build its services (with `overrides` in place of the
/// adapters they replace), start the background tasks, serve its routers
/// through `transport` until `shutdown` flips, then shut down in order.
///
/// The routers are handed to `transport` at the points the TCP listeners
/// have always been bound: the control listener before Raft formation, the
/// API listener once everything else is running.
pub async fn run_node(
    config: HyperbytedbConfig,
    log_level: Option<crate::telemetry::LogLevel>,
    overrides: AdapterOverrides,
    transport: Arc<dyn ServeTransport>,
    shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let BootstrappedApp {
        mut app_state,
        flush_service,
        cluster,
        peer_query_service,
        disk_paths,
        disk_config,
        disk_read_only,
        raft_leader_callbacks,
        rocks_shard_map,
        // Held for the life of the node, as before.
        prometheus_handle: _prometheus_handle,
    } = build_services_with(&config, overrides).await?;
    if let Some(log_level) = log_level {
        log_level.register(&app_state.runtime_settings);
    }
    crate::telemetry::spawn_scheduling_probe();

    // Two-phase shutdown: `shutdown` stops the API, then this stops the
    // background services.
    let (service_shutdown_tx, rx) = watch::channel(false);
    let mut tasks = Background::default();

    let flush_handle = {
        let flush = flush_service.clone();
        let interval = Duration::from_secs(config.flush.interval_secs);
        let rx = rx.clone();
        tokio::spawn(async move { flush.run(interval, rx).await })
    };
    tasks.spawn(uptime_gauge(rx.clone()));
    spawn_peer_heartbeats(&config, &app_state, &rx, &mut tasks);

    let raft = match &cluster {
        Some(c) => Some(start_cluster(&config, &app_state, c, rocks_shard_map.as_ref()).await?),
        None => None,
    };
    if let Some(c) = &cluster {
        app_state.dropped_databases = c.dropped_databases.clone();
        app_state.lost_raft_state = c.lost_raft_state.clone();
        app_state.rows_copy = c.rows_copy.clone();
    }

    // After the startup sync: the schemas it stored came from the peers.
    if let Some(gossip) = &app_state.schema_gossip {
        gossip.start(app_state.metadata.as_ref()).await;
    }

    // Replicated writes carry the applied index their receiver must reach.
    if let (Some(raft), Some(pc)) = (&raft, &app_state.peer_client) {
        pc.set_raft(raft.clone());
        if let Some(c) = &cluster {
            pc.set_dropped(c.dropped_databases.clone());
        }
    }

    let consensus = raft.as_ref().map(|raft| consensus(&app_state, raft));
    if let (Some(consensus), Some(pqs)) = (&consensus, &peer_query_service) {
        pqs.set_consensus(consensus.clone());
        if let Some(ctx) = &app_state.shard_routing {
            pqs.set_shard_routing(ctx.clone());
        }
        tracing::info!("schema mutations will be routed through raft consensus");
    }

    spawn_hint_delivery(&config, &app_state, &rx, &mut tasks);

    if config.cluster.anti_entropy_enabled {
        tracing::warn!(
            "cluster.anti_entropy_enabled is set but Merkle anti-entropy was \
             removed in 0.7; this flag is ignored."
        );
    }

    // Kept for the shutdown sequence.
    let shutdown_wal = app_state.wal.clone();
    let shutdown_drain_service = app_state.drain_service.clone();

    app_state.raft = raft;
    if let (Some(consensus), Some(callbacks)) = (&consensus, &raft_leader_callbacks) {
        callbacks.set_leadership(consensus.clone());
    }
    if config.sharding.enabled
        && let (Some(consensus), Some(map)) = (&consensus, &rocks_shard_map)
    {
        start_sharding(
            &config,
            &mut app_state,
            &flush_service,
            consensus,
            map,
            &rx,
            &mut tasks,
        );
    }

    tasks.spawn(continuous_queries(&config, &app_state, rx.clone()));
    if let Some(task) = retention(&config, &app_state, rx.clone()) {
        tasks.spawn(task);
    }
    if disk_config.enabled {
        // Guaranteed by bootstrap: disk_read_only is Some when disk_config.enabled.
        #[allow(clippy::expect_used)]
        let ro = disk_read_only.expect("disk_read_only set when disk monitor enabled");
        tasks.spawn(disk_monitor::run_disk_monitor(
            disk_paths,
            disk_config,
            ro,
            rx.clone(),
        ));
    }

    // `SET`s made before this restart, now that every applier is registered.
    if let Err(e) = app_state
        .runtime_settings
        .restore(app_state.metadata.as_ref())
        .await
    {
        tracing::warn!(error = %e, "failed to apply stored settings");
    }
    let app_state = Arc::new(app_state);
    let app = build_router(app_state.clone());

    // Control listener: probes and Raft RPCs. The TCP transport serves it on
    // the control runtime, next to the Raft core, so they are answered even
    // while the write path is saturated.
    if config.cluster.enabled && config.cluster.control_port > 0 {
        let control_addr = format!(
            "{}:{}",
            config.server.bind_address, config.cluster.control_port
        );
        transport
            .serve(
                ListenerKind::Control,
                control_addr,
                build_control_router(app_state.clone()),
                shutdown.clone(),
            )
            .await?;
    }

    let raft_formation_handle = spawn_raft_tasks(&config, &app_state, cluster.as_ref(), &rx);

    // ── Phase 1: serve the API until the shutdown signal fires ──────────
    let addr = format!("{}:{}", config.server.bind_address, config.server.port);
    transport
        .serve(ListenerKind::Main, addr, app, shutdown.clone())
        .await?;
    transport.stopped(ListenerKind::Main, shutdown).await?;

    // ── Phase 2: API is down — stop background flush before drain ───────
    tracing::info!("API server stopped, stopping background services before drain");
    let _ = service_shutdown_tx.send(true);
    if let Err(e) = flush_handle.await {
        tracing::warn!(error = %e, "flush service task join error");
    }

    settle_before_exit(
        shutdown_wal.as_ref(),
        shutdown_drain_service.as_deref(),
        app_state.peer_client.as_deref(),
    )
    .await;

    // ── Phase 3: stop the remaining background services ─────────────────
    tracing::info!("stopping remaining background services");
    if let Some(h) = raft_formation_handle {
        h.abort();
        let _ = h.await;
    }
    tasks.join().await?;
    tracing::info!("Hyperbytedb shut down cleanly");

    Ok(())
}

/// With the API and the background services stopped: flush the WAL, drain
/// this node unless it already drained, and give replication sends of
/// acknowledged writes time to land.
async fn settle_before_exit(
    wal: &dyn WalPort,
    drain: Option<&crate::application::cluster::drain::DrainService>,
    peer_client: Option<&crate::adapters::cluster::peer_client::PeerClient>,
) {
    tracing::info!("flushing WAL to disk");
    if let Err(e) = wal.flush_wal().await {
        tracing::error!(error = %e, "WAL flush before drain failed");
    }

    if let Some(ds) = drain {
        // Skip drain if it already ran, e.g. triggered by the Kubernetes
        // preStop hook. A drain ends in `Draining`, not `Leaving` (the node
        // keeps its seat and its data), so membership state cannot tell
        // whether it ran: `has_drained()` tracks it.
        if ds.has_drained() {
            tracing::info!("drain already completed (preStop hook), skipping");
        } else {
            tracing::info!("running drain procedure before stopping services");
            if let Err(e) = ds.drain().await {
                tracing::error!(error = %e, "drain procedure failed during shutdown");
            }
        }
    }

    // Writes acknowledged before the API stopped may still be on their way
    // to peers (a `sync_quorum` write returns once enough peers acked);
    // let them land, or become hints, before the process exits. Retries
    // stop backing off now, so this covers one request (10 s timeout) and
    // the hint.
    if let Some(pc) = peer_client {
        let pending = pc.wait_for_inflight(Duration::from_secs(15)).await;
        if pending > 0 {
            tracing::warn!(pending, "replication sends still pending at shutdown");
        } else {
            tracing::info!("replication sends settled");
        }
    }
}

/// Resolves once `rx` reads true.
async fn stopped(mut rx: watch::Receiver<bool>) {
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

/// Sets `hyperbytedb_uptime_seconds` every 15 s until `rx` flips.
async fn uptime_gauge(rx: watch::Receiver<bool>) {
    let start = std::time::Instant::now();
    let mut interval = tokio::time::interval(Duration::from_secs(15));
    let stop = stopped(rx);
    tokio::pin!(stop);
    loop {
        tokio::select! {
            _ = interval.tick() => {
                metrics::gauge!("hyperbytedb_uptime_seconds").set(start.elapsed().as_secs_f64());
            }
            () = &mut stop => break,
        }
    }
}

/// A peer RPC client of its own, so its requests never queue behind the
/// write pool.
fn own_peer_rpc(app_state: &AppState) -> SharedPeerRpc {
    let auth: &dyn PeerHttp = &app_state.cluster_auth;
    Arc::new(HttpPeerRpc::with_client(
        auth.client(PeerClientOptions::default()),
    ))
}

/// The cluster heartbeat logger (every 60 s) and the peer prober that
/// keeps each member's `last_heartbeat` and state current.
fn spawn_peer_heartbeats(
    config: &HyperbytedbConfig,
    app_state: &AppState,
    rx: &watch::Receiver<bool>,
    tasks: &mut Background,
) {
    let self_id = config.cluster.node_id;
    let Some(membership) = &app_state.membership else {
        return;
    };
    if let Some(pc) = &app_state.peer_client {
        tasks.spawn(heartbeat::run_heartbeat_logger(
            pc.node_addr().to_string(),
            self_id,
            membership.clone(),
            rx.clone(),
        ));
    }
    let miss_threshold = u32::try_from(config.cluster.heartbeat_miss_threshold).unwrap_or(u32::MAX);
    tasks.spawn(heartbeat::run_heartbeat_updater(
        self_id,
        membership.clone(),
        miss_threshold,
        Duration::from_secs(config.cluster.heartbeat_interval_secs.max(1)),
        Duration::from_secs(5),
        // Under sharding `needs_sync` is not a readiness signal; see
        // `decide_transition_with`.
        !config.sharding.enabled,
        own_peer_rpc(app_state),
        rx.clone(),
    ));
}

/// Catch up from the peers, then start Raft.
async fn start_cluster(
    config: &HyperbytedbConfig,
    app_state: &AppState,
    cluster: &ClusterBootstrap,
    shard_map: Option<&Arc<RocksDbShardMap>>,
) -> anyhow::Result<HyperbytedbRaft> {
    let meta_port: Arc<dyn MetadataPort> = app_state.metadata.clone();
    let wal_port: Arc<dyn WalPort> = app_state.wal.clone();
    let sink_port: Arc<dyn PointsSinkPort> = app_state.points_sink.clone();
    cluster
        .run_startup_sync(
            &config.cluster,
            &meta_port,
            &wal_port,
            Some(sink_port),
            config.server.max_points_per_request,
            shard_map.map(|m| m.clone() as Arc<dyn crate::ports::sharding::ShardMapPort>),
        )
        .await?;
    Box::pin(cluster.start_raft(
        &config.cluster,
        app_state.metadata.clone(),
        app_state.mv_service.clone(),
        app_state.points_sink.clone(),
        app_state.wal.clone(),
        shard_map.map(|m| (m.clone(), app_state.shard_location_cache.clone())),
    ))
    .await
}

/// The one proposer for schema mutations, the scheduler and drain.
/// Forwards to the leader go over a client of their own, with the cluster
/// credential.
fn consensus(app_state: &AppState, raft: &HyperbytedbRaft) -> Arc<dyn ConsensusPort> {
    Arc::new(
        crate::adapters::cluster::raft::consensus::RaftConsensus::new(
            raft.clone(),
            own_peer_rpc(app_state),
            app_state.membership.clone(),
        ),
    )
}

/// The hinted-handoff watcher, which delivers queued writes when peers come
/// back, and the recovery of batches acked but not yet sent when this node
/// last stopped (they become hints; retried until peers are known).
fn spawn_hint_delivery(
    config: &HyperbytedbConfig,
    app_state: &AppState,
    rx: &watch::Receiver<bool>,
    tasks: &mut Background,
) {
    let Some(pc) = &app_state.peer_client else {
        return;
    };
    if let Some(m) = &app_state.membership {
        tasks.spawn(hinted_handoff_watcher::run_hinted_handoff_watcher(
            config.cluster.node_id,
            pc.clone(),
            m.clone(),
            rx.clone(),
        ));
    }
    let pc = pc.clone();
    let mut rx = rx.clone();
    tokio::spawn(async move {
        while !pc.recover_outbox().await {
            tokio::select! {
                () = tokio::time::sleep(Duration::from_secs(5)) => {}
                _ = rx.changed() => break,
            }
        }
    });
}

/// The shard scheduler (leader-only placement), the drain service that
/// moves this node's regions away, and the periodic region heartbeats.
fn start_sharding(
    config: &HyperbytedbConfig,
    app_state: &mut AppState,
    flush_service: &Arc<FlushServiceImpl>,
    consensus: &Arc<dyn ConsensusPort>,
    map: &Arc<RocksDbShardMap>,
    rx: &watch::Receiver<bool>,
    tasks: &mut Background,
) {
    use crate::application::runtime_settings::{SCHEDULE_LIMIT, usize_applier};

    let Some(membership) = app_state.membership.clone() else {
        return;
    };
    let node_id = config.cluster.node_id;
    let peer_client = app_state.peer_client.clone();
    let scheduler = Arc::new(crate::application::shard_scheduler::ShardScheduler::new(
        map.clone(),
        membership.clone(),
        consensus.clone(),
        peer_client
            .clone()
            .map(crate::adapters::cluster::http_peer_rpc::peers_for),
        app_state.metadata.clone(),
        app_state.wal.clone(),
        Some(app_state.query_port.clone()),
        node_id,
        config.sharding.clone(),
        config.server.max_points_per_request,
        app_state.runtime_settings.clone(),
    ));
    app_state.shard_scheduler = Some(scheduler.clone());
    {
        let scheduler = Arc::downgrade(&scheduler);
        app_state.runtime_settings.register_applier(
            SCHEDULE_LIMIT,
            usize_applier(move |n| {
                if let Some(s) = scheduler.upgrade() {
                    s.resize_movers(n);
                }
            }),
        );
    }

    if let (Some(sr), Some(_), Some(rl)) = (
        app_state.shard_routing.as_ref(),
        peer_client.as_ref(),
        &app_state.replication_log,
    ) {
        use crate::application::cluster::drain::DrainService;
        use crate::ports::flush::FlushPort;
        let flush_for_drain: Arc<dyn FlushPort> = flush_service.clone();
        app_state.drain_service = Some(Arc::new(
            DrainService::new(
                node_id,
                membership.clone(),
                flush_for_drain,
                rl.clone(),
                app_state.wal.clone(),
            )
            .with_sharding(
                sr.clone(),
                app_state.metadata.clone(),
                app_state.points_sink.clone(),
                app_state.query_port.clone(),
                consensus.clone(),
                config.server.max_points_per_request,
            ),
        ));
    }

    let interval = Duration::from_secs(config.sharding.heartbeat_interval_secs.max(1));
    if let Some(pc) = peer_client {
        let region_write_stats = app_state
            .shard_routing
            .as_ref()
            .map(|sr| sr.region_write_stats.clone())
            .unwrap_or_else(|| Arc::new(crate::application::runtime::RegionWriteStats::new()));
        let leadership: Arc<dyn LeadershipPort> = consensus.clone();
        tasks.spawn(shard_heartbeat::run_region_heartbeat_reporter(
            node_id,
            Arc::new(HttpPeerRpc::new(pc)),
            membership,
            map.clone(),
            leadership,
            app_state.metadata.clone(),
            app_state.query_port.clone(),
            region_write_stats,
            interval,
            config.sharding.region_split_series,
            rx.clone(),
        ));
    }
    let rx = rx.clone();
    tasks.spawn(async move { scheduler.run(interval, rx).await });
}

/// Continuous queries run on one node: the Raft leader in a cluster,
/// otherwise the only one.
fn continuous_queries(
    config: &HyperbytedbConfig,
    app_state: &AppState,
    rx: watch::Receiver<bool>,
) -> impl Future<Output = ()> + Send + 'static {
    let cq_service = Arc::new(ContinuousQueryService::new(
        app_state.metadata.clone(),
        app_state.query.clone(),
        app_state
            .raft
            .clone()
            .map(|r| Arc::new(r) as Arc<dyn LeadershipPort>),
        config.cluster.node_id,
    ));
    async move { cq_service.run(Duration::from_secs(10), rx).await }
}

/// Retention enforcement, when enabled: every node trims its own rows.
fn retention(
    config: &HyperbytedbConfig,
    app_state: &AppState,
    rx: watch::Receiver<bool>,
) -> Option<impl Future<Output = ()> + Send + 'static> {
    if !config.retention.enabled {
        tracing::info!("retention service disabled by config");
        return None;
    }
    let interval = config.retention.interval_duration();
    if interval == RetentionConfig::FALLBACK_INTERVAL && config.retention.interval.trim() != "60s" {
        tracing::warn!(
            configured = %config.retention.interval,
            fallback_secs = interval.as_secs(),
            "retention.interval is invalid or zero, falling back to default"
        );
    }
    let service = Arc::new(RetentionService::new(
        app_state.metadata.clone(),
        app_state.query_port.clone(),
        config.cluster.node_id,
    ));
    Some(async move { service.run(interval, rx).await })
}

/// The Raft background tasks, in a cluster:
///
/// - formation, on node 1: retries with back-off until the local server and
///   the peers answer (its handle is returned, to abort at shutdown);
/// - the leader's re-admission of members that came back with an empty Raft
///   store;
/// - promotion of stranded learners, on operator-driven clusters (with
///   static peers, formation promotes them);
/// - the leader's replication lag monitor, which re-syncs lagging followers.
fn spawn_raft_tasks(
    config: &HyperbytedbConfig,
    app_state: &Arc<AppState>,
    cluster: Option<&ClusterBootstrap>,
    rx: &watch::Receiver<bool>,
) -> Option<JoinHandle<()>> {
    if !config.cluster.enabled || app_state.raft.is_none() {
        return None;
    }
    let node_id = config.cluster.node_id;
    let formation = (node_id == 1).then(|| {
        tokio::spawn(raft_formation::run_raft_cluster_formation(
            app_state.clone(),
            node_id,
            cluster.map(|c| c.peer_addrs.clone()).unwrap_or_default(),
            rx.clone(),
        ))
    });
    tokio::spawn(
        crate::composition::lost_raft_state::run_lost_raft_state_reset(
            app_state.clone(),
            node_id,
            rx.clone(),
        ),
    );
    if cluster.is_some_and(|c| c.peer_addrs.is_empty()) {
        tokio::spawn(raft_formation::run_stranded_learner_promotion(
            app_state.clone(),
            node_id,
            rx.clone(),
        ));
    }
    tokio::spawn(leader_monitor::run_leader_replication_monitor(
        app_state.clone(),
        node_id,
        rx.clone(),
    ));
    formation
}
