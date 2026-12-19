//! Shard routing helpers: bootstrap, partition, forward.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use metrics::{counter, histogram};

use crate::application::runtime::RegionWriteStats;
use crate::application::shard_peer_resolution::{
    RegionTargetRole, ScatterKind, is_serving_node, peer_addr, region_replication_peers,
    resolve_region_peers,
};
use crate::config::ShardingConfig;
use crate::domain::cluster::raft_request::{ClusterRequest, ClusterResponse};
use crate::domain::point::Point;
use crate::domain::series::series_id_for_point;
use crate::domain::sharding::ShardLocationCache;
use crate::domain::sharding::{
    MeasurementKey, ShardBootstrapRequest, ShardEpoch, ShardMap, ShardMapOp, ShardRegion,
};
use crate::error::HyperbytedbError;
use crate::ports::metadata::MetadataPort;
use crate::ports::sharding::ShardMapPort;

pub struct ShardRoutingContext {
    pub shard_map: Arc<dyn ShardMapPort>,
    pub location_cache: Arc<ShardLocationCache>,
    pub config: ShardingConfig,
    pub node_id: u64,
    /// Calls to peers.
    pub peer_rpc: crate::ports::peer_rpc::SharedPeerRpc,
    /// Cluster membership, for resolving node addresses.
    pub membership: crate::domain::cluster::membership::SharedMembership,
    pub region_write_stats: Arc<RegionWriteStats>,
    /// Shares one request per destination node among concurrent writes.
    pub forward_coalescer: Arc<crate::application::forward_coalescer::ForwardCoalescer>,
    /// This node's runtime settings (`SET bootstrap_regions_per_node`).
    pub runtime_settings: Arc<crate::application::runtime_settings::RuntimeSettings>,
    /// The applied Raft index and drops, for writes held for later.
    pub applied: Arc<dyn crate::ports::applied_log::AppliedLog>,
}

impl ShardRoutingContext {
    /// The peer port and membership, for the transfer functions.
    #[must_use]
    pub fn peers(&self) -> crate::ports::peer_rpc::Peers {
        crate::ports::peer_rpc::Peers {
            rpc: self.peer_rpc.clone(),
            membership: self.membership.clone(),
        }
    }
}

pub struct PointBuckets {
    /// region_id -> points this node primaries locally
    pub local: HashMap<u64, Vec<Point>>,
    /// region_id -> points for regions this node is not a peer of
    pub forward: HashMap<u64, Vec<Point>>,
}

/// Find a region by id anywhere in the map (region ids are globally unique).
#[must_use]
pub fn region_by_id(map: &ShardMap, region_id: u64) -> Option<ShardRegion> {
    map.spaces
        .values()
        .flat_map(|s| s.regions.iter())
        .find(|r| r.region_id == region_id)
        .cloned()
}

/// How long one peer may take to answer a scatter of `kind`: a region query
/// gets the query budget, metadata and forwards the short peer timeout.
#[must_use]
pub fn scatter_timeout(config: &ShardingConfig, kind: ScatterKind) -> Duration {
    let ms = match kind {
        ScatterKind::Query => config.scatter_query_timeout_ms,
        ScatterKind::Metadata | ScatterKind::Write => config.scatter_peer_timeout_ms,
    };
    Duration::from_millis(ms.max(1))
}

/// Try remote peers in Active-only order until one succeeds.
pub async fn scatter_to_region_peers<T, F, Fut>(
    ctx: &ShardRoutingContext,
    region: &ShardRegion,
    role: RegionTargetRole,
    scatter_kind: ScatterKind,
    mut attempt_one: F,
) -> Result<T, HyperbytedbError>
where
    F: FnMut(u64, &str, Duration) -> Fut,
    Fut: Future<Output = Result<T, HyperbytedbError>>,
{
    let membership = ctx.membership.read().await;
    let mut candidates = resolve_region_peers(region, ctx.node_id, &membership, role);
    candidates.retain(|id| *id != ctx.node_id);

    let max = ctx.config.scatter_max_peer_attempts.max(1);
    candidates.truncate(max);

    let peer_addrs: Vec<(u64, String)> = candidates
        .into_iter()
        .filter_map(|peer_id| peer_addr(&membership, peer_id).map(|addr| (peer_id, addr)))
        .collect();
    drop(membership);

    if peer_addrs.is_empty() {
        // Say WHICH of the two causes this was. "no active peers" is emitted
        // both when a region is not serving and when every replica happens to
        // be non-Active (a restart, say), and the two need opposite fixes.
        return Err(HyperbytedbError::PeerUnreachable(format!(
            "no active peers for region {} (serving={}, peers={:?}, primary={}, role={:?})",
            region.region_id,
            region.is_serving(),
            region.peers,
            region.primary,
            role,
        )));
    }

    let timeout = scatter_timeout(&ctx.config, scatter_kind);
    let mut last_err: Option<HyperbytedbError> = None;

    for (attempts, (peer_id, addr)) in peer_addrs.into_iter().enumerate() {
        let attempt_no = attempts as u64 + 1;
        match attempt_one(peer_id, &addr, timeout).await {
            Ok(v) => {
                if attempt_no > 1 {
                    counter!(
                        "hyperbytedb_shard_scatter_fallback_total",
                        "kind" => scatter_kind.as_str(),
                    )
                    .increment(1);
                }
                histogram!("hyperbytedb_shard_scatter_peer_attempts").record(attempt_no as f64);
                return Ok(v);
            }
            Err(HyperbytedbError::StaleShardEpoch { .. }) => {
                return Err(HyperbytedbError::StaleShardEpoch {
                    region_id: region.region_id,
                });
            }
            Err(e) => last_err = Some(e),
        }
    }

    Err(last_err.unwrap_or_else(|| {
        HyperbytedbError::PeerUnreachable(format!(
            "all active peers failed for region {}",
            region.region_id
        ))
    }))
}

pub async fn refresh_location_cache(ctx: &ShardRoutingContext) -> Result<(), HyperbytedbError> {
    let map = ctx.shard_map.snapshot().await?;
    ctx.location_cache.refresh_from_map(&map);
    Ok(())
}

/// Reload a region from the shard map after stale epoch (post cache refresh).
pub async fn reload_region(
    ctx: &ShardRoutingContext,
    db: &str,
    rp: &str,
    measurement: &str,
    region_id: u64,
) -> Result<ShardRegion, HyperbytedbError> {
    refresh_location_cache(ctx).await?;
    let map = ctx.shard_map.snapshot().await?;
    map.space(db, rp, measurement)
        .and_then(|space| {
            space
                .regions
                .iter()
                .find(|r| r.region_id == region_id)
                .cloned()
        })
        .ok_or_else(|| HyperbytedbError::ShardMap("region missing after refresh".into()))
}

pub async fn ensure_measurement_bootstrapped(
    ctx: &ShardRoutingContext,
    db: &str,
    rp: &str,
    measurement: &str,
    is_raft_leader: bool,
    leader_addr: Option<&str>,
) -> Result<(), HyperbytedbError> {
    let timeout = Duration::from_millis(ctx.config.bootstrap_timeout_ms);
    if measurement_bootstrapped(ctx, db, rp, measurement).await? {
        return Ok(());
    }

    if is_raft_leader {
        let op = build_bootstrap_op(ctx, db, rp, measurement).await?;
        if let Some(addr) = leader_addr {
            propose_shard_map_op_via_raft(ctx.peer_rpc.as_ref(), addr, op).await?;
        } else {
            // No leader address resolves: this is raft-less sharding (async
            // replication without OpenRaft), where this node's shard map IS
            // the authoritative placement authority — apply locally. Real
            // Raft deployments never land here: RaftLeaderCallbacks falls
            // back to the configured cluster address whenever leadership is
            // held locally.
            bootstrap_measurement_local(ctx, db, rp, measurement).await?;
        }
    } else if let Some(addr) = leader_addr {
        let req = ShardBootstrapRequest {
            db: db.to_string(),
            rp: rp.to_string(),
            measurement: measurement.to_string(),
        };
        match ctx.peer_rpc.shard_bootstrap(addr, &req, timeout).await {
            Ok(()) => {}
            Err(crate::domain::cluster::peer_rpc::PeerRpcError::Status { code, .. }) => {
                return Err(HyperbytedbError::ShardMap(
                    format!("bootstrap failed: {code}").into(),
                ));
            }
            Err(crate::domain::cluster::peer_rpc::PeerRpcError::Unreachable(e)) => {
                return Err(HyperbytedbError::PeerUnreachable(e));
            }
        }
    } else {
        return Err(HyperbytedbError::ClusterUnavailable(
            "no raft leader for shard bootstrap".into(),
        ));
    }

    wait_for_measurement_bootstrapped(ctx, db, rp, measurement, timeout).await
}

async fn measurement_bootstrapped(
    ctx: &ShardRoutingContext,
    db: &str,
    rp: &str,
    measurement: &str,
) -> Result<bool, HyperbytedbError> {
    let map = ctx.shard_map.snapshot().await?;
    Ok(map.space(db, rp, measurement).is_some())
}

async fn wait_for_measurement_bootstrapped(
    ctx: &ShardRoutingContext,
    db: &str,
    rp: &str,
    measurement: &str,
    timeout: Duration,
) -> Result<(), HyperbytedbError> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let map = ctx.shard_map.snapshot().await?;
        if map.space(db, rp, measurement).is_some() {
            ctx.location_cache.refresh_from_map(&map);
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(HyperbytedbError::ShardMap(
                "bootstrap replication timeout".into(),
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub async fn build_bootstrap_op(
    ctx: &ShardRoutingContext,
    db: &str,
    rp: &str,
    measurement: &str,
) -> Result<ShardMapOp, HyperbytedbError> {
    let candidates = bootstrap_candidates(ctx).await;
    let regions_wanted = ctx
        .runtime_settings
        .usize_or(
            crate::application::runtime_settings::BOOTSTRAP_REGIONS_PER_NODE,
            ctx.config.bootstrap_regions_per_node,
        )
        .saturating_mul(candidates.len());
    // One node gains nothing from splitting: every region would land on it.
    if regions_wanted > 1 && candidates.len() > 1 {
        let map = ctx.shard_map.snapshot().await?;
        let key = MeasurementKey::new(db, rp, measurement);
        let rf = effective_replication_factor(ctx.config.replication_factor, candidates.len());
        let last_split_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(1)
            .max(1);
        return Ok(ShardMapOp::BootstrapMeasurementPresplit {
            regions: presplit_regions(
                &key,
                map.next_region_id,
                regions_wanted,
                &candidates,
                rf,
                last_split_at,
            ),
            key,
        });
    }
    let peers = select_bootstrap_peers(ctx, db, rp, measurement).await?;
    if peers.is_empty() {
        return Err(HyperbytedbError::ClusterUnavailable(
            "no active peers for shard bootstrap".into(),
        ));
    }
    let primary = peers[0];
    let map = ctx.shard_map.snapshot().await?;
    let region_id = map.next_region_id;
    let last_split_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(1)
        .max(1);
    let region = ShardRegion {
        region_id,
        start: 0,
        end: u64::MAX,
        epoch: ShardEpoch::default(),
        peers: peers.clone(),
        primary,
        last_split_at,
        transfer_verified: None,
        transfer_first_seen: None,
        state: Default::default(),
        staged_from: None,
        staging_peers: Vec::new(),
    };
    Ok(ShardMapOp::BootstrapMeasurement {
        key: MeasurementKey::new(db, rp, measurement),
        region,
    })
}

/// Every active node (and this one), sorted: the candidates a new
/// measurement's regions are placed over.
async fn bootstrap_candidates(ctx: &ShardRoutingContext) -> Vec<u64> {
    let membership = ctx.membership.read().await;
    placeable_members(&membership, ctx.node_id)
}

/// Active peers plus this node, unless this node is leaving the cluster.
///
/// This node was added unconditionally. The bootstrap op is built where the
/// measurement is first written or on the Raft leader, and on n3 the leader
/// was itself decommissioning: a new measurement's regions were placed on
/// it, its rows were rolled up there, and those rollups left with it.
fn placeable_members(
    membership: &crate::domain::cluster::membership::ClusterMembership,
    self_id: u64,
) -> Vec<u64> {
    // `holds_placement`, not `Active`: a node mid rolling restart (Draining)
    // keeps its seat. Left out, a view's destination regions were placed
    // without it, and destination regions never move (`is_rollup_dest`), so
    // they stayed one replica short for good (seed 3000000623).
    let mut ids: Vec<u64> = membership
        .nodes
        .values()
        .filter(|n| n.node_id != self_id && crate::domain::cluster::membership::holds_placement(n))
        .map(|n| n.node_id)
        .collect();
    let self_departing = membership
        .get_node(self_id)
        .is_some_and(crate::domain::cluster::membership::is_departing);
    if !self_departing {
        ids.push(self_id);
    }
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// `count` empty regions covering the whole hash space in equal ranges,
/// with peers and primaries balanced across `candidates` by
/// [`crate::domain::sharding::placement::plan_placement`]. Empty, so placing
/// them anywhere costs nothing.
pub(crate) fn presplit_regions(
    key: &MeasurementKey,
    first_id: u64,
    count: usize,
    candidates: &[u64],
    rf: usize,
    last_split_at: u64,
) -> Vec<ShardRegion> {
    use crate::domain::sharding::placement::{RegionPlanInput, plan_placement, target_placement};

    let count = count.max(1) as u64;
    let width = u64::MAX / count;
    let bounds: Vec<(u64, u64, u64)> = (0..count)
        .map(|i| {
            let start = i * width;
            let end = if i + 1 == count {
                u64::MAX
            } else {
                (i + 1) * width
            };
            (first_id + i, start, end)
        })
        .collect();
    let inputs: Vec<RegionPlanInput> = bounds
        .iter()
        .map(|&(id, start, _)| RegionPlanInput {
            region_id: id,
            current_peers: Vec::new(),
            current_primary: 0,
            weight: 1,
            hrw: target_placement(key, start, candidates, candidates.len()),
        })
        .collect();
    let plan = plan_placement(&inputs, rf, 10);
    bounds
        .into_iter()
        .map(|(id, start, end)| {
            let peers = plan.get(&id).cloned().unwrap_or_default();
            ShardRegion {
                region_id: id,
                start,
                end,
                epoch: ShardEpoch::default(),
                primary: peers.first().copied().unwrap_or(0),
                peers,
                last_split_at,
                transfer_verified: None,
                transfer_first_seen: None,
                state: Default::default(),
                staged_from: None,
                staging_peers: Vec::new(),
            }
        })
        .collect()
}

pub async fn bootstrap_measurement_local(
    ctx: &ShardRoutingContext,
    db: &str,
    rp: &str,
    measurement: &str,
) -> Result<(), HyperbytedbError> {
    if measurement_bootstrapped(ctx, db, rp, measurement).await? {
        return Ok(());
    }
    let op = build_bootstrap_op(ctx, db, rp, measurement).await?;
    ctx.shard_map.apply_op(op).await?;
    Ok(())
}

/// Effective replica count for a region: never more than live membership.
///
/// A 1-member cluster therefore has RF=1 even when `configured` is 3.
/// RF is also never raised above the configured target.
#[must_use]
pub fn effective_replication_factor(configured: usize, active_members: usize) -> usize {
    let target = configured.max(1);
    if active_members == 0 {
        return 0;
    }
    target.min(active_members)
}

/// Pick the peer set for a brand-new measurement's first region.
///
/// Candidates are ordered by
/// [`crate::domain::sharding::placement::target_placement`] — the same function
/// that places every other region — so a freshly bootstrapped region already
/// sits where the scheduler would put it and needs no movement. A measurement's
/// first region starts at 0, which is the `start` passed here.
///
/// The previous ordering used `DefaultHasher`, which std does not guarantee
/// stable across releases; placement is recomputed continuously on every node,
/// so two builds disagreeing would scatter regions during a rolling upgrade.
///
/// Peer count is [`effective_replication_factor`]: n=1 yields `[self]`,
/// not an empty set truncated against a configured RF of 2 or 3.
async fn select_bootstrap_peers(
    ctx: &ShardRoutingContext,
    db: &str,
    rp: &str,
    measurement: &str,
) -> Result<Vec<u64>, HyperbytedbError> {
    let membership = ctx.membership.read().await;
    let peers = placeable_members(&membership, ctx.node_id);
    drop(membership);
    let member_count = peers.len();
    let rf = effective_replication_factor(ctx.config.replication_factor, member_count);
    let key = crate::domain::sharding::types::MeasurementKey::new(db, rp, measurement);
    Ok(crate::domain::sharding::placement::target_placement(
        &key, 0, &peers, rf,
    ))
}

/// Partition an owned batch into local vs per-region forward buckets.
///
/// Takes ownership and *moves* points into their buckets — a `Point` move is
/// pointer-copying, so this replaces what used to be a deep clone of every
/// point (strings + two BTreeMaps) on the hot ingest path. Region lookups use
/// the allocation-free [`ShardLocationCache::locate_route`].
pub async fn partition_points(
    ctx: &ShardRoutingContext,
    db: &str,
    rp: &str,
    points: Vec<Point>,
) -> Result<PointBuckets, HyperbytedbError> {
    let map = ctx.shard_map.snapshot().await?;
    {
        let mut seen: HashSet<&str> = HashSet::new();
        for p in &points {
            // contains-then-insert avoids a String allocation per point.
            if seen.insert(p.measurement.as_str()) && map.space(db, rp, &p.measurement).is_none() {
                return Err(HyperbytedbError::ShardMap(
                    format!("measurement {db}.{rp}.{} not bootstrapped", p.measurement).into(),
                ));
            }
        }
    }

    let mut local: HashMap<u64, Vec<Point>> = HashMap::new();
    let mut forward: HashMap<u64, Vec<Point>> = HashMap::new();

    for p in points {
        let sid = series_id_for_point(&p);
        // TiDB-like routing: only the region primary writes locally; replica
        // peers and non-peers forward to the primary via /internal/shard/write.
        let route = ctx
            .location_cache
            .locate_route(&map, db, rp, &p.measurement, sid, ctx.node_id)
            .ok_or_else(|| {
                HyperbytedbError::ShardMap(format!("no region for series_id {sid}").into())
            })?;
        if route.self_is_peer && route.primary == ctx.node_id {
            local.entry(route.region_id).or_default().push(p);
        } else {
            forward.entry(route.region_id).or_default().push(p);
        }
    }

    Ok(PointBuckets { local, forward })
}

/// Group forward regions by the node that must accept their writes (the
/// region primary). Regions with no active serving primary are returned
/// apart, for the single-region path, which reports why.
pub(crate) fn group_forwards_by_primary(
    regions: &[ShardRegion],
    self_id: u64,
    membership: &crate::domain::cluster::membership::ClusterMembership,
) -> (std::collections::BTreeMap<u64, Vec<u64>>, Vec<u64>) {
    let mut by_node: std::collections::BTreeMap<u64, Vec<u64>> = Default::default();
    let mut unrouted = Vec::new();
    for region in regions {
        match resolve_region_peers(region, self_id, membership, RegionTargetRole::Write)
            .first()
            .copied()
        {
            Some(node) if node != self_id => {
                by_node.entry(node).or_default().push(region.region_id)
            }
            _ => unrouted.push(region.region_id),
        }
    }
    (by_node, unrouted)
}

/// Forward a client write's remote buckets with one request per primary
/// node rather than one per region.
///
/// Per-region forwarding made a client batch cost O(regions) requests: at 32
/// regions, ~30 forwards of ~30 points each, and six saturated nodes managed
/// 21k points/s. Grouping bounds it at N-1 requests. It adds no delay --
/// these are the pieces of one client write, sent at once, in parallel.
///
/// Each part keeps the single-region semantics: a stale epoch is retried
/// through [`forward_shard_write_to_region`] (which reloads the region), a
/// node without the batch endpoint (older build, mid-roll) gets per-region
/// forwards, and capacity rejections come back as `ClusterUnavailable`.
pub async fn forward_shard_writes_by_node(
    ctx: &ShardRoutingContext,
    db: &str,
    rp: &str,
    precision: Option<&str>,
    forward: &HashMap<u64, Vec<Point>>,
) -> Vec<(u64, Result<(), HyperbytedbError>)> {
    use crate::application::line_protocol::encode_points_to_line_protocol;
    use crate::domain::database::Precision;
    use crate::domain::sharding::ShardWriteRequest;

    let mut results: Vec<(u64, Result<(), HyperbytedbError>)> = Vec::new();
    // Regions that go through the per-region path instead.
    let mut single: Vec<u64> = Vec::new();

    let regions: Vec<ShardRegion> = match ctx.shard_map.snapshot().await {
        Ok(map) => {
            let mut found = Vec::with_capacity(forward.len());
            for id in forward.keys() {
                match region_by_id(&map, *id) {
                    Some(r) => found.push(r),
                    None => single.push(*id),
                }
            }
            found
        }
        Err(_) => {
            single.extend(forward.keys().copied());
            Vec::new()
        }
    };

    let (by_node, unrouted, addrs) = {
        let membership = ctx.membership.read().await;
        let (by_node, unrouted) = group_forwards_by_primary(&regions, ctx.node_id, &membership);
        let addrs: HashMap<u64, String> = by_node
            .keys()
            .filter_map(|n| peer_addr(&membership, *n).map(|a| (*n, a)))
            .collect();
        (by_node, unrouted, addrs)
    };
    single.extend(unrouted);

    let precision_val = Precision::from_str_opt(precision);
    let timeout = Duration::from_millis(ctx.config.scatter_peer_timeout_ms.max(1));
    let region_epochs: HashMap<u64, ShardEpoch> =
        regions.iter().map(|r| (r.region_id, r.epoch)).collect();

    let mut sends = Vec::new();
    for (node, region_ids) in by_node {
        let Some(addr) = addrs.get(&node).cloned() else {
            single.extend(region_ids);
            continue;
        };
        let mut parts = Vec::with_capacity(region_ids.len());
        for id in &region_ids {
            let Some(points) = forward.get(id) else {
                continue;
            };
            let encoded = if ctx.config.binary_points_wire {
                crate::application::line_protocol::encode_points_binary(points)
            } else {
                encode_points_to_line_protocol(points, precision_val)
            };
            match encoded {
                Ok(body) => parts.push(ShardWriteRequest {
                    db: db.to_string(),
                    rp: rp.to_string(),
                    precision: precision.map(str::to_string),
                    epoch: region_epochs.get(id).copied().unwrap_or_default(),
                    region_id: *id,
                    body,
                }),
                Err(e) => results.push((*id, Err(e))),
            }
        }
        let sent: Vec<u64> = parts.iter().map(|p| p.region_id).collect();
        let rpc = ctx.peer_rpc.clone();
        let coalescer = ctx.forward_coalescer.clone();
        let coalesce = ctx.config.forward_coalesce;
        let span = tracing::debug_span!(
            target: crate::telemetry::TARGET,
            "forward",
            node,
            regions = sent.len()
        );
        sends.push(tracing::Instrument::instrument(
            async move {
                let outcome = if coalesce {
                    coalescer.send(&rpc, &addr, timeout, parts).await
                } else {
                    crate::application::forward_coalescer::send_direct(
                        rpc.as_ref(),
                        &addr,
                        timeout,
                        parts,
                    )
                    .await
                };
                (node, sent, outcome)
            },
            span,
        ));
    }
    counter!("hyperbytedb_shard_forward_batches_total").increment(sends.len() as u64);
    metrics::histogram!("hyperbytedb_shard_forward_nodes_per_write").record(sends.len() as f64);

    for (node, region_ids, outcome) in futures::future::join_all(sends).await {
        use crate::application::forward_coalescer::NodeSendOutcome;
        let parsed = match outcome {
            NodeSendOutcome::Results(results) => results,
            NodeSendOutcome::Unsupported => {
                // Older build without the batch endpoint.
                single.extend(region_ids);
                continue;
            }
            NodeSendOutcome::Capacity => {
                for id in region_ids {
                    results.push((
                        id,
                        Err(HyperbytedbError::ClusterUnavailable(format!(
                            "node {node} is at write capacity"
                        ))),
                    ));
                }
                continue;
            }
            NodeSendOutcome::Failed(msg) => {
                for id in region_ids {
                    results.push((
                        id,
                        Err(HyperbytedbError::PeerUnreachable(format!(
                            "forward batch to node {node} failed: {msg}"
                        ))),
                    ));
                }
                continue;
            }
        };
        for part in parsed {
            match part_outcome(node, &part) {
                PartOutcome::Done(Err(HyperbytedbError::PartialWrite { reason, .. })) => {
                    let points = forward.get(&part.region_id).map_or(0, Vec::len);
                    results.push((part.region_id, Err(refused(&reason, points))));
                }
                PartOutcome::Done(r) => results.push((part.region_id, r)),
                PartOutcome::Retry => {
                    if let Some(points) = forward.get(&part.region_id)
                        && let Some(p) = points.first()
                    {
                        ctx.location_cache
                            .invalidate_measurement(&MeasurementKey::new(db, rp, &p.measurement));
                    }
                    single.push(part.region_id);
                }
            }
        }
    }

    // Everything the batch path could not take, one region at a time.
    let singles = single.into_iter().filter_map(|id| {
        forward.get(&id).map(|points| async move {
            (
                id,
                forward_shard_write_to_region(ctx, db, rp, precision, points).await,
            )
        })
    });
    use futures::StreamExt;
    let mut rest: Vec<(u64, Result<(), HyperbytedbError>)> = futures::stream::iter(singles)
        .buffer_unordered(32)
        .collect()
        .await;
    results.append(&mut rest);
    results
}

/// A primary's refusal of a forwarded part of `points` points, as a partial
/// write. The primary's message may come as `{"error": "..."}`. When it is
/// itself a partial write (`partial write: <reason> dropped=N`, the rest of
/// the part written) its reason and count are kept; any other refusal (a
/// cardinality limit) dropped the whole part.
pub(crate) fn refused(message: &str, points: usize) -> HyperbytedbError {
    let message = serde_json::from_str::<serde_json::Value>(message)
        .ok()
        .and_then(|v| v.get("error").and_then(|e| e.as_str()).map(str::to_owned))
        .unwrap_or_else(|| message.trim().to_owned());
    if let Some(inner) = message.strip_prefix("partial write: ")
        && let Some((reason, n)) = inner.rsplit_once(" dropped=")
        && let Ok(dropped) = n.parse()
    {
        return HyperbytedbError::PartialWrite {
            reason: reason.to_owned(),
            dropped,
        };
    }
    HyperbytedbError::PartialWrite {
        reason: message,
        dropped: points,
    }
}

/// What to do with one part of a batch response.
#[derive(Debug)]
pub(crate) enum PartOutcome {
    Done(Result<(), HyperbytedbError>),
    /// Stale epoch or not the primary any more: resend through the
    /// single-region path, which reloads the region first.
    Retry,
}

pub(crate) fn part_outcome(
    node: u64,
    part: &crate::domain::sharding::ShardWritePartResult,
) -> PartOutcome {
    match part.status {
        200..=299 => PartOutcome::Done(Ok(())),
        409 => PartOutcome::Retry,
        429 | 503 => PartOutcome::Done(Err(HyperbytedbError::ClusterUnavailable(format!(
            "region {} primary {node} is at write capacity",
            part.region_id
        )))),
        // The primary refused the points (a field type conflict, a
        // cardinality limit): a partial write, not a node to retry. The
        // caller sets how many points that was.
        400 | 422 => PartOutcome::Done(Err(HyperbytedbError::PartialWrite {
            reason: part.error.clone().unwrap_or_default(),
            dropped: 0,
        })),
        s => PartOutcome::Done(Err(HyperbytedbError::PeerUnreachable(format!(
            "forward write for region {} to node {node} failed: {s} {}",
            part.region_id,
            part.error.as_deref().unwrap_or("")
        )))),
    }
}

pub async fn forward_shard_write_to_region(
    ctx: &ShardRoutingContext,
    db: &str,
    rp: &str,
    precision: Option<&str>,
    points: &[Point],
) -> Result<(), HyperbytedbError> {
    match try_forward_shard_write_to_region(ctx, db, rp, precision, points).await {
        Err(HyperbytedbError::StaleShardEpoch { region_id }) => {
            let meas = points
                .first()
                .map(|p| p.measurement.as_str())
                .ok_or_else(|| HyperbytedbError::ShardMap("empty forward batch".into()))?;
            reload_region(ctx, db, rp, meas, region_id).await?;
            try_forward_shard_write_to_region(ctx, db, rp, precision, points)
                .await
                .map_err(|e| match e {
                    HyperbytedbError::StaleShardEpoch { .. } => {
                        HyperbytedbError::StaleShardEpoch { region_id }
                    }
                    other => other,
                })
        }
        other => other,
    }
}

async fn try_forward_shard_write_to_region(
    ctx: &ShardRoutingContext,
    db: &str,
    rp: &str,
    precision: Option<&str>,
    points: &[Point],
) -> Result<(), HyperbytedbError> {
    use crate::application::line_protocol::encode_points_to_line_protocol;
    use crate::domain::database::Precision;

    if points.is_empty() {
        return Ok(());
    }
    let point_count = points.len();

    let sid = series_id_for_point(&points[0]);
    let map = ctx.shard_map.snapshot().await?;
    let meas = &points[0].measurement;
    let region = ctx
        .location_cache
        .locate(&map, db, rp, meas, sid)
        .ok_or_else(|| HyperbytedbError::ShardMap("region missing for forward".into()))?
        .clone();

    if !ctx
        .location_cache
        .check_epoch(&map, db, rp, meas, sid, region.epoch)
    {
        ctx.location_cache
            .invalidate_measurement(&MeasurementKey::new(db, rp, meas));
        return Err(HyperbytedbError::StaleShardEpoch {
            region_id: region.region_id,
        });
    }

    let precision_val = Precision::from_str_opt(precision);
    let body = encode_points_to_line_protocol(points, precision_val)?;
    let epoch_json = serde_json::to_string(&region.epoch)
        .map_err(|e| HyperbytedbError::Internal(e.to_string().into()))?;

    let region_id = region.region_id;
    let meas_owned = meas.clone();
    let db_owned = db.to_string();
    let rp_owned = rp.to_string();
    let precision_owned = precision.map(|s| s.to_string());
    let epoch_header = epoch_json.clone();

    scatter_to_region_peers(
        ctx,
        &region,
        RegionTargetRole::Write,
        ScatterKind::Write,
        |peer_id, addr, timeout| {
            let body = body.clone();
            let addr = addr.to_string();
            let db = db_owned.clone();
            let rp = rp_owned.clone();
            let meas = meas_owned.clone();
            let precision = precision_owned.clone();
            let epoch_header = epoch_header.clone();
            async move {
                use crate::domain::cluster::peer_rpc::{PeerRpcError, ShardWriteTarget};
                let target = ShardWriteTarget {
                    db: db.clone(),
                    rp: rp.clone(),
                    region_id,
                    epoch_json: epoch_header,
                    precision,
                };
                match ctx
                    .peer_rpc
                    .shard_write(&addr, &target, body.into(), timeout)
                    .await
                {
                    Ok(()) => Ok(()),
                    Err(PeerRpcError::Status { code: 409, .. }) => {
                        ctx.location_cache
                            .invalidate_measurement(&MeasurementKey::new(&db, &rp, &meas));
                        Err(HyperbytedbError::StaleShardEpoch { region_id })
                    }
                    // The primary is shedding load: say so, as a retryable 503,
                    // rather than a 502 the client counts as a hard failure.
                    Err(PeerRpcError::Status {
                        code: 503 | 429, ..
                    }) => Err(HyperbytedbError::ClusterUnavailable(format!(
                        "region {region_id} primary {peer_id} is at write capacity"
                    ))),
                    Err(PeerRpcError::Status {
                        code: 400 | 422,
                        body,
                    }) => Err(refused(&body, point_count)),
                    Err(PeerRpcError::Status { code, .. }) => {
                        Err(HyperbytedbError::PeerUnreachable(format!(
                            "forward write to peer {peer_id} failed: {code}"
                        )))
                    }
                    Err(PeerRpcError::Unreachable(e)) => Err(HyperbytedbError::PeerUnreachable(e)),
                }
            }
        },
    )
    .await
}

pub async fn region_replication_targets(
    ctx: &ShardRoutingContext,
    region: &ShardRegion,
) -> Vec<u64> {
    let membership = ctx.membership.read().await;
    region_replication_peers(region, ctx.node_id, &membership)
}

/// Propose `op` to the Raft leader at `leader_addr`.
pub async fn propose_shard_map_op_via_raft(
    rpc: &dyn crate::ports::peer_rpc::PeerRpc,
    leader_addr: &str,
    op: ShardMapOp,
) -> Result<ClusterResponse, HyperbytedbError> {
    use crate::domain::cluster::peer_rpc::PeerRpcError;
    let req = ClusterRequest::ShardMapMutation(Box::new(op));
    rpc.raft_client_write(leader_addr, &req, Duration::from_secs(5))
        .await
        .map_err(|e| match e {
            PeerRpcError::Status { code, .. } => {
                HyperbytedbError::ShardMap(format!("raft client_write failed: {code}").into())
            }
            PeerRpcError::Unreachable(e) => HyperbytedbError::PeerUnreachable(e),
        })
}

/// Per-region outcome counts for one sharded delete fan-out.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShardDeleteOutcome {
    /// Regions whose primary applied the delete locally.
    pub applied: usize,
    /// Regions skipped because their primary was inactive or unknown.
    pub skipped: usize,
    /// Regions whose primary rejected or failed the delete RPC.
    pub failed: usize,
}

impl ShardDeleteOutcome {
    pub fn fully_applied(&self) -> bool {
        self.skipped == 0 && self.failed == 0
    }
}

pub async fn scatter_delete_to_regions(
    ctx: &ShardRoutingContext,
    metadata: &dyn MetadataPort,
    local: Option<crate::application::predicate_sql::LocalRows<'_>>,
    db: &str,
    rp: &str,
    measurement: &str,
    predicate: &str,
) -> Result<ShardDeleteOutcome, HyperbytedbError> {
    use crate::domain::sharding::ShardDeleteRequest;

    let map = ctx.shard_map.snapshot().await?;
    let Some(space) = map.space(db, rp, measurement) else {
        return Ok(ShardDeleteOutcome::default());
    };

    let mut outcome = ShardDeleteOutcome::default();
    // One delete removes the rows of every local region.
    let mut deleted_locally = false;
    // Likewise on a peer: it deletes from its whole table, so each primary
    // gets one request however many regions it leads.
    let mut deleted_on: HashSet<u64> = HashSet::new();
    // The peer first waits for its WAL to flush, then runs the mutation.
    let peer_timeout = Duration::from_millis(ctx.config.scatter_peer_timeout_ms.max(1));
    let timeout = crate::application::predicate_sql::DELETE_FLUSH_WAIT + peer_timeout;

    for region in &space.regions {
        if region.primary == ctx.node_id {
            if !predicate.is_empty() && !deleted_locally {
                match local {
                    Some(local) => {
                        crate::application::predicate_sql::delete_rows(
                            local.wal,
                            local.sink,
                            db,
                            rp,
                            measurement,
                            predicate,
                        )
                        .await?;
                    }
                    None => {
                        metadata
                            .store_tombstone(db, rp, measurement, predicate)
                            .await?;
                    }
                }
                deleted_locally = true;
            }
            metadata
                .delete_series_matching(db, rp, Some(measurement), predicate)
                .await?;
            counter!("hyperbytedb_shard_delete_applied_total").increment(1);
            outcome.applied += 1;
            continue;
        }
        if deleted_on.contains(&region.primary) {
            counter!("hyperbytedb_shard_delete_applied_total").increment(1);
            outcome.applied += 1;
            continue;
        }

        let membership = ctx.membership.read().await;
        if !is_serving_node(&membership, region.primary) {
            tracing::warn!(
                region_id = region.region_id,
                primary = region.primary,
                "shard delete skipped: region primary not active"
            );
            outcome.skipped += 1;
            counter!("hyperbytedb_shard_delete_skipped_total").increment(1);
            continue;
        }
        let Some(addr) = peer_addr(&membership, region.primary) else {
            tracing::warn!(
                region_id = region.region_id,
                "shard delete skipped: unknown primary address"
            );
            outcome.skipped += 1;
            counter!("hyperbytedb_shard_delete_skipped_total").increment(1);
            continue;
        };
        drop(membership);

        let req = ShardDeleteRequest {
            db: db.to_string(),
            rp: rp.to_string(),
            measurement: measurement.to_string(),
            epoch: region.epoch,
            region_id: region.region_id,
            predicate: if predicate.is_empty() {
                None
            } else {
                Some(predicate.to_string())
            },
        };
        use crate::domain::cluster::peer_rpc::PeerRpcError;
        match ctx.peer_rpc.shard_delete(&addr, &req, timeout).await {
            Err(PeerRpcError::Status { code: 409, .. }) => {
                refresh_location_cache(ctx).await?;
                outcome.failed += 1;
                counter!("hyperbytedb_shard_delete_failures_total", "reason" => "stale_epoch")
                    .increment(1);
                tracing::warn!(
                    region_id = region.region_id,
                    "shard delete stale epoch; retry on next request"
                );
            }
            Err(PeerRpcError::Status { code, .. }) => {
                outcome.failed += 1;
                counter!("hyperbytedb_shard_delete_failures_total", "reason" => "http_status")
                    .increment(1);
                tracing::warn!(
                    status = code,
                    region_id = region.region_id,
                    "shard delete scatter failed for region"
                );
            }
            Err(e @ PeerRpcError::Unreachable(_)) => {
                outcome.failed += 1;
                counter!("hyperbytedb_shard_delete_failures_total", "reason" => "transport")
                    .increment(1);
                tracing::warn!(
                    error = %e,
                    region_id = region.region_id,
                    "shard delete scatter failed for region"
                );
            }
            Ok(()) => {
                deleted_on.insert(region.primary);
                outcome.applied += 1;
            }
        }
    }

    // Partial deletes are otherwise invisible: every caller currently drops
    // this result, so surface degraded fan-outs loudly.
    if !outcome.fully_applied() {
        tracing::warn!(
            db = %db,
            rp = %rp,
            measurement = %measurement,
            applied = outcome.applied,
            skipped = outcome.skipped,
            failed = outcome.failed,
            "sharded delete completed partially across regions"
        );
        return Err(HyperbytedbError::ShardMap(
            format!(
                "sharded delete incomplete: applied={} skipped={} failed={}",
                outcome.applied, outcome.skipped, outcome.failed
            )
            .into(),
        ));
    }
    Ok(outcome)
}

// Real TCP listeners (or a second runtime): not under `cfg(madsim)`.
#[cfg(all(test, not(madsim)))]
mod scatter_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Router;
    use axum::http::StatusCode;
    use axum::routing::post;
    use tokio::task::JoinHandle;

    use crate::adapters::cluster::peer_client::PeerClient;
    use crate::adapters::cluster::replication_log::ReplicationLog;
    use crate::adapters::sharding::rocksdb_shard_map::RocksDbShardMap;
    use crate::application::shard_peer_resolution::{RegionTargetRole, ScatterKind};
    use crate::config::ShardingConfig;
    use crate::domain::cluster::membership::{
        ClusterMembership, NodeInfo, NodeState, SharedMembership, new_shared,
    };
    use crate::domain::sharding::{ShardEpoch, ShardRegion};
    use crate::error::HyperbytedbError;

    use super::*;

    fn node(id: u64, addr: &str, state: NodeState) -> NodeInfo {
        NodeInfo {
            node_id: id,
            addr: addr.to_string(),
            state,
            joined_at: 0,
            last_heartbeat: 0,
            needs_sync: false,
            consecutive_misses: 0,
        }
    }

    async fn spawn_mock_peer(status: StatusCode, body: &'static str) -> (String, JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let app = Router::new().route(
            "/internal/shard/query",
            post(move || async move { (status, body) }),
        );
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        (addr, handle)
    }

    async fn spawn_counting_peer(
        counter: Arc<AtomicUsize>,
        status: StatusCode,
    ) -> (String, JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let app = Router::new().route(
            "/internal/shard/query",
            post(move || {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    (status, "fail")
                }
            }),
        );
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        (addr, handle)
    }

    fn test_ctx(
        membership: SharedMembership,
        config: ShardingConfig,
        node_id: u64,
    ) -> ShardRoutingContext {
        let repl_dir = tempfile::tempdir().unwrap();
        let repl_log = Arc::new(ReplicationLog::open(repl_dir.path()).unwrap());
        let peer_client = Arc::new(PeerClient::new(
            node_id,
            "127.0.0.1:9".into(),
            membership,
            repl_log,
            1,
            1024,
            1,
            1024,
            Default::default(),
        ));
        let map_dir = tempfile::tempdir().unwrap();
        let shard_map = Arc::new(RocksDbShardMap::open(map_dir.path(), true).unwrap());
        ShardRoutingContext {
            shard_map,
            location_cache: Arc::new(ShardLocationCache::new()),
            config,
            node_id,
            peer_rpc: Arc::new(crate::adapters::cluster::http_peer_rpc::HttpPeerRpc::new(
                peer_client.clone(),
            )),
            membership: peer_client.membership().clone(),
            region_write_stats: Arc::new(RegionWriteStats::new()),
            forward_coalescer: Default::default(),
            runtime_settings: Default::default(),
            applied: peer_client,
        }
    }

    fn sample_region() -> ShardRegion {
        ShardRegion {
            region_id: 1,
            start: 0,
            end: u64::MAX,
            epoch: ShardEpoch::default(),
            peers: vec![1, 2],
            primary: 1,
            last_split_at: 0,
            transfer_verified: None,
            transfer_first_seen: None,
            state: Default::default(),
            staged_from: None,
            staging_peers: Vec::new(),
        }
    }

    /// Wiring: a multi-region write whose regions share a primary reaches it
    /// as ONE batch request, and the per-region endpoint is never hit. The
    /// fake primary refuses per-region writes, so a silent fallback fails.
    #[tokio::test]
    async fn regions_sharing_a_primary_are_forwarded_as_one_batch() {
        use crate::domain::point::{FieldValue, Point};
        use crate::domain::sharding::{
            ShardWriteBatch, ShardWriteBatchResponse, ShardWritePartResult,
        };

        let batches = Arc::new(AtomicUsize::new(0));
        let singles = Arc::new(AtomicUsize::new(0));
        let text_parts = Arc::new(AtomicUsize::new(0));
        let (b, s1, tp) = (batches.clone(), singles.clone(), text_parts.clone());
        let app = Router::new()
            .route(
                "/internal/shard/write-batch",
                post(move |body: axum::body::Bytes| {
                    let b = b.clone();
                    let tp = tp.clone();
                    async move {
                        b.fetch_add(1, Ordering::SeqCst);
                        let batch: ShardWriteBatch = bincode::deserialize(&body).unwrap();
                        let text = batch
                            .parts
                            .iter()
                            .filter(|p| {
                                !crate::application::line_protocol::is_binary_points(&p.body)
                            })
                            .count();
                        tp.fetch_add(text, Ordering::SeqCst);
                        axum::Json(ShardWriteBatchResponse {
                            results: batch
                                .parts
                                .iter()
                                .map(|p| ShardWritePartResult {
                                    region_id: p.region_id,
                                    status: 204,
                                    error: None,
                                })
                                .collect(),
                        })
                    }
                }),
            )
            .route(
                "/internal/shard/write",
                post(move || {
                    let s1 = s1.clone();
                    async move {
                        s1.fetch_add(1, Ordering::SeqCst);
                        StatusCode::INTERNAL_SERVER_ERROR
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let h = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let membership = membership_with(&[(1, "127.0.0.1:9"), (2, &addr)]);
        let ctx = test_ctx(membership, ShardingConfig::default(), 1);
        let mut forward = HashMap::new();
        for id in 1..=3u64 {
            let meas = format!("m{id}");
            let mut region = sample_region();
            region.region_id = id;
            region.primary = 2;
            region.peers = vec![2, 3];
            ctx.shard_map
                .apply_op(ShardMapOp::BootstrapMeasurement {
                    key: MeasurementKey::new("db", "rp", &meas),
                    region,
                })
                .await
                .unwrap();
            forward.insert(
                id,
                vec![Point {
                    measurement: meas,
                    tags: Default::default(),
                    fields: [("v".to_string(), FieldValue::Float(1.0))].into(),
                    timestamp: 1,
                    series_id_cache: Default::default(),
                }],
            );
        }

        let results = forward_shard_writes_by_node(&ctx, "db", "rp", None, &forward).await;
        assert_eq!(results.len(), 3);
        assert!(results.iter().all(|(_, r)| r.is_ok()), "{results:?}");
        assert_eq!(
            batches.load(Ordering::SeqCst),
            1,
            "one request for the node"
        );
        assert_eq!(singles.load(Ordering::SeqCst), 0, "no per-region fallback");
        assert_eq!(
            text_parts.load(Ordering::SeqCst),
            0,
            "parts must travel as binary frames, not line protocol"
        );
        h.abort();
    }

    fn membership_with(addrs: &[(u64, &str)]) -> SharedMembership {
        let mut m = ClusterMembership::new();
        for (id, addr) in addrs {
            m.add_node(node(*id, addr, NodeState::Active));
        }
        new_shared(m)
    }

    /// A peer deletes a DELETE's rows from its whole table, after waiting
    /// for its WAL to flush (up to 15 s), so: one request per primary, not
    /// per region, and a timeout that covers the wait. Each region used to
    /// get its own request on the 5 s peer timeout: the coordinator reported
    /// a failed delete that the peer then carried out.
    #[tokio::test]
    async fn a_delete_reaches_each_primary_once_and_waits_for_it() {
        use crate::domain::sharding::{MeasurementKey, ShardMapOp};
        let hits = Arc::new(AtomicUsize::new(0));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let h = {
            let hits = hits.clone();
            let app = Router::new().route(
                "/internal/shard/delete",
                post(move || {
                    let hits = hits.clone();
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        // Longer than the peer timeout, as a WAL flush wait is.
                        tokio::time::sleep(Duration::from_millis(400)).await;
                        StatusCode::OK
                    }
                }),
            );
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() })
        };
        let config = ShardingConfig {
            scatter_peer_timeout_ms: 100,
            ..Default::default()
        };
        let ctx = test_ctx(membership_with(&[(2, &addr)]), config, 1);
        let key = MeasurementKey::new("db", "autogen", "cpu");
        let region = |id: u64, start: u64, end: u64| ShardRegion {
            region_id: id,
            start,
            end,
            peers: vec![2],
            primary: 2,
            ..sample_region()
        };
        ctx.shard_map
            .apply_op(ShardMapOp::BootstrapMeasurementPresplit {
                key,
                regions: vec![region(1, 0, 1 << 63), region(2, 1 << 63, u64::MAX)],
            })
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let metadata =
            crate::adapters::metadata::rocksdb_meta::RocksDbMetadata::open(dir.path()).unwrap();

        let outcome = scatter_delete_to_regions(
            &ctx,
            &metadata,
            None,
            "db",
            "autogen",
            "cpu",
            "`series_id` = 1",
        )
        .await
        .expect("the delete completes");
        assert_eq!(hits.load(Ordering::SeqCst), 1, "one request per primary");
        assert_eq!(outcome.applied, 2);
        h.abort();
    }

    #[tokio::test]
    async fn scatter_invokes_callback_with_peer_addrs() {
        let (addr1, h1) = spawn_mock_peer(StatusCode::INTERNAL_SERVER_ERROR, "fail").await;
        let (addr2, h2) = spawn_mock_peer(StatusCode::OK, "ok").await;
        let membership = membership_with(&[(1, &addr1), (2, &addr2)]);
        let config = ShardingConfig {
            scatter_max_peer_attempts: 3,
            ..Default::default()
        };
        let ctx = test_ctx(membership, config, 99);
        let region = sample_region();

        let mut attempts = Vec::new();
        let result = scatter_to_region_peers(
            &ctx,
            &region,
            RegionTargetRole::Read,
            ScatterKind::Query,
            |peer_id, addr, _timeout| {
                attempts.push((peer_id, addr.to_string()));
                async move {
                    if peer_id == 1 {
                        Err(HyperbytedbError::PeerUnreachable("down".into()))
                    } else {
                        Ok("success")
                    }
                }
            },
        )
        .await;

        assert_eq!(result.unwrap(), "success");
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[0].0, 1);
        assert_eq!(attempts[1].0, 2);
        h1.abort();
        h2.abort();
    }

    /// A region query gets the query budget; metadata and forwards keep the
    /// short peer timeout.
    #[tokio::test]
    async fn region_queries_get_the_query_timeout() {
        let (addr, h) = spawn_mock_peer(StatusCode::OK, "ok").await;
        let config = ShardingConfig {
            scatter_peer_timeout_ms: 5_000,
            scatter_query_timeout_ms: 30_000,
            ..Default::default()
        };
        let ctx = test_ctx(membership_with(&[(1, &addr)]), config, 99);
        let region = sample_region();
        for (kind, want) in [
            (ScatterKind::Query, 30_000),
            (ScatterKind::Metadata, 5_000),
            (ScatterKind::Write, 5_000),
        ] {
            let got = scatter_to_region_peers(
                &ctx,
                &region,
                RegionTargetRole::Read,
                kind,
                |_, _, t| async move { Ok::<_, HyperbytedbError>(t) },
            )
            .await
            .unwrap();
            assert_eq!(got, Duration::from_millis(want), "{kind:?}");
        }
        h.abort();
    }

    #[tokio::test]
    async fn scatter_stale_epoch_aborts_without_retry() {
        let (addr1, h1) = spawn_mock_peer(StatusCode::CONFLICT, "stale").await;
        let (addr2, h2) = spawn_mock_peer(StatusCode::OK, "ok").await;
        let membership = membership_with(&[(1, &addr1), (2, &addr2)]);
        let ctx = test_ctx(membership, ShardingConfig::default(), 99);
        let region = sample_region();

        let err = scatter_to_region_peers(
            &ctx,
            &region,
            RegionTargetRole::Read,
            ScatterKind::Query,
            |peer_id, _addr, _timeout| async move {
                if peer_id == 1 {
                    Err(HyperbytedbError::StaleShardEpoch { region_id: 1 })
                } else {
                    Ok("should not reach")
                }
            },
        )
        .await
        .unwrap_err();

        assert!(matches!(
            err,
            HyperbytedbError::StaleShardEpoch { region_id: 1 }
        ));
        h1.abort();
        h2.abort();
    }

    #[tokio::test]
    async fn scatter_all_peers_fail() {
        let (addr1, h1) = spawn_mock_peer(StatusCode::INTERNAL_SERVER_ERROR, "fail").await;
        let (addr2, h2) = spawn_mock_peer(StatusCode::INTERNAL_SERVER_ERROR, "fail").await;
        let membership = membership_with(&[(1, &addr1), (2, &addr2)]);
        let ctx = test_ctx(membership, ShardingConfig::default(), 99);
        let region = sample_region();

        let err = scatter_to_region_peers(
            &ctx,
            &region,
            RegionTargetRole::Read,
            ScatterKind::Query,
            |_peer_id, _addr, _timeout| async {
                Err::<&str, _>(HyperbytedbError::PeerUnreachable("down".into()))
            },
        )
        .await
        .unwrap_err();

        assert!(matches!(err, HyperbytedbError::PeerUnreachable(_)));
        h1.abort();
        h2.abort();
    }

    #[tokio::test]
    async fn scatter_respects_max_attempts() {
        let counter = Arc::new(AtomicUsize::new(0));
        let (addr1, h1) =
            spawn_counting_peer(counter.clone(), StatusCode::INTERNAL_SERVER_ERROR).await;
        let (addr2, h2) =
            spawn_counting_peer(counter.clone(), StatusCode::INTERNAL_SERVER_ERROR).await;
        let (addr3, h3) =
            spawn_counting_peer(counter.clone(), StatusCode::INTERNAL_SERVER_ERROR).await;
        let membership = membership_with(&[(1, &addr1), (2, &addr2), (3, &addr3)]);
        let config = ShardingConfig {
            scatter_max_peer_attempts: 2,
            ..Default::default()
        };
        let mut region = sample_region();
        region.peers = vec![1, 2, 3];
        let ctx = test_ctx(membership, config, 99);
        let attempts = counter.clone();

        let _: Result<(), _> = scatter_to_region_peers(
            &ctx,
            &region,
            RegionTargetRole::Read,
            ScatterKind::Query,
            move |_peer_id, _addr, _timeout| {
                let attempts = attempts.clone();
                async move {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    Err(HyperbytedbError::PeerUnreachable("down".into()))
                }
            },
        )
        .await;

        assert_eq!(counter.load(Ordering::SeqCst), 2);
        h1.abort();
        h2.abort();
        h3.abort();
    }

    /// By default a new measurement is one region, which splits as it grows:
    /// pre-splitting gave a 30-row measurement ~10 regions, and every query
    /// on it waited for the slowest of them (UAT).
    #[tokio::test]
    async fn a_new_measurement_starts_as_one_region_by_default() {
        let membership =
            membership_with(&[(1, "127.0.0.1:1"), (2, "127.0.0.1:2"), (3, "127.0.0.1:3")]);
        let ctx = test_ctx(membership, ShardingConfig::default(), 1);
        let op = build_bootstrap_op(&ctx, "db", "autogen", "cpu")
            .await
            .unwrap();
        assert!(
            matches!(op, ShardMapOp::BootstrapMeasurement { .. }),
            "expected one region, got {op:?}"
        );
    }

    #[tokio::test]
    async fn a_new_measurement_is_presplit_when_configured() {
        // Three members, two regions per node: the bootstrap op itself
        // carries every region, already spread, so the first writes never
        // pile onto one node (n3 at N=12: one node led 17 of 25 regions and
        // OOMed).
        let membership =
            membership_with(&[(1, "127.0.0.1:1"), (2, "127.0.0.1:2"), (3, "127.0.0.1:3")]);
        let ctx = test_ctx(
            membership,
            ShardingConfig {
                bootstrap_regions_per_node: 2,
                ..ShardingConfig::default()
            },
            1,
        );
        let op = build_bootstrap_op(&ctx, "db", "autogen", "cpu")
            .await
            .unwrap();
        let ShardMapOp::BootstrapMeasurementPresplit { regions, .. } = &op else {
            panic!("expected a presplit bootstrap, got {op:?}");
        };
        assert_eq!(regions.len(), 6, "2 regions per node");
        let primaries: std::collections::HashSet<u64> = regions.iter().map(|r| r.primary).collect();
        assert_eq!(primaries.len(), 3, "every node leads some");
        ctx.shard_map.apply_op(op).await.unwrap();
    }

    /// A node leaving the cluster gets no regions of a new measurement, even
    /// when it is the node building the bootstrap (on n3, the Raft leader).
    #[tokio::test]
    async fn a_departing_node_gets_no_regions_of_a_new_measurement() {
        let membership =
            membership_with(&[(1, "127.0.0.1:1"), (2, "127.0.0.1:2"), (3, "127.0.0.1:3")]);
        membership
            .write()
            .await
            .set_state(1, NodeState::Decommissioning);
        for regions_per_node in [2, 0] {
            let ctx = test_ctx(
                membership.clone(),
                ShardingConfig {
                    bootstrap_regions_per_node: regions_per_node,
                    ..ShardingConfig::default()
                },
                1,
            );
            let op = build_bootstrap_op(&ctx, "db", "autogen", "cpu")
                .await
                .unwrap();
            let regions = match &op {
                ShardMapOp::BootstrapMeasurementPresplit { regions, .. } => regions.clone(),
                ShardMapOp::BootstrapMeasurement { region, .. } => vec![region.clone()],
                other => panic!("expected a bootstrap op, got {other:?}"),
            };
            assert!(
                regions.iter().all(|r| !r.peers.contains(&1)),
                "regions_per_node={regions_per_node}: departing node 1 placed: {regions:?}"
            );
        }
    }

    #[tokio::test]
    async fn build_bootstrap_op_uses_next_region_id() {
        let membership = membership_with(&[(1, "127.0.0.1:1"), (2, "127.0.0.1:2")]);
        let ctx = test_ctx(
            membership,
            ShardingConfig {
                // Exercises the single-region bootstrap path.
                bootstrap_regions_per_node: 0,
                ..ShardingConfig::default()
            },
            1,
        );

        let op_a = build_bootstrap_op(&ctx, "db", "autogen", "cpu")
            .await
            .unwrap();
        let region_a_id = match &op_a {
            ShardMapOp::BootstrapMeasurement { region, .. } => region.region_id,
            _ => panic!("expected bootstrap op"),
        };
        assert_eq!(region_a_id, 1);
        ctx.shard_map.apply_op(op_a).await.unwrap();

        let op_b = build_bootstrap_op(&ctx, "db", "autogen", "mem")
            .await
            .unwrap();
        let region_b_id = match &op_b {
            ShardMapOp::BootstrapMeasurement { region, .. } => region.region_id,
            _ => panic!("expected bootstrap op"),
        };
        assert_eq!(region_b_id, 2);
        assert_ne!(region_a_id, region_b_id);

        match op_b {
            ShardMapOp::BootstrapMeasurement { region, .. } => {
                assert!(
                    region.last_split_at > 0,
                    "bootstrap must stamp last_split_at so cooldown is not vacuously elapsed"
                );
            }
            _ => unreachable!(),
        }
    }

    #[tokio::test]
    async fn bootstrap_placement_spreads_across_measurements() {
        // 4-node membership, RF=2: the old lowest-ID-first ordering put every
        // new measurement's primary on node 1. Hash-ordered placement must
        // distribute primaries across measurements while staying
        // deterministic for a given key.
        let membership = membership_with(&[
            (1, "127.0.0.1:1"),
            (2, "127.0.0.1:2"),
            (3, "127.0.0.1:3"),
            (4, "127.0.0.1:4"),
        ]);
        let ctx = test_ctx(
            membership,
            ShardingConfig {
                // Exercises the single-region bootstrap path.
                bootstrap_regions_per_node: 0,
                ..ShardingConfig::default()
            },
            99,
        );

        let mut primaries = std::collections::HashSet::new();
        for i in 0..16u32 {
            let meas = format!("m{i}");
            let op = build_bootstrap_op(&ctx, "db", "autogen", &meas)
                .await
                .unwrap();
            let ShardMapOp::BootstrapMeasurement { region, .. } = &op else {
                panic!("expected bootstrap op");
            };
            // Deterministic: same key always yields the same peer set.
            let op_again = build_bootstrap_op(&ctx, "db", "autogen", &meas)
                .await
                .unwrap();
            let ShardMapOp::BootstrapMeasurement { region: again, .. } = &op_again else {
                panic!("expected bootstrap op");
            };
            assert_eq!(
                region.peers, again.peers,
                "placement must be deterministic for {meas}"
            );
            primaries.insert(region.primary);
        }
        assert!(
            primaries.len() >= 3,
            "primaries must spread across nodes, got {primaries:?}"
        );
    }

    #[test]
    fn effective_rf_never_exceeds_membership() {
        assert_eq!(effective_replication_factor(3, 1), 1);
        assert_eq!(effective_replication_factor(3, 2), 2);
        assert_eq!(effective_replication_factor(2, 4), 2);
        assert_eq!(effective_replication_factor(0, 3), 1);
        assert_eq!(effective_replication_factor(3, 0), 0);
    }

    #[tokio::test]
    async fn bootstrap_n1_peers_are_self() {
        let membership = membership_with(&[(1, "127.0.0.1:1")]);
        let config = ShardingConfig {
            replication_factor: 3,
            ..Default::default()
        };
        let ctx = test_ctx(membership, config, 1);

        let op = build_bootstrap_op(&ctx, "db", "autogen", "cpu")
            .await
            .unwrap();
        let ShardMapOp::BootstrapMeasurement { region, .. } = op else {
            panic!("expected bootstrap op");
        };
        assert_eq!(region.peers, vec![1], "n=1 must own the region");
        assert_eq!(region.primary, 1);
    }

    #[test]
    fn bootstrap_placement_matches_the_shared_placement_function() {
        // A measurement's first region starts at 0, so bootstrap placement is
        // exactly target_placement(key, 0, members, rf). If these diverge, a
        // freshly bootstrapped region is immediately "misplaced" and the
        // scheduler moves it on the first tick.
        use crate::domain::sharding::placement::target_placement;
        use crate::domain::sharding::types::MeasurementKey;

        let key = MeasurementKey::new("db", "autogen", "cpu");
        let members: Vec<u64> = vec![1, 2, 3, 4, 5];
        let placed = target_placement(&key, 0, &members, 3);
        assert_eq!(placed.len(), 3);
        assert!(members.contains(&placed[0]));

        // Order-independent: membership enumeration order must not change it.
        let mut reversed = members.clone();
        reversed.reverse();
        assert_eq!(placed, target_placement(&key, 0, &reversed, 3));

        // Different measurements land on different subsets, which is why
        // bootstrap hashes at all.
        let other = MeasurementKey::new("db", "autogen", "mem");
        assert_ne!(placed, target_placement(&other, 0, &members, 3));
    }
}

#[cfg(test)]
mod forward_batch_tests {
    use super::{PartOutcome, group_forwards_by_primary, part_outcome, refused};
    use crate::domain::cluster::membership::{ClusterMembership, NodeInfo, NodeState};
    use crate::domain::sharding::{ShardEpoch, ShardRegion, ShardWritePartResult};
    use crate::error::HyperbytedbError;

    fn region(id: u64, primary: u64) -> ShardRegion {
        ShardRegion {
            region_id: id,
            start: id * 10,
            end: id * 10 + 10,
            epoch: ShardEpoch::default(),
            peers: vec![primary, primary % 6 + 1],
            primary,
            last_split_at: 0,
            transfer_verified: None,
            transfer_first_seen: None,
            state: Default::default(),
            staged_from: None,
            staging_peers: Vec::new(),
        }
    }

    fn membership(active: &[u64], down: &[u64]) -> ClusterMembership {
        let mut m = ClusterMembership::new();
        for (ids, state) in [(active, NodeState::Active), (down, NodeState::Disconnected)] {
            for &id in ids {
                m.add_node(NodeInfo {
                    node_id: id,
                    addr: format!("10.0.0.{id}:8086"),
                    state,
                    joined_at: 0,
                    last_heartbeat: 0,
                    needs_sync: false,
                    consecutive_misses: 0,
                });
            }
        }
        m
    }

    #[test]
    fn thirty_regions_become_one_request_per_primary_node() {
        // n3 at N=6: 32 regions meant ~30 forwards per client batch.
        let regions: Vec<ShardRegion> = (1..=30).map(|i| region(i, i % 5 + 2)).collect();
        let m = membership(&[1, 2, 3, 4, 5, 6], &[]);
        let (by_node, unrouted) = group_forwards_by_primary(&regions, 1, &m);
        assert_eq!(by_node.len(), 5, "one group per other node");
        assert_eq!(by_node.values().map(Vec::len).sum::<usize>(), 30);
        assert!(unrouted.is_empty());
    }

    #[test]
    fn a_region_whose_primary_is_down_goes_to_the_single_path() {
        let regions = vec![region(1, 2), region(2, 3)];
        let m = membership(&[1, 2], &[3]);
        let (by_node, unrouted) = group_forwards_by_primary(&regions, 1, &m);
        assert_eq!(by_node.get(&2).map(Vec::as_slice), Some(&[1u64][..]));
        assert_eq!(unrouted, vec![2]);
    }

    fn part(status: u16) -> ShardWritePartResult {
        ShardWritePartResult {
            region_id: 7,
            status,
            error: Some("x".into()),
        }
    }

    #[test]
    fn part_statuses_keep_single_region_semantics() {
        assert!(matches!(
            part_outcome(2, &part(204)),
            PartOutcome::Done(Ok(()))
        ));
        // Stale epoch / not primary: resend via the reloading single path.
        assert!(matches!(part_outcome(2, &part(409)), PartOutcome::Retry));
        assert!(matches!(
            part_outcome(2, &part(503)),
            PartOutcome::Done(Err(HyperbytedbError::ClusterUnavailable(_)))
        ));
        assert!(matches!(
            part_outcome(2, &part(500)),
            PartOutcome::Done(Err(HyperbytedbError::PeerUnreachable(_)))
        ));
    }

    /// A primary's message comes wrapped as `{"error": ...}`; a partial
    /// write keeps its own count, any other refusal drops the whole part.
    #[test]
    fn a_primary_refusal_reads_its_message_and_count() {
        let partial = serde_json::json!({
            "error": "partial write: field type conflict: input field \"v\" dropped=3"
        })
        .to_string();
        assert!(matches!(
            refused(&partial, 10),
            HyperbytedbError::PartialWrite { ref reason, dropped: 3 }
                if reason == "field type conflict: input field \"v\""
        ));
        let limit = serde_json::json!({"error": "cardinality limit exceeded"}).to_string();
        assert!(matches!(
            refused(&limit, 10),
            HyperbytedbError::PartialWrite { ref reason, dropped: 10 } if reason == "cardinality limit exceeded"
        ));
        assert!(matches!(
            refused("plain text", 4),
            HyperbytedbError::PartialWrite { dropped: 4, .. }
        ));
        // The primary refused the points: a partial write, not a node down.
        for status in [400, 422] {
            assert!(matches!(
                part_outcome(2, &part(status)),
                PartOutcome::Done(Err(HyperbytedbError::PartialWrite { .. }))
            ));
        }
    }
}

#[cfg(test)]
mod presplit_tests {
    use super::presplit_regions;
    use crate::domain::sharding::{MeasurementKey, ShardMap, ShardMapOp};
    use std::collections::BTreeMap;

    #[test]
    fn a_new_measurement_starts_split_and_evenly_placed() {
        let key = MeasurementKey::new("db", "autogen", "cpu");
        let regions = presplit_regions(&key, 100, 12, &[1, 2, 3, 4, 5, 6], 2, 7);
        assert_eq!(regions.len(), 12);
        assert_eq!(regions[0].start, 0);
        assert_eq!(regions.last().unwrap().end, u64::MAX);
        for w in regions.windows(2) {
            assert_eq!(w[0].end, w[1].start, "contiguous");
        }
        let mut primaries: BTreeMap<u64, usize> = BTreeMap::new();
        let mut copies: BTreeMap<u64, usize> = BTreeMap::new();
        for (i, r) in regions.iter().enumerate() {
            assert_eq!(r.region_id, 100 + i as u64);
            assert_eq!(r.peers.len(), 2);
            assert_eq!(r.primary, r.peers[0]);
            *primaries.entry(r.primary).or_default() += 1;
            for p in &r.peers {
                *copies.entry(*p).or_default() += 1;
            }
        }
        assert!(primaries.values().all(|&n| n == 2), "{primaries:?}");
        assert!(copies.values().all(|&n| n == 4), "{copies:?}");
    }

    #[test]
    fn the_presplit_op_creates_the_space_once() {
        let key = MeasurementKey::new("db", "autogen", "cpu");
        let regions = presplit_regions(&key, 1, 6, &[1, 2, 3], 2, 7);
        let mut map = ShardMap::default();
        crate::domain::sharding::ops::apply_shard_map_op(
            &mut map,
            ShardMapOp::BootstrapMeasurementPresplit {
                key: key.clone(),
                regions: regions.clone(),
            },
        )
        .unwrap();
        assert_eq!(map.spaces[&key].regions.len(), 6);
        assert_eq!(map.next_region_id, 7);
        assert!(
            crate::domain::sharding::ops::apply_shard_map_op(
                &mut map,
                ShardMapOp::BootstrapMeasurementPresplit { key, regions },
            )
            .is_err(),
            "a second bootstrap of the same space must be refused"
        );
        let other = MeasurementKey::new("db", "autogen", "mem");
        let clash = presplit_regions(&other, 3, 2, &[1, 2, 3], 2, 7);
        assert!(
            crate::domain::sharding::ops::apply_shard_map_op(
                &mut map,
                ShardMapOp::BootstrapMeasurementPresplit {
                    key: other,
                    regions: clash,
                },
            )
            .is_err(),
            "region ids already in use must be refused"
        );
    }
}
