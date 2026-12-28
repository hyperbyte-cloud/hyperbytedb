use figment::{
    Figment,
    providers::{Env, Format, Serialized, Toml},
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HyperbytedbConfig {
    pub server: ServerConfig,
    pub storage: StorageConfig,
    pub flush: FlushConfig,
    pub chdb: ChdbConfig,
    pub auth: AuthConfig,
    pub cardinality: CardinalityConfig,
    pub cluster: ClusterConfig,
    pub logging: LoggingConfig,
    pub statement_summary: StatementSummaryConfig,
    pub hinted_handoff: HintedHandoffConfig,
    pub rate_limit: RateLimitConfig,
    #[serde(default)]
    pub retention: RetentionConfig,
    #[serde(default)]
    pub disk: DiskConfig,
    #[serde(default)]
    pub sharding: ShardingConfig,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ShardingConfig {
    /// Master switch for automatic series_id range sharding (requires cluster).
    #[serde(default)]
    pub enabled: bool,
    /// Target replica count per shard region.
    #[serde(default = "default_sharding_replication_factor")]
    pub replication_factor: usize,
    /// Target series count per region before split consideration.
    #[serde(default = "default_region_split_series")]
    pub region_split_series: u64,
    /// Split when region series_count exceeds this (~1.5× target).
    #[serde(default = "default_region_max_series")]
    pub region_max_series: u64,
    /// Merge when both adjacent regions are below this.
    #[serde(default = "default_region_merge_series")]
    pub region_merge_series: u64,
    /// Cooldown between split and merge on the same region (seconds).
    #[serde(default = "default_split_merge_interval_secs")]
    pub split_merge_interval_secs: u64,
    /// Minimum seconds between series-driven splits on the same region.
    #[serde(default = "default_region_split_cooldown_secs")]
    pub region_split_cooldown_secs: u64,
    /// Max concurrent split/move/merge operators.
    #[serde(default = "default_schedule_limit")]
    pub schedule_limit: usize,
    /// Interval for region heartbeat reports to the Raft leader.
    #[serde(default = "default_shard_heartbeat_interval_secs")]
    pub heartbeat_interval_secs: u64,
    /// Load-based split QPS threshold; 0 = disabled.
    #[serde(default)]
    pub load_split_qps_threshold: u64,
    /// Timeout for synchronous bootstrap RPC to the Raft leader.
    #[serde(default = "default_shard_bootstrap_timeout_ms")]
    pub bootstrap_timeout_ms: u64,
    /// Hard cap on regions per measurement (safety guard against runaway splits).
    #[serde(default = "default_max_regions_per_measurement")]
    pub max_regions_per_measurement: usize,
    /// Minimum percentage of the best-known holder's per-region progress a
    /// candidate must show before a *planned* promotion will hand it primacy.
    ///
    /// Relative rather than absolute on purpose: heartbeats are sampled on an
    /// interval, so under continuous writes a healthy replica is always some
    /// thousands of series behind the last reported figure. A fixed allowance
    /// either blocks every promotion or permits every one depending on write
    /// rate; a percentage asks whether the replica is broadly keeping up.
    /// Emergency failover does not consult this — see
    /// `failover_watermark_safe`.
    #[serde(default = "default_promote_min_progress_pct")]
    pub promote_min_progress_pct: u64,
    /// Ceiling on bytes the mover pool holds in flight between its moves.
    ///
    /// `schedule_limit` bounds how many moves run at once; this bounds how much
    /// data they may hold between them. A move streams one transfer chunk at a
    /// time and is charged that, not its region's size.
    #[serde(default = "default_movement_max_inflight_bytes")]
    pub movement_max_inflight_bytes: u64,
    /// Seconds a region primary may stay non-Active before Raft leader proposes TransferPrimary.
    #[serde(default = "default_primary_failover_after_secs")]
    pub primary_failover_after_secs: u64,
    /// Per-candidate HTTP timeout for sharded scatter of metadata and forwards.
    #[serde(default = "default_scatter_peer_timeout_ms")]
    pub scatter_peer_timeout_ms: u64,
    /// Per-candidate HTTP timeout for a region query sent to a peer. A region
    /// query scans data and may take as long as the query itself, so it gets
    /// the query budget: under the 5 s forward timeout, a 90M-point scan on
    /// n3 answered 502 while the peer was still working.
    #[serde(default = "default_scatter_query_timeout_ms")]
    pub scatter_query_timeout_ms: u64,
    /// Max Active peers tried per region per scatter request.
    #[serde(default = "default_scatter_max_peer_attempts")]
    pub scatter_max_peer_attempts: usize,
    /// Replace permanently-inactive region peers with healthy members
    /// (replica-set healing). Disable to manage replica sets manually.
    #[serde(default = "default_peer_heal_enabled")]
    pub peer_heal_enabled: bool,
    /// No effect: it gated `ClearVerified` proposals from the split-transfer
    /// reconciliation, which has been removed. Still accepted so existing
    /// config files load.
    #[serde(default = "default_transfer_clear_proposals_enabled")]
    pub transfer_clear_proposals_enabled: bool,
    /// Propose `AddPeer` shard-map ops to place a joiner as a region replica.
    /// Disable for the duration of a rolling upgrade: a node on a build older
    /// than the `AddPeer` op cannot decode it, rejects the append RPC carrying
    /// it, and stops replicating until every node is upgraded.
    #[serde(default = "default_add_peer_proposals_enabled")]
    pub add_peer_proposals_enabled: bool,
    /// Propose `RemovePeer` shard-map ops to shrink a region's replica set.
    #[serde(default = "default_remove_peer_proposals_enabled")]
    pub remove_peer_proposals_enabled: bool,
    /// Forward and replicate points between nodes as binary frames instead
    /// of line protocol, so primaries and replicas decode rather than
    /// re-parse. Every node must run a build that reads them.
    #[serde(default = "default_binary_points_wire")]
    pub binary_points_wire: bool,
    /// Share one forward request per destination node among concurrent
    /// writes (TiKV client-go style). Off: on n3 it merged ~2.8 writes per
    /// request, did not lower CPU per point at N=8, and the queueing raised
    /// write latency and client 503s.
    #[serde(default)]
    pub forward_coalesce: bool,
    /// A new measurement starts with this many regions per active node,
    /// already placed across the cluster. `0` (the default): one region, which
    /// splits as it grows. Pre-splitting gave every measurement, even one of
    /// 30 rows, ~10 regions on 5 nodes, and every query on it waited for the
    /// slowest of them. See `ShardMapOp::BootstrapMeasurementPresplit`.
    #[serde(default = "default_bootstrap_regions_per_node")]
    pub bootstrap_regions_per_node: usize,
    /// Cluster-wide cap on region-transfer bytes per second for
    /// convergence-tier moves, split evenly across `schedule_limit` movers and
    /// enforced chunk by chunk on the sending node. 0 = unlimited. RF
    /// violations and decommission evacuation are never throttled.
    #[serde(default = "default_movement_budget_bytes_per_sec")]
    pub movement_budget_bytes_per_sec: u64,
    /// After this many seconds without a heartbeat while `Disconnected`, a node
    /// is excluded from placement candidates and may be removed from regions.
    #[serde(default = "default_dead_node_timeout_secs")]
    pub dead_node_timeout_secs: u64,
    /// Acknowledge a write once the regions it forwards to other primaries
    /// are durable in this node's forward queue, and forward them in the
    /// background. Replication is already asynchronous; this bounds how far a
    /// primary trails its coordinators instead of making every client write
    /// wait for the slowest of N-1 forwards. Takes effect where the queue is
    /// wired (a clustered server).
    #[serde(default = "default_async_forward")]
    pub async_forward: bool,
    /// When the oldest queued forward is older than this, new writes forward
    /// synchronously again until the queue catches up. Keeps primaries well
    /// inside the few seconds of lag users would notice.
    #[serde(default = "default_async_forward_max_lag_ms")]
    pub async_forward_max_lag_ms: u64,
    /// Queued forward bytes above which new writes forward synchronously.
    #[serde(default = "default_async_forward_max_bytes")]
    pub async_forward_max_bytes: u64,
}

impl Default for ShardingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            replication_factor: default_sharding_replication_factor(),
            region_split_series: default_region_split_series(),
            region_max_series: default_region_max_series(),
            region_merge_series: default_region_merge_series(),
            split_merge_interval_secs: default_split_merge_interval_secs(),
            region_split_cooldown_secs: default_region_split_cooldown_secs(),
            schedule_limit: default_schedule_limit(),
            heartbeat_interval_secs: default_shard_heartbeat_interval_secs(),
            load_split_qps_threshold: 0,
            bootstrap_timeout_ms: default_shard_bootstrap_timeout_ms(),
            max_regions_per_measurement: default_max_regions_per_measurement(),
            promote_min_progress_pct: default_promote_min_progress_pct(),
            movement_max_inflight_bytes: default_movement_max_inflight_bytes(),
            primary_failover_after_secs: default_primary_failover_after_secs(),
            scatter_peer_timeout_ms: default_scatter_peer_timeout_ms(),
            scatter_query_timeout_ms: default_scatter_query_timeout_ms(),
            scatter_max_peer_attempts: default_scatter_max_peer_attempts(),
            peer_heal_enabled: default_peer_heal_enabled(),
            transfer_clear_proposals_enabled: default_transfer_clear_proposals_enabled(),
            add_peer_proposals_enabled: default_add_peer_proposals_enabled(),
            remove_peer_proposals_enabled: default_remove_peer_proposals_enabled(),
            binary_points_wire: default_binary_points_wire(),
            forward_coalesce: false,
            bootstrap_regions_per_node: default_bootstrap_regions_per_node(),
            async_forward: default_async_forward(),
            async_forward_max_lag_ms: default_async_forward_max_lag_ms(),
            async_forward_max_bytes: default_async_forward_max_bytes(),
            movement_budget_bytes_per_sec: default_movement_budget_bytes_per_sec(),
            dead_node_timeout_secs: default_dead_node_timeout_secs(),
        }
    }
}

fn default_dead_node_timeout_secs() -> u64 {
    600
}

fn default_promote_min_progress_pct() -> u64 {
    50
}

fn default_movement_max_inflight_bytes() -> u64 {
    256 * 1024 * 1024
}

fn default_max_regions_per_measurement() -> usize {
    128
}

fn default_sharding_replication_factor() -> usize {
    3
}

fn default_region_split_series() -> u64 {
    100_000
}

fn default_region_max_series() -> u64 {
    150_000
}

fn default_region_merge_series() -> u64 {
    20_000
}

fn default_split_merge_interval_secs() -> u64 {
    3600
}

fn default_region_split_cooldown_secs() -> u64 {
    60
}

fn default_schedule_limit() -> usize {
    4
}

fn default_shard_heartbeat_interval_secs() -> u64 {
    10
}

fn default_shard_bootstrap_timeout_ms() -> u64 {
    5000
}

fn default_primary_failover_after_secs() -> u64 {
    60
}

fn default_scatter_peer_timeout_ms() -> u64 {
    5000
}

/// The server's default query timeout (`server.query_timeout_secs`, 30 s).
fn default_scatter_query_timeout_ms() -> u64 {
    30_000
}

fn default_scatter_max_peer_attempts() -> usize {
    3
}

fn default_peer_heal_enabled() -> bool {
    true
}

fn default_transfer_clear_proposals_enabled() -> bool {
    true
}

/// On, matching `transfer_clear_proposals_enabled`: the flag is an opt-out for
/// a mixed-version rollout, not an opt-in for the feature.
///
/// The hazard is real but bounded. A follower on a build that does not know
/// `AddPeer` fails to deserialize the whole append RPC — axum rejects the body
/// before the handler runs — so it stops replicating and the leader can lose
/// commit quorum for the duration. It is self-healing: replication resumes as
/// soon as every node runs a build that knows the op, and ingest does not go
/// through Raft. Defaulting off instead would leave region placement inert for
/// everyone who enables sharding, which is the worse trade while sharding is
/// beta and clusters are rebuilt more often than rolling-upgraded.
fn default_add_peer_proposals_enabled() -> bool {
    true
}

fn default_remove_peer_proposals_enabled() -> bool {
    true
}

fn default_binary_points_wire() -> bool {
    true
}

fn default_bootstrap_regions_per_node() -> usize {
    0
}

fn default_async_forward() -> bool {
    // Off until it beats synchronous forwarding: on n3 at N=12 it still
    // lagged up to 5-7 s and raised client errors, because primaries refuse
    // forwarded writes past their admission budget and the queue falls back.
    false
}

fn default_async_forward_max_lag_ms() -> u64 {
    1_000
}

fn default_async_forward_max_bytes() -> u64 {
    256 * 1024 * 1024
}

fn default_movement_budget_bytes_per_sec() -> u64 {
    50 * 1024 * 1024
}

impl HyperbytedbConfig {
    /// Validate cross-field constraints after Figment merge.
    pub fn validate(&self) -> Result<(), String> {
        let (heartbeat, election) = self.cluster.raft_timing_ms();
        if self.cluster.enabled && heartbeat >= election {
            return Err(format!(
                "cluster.raft_heartbeat_interval_ms ({heartbeat}) must be below \
                 cluster.raft_election_timeout_ms ({election})"
            ));
        }
        // Peers send the token as a header. One that is not a valid header
        // value is left off every request, so all internal routes answer
        // 401; a trailing newline (a Secret made with `echo`) is the usual
        // cause. The value is a secret: the error does not show it.
        if let Some(token) = &self.auth.cluster_token
            && !token.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(
                "auth.cluster_token must be printable ASCII with no spaces or newlines \
                 (a Secret written with `echo` ends in a newline; use `echo -n`)"
                    .into(),
            );
        }
        if self.sharding.enabled && !self.cluster.enabled {
            return Err(
                "sharding.enabled requires cluster.enabled = true (series sharding is cluster-only)"
                    .into(),
            );
        }
        if self.sharding.replication_factor == 0 {
            return Err("sharding.replication_factor must be >= 1".into());
        }
        if self.sharding.enabled {
            if self.sharding.region_merge_series >= self.sharding.region_split_series {
                return Err(
                    "sharding.region_merge_series must be < sharding.region_split_series".into(),
                );
            }
            if self.sharding.region_split_series >= self.sharding.region_max_series {
                return Err(
                    "sharding.region_split_series must be < sharding.region_max_series".into(),
                );
            }
            if self.sharding.max_regions_per_measurement == 0 {
                return Err("sharding.max_regions_per_measurement must be >= 1".into());
            }
            if self.sharding.scatter_max_peer_attempts == 0 {
                return Err("sharding.scatter_max_peer_attempts must be >= 1".into());
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RateLimitConfig {
    pub enabled: bool,
    /// Maximum requests per second per endpoint (`/write` and `/query` each get
    /// this budget). Tokens refill every wall-clock second.
    pub max_requests_per_second: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub bind_address: String,
    pub port: u16,
    pub max_body_size_bytes: usize,
    /// Max points accepted per `/write` request. `0` uses [`default_max_points_per_request`].
    #[serde(default = "default_max_points_per_request")]
    pub max_points_per_request: usize,
    pub request_timeout_secs: u64,
    /// Client `/write` requests allowed in flight on this node at once; the
    /// rest get an immediate 503 with `Retry-After`. `0` sizes it from the
    /// CPUs this process may use (see [`resolve_max_inflight_writes`]).
    ///
    /// Without a bound, past saturation every request was accepted, CPU hit
    /// the cgroup limit, Raft heartbeats and probes starved, and throughput
    /// collapsed from ~860k to ~50k points/s with most batches timing out
    /// after 5s instead of being turned away at once.
    #[serde(default)]
    pub max_inflight_writes: usize,
    pub query_timeout_secs: u64,
    pub max_concurrent_queries: usize,
    pub tls_enabled: bool,
    pub tls_cert_path: String,
    pub tls_key_path: String,
}

/// Per-CPU in-flight `/write` allowance when `max_inflight_writes` is `0`.
///
/// Was 8. Under sharding an admitted write spends much of its life waiting
/// on forwards to other nodes, so at 8 per CPU a node's slots filled with
/// waiting requests while its CPU sat idle. On n3 (3-CPU pods), 16 per CPU
/// raised N=3 from 673k to 733k points/s and N=12 from 1.62M to 1.80M, with
/// half the client retries and no errors or restarts. 32 per CPU left
/// throughput unchanged at N=3/6/8 (757k/1.20M/1.44M vs 742k/1.22M/1.42M)
/// and cut clients giving up after 12 retries from 286/543/681 to 2/17/26.
pub const INFLIGHT_WRITES_PER_CPU: usize = 32;

/// KiB of forwarded write body admitted per client write slot on a region
/// primary. A 1,000-line batch is ~40 KiB of line protocol.
pub const SHARD_WRITE_KIB_PER_SLOT: usize = 64;

/// The effective `/write` admission limit: the configured value, or
/// [`INFLIGHT_WRITES_PER_CPU`] per usable CPU when `configured` is `0`.
#[must_use]
pub fn resolve_max_inflight_writes(configured: usize, cpus: usize) -> usize {
    if configured > 0 {
        configured
    } else {
        INFLIGHT_WRITES_PER_CPU * cpus.max(1)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    pub wal_dir: String,
    pub meta_dir: String,
    /// Durable WAL value encoding: `bincode` (default) or `arrow_ipc`.
    #[serde(default = "default_wal_format")]
    pub wal_format: String,
    /// Compress `bincode` WAL entries (zstd). Releases before 1.0 cannot read
    /// compressed entries: to downgrade, turn this off and wait until every
    /// entry written before is truncated, not only flushed (peers' acks and a
    /// sharded node's byte margin keep flushed entries).
    #[serde(default = "default_true")]
    pub wal_compression: bool,
}

fn default_wal_format() -> String {
    "bincode".to_string()
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FlushConfig {
    pub interval_secs: u64,
    /// Max points per chDB insert batch. `0` uses [`default_max_points_per_batch`].
    #[serde(default = "default_max_points_per_batch")]
    pub max_points_per_batch: usize,
    /// WAL group-commit: max entries to coalesce per write batch (0 = disabled).
    #[serde(default = "default_wal_batch_size")]
    pub wal_batch_size: usize,
    /// WAL group-commit: max microseconds to wait for more entries before flushing.
    #[serde(default = "default_wal_batch_delay_us")]
    pub wal_batch_delay_us: u64,
    /// Max milliseconds to wait for WAL batcher queue space before returning 503.
    /// `0` waits until space is available (parks the task, no busy-spin).
    #[serde(default = "default_wal_enqueue_timeout_ms")]
    pub wal_enqueue_timeout_ms: u64,
    /// When true, keep chDB-ready Arrow batches in an in-memory WAL cache for
    /// zero-copy flush. Requires ingest to supply prepared slots via
    /// [`WalAppendBundle`].
    #[serde(default = "default_arrow_wal_enabled")]
    pub arrow_wal_enabled: bool,
}

fn default_arrow_wal_enabled() -> bool {
    true
}

fn default_max_points_per_batch() -> usize {
    50_000
}

pub fn default_max_points_per_request() -> usize {
    500_000
}

fn default_wal_enqueue_timeout_ms() -> u64 {
    0
}

pub fn default_schema_cache_max_entries() -> usize {
    10_000
}

pub fn default_tag_low_cardinality_max() -> usize {
    100_000
}

fn default_wal_batch_size() -> usize {
    64
}

fn default_wal_batch_delay_us() -> u64 {
    200
}

fn default_insert_max_threads() -> u32 {
    4
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ChdbConfig {
    pub session_data_path: String,
    /// Legacy: when non-zero and `query_pool_size` / `write_pool_size` are unset,
    /// applies the same size to both pools.
    #[serde(default)]
    pub pool_size: usize,
    /// chDB connections for queries (`ChdbQueryAdapter`). When unset, uses
    /// `pool_size` if non-zero, else one per CPU plus one. Clamped to 1..=128.
    /// `SET query_pool_size = n` overrides it at run time.
    #[serde(default)]
    pub query_pool_size: Option<usize>,
    /// chDB connections for ingest/flush (`ChdbNativeAdapter`). When unset, uses
    /// `pool_size` if non-zero, else 4. Clamped to 1..=128.
    #[serde(default)]
    pub write_pool_size: Option<usize>,
    /// Max `(db, rp, measurement)` entries in the chDB native adapter in-memory
    /// schema and series caches. Oldest entries are evicted (LRU).
    #[serde(default = "default_schema_cache_max_entries")]
    pub schema_cache_max_entries: usize,
    /// ClickHouse `max_threads` for Arrow bulk inserts.
    #[serde(default = "default_insert_max_threads")]
    pub insert_max_threads: u32,
    /// ClickHouse `min_insert_block_size_rows` for Arrow bulk inserts. `0` = engine default.
    #[serde(default)]
    pub insert_min_insert_block_size_rows: u64,
    /// ClickHouse `max_insert_block_size` for Arrow bulk inserts. `0` = engine default.
    #[serde(default)]
    pub insert_max_insert_block_size: u64,
    /// Max distinct tag values per key before DDL uses plain `String` instead of
    /// `LowCardinality(String)`. When unset, uses
    /// `[cardinality].max_tag_values_per_measurement`.
    #[serde(default)]
    pub tag_low_cardinality_max: Option<usize>,
}

impl ChdbConfig {
    /// Maps insert tuning keys to chDB [`InsertOptions`] for the native adapter.
    pub fn insert_options(&self) -> chdb_rust::InsertOptions {
        chdb_rust::InsertOptions {
            max_threads: Some(self.insert_max_threads),
            max_insert_block_size: (self.insert_max_insert_block_size > 0)
                .then_some(self.insert_max_insert_block_size),
            min_insert_block_size_rows: (self.insert_min_insert_block_size_rows > 0)
                .then_some(self.insert_min_insert_block_size_rows),
        }
    }

    pub fn resolved_query_pool_size(&self) -> usize {
        self.query_pool_size
            .or_else(|| (self.pool_size > 0).then_some(self.pool_size))
            .unwrap_or_else(crate::adapters::chdb::connection_pool::default_query_pool_size)
    }

    pub fn resolved_write_pool_size(&self) -> usize {
        self.write_pool_size
            .or_else(|| (self.pool_size > 0).then_some(self.pool_size))
            .unwrap_or(crate::adapters::chdb::connection_pool::DEFAULT_WRITE_POOL_SIZE)
    }

    pub fn resolved_tag_low_cardinality_max(&self, cardinality: &CardinalityConfig) -> usize {
        self.tag_low_cardinality_max
            .unwrap_or(cardinality.max_tag_values_per_measurement)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CardinalityConfig {
    pub max_tag_values_per_measurement: usize,
    pub max_measurements_per_database: usize,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    pub enabled: bool,
    /// InfluxDB v1-style `?u=` / `?p=` credentials on the query string.
    /// Disabled by default: passwords can leak into access logs and Referer headers.
    #[serde(default)]
    pub allow_query_param_credentials: bool,
    /// Shared by every node of a cluster and the operator, and sent in
    /// place of a user on internal routes. A cluster with auth on needs it:
    /// without it nodes can't reach each other's Raft and replication routes.
    #[serde(default)]
    pub cluster_token: Option<String>,
    /// An admin user each node creates at startup if no user has that name
    /// (an existing user, and its password, are left alone). Lets the first
    /// `CREATE USER` run with auth on.
    #[serde(default)]
    pub admin_username: Option<String>,
    #[serde(default)]
    pub admin_password: Option<String>,
}

impl std::fmt::Debug for AuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redact = |v: &Option<String>| v.as_ref().map(|_| "<redacted>");
        f.debug_struct("AuthConfig")
            .field("enabled", &self.enabled)
            .field(
                "allow_query_param_credentials",
                &self.allow_query_param_credentials,
            )
            .field("cluster_token", &redact(&self.cluster_token))
            .field("admin_username", &self.admin_username)
            .field("admin_password", &redact(&self.admin_password))
            .finish()
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    pub enabled: bool,
    pub node_id: u64,
    pub cluster_addr: String,
    /// **Deprecated.** Comma-separated list of peer addresses (e.g.
    /// `"host1:8086,host2:8086"`) used to seed cluster formation when no
    /// external orchestrator is present.
    ///
    /// When empty (the default), the cluster is operator-driven: the
    /// bootstrap node initializes Raft as a single-member cluster and an
    /// external controller (e.g. the Kubernetes operator) is responsible
    /// for adding new nodes via the `/cluster/membership/add-node` (or
    /// `/cluster/raft/add-learner` + `/cluster/raft/change-membership`) API
    /// as the StatefulSet scales.
    #[serde(default)]
    pub peers: String,
    pub heartbeat_interval_secs: u64,
    pub heartbeat_miss_threshold: u64,
    /// **Deprecated.** Merkle anti-entropy was removed in 0.7. The field is
    /// kept so existing TOML keeps deserializing; the value is logged and
    /// otherwise ignored.
    #[serde(default = "default_anti_entropy_enabled")]
    pub anti_entropy_enabled: bool,
    /// **Deprecated.** See [`Self::anti_entropy_enabled`].
    #[serde(default = "default_anti_entropy_interval_secs")]
    pub anti_entropy_interval_secs: u64,
    pub replication_log_dir: String,
    pub raft_dir: String,
    pub replication_max_retries: u32,
    /// Bounded outbound replication queue (ingest-sized batches).
    #[serde(default = "default_replication_queue_depth")]
    pub replication_queue_depth: usize,
    /// Max concurrent outbound replication fan-out rounds (token bucket).
    #[serde(default = "default_replication_max_inflight_batches")]
    pub replication_max_inflight_batches: usize,
    /// Max bytes for coalescing consecutive WAL batches (same db/rp/precision).
    #[serde(default = "default_replication_max_coalesce_body_bytes")]
    pub replication_max_coalesce_body_bytes: usize,
    /// HTTP/2 connections kept to each peer for forwards and replication;
    /// requests take them in turn. Peers always talk cleartext HTTP/2 (prior
    /// knowledge): requests share multiplexed streams instead of holding one
    /// HTTP/1.1 connection each (on n3, 834 -> 162 established connections
    /// per pod). One connection put a peer's whole load on one TCP stream.
    #[serde(default = "default_internal_http2_connections")]
    pub internal_http2_connections: usize,
    /// Max HTTP body size for `/internal/replicate` and `/internal/replicate-mutation`.
    /// `0` resolves at startup to `max(4 × replication_max_coalesce_body_bytes,
    /// server.max_body_size_bytes)`.
    #[serde(default)]
    pub replicate_body_limit_bytes: usize,
    /// Bounded apply queue on the replicate receiver.
    #[serde(default = "default_replicate_receiver_queue_depth")]
    pub replicate_receiver_queue_depth: usize,
    /// Deprecated: receiver always uses a single ordered worker. Kept for backward-compatible TOML.
    #[serde(default = "default_replicate_receiver_workers")]
    pub replicate_receiver_workers: usize,
    /// When >0, peers with ack 0 and stale heartbeats are omitted from truncate barrier.
    #[serde(default = "default_replication_truncate_stale_peer_multiplier")]
    pub replication_truncate_stale_peer_multiplier: u64,
    /// Raft heartbeat interval in milliseconds (default: a third of the
    /// election timeout). Must be below `raft_election_timeout_ms`.
    pub raft_heartbeat_interval_ms: Option<u64>,
    /// Raft election timeout in milliseconds (default: 1000).
    pub raft_election_timeout_ms: Option<u64>,
    /// Number of log entries since last snapshot before a new snapshot is taken (default: 1000).
    pub raft_snapshot_threshold: Option<u32>,
    /// Default HTTP timeout for outbound Raft RPCs when no per-RPC deadline is supplied (seconds).
    #[serde(default = "default_raft_rpc_timeout_secs")]
    pub raft_rpc_timeout_secs: u64,
    /// Port for the control listener (`/ping`, `/health`, Raft RPCs), served
    /// with the Raft core on a dedicated runtime so write saturation cannot
    /// starve heartbeats or probes. `0` (default) disables it; Raft then
    /// uses the main port only. Every node must agree on the value: Raft
    /// RPCs go to a peer's host on this port, falling back to its main
    /// address when nothing listens there (mixed versions mid-roll).
    #[serde(default)]
    pub control_port: u16,
    /// Per-node replication mode and tuning. When the entire `[cluster.replication]`
    /// block is omitted, the resolved mode is `async`, exactly preserving today's
    /// fire-and-forget behavior.
    #[serde(default)]
    pub replication: ReplicationConfig,
}

impl ClusterConfig {
    /// Raft (heartbeat, election timeout) in ms. Unset, the election
    /// timeout is 1000 and the heartbeat a third of it: both at 1000, which
    /// the operator's CRD defaults used to render, is refused by Raft.
    #[must_use]
    pub fn raft_timing_ms(&self) -> (u64, u64) {
        let election = self.raft_election_timeout_ms.unwrap_or(1000);
        let heartbeat = self
            .raft_heartbeat_interval_ms
            .unwrap_or_else(|| (election / 3).max(1));
        (heartbeat, election)
    }
}

/// Per-node, per-write replication mode. Controls only the COORDINATOR side
/// (how this node's accepted client writes are replicated). Receivers always
/// accept both async (fire-and-forget) and sync (header-gated, ack-with-WAL-seq)
/// requests on the SAME `/internal/replicate` endpoint.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum ReplicationMode {
    /// Fire-and-forget HTTP fan-out (current behavior). Local WAL append
    /// succeeds immediately, replication is best-effort with hinted handoff.
    #[default]
    Async,
    /// HTTP fan-out + await W-of-N peer acks before returning to the client.
    /// W is `sync_quorum.min_acks` resolved against current `active_peers().len()`.
    SyncQuorum,
}

impl ReplicationMode {
    pub fn as_str(self) -> &'static str {
        match self {
            ReplicationMode::Async => "async",
            ReplicationMode::SyncQuorum => "sync_quorum",
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicationConfig {
    #[serde(default)]
    pub mode: ReplicationMode,
    /// Bound on the worst-case client-perceived latency for `sync_quorum`
    /// writes. On timeout the coordinator returns 504 and unacked peers fall
    /// back to hinted-handoff in the background.
    #[serde(default = "default_replication_ack_timeout_ms")]
    pub ack_timeout_ms: u64,
    #[serde(default)]
    pub sync_quorum: SyncQuorumConfig,
}

impl Default for ReplicationConfig {
    fn default() -> Self {
        Self {
            mode: ReplicationMode::Async,
            ack_timeout_ms: default_replication_ack_timeout_ms(),
            sync_quorum: SyncQuorumConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
pub struct SyncQuorumConfig {
    /// Number of peer acks required for `sync_quorum`. The local WAL append
    /// always happens before fan-out, so self-durability is implicit and the
    /// local node is never counted toward the quorum.
    #[serde(default)]
    pub min_acks: SyncQuorumMinAcks,
}

/// Either `"majority"` (resolved at request time against current
/// `active_peers().len()`) or an explicit integer count.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum SyncQuorumMinAcks {
    Keyword(SyncQuorumMinAcksKeyword),
    Count(usize),
}

impl Default for SyncQuorumMinAcks {
    fn default() -> Self {
        Self::Keyword(SyncQuorumMinAcksKeyword::Majority)
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SyncQuorumMinAcksKeyword {
    Majority,
}

impl SyncQuorumMinAcks {
    /// Resolve the configured `min_acks` against the current peer count.
    /// Returns the number of peer acks required (clamped to `[0, peer_count]`).
    /// Self is never counted (the local WAL append already happened).
    pub fn resolve(self, peer_count: usize) -> usize {
        let raw = match self {
            // Majority across the FULL cluster (peers + self). For a cluster
            // of N nodes total, majority is `floor(N/2) + 1`. Subtracting 1
            // for self gives `floor(N/2)` peer acks required.
            SyncQuorumMinAcks::Keyword(SyncQuorumMinAcksKeyword::Majority) => {
                peer_count.div_ceil(2)
            }
            SyncQuorumMinAcks::Count(n) => n,
        };
        raw.min(peer_count)
    }
}

fn default_replication_ack_timeout_ms() -> u64 {
    5000
}

fn default_replication_queue_depth() -> usize {
    8192
}

fn default_anti_entropy_enabled() -> bool {
    false
}

fn default_anti_entropy_interval_secs() -> u64 {
    60
}

fn default_replication_max_inflight_batches() -> usize {
    8
}

fn default_internal_http2_connections() -> usize {
    16
}

fn default_replication_max_coalesce_body_bytes() -> usize {
    8 * 1024 * 1024
}

fn default_replicate_receiver_queue_depth() -> usize {
    1024
}

fn default_replicate_receiver_workers() -> usize {
    1
}

fn default_replication_truncate_stale_peer_multiplier() -> u64 {
    2
}

fn default_raft_rpc_timeout_secs() -> u64 {
    10
}

impl ClusterConfig {
    pub fn peer_list(&self) -> Vec<String> {
        if self.peers.is_empty() {
            return Vec::new();
        }
        self.peers
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    }

    /// Resolved HTTP body cap for peer replication endpoints.
    pub fn effective_replicate_body_limit_bytes(&self, max_body_size_bytes: usize) -> usize {
        if self.replicate_body_limit_bytes > 0 {
            self.replicate_body_limit_bytes
        } else {
            self.replication_max_coalesce_body_bytes
                .saturating_mul(4)
                .max(max_body_size_bytes)
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LoggingConfig {
    pub level: String,
    pub format: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StatementSummaryConfig {
    pub enabled: bool,
    pub max_entries: usize,
    /// Require auth for GET/DELETE `/api/v1/statements` when `[auth] enabled = true`.
    #[serde(default = "default_true")]
    pub require_auth: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DiskConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_disk_check_interval_secs")]
    pub check_interval_secs: u64,
    #[serde(default = "default_disk_warn_threshold_mb")]
    pub warn_threshold_mb: u64,
    #[serde(default = "default_disk_readonly_threshold_mb")]
    pub readonly_threshold_mb: u64,
}

fn default_disk_check_interval_secs() -> u64 {
    60
}

fn default_disk_warn_threshold_mb() -> u64 {
    1024
}

fn default_disk_readonly_threshold_mb() -> u64 {
    256
}

impl Default for DiskConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            check_interval_secs: default_disk_check_interval_secs(),
            warn_threshold_mb: default_disk_warn_threshold_mb(),
            readonly_threshold_mb: default_disk_readonly_threshold_mb(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HintedHandoffConfig {
    pub enabled: bool,
    /// Hints queued per unreachable peer. Once full, a new write is not held
    /// for that peer (`hyperbytedb_hinted_handoff_rejected_total`); the
    /// queued hints are kept. 0: no limit.
    pub max_hints_per_peer: u64,
    /// Ignored: accepted so existing config files load. Hints do not expire.
    pub max_hint_age_secs: u64,
}

/// Controls the retention policy enforcement loop.
///
/// The retention service periodically scans every database / retention
/// policy / measurement triple and deletes rows older than the policy's
/// configured `duration` from the embedded chDB tables. This config governs
/// only how often that scan runs; the per-policy `duration` is metadata
/// stored alongside each retention policy (`CREATE/ALTER RETENTION POLICY`).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionConfig {
    /// When `false`, the retention enforcement loop is not spawned and
    /// expired data stays in chDB until removed manually or via DDL.
    /// Defaults to `true`.
    #[serde(default = "default_retention_enabled")]
    pub enabled: bool,

    /// How often retention enforcement scans run, expressed as a
    /// `humantime` duration string ("1m", "1h", "24h", "30s", ...).
    /// Defaults to `"12h"`.
    /// Values that fail to parse fall back to the default and emit a
    /// warning at startup.
    #[serde(default = "default_retention_interval")]
    pub interval: String,
}

fn default_retention_enabled() -> bool {
    true
}

fn default_retention_interval() -> String {
    "12h".to_string()
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            enabled: default_retention_enabled(),
            interval: default_retention_interval(),
        }
    }
}

impl RetentionConfig {
    /// Default interval used when [`Self::interval`] fails to parse.
    pub const FALLBACK_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

    /// Parse [`Self::interval`] into a [`std::time::Duration`].
    ///
    /// Accepts any `humantime` form (`"1m"`, `"1h"`, `"24h"`, `"30s"`,
    /// `"1d"`, ...). On parse failure the [`Self::FALLBACK_INTERVAL`]
    /// (60 seconds) is returned and the caller should log a warning so
    /// operators see invalid TOML at startup. A zero duration is
    /// rejected the same way to avoid a busy-loop scan.
    pub fn interval_duration(&self) -> std::time::Duration {
        match humantime::parse_duration(self.interval.trim()) {
            Ok(d) if !d.is_zero() => d,
            _ => Self::FALLBACK_INTERVAL,
        }
    }
}

impl HyperbytedbConfig {
    pub fn load(config_path: Option<&str>) -> anyhow::Result<Self> {
        let mut figment = Self::defaults_figment();

        if let Some(path) = config_path
            && std::path::Path::new(path).exists()
        {
            figment = figment.merge(Toml::file(path));
        }

        figment = figment.merge(Env::prefixed("HYPERBYTEDB__").split("__"));
        Ok(figment.extract()?)
    }

    /// The built-in defaults alone: what [`Self::load`] returns with no
    /// config file and no `HYPERBYTEDB__*` variables, through the same
    /// Figment extraction, but without reading the environment at all.
    ///
    /// DST seam: the simulation rig builds every node's configuration from
    /// this, so a host's `HYPERBYTEDB__*` variables cannot change a seeded
    /// run. Production never calls it; `load` is unchanged.
    pub fn load_defaults() -> anyhow::Result<Self> {
        Ok(Self::defaults_figment().extract()?)
    }

    fn defaults_figment() -> Figment {
        Figment::new().merge(Serialized::defaults(Self::defaults()))
    }

    fn defaults() -> Self {
        Self {
            server: ServerConfig {
                bind_address: "0.0.0.0".to_string(),
                port: 8086,
                max_body_size_bytes: 25 * 1024 * 1024,
                max_points_per_request: default_max_points_per_request(),
                request_timeout_secs: 30,
                max_inflight_writes: 0,
                query_timeout_secs: 30,
                max_concurrent_queries: 0,
                tls_enabled: false,
                tls_cert_path: String::new(),
                tls_key_path: String::new(),
            },
            storage: StorageConfig {
                wal_dir: "./wal".to_string(),
                meta_dir: "./meta".to_string(),
                wal_format: default_wal_format(),
                wal_compression: true,
            },
            flush: FlushConfig {
                interval_secs: 10,
                max_points_per_batch: default_max_points_per_batch(),
                wal_batch_size: default_wal_batch_size(),
                wal_batch_delay_us: default_wal_batch_delay_us(),
                wal_enqueue_timeout_ms: default_wal_enqueue_timeout_ms(),
                arrow_wal_enabled: default_arrow_wal_enabled(),
            },
            chdb: ChdbConfig {
                session_data_path: "./chdb_data".to_string(),
                pool_size: 0,
                query_pool_size: None,
                write_pool_size: None,
                schema_cache_max_entries: default_schema_cache_max_entries(),
                insert_max_threads: default_insert_max_threads(),
                insert_min_insert_block_size_rows: 0,
                insert_max_insert_block_size: 0,
                tag_low_cardinality_max: None,
            },
            auth: AuthConfig {
                enabled: false,
                allow_query_param_credentials: false,
                cluster_token: None,
                admin_username: None,
                admin_password: None,
            },
            cardinality: CardinalityConfig {
                max_tag_values_per_measurement: 100_000,
                max_measurements_per_database: 10_000,
            },
            cluster: ClusterConfig {
                enabled: false,
                node_id: 1,
                cluster_addr: "127.0.0.1:8086".to_string(),
                peers: String::new(),
                heartbeat_interval_secs: 2,
                heartbeat_miss_threshold: 5,
                anti_entropy_enabled: false,
                anti_entropy_interval_secs: 60,
                replication_log_dir: "./replication_log".to_string(),
                raft_dir: "./raft".to_string(),
                replication_max_retries: 5,
                replication_queue_depth: default_replication_queue_depth(),
                replication_max_inflight_batches: default_replication_max_inflight_batches(),
                replication_max_coalesce_body_bytes: default_replication_max_coalesce_body_bytes(),
                internal_http2_connections: default_internal_http2_connections(),
                replicate_body_limit_bytes: 0,
                replicate_receiver_queue_depth: default_replicate_receiver_queue_depth(),
                replicate_receiver_workers: default_replicate_receiver_workers(),
                replication_truncate_stale_peer_multiplier:
                    default_replication_truncate_stale_peer_multiplier(),
                raft_heartbeat_interval_ms: None,
                raft_election_timeout_ms: None,
                raft_snapshot_threshold: None,
                raft_rpc_timeout_secs: default_raft_rpc_timeout_secs(),
                control_port: 0,
                replication: ReplicationConfig::default(),
            },
            logging: LoggingConfig {
                level: "info".to_string(),
                format: "text".to_string(),
            },
            statement_summary: StatementSummaryConfig {
                enabled: true,
                max_entries: 1000,
                require_auth: true,
            },
            hinted_handoff: HintedHandoffConfig {
                enabled: true,
                max_hints_per_peer: 100_000,
                max_hint_age_secs: 3600,
            },
            rate_limit: RateLimitConfig {
                enabled: false,
                max_requests_per_second: 0,
            },
            retention: RetentionConfig::default(),
            disk: DiskConfig::default(),
            sharding: ShardingConfig::default(),
        }
    }
}

#[cfg(test)]
mod replication_config_tests {
    use super::{
        ReplicationConfig, ReplicationMode, ServerConfig, SyncQuorumMinAcks,
        SyncQuorumMinAcksKeyword,
    };

    #[test]
    fn rejects_unknown_server_config_field() {
        let err = serde_json::from_str::<ServerConfig>(
            r#"{
                "bind_address": "0.0.0.0",
                "port": 8086,
                "max_body_size_bytes": 1,
                "request_timeout_secs": 30,
                "query_timeout_secs": 30,
                "max_concurrent_queries": 0,
                "tls_enabled": false,
                "tls_cert_path": "",
                "tls_key_path": "",
                "timout_secs": 30
            }"#,
        );
        assert!(err.is_err(), "unknown section keys should be rejected");
    }

    #[test]
    fn replication_defaults_to_async_when_block_missing() {
        let r = ReplicationConfig::default();
        assert_eq!(r.mode, ReplicationMode::Async);
        assert_eq!(r.ack_timeout_ms, 5000);
        assert!(matches!(
            r.sync_quorum.min_acks,
            SyncQuorumMinAcks::Keyword(SyncQuorumMinAcksKeyword::Majority)
        ));
    }

    #[test]
    fn replication_partial_json_keeps_defaults() {
        let r: ReplicationConfig = serde_json::from_str(r#"{"mode":"sync_quorum"}"#).unwrap();
        assert_eq!(r.mode, ReplicationMode::SyncQuorum);
        assert_eq!(r.ack_timeout_ms, 5000);
        assert!(matches!(
            r.sync_quorum.min_acks,
            SyncQuorumMinAcks::Keyword(SyncQuorumMinAcksKeyword::Majority)
        ));
    }

    #[test]
    fn replication_explicit_count_min_acks() {
        let r: ReplicationConfig =
            serde_json::from_str(r#"{"mode":"sync_quorum","sync_quorum":{"min_acks":2}}"#).unwrap();
        assert_eq!(r.sync_quorum.min_acks, SyncQuorumMinAcks::Count(2));
    }

    #[test]
    fn min_acks_majority_resolves_against_peer_count() {
        let m = SyncQuorumMinAcks::Keyword(SyncQuorumMinAcksKeyword::Majority);
        // 1-node cluster: 0 peers, 0 peer acks needed
        assert_eq!(m.resolve(0), 0);
        // 2-node cluster: 1 peer, majority of (1+1)=2 -> 1, minus self -> 0 peer acks
        assert_eq!(m.resolve(1), 1);
        // 3-node cluster: 2 peers, majority of (2+1)=3 -> 2, minus self -> 1 peer ack
        assert_eq!(m.resolve(2), 1);
        // 5-node cluster: 4 peers, majority of (4+1)=5 -> 3, minus self -> 2 peer acks
        assert_eq!(m.resolve(4), 2);
    }

    #[test]
    fn min_acks_explicit_clamps_to_peer_count() {
        let m = SyncQuorumMinAcks::Count(5);
        assert_eq!(m.resolve(0), 0);
        assert_eq!(m.resolve(2), 2);
        assert_eq!(m.resolve(10), 5);
    }
}

#[cfg(test)]
mod retention_config_tests {
    use super::RetentionConfig;
    use std::time::Duration;

    #[test]
    fn default_is_12h_enabled() {
        let r = RetentionConfig::default();
        assert!(r.enabled);
        assert_eq!(r.interval_duration(), Duration::from_secs(12 * 3600));
    }

    #[test]
    fn parses_minute_form() {
        let r = RetentionConfig {
            enabled: true,
            interval: "1m".into(),
        };
        assert_eq!(r.interval_duration(), Duration::from_secs(60));
    }

    #[test]
    fn parses_hour_form() {
        let r = RetentionConfig {
            enabled: true,
            interval: "1h".into(),
        };
        assert_eq!(r.interval_duration(), Duration::from_secs(3600));
    }

    #[test]
    fn parses_24h_form() {
        let r = RetentionConfig {
            enabled: true,
            interval: "24h".into(),
        };
        assert_eq!(r.interval_duration(), Duration::from_secs(86_400));
    }

    #[test]
    fn rejects_zero_with_fallback() {
        let r = RetentionConfig {
            enabled: true,
            interval: "0s".into(),
        };
        assert_eq!(r.interval_duration(), RetentionConfig::FALLBACK_INTERVAL);
    }

    #[test]
    fn rejects_garbage_with_fallback() {
        let r = RetentionConfig {
            enabled: true,
            interval: "not-a-duration".into(),
        };
        assert_eq!(r.interval_duration(), RetentionConfig::FALLBACK_INTERVAL);
    }

    #[test]
    fn deserializes_from_partial_json() {
        let r: RetentionConfig = serde_json::from_str(r#"{"interval":"5m"}"#).expect("parse");
        assert!(r.enabled);
        assert_eq!(r.interval_duration(), Duration::from_secs(5 * 60));
    }

    #[test]
    fn deserializes_disabled() {
        let r: RetentionConfig = serde_json::from_str(r#"{"enabled":false}"#).expect("parse");
        assert!(!r.enabled);
        assert_eq!(r.interval, "12h");
    }
}

#[cfg(test)]
mod chdb_pool_config_tests {
    use super::{
        CardinalityConfig, ChdbConfig, default_insert_max_threads, default_tag_low_cardinality_max,
    };
    use chdb_rust::InsertOptions;

    #[test]
    fn split_pool_defaults_when_unset() {
        let c = ChdbConfig {
            session_data_path: "./chdb".into(),
            pool_size: 0,
            query_pool_size: None,
            write_pool_size: None,
            schema_cache_max_entries: 10_000,
            insert_max_threads: default_insert_max_threads(),
            insert_min_insert_block_size_rows: 0,
            insert_max_insert_block_size: 0,
            tag_low_cardinality_max: None,
        };
        assert_eq!(
            c.resolved_query_pool_size(),
            crate::adapters::chdb::connection_pool::default_query_pool_size()
        );
        assert_eq!(c.resolved_write_pool_size(), 4);
    }

    #[test]
    fn legacy_pool_size_applies_to_both() {
        let c = ChdbConfig {
            session_data_path: "./chdb".into(),
            pool_size: 6,
            query_pool_size: None,
            write_pool_size: None,
            schema_cache_max_entries: 10_000,
            insert_max_threads: default_insert_max_threads(),
            insert_min_insert_block_size_rows: 0,
            insert_max_insert_block_size: 0,
            tag_low_cardinality_max: None,
        };
        assert_eq!(c.resolved_query_pool_size(), 6);
        assert_eq!(c.resolved_write_pool_size(), 6);
    }

    #[test]
    fn explicit_split_overrides_pool_size() {
        let c = ChdbConfig {
            session_data_path: "./chdb".into(),
            pool_size: 6,
            query_pool_size: Some(64),
            write_pool_size: Some(8),
            schema_cache_max_entries: 10_000,
            insert_max_threads: default_insert_max_threads(),
            insert_min_insert_block_size_rows: 0,
            insert_max_insert_block_size: 0,
            tag_low_cardinality_max: None,
        };
        assert_eq!(c.resolved_query_pool_size(), 64);
        assert_eq!(c.resolved_write_pool_size(), 8);
    }

    #[test]
    fn deserializes_split_pools_from_toml() {
        use figment::Figment;
        use figment::providers::{Format, Toml};

        let c: ChdbConfig = Figment::new()
            .merge(Toml::string(
                r#"
                session_data_path = "./chdb"
                query_pool_size = 32
                write_pool_size = 4
                "#,
            ))
            .extract()
            .expect("parse");
        assert_eq!(c.resolved_query_pool_size(), 32);
        assert_eq!(c.resolved_write_pool_size(), 4);
    }

    #[test]
    fn insert_options_maps_config_keys() {
        let c = ChdbConfig {
            session_data_path: "./chdb".into(),
            pool_size: 0,
            query_pool_size: None,
            write_pool_size: None,
            schema_cache_max_entries: 10_000,
            insert_max_threads: 8,
            insert_min_insert_block_size_rows: 100_000,
            insert_max_insert_block_size: 0,
            tag_low_cardinality_max: None,
        };
        assert_eq!(
            c.insert_options(),
            InsertOptions {
                max_threads: Some(8),
                min_insert_block_size_rows: Some(100_000),
                max_insert_block_size: None,
            }
        );
    }

    #[test]
    fn deserializes_insert_settings_from_toml() {
        use figment::Figment;
        use figment::providers::{Format, Toml};

        let c: ChdbConfig = Figment::new()
            .merge(Toml::string(
                r#"
                session_data_path = "./chdb"
                insert_max_threads = 4
                insert_min_insert_block_size_rows = 100000
                insert_max_insert_block_size = 1048576
                "#,
            ))
            .extract()
            .expect("parse");
        assert_eq!(
            c.insert_options(),
            InsertOptions {
                max_threads: Some(4),
                min_insert_block_size_rows: Some(100_000),
                max_insert_block_size: Some(1_048_576),
            }
        );
    }

    #[test]
    fn tag_low_cardinality_max_defaults_to_cardinality_limit() {
        let c = ChdbConfig {
            session_data_path: "./chdb".into(),
            pool_size: 0,
            query_pool_size: None,
            write_pool_size: None,
            schema_cache_max_entries: 10_000,
            insert_max_threads: default_insert_max_threads(),
            insert_min_insert_block_size_rows: 0,
            insert_max_insert_block_size: 0,
            tag_low_cardinality_max: None,
        };
        let cardinality = CardinalityConfig {
            max_tag_values_per_measurement: 50_000,
            max_measurements_per_database: 10_000,
        };
        assert_eq!(c.resolved_tag_low_cardinality_max(&cardinality), 50_000);
    }

    #[test]
    fn tag_low_cardinality_max_explicit_override() {
        let c = ChdbConfig {
            session_data_path: "./chdb".into(),
            pool_size: 0,
            query_pool_size: None,
            write_pool_size: None,
            schema_cache_max_entries: 10_000,
            insert_max_threads: default_insert_max_threads(),
            insert_min_insert_block_size_rows: 0,
            insert_max_insert_block_size: 0,
            tag_low_cardinality_max: Some(25_000),
        };
        let cardinality = CardinalityConfig {
            max_tag_values_per_measurement: 100_000,
            max_measurements_per_database: 10_000,
        };
        assert_eq!(c.resolved_tag_low_cardinality_max(&cardinality), 25_000);
    }

    #[test]
    fn deserializes_tag_low_cardinality_max_from_toml() {
        use figment::Figment;
        use figment::providers::{Format, Toml};

        let c: ChdbConfig = Figment::new()
            .merge(Toml::string(
                r#"
                session_data_path = "./chdb"
                tag_low_cardinality_max = 75000
                "#,
            ))
            .extract()
            .expect("parse");
        assert_eq!(c.tag_low_cardinality_max, Some(75_000));
        assert_eq!(default_tag_low_cardinality_max(), 100_000);
    }
}

#[cfg(test)]
mod replicate_body_limit_tests {
    use super::ClusterConfig;

    fn base_cluster() -> ClusterConfig {
        ClusterConfig {
            enabled: true,
            node_id: 1,
            cluster_addr: "127.0.0.1:8086".into(),
            peers: String::new(),
            heartbeat_interval_secs: 2,
            heartbeat_miss_threshold: 5,
            anti_entropy_enabled: false,
            anti_entropy_interval_secs: 60,
            replication_log_dir: "./replication_log".into(),
            raft_dir: "./raft".into(),
            replication_max_retries: 5,
            replication_queue_depth: 8192,
            replication_max_inflight_batches: 8,
            replication_max_coalesce_body_bytes: 8 * 1024 * 1024,
            internal_http2_connections: super::default_internal_http2_connections(),
            replicate_body_limit_bytes: 0,
            replicate_receiver_queue_depth: 1024,
            replicate_receiver_workers: 1,
            replication_truncate_stale_peer_multiplier: 2,
            raft_heartbeat_interval_ms: None,
            raft_election_timeout_ms: None,
            raft_snapshot_threshold: None,
            raft_rpc_timeout_secs: super::default_raft_rpc_timeout_secs(),
            control_port: 0,
            replication: super::ReplicationConfig::default(),
        }
    }

    #[test]
    fn auto_limit_uses_four_times_coalesce_when_larger_than_write_cap() {
        let c = base_cluster();
        assert_eq!(
            c.effective_replicate_body_limit_bytes(25 * 1024 * 1024),
            32 * 1024 * 1024
        );
    }

    #[test]
    fn auto_limit_uses_write_cap_when_coalesce_times_four_is_smaller() {
        let mut c = base_cluster();
        c.replication_max_coalesce_body_bytes = 1024;
        assert_eq!(
            c.effective_replicate_body_limit_bytes(25 * 1024 * 1024),
            25 * 1024 * 1024
        );
    }

    #[test]
    fn explicit_limit_overrides_auto() {
        let mut c = base_cluster();
        c.replicate_body_limit_bytes = 64 * 1024 * 1024;
        assert_eq!(
            c.effective_replicate_body_limit_bytes(25 * 1024 * 1024),
            64 * 1024 * 1024
        );
    }

    /// Shard-map op gates are opt-*outs* for a rolling upgrade, not opt-ins for
    /// the feature. Defaulting one off leaves the behaviour it guards inert for
    /// everyone who never finds the flag.
    #[test]
    fn shard_map_op_gates_default_on() {
        let s = super::ShardingConfig::default();
        assert!(s.add_peer_proposals_enabled);
        assert!(s.remove_peer_proposals_enabled);
        assert_eq!(
            s.movement_budget_bytes_per_sec,
            50 * 1024 * 1024,
            "convergence-tier moves share a 50 MiB/s cluster-wide cap"
        );
        assert!(s.transfer_clear_proposals_enabled);
    }
}

#[cfg(test)]
mod admission_tests {

    /// The operator's CRD defaulted both to 1000, which Raft refuses at
    /// startup; a 6-node UAT cluster crash-looped on it.
    #[test]
    fn raft_heartbeat_must_be_below_the_election_timeout() {
        let mut c = crate::config::HyperbytedbConfig::load(None).unwrap();
        c.cluster.enabled = true;
        assert_eq!(c.cluster.raft_timing_ms(), (333, 1000));
        assert!(c.validate().is_ok());
        c.cluster.raft_election_timeout_ms = Some(3000);
        assert_eq!(c.cluster.raft_timing_ms(), (1000, 3000));
        c.cluster.raft_heartbeat_interval_ms = Some(1000);
        c.cluster.raft_election_timeout_ms = Some(1000);
        let err = c.validate().unwrap_err();
        assert!(err.contains("raft_heartbeat_interval_ms (1000)"), "{err}");
        c.cluster.enabled = false;
        assert!(c.validate().is_ok(), "no Raft without a cluster");
    }

    /// A token peers cannot send as a header is refused at startup, without
    /// echoing the secret.
    #[test]
    fn cluster_token_must_be_a_valid_header_value() {
        let mut c = crate::config::HyperbytedbConfig::load(None).unwrap();
        for ok in ["", "Zx9_-.~+/=AbC"] {
            c.auth.cluster_token = Some(ok.into());
            assert!(c.validate().is_ok(), "{ok:?}");
        }
        for bad in ["s3cret\n", " s3cret", "s3 cret", "s3cret\t", "sécret"] {
            c.auth.cluster_token = Some(bad.into());
            let err = c.validate().unwrap_err();
            assert!(err.contains("auth.cluster_token"), "{bad:?}: {err}");
            assert!(
                !err.contains("s3"),
                "the error must not show the token: {err}"
            );
        }
    }

    use super::{INFLIGHT_WRITES_PER_CPU, resolve_max_inflight_writes};

    #[test]
    fn an_explicit_limit_wins_and_zero_scales_with_cpus() {
        assert_eq!(resolve_max_inflight_writes(100, 6), 100);
        assert_eq!(
            resolve_max_inflight_writes(0, 6),
            6 * INFLIGHT_WRITES_PER_CPU
        );
        assert_eq!(resolve_max_inflight_writes(0, 0), INFLIGHT_WRITES_PER_CPU);
    }
}

#[cfg(test)]
mod legacy_config_tests {
    /// The split-transfer reconciliation that read this key is gone, but
    /// existing config files still set it and must keep loading.
    #[test]
    fn old_config_with_transfer_clear_proposals_still_loads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            "[sharding]\ntransfer_clear_proposals_enabled = false\n",
        )
        .unwrap();
        let cfg = super::HyperbytedbConfig::load(Some(path.to_str().unwrap())).unwrap();
        assert!(!cfg.sharding.transfer_clear_proposals_enabled);
    }
}
