//! Bringing this node up to date from a peer: on join and on reconnect.
//! It fetches through [`PeerRpc`](crate::ports::peer_rpc::PeerRpc) and
//! applies what it gets to this node's metadata, WAL and shard map.

use std::sync::Arc;
use std::time::Duration;

use crate::application::ingest_metadata::{IngestCardinalityLimits, prepare_batch_metadata};
use crate::application::wal_append::append_points_with_prepared;
use crate::domain::cluster::membership::{NodeState, SharedMembership};
use crate::domain::cluster::peer_rpc::PeerRpcError;
use crate::domain::cluster::sync::{JoinRequest, SyncManifest};
use crate::error::HyperbytedbError;
use crate::ports::metadata::MetadataPort;
use crate::ports::peer_rpc::SharedPeerRpc;
use crate::ports::points_sink::PointsSinkPort;
use crate::ports::sharding::ShardMapPort;
use crate::ports::wal::WalPort;

/// Each sync request's deadline (the old sync client's timeout).
const SYNC_TIMEOUT: Duration = Duration::from_secs(300);
/// WAL entries asked for per catch-up request.
const WAL_BATCH: u32 = 5000;

/// Rows asked for per page when copying a peer's stored rows.
const ROWS_PAGE: usize = 20_000;
/// Times one page is asked for before the copy gives up (it is triggered
/// again, from the start).
const ROWS_PAGE_ATTEMPTS: u32 = 5;

/// Waits a short while until this node has applied a Raft index; whether it
/// has.
pub type AppliedThrough = Arc<
    dyn Fn(u64) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>> + Send + Sync,
>;

/// The database a metadata key belongs to: `db:<db>`, or
/// `meas:`/`cq:`/`mv:`/`tombstone:<db>:...`. None for users and settings.
fn owning_database(key: &str) -> Option<&str> {
    if let Some(name) = key.strip_prefix("db:") {
        return Some(name);
    }
    ["meas:", "cq:", "mv:", "tombstone:"]
        .iter()
        .find_map(|p| key.strip_prefix(p))
        .and_then(|rest| rest.split(':').next())
}

/// A sync call's error: a peer that did not answer is `PeerUnreachable`
/// (`transport`), one that answered with an error status `SyncFailed`
/// (`status`), as the sync client mapped them.
fn sync_err(e: PeerRpcError, transport: &str, status: &str) -> HyperbytedbError {
    match e {
        PeerRpcError::Status { code, .. } => {
            HyperbytedbError::SyncFailed(format!("{status}: {code}"))
        }
        PeerRpcError::Unreachable(e) => {
            HyperbytedbError::PeerUnreachable(format!("{transport}: {e}"))
        }
    }
}

pub struct CatchUpService {
    node_id: u64,
    node_addr: String,
    membership: SharedMembership,
    metadata: Arc<dyn MetadataPort>,
    wal: Arc<dyn WalPort>,
    points_sink: Option<Arc<dyn PointsSinkPort>>,
    max_points_per_request: usize,
    rpc: SharedPeerRpc,
    /// Static peer addresses from config, used as fallback when the
    /// membership has no active peers yet (Raft hasn't formed).
    fallback_peer_addrs: Vec<String>,
    shard_map: Option<Arc<dyn ShardMapPort>>,
    runtime_settings: Option<Arc<crate::application::runtime_settings::RuntimeSettings>>,
    /// The databases this node has applied DROP DATABASE for, by Raft index:
    /// a peer snapshot from before the drop must not bring one back.
    dropped: Option<crate::domain::cluster::dropped::DroppedDatabases>,
    applied_through: Option<AppliedThrough>,
    /// First wait before a page is asked for again; doubles each time.
    rows_page_retry: Duration,
}

impl CatchUpService {
    pub fn new(
        node_id: u64,
        node_addr: String,
        membership: SharedMembership,
        metadata: Arc<dyn MetadataPort>,
        wal: Arc<dyn WalPort>,
        fallback_peer_addrs: Vec<String>,
        rpc: SharedPeerRpc,
    ) -> Self {
        Self::with_points_sink(
            node_id,
            node_addr,
            membership,
            metadata,
            wal,
            None,
            0,
            fallback_peer_addrs,
            rpc,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_points_sink(
        node_id: u64,
        node_addr: String,
        membership: SharedMembership,
        metadata: Arc<dyn MetadataPort>,
        wal: Arc<dyn WalPort>,
        points_sink: Option<Arc<dyn PointsSinkPort>>,
        max_points_per_request: usize,
        fallback_peer_addrs: Vec<String>,
        rpc: SharedPeerRpc,
    ) -> Self {
        Self {
            node_id,
            node_addr,
            membership,
            metadata,
            wal,
            points_sink,
            max_points_per_request,
            rpc,
            fallback_peer_addrs,
            shard_map: None,
            runtime_settings: None,
            dropped: None,
            applied_through: None,
            rows_page_retry: Duration::from_secs(2),
        }
    }

    /// This node's runtime settings, so synced `SET`s apply at once.
    pub fn with_runtime_settings(
        mut self,
        settings: Arc<crate::application::runtime_settings::RuntimeSettings>,
    ) -> Self {
        self.runtime_settings = Some(settings);
        self
    }

    pub fn with_dropped_databases(
        mut self,
        dropped: crate::domain::cluster::dropped::DroppedDatabases,
    ) -> Self {
        self.dropped = Some(dropped);
        self
    }

    /// How to wait for this node's Raft state machine. Without it (Raft has
    /// not started) nothing waits.
    pub fn with_applied_through(mut self, wait: AppliedThrough) -> Self {
        self.applied_through = Some(wait);
        self
    }

    pub fn with_shard_map(mut self, map: Arc<dyn ShardMapPort>) -> Self {
        self.shard_map = Some(map);
        self
    }

    /// Reconnect after a disconnect: detect WAL gap and do WAL catch-up or
    /// a full metadata re-sync when the gap is large.
    ///
    /// Sharded: metadata and the shard map only. A node's WAL holds the writes
    /// it took, numbered by its own sequence, so "the gap" compared unrelated
    /// numbers, and the catch-up copied another node's regions into this
    /// one's store. On n3 that took ~20 minutes per reconnect with the node
    /// Syncing (not ready). A sharded replica gets missed writes from hinted
    /// handoff, and a new copy of a region from a learner stage.
    pub async fn reconnect_sync(&self) -> Result<bool, HyperbytedbError> {
        let peer_addr = self.pick_sync_peer().await;
        let peer_addr = match peer_addr {
            Some(addr) => addr,
            None => {
                tracing::info!("no peers available for reconnect sync");
                return Ok(false);
            }
        };

        tracing::debug!(peer = %peer_addr, "starting reconnect sync");

        if self.shard_map.is_some() {
            self.sync_metadata(&peer_addr).await?;
            self.sync_shard_map(&peer_addr).await?;
            tracing::info!("reconnect sync complete (metadata and shard map), node is Active");
            return Ok(true);
        }

        let manifest = self.get_manifest(&peer_addr).await?;
        let local_wal_seq = self.wal.last_sequence().await?;
        let remote_wal_seq = manifest.wal_last_seq;

        let gap = remote_wal_seq.saturating_sub(local_wal_seq);
        tracing::debug!(
            local_wal_seq = local_wal_seq,
            remote_wal_seq = remote_wal_seq,
            gap = gap,
            "reconnect gap analysis"
        );

        const SMALL_GAP_THRESHOLD: u64 = 10_000;

        if gap == 0 {
            tracing::debug!("no WAL gap, node is current");
        } else if gap <= SMALL_GAP_THRESHOLD {
            tracing::debug!(
                gap = gap,
                "small gap detected, performing WAL catch-up (staying Active)"
            );
            let (applied, _) = self.wal_catchup(&peer_addr, local_wal_seq).await?;
            let local_after = self.wal.last_sequence().await?;
            verify_catchup_progress(local_wal_seq, remote_wal_seq, applied, local_after)?;
        } else {
            {
                let mut m = self.membership.write().await;
                m.begin_sync_to_syncing(self.node_id);
            }
            tracing::info!(
                gap = gap,
                "large gap detected, performing metadata sync + WAL catch-up"
            );

            self.sync_metadata(&peer_addr).await?;
            self.sync_shard_map(&peer_addr).await?;

            let updated_wal_seq = self.wal.last_sequence().await?;
            let (applied, _) = self.wal_catchup(&peer_addr, updated_wal_seq).await?;
            let local_after = self.wal.last_sequence().await?;
            verify_catchup_progress(updated_wal_seq, remote_wal_seq, applied, local_after)?;

            {
                let mut m = self.membership.write().await;
                m.complete_sync_to_active(self.node_id);
            }
        }

        tracing::info!("reconnect sync complete, node is Active");
        Ok(true)
    }

    /// Perform the full node join / sync protocol.
    /// Returns Ok(true) if sync was needed and performed, Ok(false) if no sync needed.
    pub async fn join_and_sync(&self) -> Result<bool, HyperbytedbError> {
        let peer_addr = self.pick_sync_peer().await;
        let peer_addr = match peer_addr {
            Some(addr) => addr,
            None => {
                tracing::info!("no peers available for sync, starting as first node");
                return Ok(false);
            }
        };

        tracing::info!(peer = %peer_addr, "starting node join and sync");

        if let Err(e) = self.send_join_request(&peer_addr).await {
            tracing::debug!(error = %e, "join request failed (raft leader may add us separately), continuing sync");
        }

        let manifest = self.get_manifest(&peer_addr).await?;
        let local_wal_seq = self.wal.last_sequence().await?;

        tracing::debug!(
            databases = manifest.databases.len(),
            local_wal_seq = local_wal_seq,
            remote_wal_seq = manifest.wal_last_seq,
            "received sync manifest from peer"
        );

        self.sync_metadata(&peer_addr).await?;
        // Install the committed map before any region data movement so the
        // joiner's map_version matches the cluster at Active.
        //
        // Best-effort: `/internal/shard/map` only exists on peers that have
        // sharding enabled and run a build that serves it, so a 404 here says
        // nothing about whether this node can catch up its WAL. Failing hard
        // used to abort the join before `wal_catchup`, and after the retries
        // were exhausted the node went Active having synced nothing at all.
        // Skipping is safe: without a map there are no regions to move below,
        // and the leader's own catch-up check gates placement onto this node.
        if let Err(e) = self.sync_shard_map(&peer_addr).await {
            tracing::warn!(
                error = %e,
                peer = %peer_addr,
                "shard map install failed; continuing with WAL catch-up"
            );
        }

        // Sharded: no WAL catch-up (see `reconnect_sync`). A joiner gets a
        // region's rows when it is added as a learner and staged.
        if self.shard_map.is_none() {
            let (applied, _) = self.wal_catchup(&peer_addr, local_wal_seq).await?;
            let local_after = self.wal.last_sequence().await?;
            verify_catchup_progress(local_wal_seq, manifest.wal_last_seq, applied, local_after)?;
        }

        let mut m = self.membership.write().await;
        m.complete_sync_to_active(self.node_id);
        tracing::info!("node sync complete, transitioned to Active");
        Ok(true)
    }

    async fn pick_sync_peer(&self) -> Option<String> {
        let m = self.membership.read().await;
        if let Some(peer) = m.active_peers(self.node_id).first() {
            return Some(peer.addr.clone());
        }
        drop(m);

        for addr in &self.fallback_peer_addrs {
            if addr == &self.node_addr {
                continue;
            }
            if self.rpc.ping(addr, SYNC_TIMEOUT).await.is_ok() {
                tracing::debug!(peer = %addr, "using fallback peer for sync");
                return Some(addr.clone());
            }
        }
        None
    }

    async fn send_join_request(&self, peer_addr: &str) -> Result<(), HyperbytedbError> {
        let req = JoinRequest {
            node_id: Some(self.node_id),
            addr: self.node_addr.clone(),
        };
        let join_resp = match self.rpc.join(peer_addr, &req, SYNC_TIMEOUT).await {
            Ok(r) => r,
            Err(PeerRpcError::Status { code, .. }) => {
                return Err(HyperbytedbError::ClusterUnavailable(format!(
                    "join request rejected: {code}"
                )));
            }
            Err(PeerRpcError::Unreachable(e)) => {
                return Err(HyperbytedbError::PeerUnreachable(format!(
                    "join request failed: {e}"
                )));
            }
        };

        let mut m = self.membership.write().await;
        *m = join_resp.membership;
        m.set_state(self.node_id, NodeState::Syncing);

        tracing::debug!(
            assigned_id = join_resp.assigned_node_id,
            membership_version = m.version,
            "joined cluster, syncing"
        );

        Ok(())
    }

    async fn get_manifest(&self, peer_addr: &str) -> Result<SyncManifest, HyperbytedbError> {
        self.rpc
            .sync_manifest(peer_addr, SYNC_TIMEOUT)
            .await
            .map_err(|e| sync_err(e, "manifest request failed", "manifest request failed"))
    }

    async fn sync_metadata(&self, peer_addr: &str) -> Result<(), HyperbytedbError> {
        let snapshot = self
            .rpc
            .sync_metadata_snapshot(peer_addr, SYNC_TIMEOUT)
            .await
            .map_err(|e| sync_err(e, "metadata sync failed", "metadata sync failed"))?;

        tracing::debug!(
            entries = snapshot.entries.len(),
            "importing metadata snapshot"
        );

        for entry in &snapshot.entries {
            if let Some(db) = owning_database(&entry.key)
                && self
                    .dropped
                    .as_ref()
                    .is_some_and(|d| d.dropped_after(db, snapshot.applied_index))
            {
                tracing::info!(
                    db,
                    key = %entry.key,
                    peer_applied_index = snapshot.applied_index,
                    "skipping a database this node dropped after the peer's snapshot"
                );
                continue;
            }
            self.import_metadata_entry(entry).await?;
        }

        if let Some(sink) = &self.points_sink
            && let Err(e) = sink.refresh_schema_cache().await
        {
            tracing::warn!(
                error = %e,
                "failed to refresh chDB schema cache after metadata sync"
            );
        }

        tracing::debug!("metadata sync complete");
        Ok(())
    }

    /// Copy the peer's committed shard map so `map_version` matches before
    /// region rows are transferred onto this joiner.
    pub async fn sync_shard_map(&self, peer_addr: &str) -> Result<(), HyperbytedbError> {
        let Some(shard_map) = self.shard_map.as_ref() else {
            return Ok(());
        };
        let remote = self
            .rpc
            .shard_map(peer_addr, SYNC_TIMEOUT)
            .await
            .map_err(|e| sync_err(e, "shard map request failed", "shard map request failed"))?;
        let version = remote.map_version;

        // Never move the map backwards. `map_version` counts local applies and
        // the sync peer is whichever Active node came first out of a HashMap —
        // not the leader, and not necessarily the most-applied node. Installing
        // an older snapshot would drop ops Raft will never redeliver, because
        // `replace_map` bypasses the state machine and leaves `last_applied`
        // untouched; every later op would then fail StaleEpoch/UnknownRegion
        // and the node would silently stop owning regions it holds data for.
        let local = shard_map.snapshot().await?.map_version;
        if !remote_map_is_newer(version, local) {
            tracing::info!(
                peer = %peer_addr,
                remote_map_version = version,
                local_map_version = local,
                "peer shard map is not newer; keeping local map"
            );
            return Ok(());
        }

        shard_map.replace_map(remote).await?;
        tracing::info!(
            peer = %peer_addr,
            map_version = version,
            "installed peer shard map before region movement"
        );
        Ok(())
    }

    async fn import_metadata_entry(
        &self,
        entry: &crate::domain::cluster::sync::MetadataEntry,
    ) -> Result<(), HyperbytedbError> {
        use crate::domain::database::Database;
        use crate::ports::metadata::{ContinuousQueryDef, MeasurementMeta, StoredUser};

        if entry.key.starts_with("pq:") {
            tracing::trace!(key = %entry.key, "skipping legacy pq: metadata row");
            return Ok(());
        }

        if let Some(_db_name) = entry.key.strip_prefix("db:") {
            let db: Database = serde_json::from_slice(&entry.value)
                .map_err(|e| HyperbytedbError::Metadata(format!("parse db: {e}").into()))?;
            self.metadata.create_database(&db.name).await?;
            for rp in &db.retention_policies {
                self.metadata
                    .create_retention_policy(&db.name, rp.clone())
                    .await?;
            }
        } else if entry.key.starts_with("meas:") {
            let parts: Vec<&str> = entry.key.splitn(4, ':').collect();
            if parts.len() == 4 {
                let db = parts[1];
                let rp = parts[2];
                let meta: MeasurementMeta = serde_json::from_slice(&entry.value)
                    .map_err(|e| HyperbytedbError::Metadata(format!("parse meas: {e}").into()))?;
                self.metadata.register_measurement(db, rp, &meta).await?;
            }
        } else if let Some(username) = entry.key.strip_prefix("user:") {
            let user: StoredUser = serde_json::from_slice(&entry.value)
                .map_err(|e| HyperbytedbError::Metadata(format!("parse user: {e}").into()))?;
            // A peer that has not applied DROP USER yet must not put the
            // user back on a node that already has.
            if self.metadata.user_was_dropped(username).await? {
                tracing::info!(user = username, "skipping metadata sync of a dropped user");
            } else {
                // Whole, so a node that syncs keeps every user's grants.
                self.metadata.put_user(username, &user).await?;
            }
        } else if entry.key.starts_with("tombstone:") {
            let parts: Vec<&str> = entry.key.splitn(5, ':').collect();
            if parts.len() == 5 {
                let db = parts[1];
                let rp = parts[2];
                let meas = parts[3];
                let id = parts[4];
                let predicate = std::str::from_utf8(&entry.value).map_err(|e| {
                    HyperbytedbError::Metadata(
                        format!("invalid UTF-8 in tombstone value for {db}/{rp}/{meas}: {e}")
                            .into(),
                    )
                })?;
                // Under the peer's id: a resync then overwrites the tombstone
                // instead of adding a copy. Copies doubled with every sync
                // between two nodes, and every copy is a predicate the
                // query engine splices into each query on the measurement.
                self.metadata
                    .import_tombstone(db, rp, meas, id, predicate)
                    .await?;
            }
        } else if entry.key.starts_with("cq:") {
            let parts: Vec<&str> = entry.key.splitn(3, ':').collect();
            if parts.len() == 3 {
                let db = parts[1];
                let cq: ContinuousQueryDef = serde_json::from_slice(&entry.value)
                    .map_err(|e| HyperbytedbError::Metadata(format!("parse cq: {e}").into()))?;
                self.metadata
                    .store_continuous_query(db, &cq.name, &cq)
                    .await?;
            }
        } else if let Some(name) = entry.key.strip_prefix("setting:") {
            let value: crate::domain::setting::SettingValue = serde_json::from_slice(&entry.value)
                .map_err(|e| HyperbytedbError::Metadata(format!("parse setting: {e}").into()))?;
            crate::application::runtime_settings::apply_or_store(
                self.runtime_settings.as_deref(),
                self.metadata.as_ref(),
                name,
                Some(value),
            )
            .await?;
        } else if entry.key.starts_with("mv:") {
            let parts: Vec<&str> = entry.key.splitn(3, ':').collect();
            if parts.len() == 3 {
                let db = parts[1];
                let mv: crate::ports::metadata::MaterializedViewDef =
                    serde_json::from_slice(&entry.value)
                        .map_err(|e| HyperbytedbError::Metadata(format!("parse mv: {e}").into()))?;
                self.metadata
                    .store_materialized_view(db, &mv.name, &mv)
                    .await?;
            }
        }

        Ok(())
    }

    /// Bring a node that has none of the cluster's rows up to date: the
    /// schema, what the peers' WALs still hold, then every row one of them
    /// stores. Peers replicate new writes to this node meanwhile.
    ///
    /// # Errors
    /// Any part failed; `owed` stays pending and the copy starts over at the
    /// next trigger. Rows copied before are kept: a row is stored under its
    /// own version, so having it twice changes nothing.
    pub async fn copy_rows_from_peers(
        &self,
        owed: &crate::application::cluster::rows_copy::RowsCopy,
    ) -> Result<(), HyperbytedbError> {
        let peers: Vec<String> = {
            let m = self.membership.read().await;
            m.replication_peers(self.node_id)
                .into_iter()
                .map(|p| p.addr.clone())
                .collect()
        };
        if peers.is_empty() {
            return Err(HyperbytedbError::SyncFailed(
                "no peers known yet to copy rows from".into(),
            ));
        }
        let mut manifests = Vec::new();
        let mut unreachable = None;
        for addr in &peers {
            match self.get_manifest(addr).await {
                Ok(m) => manifests.push((addr, m)),
                Err(e) => unreachable = Some(e),
            }
        }
        let source = manifests.iter().find(|(_, m)| !m.rows_copy_pending);
        // When every peer is as new as this one, the cluster has just formed
        // and none holds more than its WAL. One that does not answer may.
        if source.is_none()
            && let Some(e) = unreachable
        {
            return Err(e);
        }
        if let Some((addr, _)) = source {
            self.sync_metadata(addr).await?;
        }

        // The WALs first: a row leaves one for the store, never the other
        // way, so it is in what is read second if it was not in the first.
        // Every peer's, because the source may not have a peer's last writes.
        let mut source_cursor = 0;
        for (addr, _) in &manifests {
            let (_, cursor) = self.wal_catchup(addr, 0).await?;
            if source.is_some_and(|(s, _)| s == addr) {
                source_cursor = cursor;
            }
        }

        if let Some((addr, manifest)) = source {
            let mut rows = 0u64;
            for db in &manifest.databases {
                for m in &db.measurements {
                    rows += self
                        .copy_measurement(addr, &db.name, &m.rp, &m.name)
                        .await?;
                }
            }
            let (_, cursor) = self.wal_catchup(addr, source_cursor).await?;
            self.align_wal(cursor).await?;
            tracing::info!(peer = %addr, rows, "copied the peer's stored rows");
        }
        owed.done()
            .map_err(|e| HyperbytedbError::SyncFailed(format!("rows copied, not recorded: {e}")))
    }

    /// Continue this node's WAL sequence at the peer's, as if it had taken
    /// every write the peer did: a later reconnect asks for what lies between
    /// the two. The entry holds no points; it is there so that the sequence
    /// is durable and the flush gets past it.
    async fn align_wal(&self, peer_seq: u64) -> Result<(), HyperbytedbError> {
        if self.wal.last_sequence().await? >= peer_seq {
            return Ok(());
        }
        self.wal.skip_to(peer_seq);
        self.wal
            .append(crate::ports::wal::WalEntry {
                database: String::new(),
                retention_policy: String::new(),
                points: Vec::new(),
                origin_node_id: self.node_id,
                version: 0,
            })
            .await?;
        Ok(())
    }

    async fn copy_measurement(
        &self,
        peer_addr: &str,
        db: &str,
        rp: &str,
        measurement: &str,
    ) -> Result<u64, HyperbytedbError> {
        let mut req = crate::domain::cluster::sync::RowsRequest {
            database: db.to_string(),
            retention_policy: rp.to_string(),
            measurement: measurement.to_string(),
            after: None,
            max_rows: ROWS_PAGE,
        };
        let mut rows = 0;
        loop {
            let page = self.fetch_rows(peer_addr, &req).await?;
            rows += self.store_rows(&req, &page).await?;
            match page.next {
                Some(next) => req.after = Some(next),
                None => return Ok(rows),
            }
        }
    }

    async fn fetch_rows(
        &self,
        peer_addr: &str,
        req: &crate::domain::cluster::sync::RowsRequest,
    ) -> Result<crate::domain::cluster::sync::RowsResponse, HyperbytedbError> {
        let mut attempt = 1;
        loop {
            match self.rpc.sync_rows(peer_addr, req, SYNC_TIMEOUT).await {
                Ok(page) => return Ok(page),
                Err(e) if attempt < ROWS_PAGE_ATTEMPTS => {
                    tracing::debug!(error = %e, attempt, "page of stored rows failed, retrying");
                    tokio::time::sleep(self.rows_page_retry * (1 << (attempt - 1))).await;
                    attempt += 1;
                }
                Err(e) => {
                    return Err(sync_err(
                        e,
                        "stored rows request failed",
                        "stored rows failed",
                    ));
                }
            }
        }
    }

    /// Store a page straight in chDB. Through the WAL, the copy would take
    /// this node's sequence far past its peers' and later gaps would not show.
    async fn store_rows(
        &self,
        req: &crate::domain::cluster::sync::RowsRequest,
        page: &crate::domain::cluster::sync::RowsResponse,
    ) -> Result<u64, HyperbytedbError> {
        let (db, rp, m) = (&req.database, &req.retention_policy, &req.measurement);
        let mut rows =
            crate::application::shard_transfer::decode_transfer_body(page.body.as_bytes(), 0)?;
        if rows.is_empty() {
            return Ok(0);
        }
        let Some(sink) = &self.points_sink else {
            return Ok(0);
        };
        self.await_applied(page.applied_index).await?;
        // From the check to the insert: see `row_gate`.
        let _gate = match &self.dropped {
            Some(d) => Some(d.row_gate().await),
            None => None,
        };
        if let Some(d) = &self.dropped {
            if d.dropped_after(db, page.applied_index)
                || d.measurement_dropped_after(db, rp, m, page.applied_index)
            {
                return Ok(0);
            }
            rows.retain(|(_, p)| !d.is_deleted(db, rp, p, page.applied_index));
        }
        if rows.is_empty() || self.metadata.get_database(db).await?.is_none() {
            return Ok(0);
        }
        let (versions, points): (Vec<u64>, Vec<crate::domain::point::Point>) =
            rows.into_iter().unzip();
        prepare_batch_metadata(
            &self.metadata,
            db,
            rp,
            &points,
            &IngestCardinalityLimits::unlimited(),
            None,
        )
        .await?;
        if let Some(newest) = versions.iter().max() {
            self.wal.observe_version(*newest);
        }
        let origins = vec![0; points.len()];
        sink.write_points_versioned(db, rp, m, &origins, &versions, &points)
            .await?;
        Ok(points.len() as u64)
    }

    /// Wait until this node has applied `index`, which a peer had when it
    /// read rows. A delete applied here later would remove rows written after
    /// it.
    async fn await_applied(&self, index: u64) -> Result<(), HyperbytedbError> {
        match &self.applied_through {
            Some(wait) if index != 0 && !wait(index).await => Err(HyperbytedbError::SyncFailed(
                format!("not yet applied log index {index}, which the peer has"),
            )),
            _ => Ok(()),
        }
    }

    /// The entries applied, and the peer's last sequence among them.
    async fn wal_catchup(
        &self,
        peer_addr: &str,
        from_seq: u64,
    ) -> Result<(u64, u64), HyperbytedbError> {
        let mut cursor = from_seq;
        let mut total_entries = 0u64;

        loop {
            let wal_resp = self
                .rpc
                .sync_wal(peer_addr, cursor + 1, WAL_BATCH, SYNC_TIMEOUT)
                .await
                .map_err(|e| sync_err(e, "WAL sync request failed", "WAL sync failed"))?;

            if wal_resp.entries.is_empty() {
                break;
            }

            self.await_applied(wal_resp.applied_index).await?;
            let batch_count = wal_resp.entries.len();
            for entry in &wal_resp.entries {
                self.append_catchup_entry(entry, wal_resp.applied_index)
                    .await?;
            }

            cursor = wal_resp.last_seq;
            total_entries += batch_count as u64;

            tracing::debug!(
                entries = batch_count,
                cursor = cursor,
                "WAL catch-up batch applied"
            );
        }

        tracing::info!(total_entries = total_entries, "WAL catch-up complete");
        Ok((total_entries, cursor))
    }

    async fn append_catchup_entry(
        &self,
        entry: &crate::domain::cluster::sync::WalSyncEntry,
        applied_index: u64,
    ) -> Result<(), HyperbytedbError> {
        let mut points = entry.points.clone();
        if let Some(dropped) = &self.dropped {
            dropped.remove_deleted(
                &entry.database,
                &entry.retention_policy,
                &mut points,
                applied_index,
            );
        }
        if points.is_empty() {
            return Ok(());
        }

        prepare_batch_metadata(
            &self.metadata,
            &entry.database,
            &entry.retention_policy,
            &points,
            &IngestCardinalityLimits::unlimited(),
            None,
        )
        .await?;

        append_points_with_prepared(
            self.wal.as_ref(),
            self.points_sink.as_ref(),
            &entry.database,
            &entry.retention_policy,
            points,
            entry.origin_node_id,
            self.max_points_per_request,
            entry.version,
        )
        .await?;
        Ok(())
    }
}

/// Whether a peer's shard map may replace the local one.
///
/// Strictly-newer only. Equal is a no-op, and older must be refused: a sync
/// peer is whichever Active node came first out of a `HashMap`, so it is not
/// necessarily the leader or the most-applied node.
#[must_use]
pub fn remote_map_is_newer(remote_version: u64, local_version: u64) -> bool {
    remote_version > local_version
}

/// Fail closed when the peer advertises a higher WAL watermark but returns no
/// readable entries — usually because the leader truncated past the gap.
fn verify_catchup_progress(
    local_seq_before: u64,
    remote_wal_seq: u64,
    entries_applied: u64,
    local_seq_after: u64,
) -> Result<(), HyperbytedbError> {
    if remote_wal_seq <= local_seq_before {
        return Ok(());
    }
    if entries_applied == 0 && local_seq_after <= local_seq_before {
        return Err(HyperbytedbError::SyncFailed(format!(
            "peer reports wal_last_seq={remote_wal_seq} but returned no WAL entries from seq {}",
            local_seq_before + 1
        )));
    }
    Ok(())
}

// Real TCP listeners (or a second runtime): not under `cfg(madsim)`.
#[cfg(all(test, not(madsim)))]
mod tests {
    use super::{owning_database, remote_map_is_newer, verify_catchup_progress};
    use crate::error::HyperbytedbError;

    #[test]
    fn metadata_keys_name_their_database() {
        assert_eq!(owning_database("db:db0"), Some("db0"));
        assert_eq!(owning_database("meas:db0:autogen:cpu"), Some("db0"));
        assert_eq!(owning_database("cq:db0:cq1"), Some("db0"));
        assert_eq!(owning_database("mv:db0:mv1"), Some("db0"));
        assert_eq!(owning_database("tombstone:db0:autogen:cpu:id"), Some("db0"));
        assert_eq!(owning_database("user:alice"), None);
        assert_eq!(owning_database("setting:query_pool_size"), None);
    }

    /// A snapshot taken before this node's DROP DATABASE is skipped; one taken
    /// after it (the database was created again) and one from a peer that
    /// sends no index are imported.
    #[test]
    fn a_drop_after_the_snapshot_skips_the_database() {
        let dropped = crate::domain::cluster::dropped::DroppedDatabases::default();
        dropped.record("db0", 50);
        assert!(dropped.dropped_after("db0", 40));
        assert!(!dropped.dropped_after("db0", 60));
        assert!(!dropped.dropped_after("db0", 0));
        assert!(!dropped.dropped_after("db1", 40));
    }

    fn test_rpc() -> crate::ports::peer_rpc::SharedPeerRpc {
        std::sync::Arc::new(crate::adapters::cluster::http_peer_rpc::HttpPeerRpc::plain())
    }

    /// A peer that answers sync calls and counts WAL catch-up requests.
    async fn spawn_sync_peer(wal_requests: std::sync::Arc<std::sync::atomic::AtomicU64>) -> String {
        use axum::routing::{get, post};
        let app = axum::Router::new()
            .route(
                "/internal/sync/manifest",
                get(|| async {
                    axum::Json(serde_json::json!({
                        "node_id": 2, "wal_last_seq": 500_000, "databases": [],
                        "shard_map_version": 0,
                    }))
                }),
            )
            .route(
                "/internal/sync/metadata",
                get(|| async { axum::Json(serde_json::json!({ "entries": [] })) }),
            )
            .route(
                "/internal/shard/map",
                get(|| async {
                    axum::Json(serde_json::json!({
                        "map_version": 0, "next_region_id": 1, "spaces": [],
                    }))
                }),
            )
            .route(
                "/internal/sync/wal",
                get(move || {
                    let n = wal_requests.clone();
                    async move {
                        n.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        axum::http::StatusCode::INTERNAL_SERVER_ERROR
                    }
                }),
            )
            .route(
                "/internal/membership/join",
                post(|| async { axum::http::StatusCode::OK }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        addr
    }

    /// A node that syncs gets every user whole. Importing through
    /// `create_user` dropped grants: on n3 all six UAT nodes restarted after
    /// the grants were made, and Telegraf's writes were refused from then on.
    #[tokio::test]
    async fn a_synced_user_keeps_its_grants() {
        use crate::adapters::metadata::rocksdb_meta::RocksDbMetadata;
        use crate::adapters::wal::rocksdb_wal::RocksDbWal;
        use crate::domain::cluster::membership::{ClusterMembership, new_shared};
        use crate::domain::user::{DatabasePrivilege, StoredUser};
        use crate::ports::metadata::MetadataPort;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let metadata = Arc::new(RocksDbMetadata::open(dir.path().join("meta")).unwrap());
        let client = super::CatchUpService::new(
            1,
            "127.0.0.1:1".into(),
            new_shared(ClusterMembership::new()),
            metadata.clone(),
            Arc::new(RocksDbWal::open(dir.path().join("wal")).unwrap()),
            Vec::new(),
            test_rpc(),
        );
        let user = StoredUser {
            password_hash: "hash".into(),
            admin: false,
            created_at: "now".into(),
            privileges: [("telegraf".to_string(), DatabasePrivilege::Write)].into(),
        };
        client
            .import_metadata_entry(&crate::domain::cluster::sync::MetadataEntry {
                key: "user:telegraf".into(),
                value: serde_json::to_vec(&user).unwrap(),
            })
            .await
            .unwrap();
        let got = metadata.get_user("telegraf").await.unwrap().unwrap();
        assert_eq!(
            got.privileges.get("telegraf"),
            Some(&DatabasePrivilege::Write)
        );
        assert_eq!(got.password_hash, "hash");
    }

    /// A sharded node never pulls a peer's WAL to sync: not on reconnect and
    /// not on join. Comparing its own WAL sequence with a peer's compared
    /// unrelated numbers, and copied the peer's regions into this node (~20
    /// minutes per reconnect on n3, with the node not ready meanwhile).
    #[tokio::test]
    async fn a_sharded_node_syncs_without_pulling_a_peer_wal() {
        use crate::adapters::metadata::rocksdb_meta::RocksDbMetadata;
        use crate::adapters::sharding::rocksdb_shard_map::RocksDbShardMap;
        use crate::adapters::wal::rocksdb_wal::RocksDbWal;
        use crate::domain::cluster::membership::{
            ClusterMembership, NodeInfo, NodeState, new_shared,
        };
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};

        let wal_requests = Arc::new(AtomicU64::new(0));
        let peer = spawn_sync_peer(wal_requests.clone()).await;
        let dir = tempfile::tempdir().unwrap();
        let mut m = ClusterMembership::new();
        m.add_node(NodeInfo {
            node_id: 2,
            addr: peer,
            state: NodeState::Active,
            joined_at: 0,
            last_heartbeat: 0,
            needs_sync: false,
            consecutive_misses: 0,
        });
        std::fs::create_dir_all(dir.path().join("meta")).unwrap();
        let client = super::CatchUpService::new(
            1,
            "127.0.0.1:1".into(),
            new_shared(m),
            Arc::new(RocksDbMetadata::open(dir.path().join("meta2")).unwrap()),
            Arc::new(RocksDbWal::open(dir.path().join("wal")).unwrap()),
            Vec::new(),
            test_rpc(),
        )
        .with_shard_map(Arc::new(
            RocksDbShardMap::open(&dir.path().join("meta"), true).unwrap(),
        ));

        assert!(client.reconnect_sync().await.unwrap());
        client.join_and_sync().await.unwrap();
        assert_eq!(wal_requests.load(Ordering::SeqCst), 0);
    }

    /// Keeps the `(version, line)` of every row stored.
    #[derive(Default)]
    struct RowSink(std::sync::Mutex<Vec<(u64, i64)>>);

    #[async_trait::async_trait]
    impl crate::ports::points_sink::PointsSinkPort for RowSink {
        async fn write_points(
            &self,
            _db: &str,
            _rp: &str,
            _measurement: &str,
            _origins: &[u64],
            ingest_seq_base: u64,
            points: &[crate::domain::point::Point],
        ) -> Result<crate::ports::points_sink::WriteAck, HyperbytedbError> {
            let mut rows = self.0.lock().unwrap();
            for (i, p) in points.iter().enumerate() {
                rows.push((ingest_seq_base + i as u64, p.timestamp));
            }
            Ok(crate::ports::points_sink::WriteAck {
                min_time: 0,
                max_time: 0,
                row_count: points.len(),
            })
        }
    }

    /// A peer at WAL sequence 500 that has flushed and trimmed all of it. It
    /// stores two pages of rows, refuses the second page `refusals` times,
    /// and read them at Raft index 7.
    async fn spawn_flushed_peer(refusals: u64, pending: bool) -> String {
        use axum::Json;
        use axum::response::IntoResponse;
        use axum::routing::{get, post};
        use std::sync::atomic::{AtomicU64, Ordering};
        let left = std::sync::Arc::new(AtomicU64::new(refusals));
        let app = axum::Router::new()
            .route(
                "/internal/sync/manifest",
                get(move || async move {
                    Json(serde_json::json!({
                        "node_id": 2, "wal_last_seq": 500, "rows_copy_pending": pending,
                        "databases": [{
                            "name": "db", "retention_policies": [], "users": [],
                            "continuous_queries": [], "tombstones": [],
                            "measurements": [{"name": "cpu", "rp": "autogen"}],
                        }],
                    }))
                }),
            )
            .route(
                "/internal/sync/metadata",
                get(|| async {
                    let db = crate::domain::database::Database::new("db");
                    Json(serde_json::json!({"applied_index": 7, "entries": [
                        {"key": "db:db", "value": serde_json::to_vec(&db).unwrap()},
                    ]}))
                }),
            )
            .route(
                "/internal/sync/wal",
                get(|| async { Json(serde_json::json!({"entries": [], "last_seq": 1})) }),
            )
            .route(
                "/internal/sync/rows",
                post(
                    move |Json(req): Json<crate::domain::cluster::sync::RowsRequest>| {
                        let left = left.clone();
                        async move {
                            if req.after.is_none() {
                                return Json(serde_json::json!({
                                    "body": "#hb-versions 10:2\ncpu,host=a v=1 1\ncpu,host=a v=2 2\n",
                                    "next": {"series_id": 5, "time_nanos": 2},
                                    "applied_index": 7,
                                }))
                                .into_response();
                            }
                            assert_eq!(req.after.unwrap().time_nanos, 2);
                            if left
                                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                                .is_ok()
                            {
                                return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
                            }
                            Json(serde_json::json!({
                                "body": "#hb-versions 40:1\ncpu,host=b v=3 3\n",
                                "next": null, "applied_index": 7,
                            }))
                            .into_response()
                        }
                    },
                ),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        addr
    }

    struct Joiner {
        _dir: tempfile::TempDir,
        owed: crate::application::cluster::rows_copy::RowsCopy,
        wal: std::sync::Arc<crate::adapters::wal::rocksdb_wal::RocksDbWal>,
        sink: std::sync::Arc<RowSink>,
        dropped: crate::domain::cluster::dropped::DroppedDatabases,
        sync: super::CatchUpService,
    }

    fn joiner(peers: &[String]) -> Joiner {
        use crate::adapters::metadata::rocksdb_meta::RocksDbMetadata;
        use crate::adapters::wal::rocksdb_wal::RocksDbWal;
        use crate::domain::cluster::membership::{
            ClusterMembership, NodeInfo, NodeState, new_shared,
        };
        let dir = tempfile::tempdir().unwrap();
        let mut m = ClusterMembership::new();
        for (i, addr) in peers.iter().enumerate() {
            m.add_node(NodeInfo {
                node_id: 2 + i as u64,
                addr: addr.clone(),
                state: NodeState::Active,
                joined_at: 0,
                last_heartbeat: 0,
                needs_sync: false,
                consecutive_misses: 0,
            });
        }
        let raft = dir.path().join("raft");
        let owed = crate::application::cluster::rows_copy::RowsCopy::open(raft.to_str().unwrap());
        owed.owe().unwrap();
        let wal = std::sync::Arc::new(RocksDbWal::open(dir.path().join("wal")).unwrap());
        let sink = std::sync::Arc::new(RowSink::default());
        let dropped = crate::domain::cluster::dropped::DroppedDatabases::default();
        let sync = super::CatchUpService::with_points_sink(
            1,
            "127.0.0.1:1".into(),
            new_shared(m),
            std::sync::Arc::new(RocksDbMetadata::open(dir.path().join("meta")).unwrap()),
            wal.clone(),
            Some(sink.clone()),
            0,
            Vec::new(),
            test_rpc(),
        )
        .with_dropped_databases(dropped.clone());
        Joiner {
            _dir: dir,
            owed,
            wal,
            sink,
            dropped,
            sync,
        }
    }

    /// A node that joined got only what a peer's WAL still held, and
    /// reported itself in sync without any row flushed before it came.
    #[tokio::test]
    async fn a_node_without_data_copies_the_rows_a_peer_has_flushed() {
        use crate::ports::wal::WalPort;
        let j = joiner(&[spawn_flushed_peer(1, false).await]);
        j.sync.copy_rows_from_peers(&j.owed).await.unwrap();
        // Under the versions the peer has them, over both pages.
        assert_eq!(*j.sink.0.lock().unwrap(), [(10, 1), (11, 2), (40, 3)]);
        assert!(!j.owed.is_pending());
        // A write taken here from now on outranks the copied ones.
        assert!(j.wal.reserve_version(1) > 40);
    }

    #[tokio::test]
    async fn a_copy_that_fails_part_way_is_still_owed() {
        let j = joiner(&[spawn_flushed_peer(u64::MAX, false).await]);
        let mut sync = j.sync;
        sync.rows_page_retry = std::time::Duration::ZERO;
        sync.copy_rows_from_peers(&j.owed).await.unwrap_err();
        assert!(j.owed.is_pending());
    }

    #[tokio::test]
    async fn rows_deleted_here_since_the_peer_read_them_are_not_stored() {
        let j = joiner(&[spawn_flushed_peer(0, false).await]);
        j.dropped.record_measurement("db", "autogen", "cpu", 8);
        j.sync.copy_rows_from_peers(&j.owed).await.unwrap();
        assert!(j.sink.0.lock().unwrap().is_empty());
    }

    /// Two nodes as new as each other have nothing to copy; a third that does
    /// not answer may hold everything.
    #[tokio::test]
    async fn only_a_cluster_of_new_nodes_has_nothing_to_copy() {
        let new = spawn_flushed_peer(0, true).await;
        let j = joiner(&[new.clone(), "127.0.0.1:1".into()]);
        j.sync.copy_rows_from_peers(&j.owed).await.unwrap_err();
        assert!(j.owed.is_pending());

        let j = joiner(&[new]);
        j.sync.copy_rows_from_peers(&j.owed).await.unwrap();
        assert!(!j.owed.is_pending());
        assert!(j.sink.0.lock().unwrap().is_empty());
    }

    /// The sequence continues at the peer's, durably, and nothing is left for
    /// a delete to wait on forever: the entry that carries it can be flushed.
    #[tokio::test]
    async fn the_wal_continues_at_the_peers_sequence() {
        use crate::ports::wal::WalPort;
        let j = joiner(&[]);
        j.sync.align_wal(500).await.unwrap();
        assert_eq!(j.wal.last_sequence().await.unwrap(), 500);
        assert_eq!(j.wal.read_from(0).await.unwrap()[0].0, 500);
        // Never backwards.
        j.sync.align_wal(100).await.unwrap();
        assert_eq!(j.wal.last_sequence().await.unwrap(), 500);
    }

    #[test]
    fn remote_map_installs_only_when_strictly_newer() {
        assert!(remote_map_is_newer(10, 0), "fresh joiner takes the map");
        assert!(remote_map_is_newer(10, 9));
        assert!(!remote_map_is_newer(10, 10), "equal is a no-op");
        // The case that silently strands a node: syncing from a less-applied
        // peer would drop ops Raft never redelivers.
        assert!(!remote_map_is_newer(8, 10));
    }

    #[test]
    fn verify_catchup_progress_ok_when_caught_up() {
        verify_catchup_progress(5, 5, 0, 5).unwrap();
    }

    #[test]
    fn verify_catchup_progress_ok_when_entries_applied() {
        verify_catchup_progress(0, 4, 2, 2).unwrap();
    }

    #[test]
    fn verify_catchup_progress_err_when_gap_unreadable() {
        let err = verify_catchup_progress(0, 2, 0, 0).unwrap_err();
        assert!(matches!(err, HyperbytedbError::SyncFailed(_)));
    }
}
