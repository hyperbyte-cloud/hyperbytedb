//! Shares new measurement keys with every node of a sharded cluster.
//!
//! With sharding a node stores a measurement's schema only from rows that land
//! on it, so a node that coordinates a query can lack a field other nodes hold
//! and leave it out of `SELECT *`. When this node stores a schema with a field
//! or tag key it has not seen, it sends the schema to every peer once, in the
//! background. A peer that misses it (down, or joining later) gets it from
//! the metadata sync it runs on startup and reconnect.
//!
//! `known` holds every key this node has stored, sent or been sent, so the
//! write path pays one set lookup per changed schema and a key is sent once.
//! It is warmed from local metadata at startup, and emptied when the
//! metadata's registration epoch rises: a drop removed keys on every node,
//! and a key written again must be sent again.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::domain::cluster::membership::{NodeState, SharedMembership};
use crate::domain::cluster::sync::SchemaAnnouncement;
use crate::domain::measurement::MeasurementMeta;
use crate::error::HyperbytedbError;
use crate::ports::http_client::PeerHttpClient;
use crate::ports::metadata::{MetadataPort, SchemaChangeListener};

/// How long one announcement waits on one peer. It is not retried: a peer
/// that misses it syncs the schema when it reconnects.
const SEND_TIMEOUT: Duration = Duration::from_secs(5);

/// The keys known, as of one registration epoch.
#[derive(Default)]
struct Known {
    epoch: u64,
    keys: HashSet<String>,
}

impl Known {
    /// The keys as of `epoch`: empty if it moved on (something was dropped).
    fn at(&mut self, epoch: u64) -> &mut HashSet<String> {
        if epoch != self.epoch {
            self.epoch = epoch;
            self.keys.clear();
        }
        &mut self.keys
    }
}

pub struct SchemaGossip {
    node_id: u64,
    membership: SharedMembership,
    client: PeerHttpClient,
    known: parking_lot::Mutex<Known>,
    /// Off until [`Self::start`]: the startup sync stores the peers' schemas,
    /// which must not be sent back to them.
    active: AtomicBool,
}

impl SchemaGossip {
    pub fn new(node_id: u64, membership: SharedMembership, client: PeerHttpClient) -> Arc<Self> {
        Arc::new(Self {
            node_id,
            membership,
            client,
            known: parking_lot::Mutex::new(Known::default()),
            active: AtomicBool::new(false),
        })
    }

    /// Mark what this node stores as known, then start sending new keys. Call
    /// after the startup sync.
    pub async fn start(&self, metadata: &dyn MetadataPort) {
        match self.warm(metadata).await {
            Ok(n) => tracing::info!(measurements = n, "schema sharing started"),
            Err(e) => tracing::warn!(error = %e, "schema sharing started without a warm cache"),
        }
        self.active.store(true, Ordering::SeqCst);
    }

    fn keys(db: &str, rp: &str, meta: &MeasurementMeta) -> impl Iterator<Item = String> {
        let prefix = format!("{db}\u{1f}{rp}\u{1f}{}\u{1f}", meta.name);
        let fields = meta.field_types.keys().map(|k| format!("f\u{1f}{k}"));
        let tags = meta.tag_keys.iter().map(|k| format!("t\u{1f}{k}"));
        let rollups = meta.field_rollups.keys().map(|k| format!("r\u{1f}{k}"));
        let means = meta.mean_fields.keys().map(|k| format!("m\u{1f}{k}"));
        fields
            .chain(tags)
            .chain(rollups)
            .chain(means)
            .map(move |k| format!("{prefix}{k}"))
            .collect::<Vec<_>>()
            .into_iter()
    }

    /// Record `meta`'s keys as known without sending them: a schema a peer
    /// sent, or one this node held at startup. `epoch` is the metadata's
    /// registration epoch.
    pub fn mark_known(&self, db: &str, rp: &str, meta: &MeasurementMeta, epoch: u64) {
        self.known.lock().at(epoch).extend(Self::keys(db, rp, meta));
    }

    /// Mark every schema this node already stores as known, so a restart does
    /// not send them all again.
    pub async fn warm(&self, metadata: &dyn MetadataPort) -> Result<usize, HyperbytedbError> {
        let epoch = metadata.registration_epoch();
        let mut count = 0;
        for database in metadata.list_databases().await? {
            for rp in &database.retention_policies {
                for name in metadata
                    .list_measurements_for_rp(&database.name, &rp.name)
                    .await?
                {
                    if let Some(meta) = metadata
                        .get_measurement(&database.name, &rp.name, &name)
                        .await?
                    {
                        self.mark_known(&database.name, &rp.name, &meta, epoch);
                        count += 1;
                    }
                }
            }
        }
        Ok(count)
    }

    /// Whether `meta` has a key not yet known as of `epoch`; marks them all
    /// known.
    fn take_new(&self, db: &str, rp: &str, meta: &MeasurementMeta, epoch: u64) -> bool {
        let mut guard = self.known.lock();
        let known = guard.at(epoch);
        let mut new = false;
        for key in Self::keys(db, rp, meta) {
            new |= known.insert(key);
        }
        new
    }

    async fn announce(self: Arc<Self>, announcement: SchemaAnnouncement) {
        let peers: Vec<String> = {
            let m = self.membership.read().await;
            m.all_peers(self.node_id)
                .into_iter()
                .filter(|n| n.state != NodeState::Leaving)
                .map(|n| n.addr.clone())
                .collect()
        };
        let sends = peers.into_iter().map(|addr| {
            let request = self
                .client
                .post(format!("http://{addr}/internal/schema"))
                .json(&announcement)
                .timeout(SEND_TIMEOUT);
            async move {
                match request.send().await {
                    Ok(resp) if resp.status().is_success() => {}
                    Ok(resp) => tracing::debug!(
                        peer = %addr,
                        status = %resp.status(),
                        "schema announcement refused; the peer syncs it on reconnect"
                    ),
                    Err(e) => tracing::debug!(
                        peer = %addr,
                        error = %e,
                        "schema announcement not delivered; the peer syncs it on reconnect"
                    ),
                }
            }
        });
        futures::future::join_all(sends).await;
    }
}

impl SchemaChangeListener for Arc<SchemaGossip> {
    fn measurement_changed(&self, db: &str, rp: &str, meta: &MeasurementMeta, epoch: u64) {
        if !self.active.load(Ordering::SeqCst) || !self.take_new(db, rp, meta, epoch) {
            return;
        }
        metrics::counter!("hyperbytedb_schema_announcements_total").increment(1);
        let announcement = SchemaAnnouncement {
            database: db.to_string(),
            retention_policy: rp.to_string(),
            measurement: meta.clone(),
        };
        tokio::spawn(Arc::clone(self).announce(announcement));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::cluster::membership::{ClusterMembership, new_shared};

    fn gossip() -> Arc<SchemaGossip> {
        let auth = crate::adapters::cluster::cluster_auth::ClusterAuth::default();
        let client = crate::ports::peer_http::PeerHttp::client(
            &auth,
            crate::ports::peer_http::PeerClientOptions::with_timeout(Duration::from_secs(1)),
        );
        SchemaGossip::new(1, new_shared(ClusterMembership::new()), client)
    }

    fn meta(fields: &[&str], tags: &[&str]) -> MeasurementMeta {
        MeasurementMeta {
            name: "cpu".into(),
            field_types: fields.iter().map(|f| (f.to_string(), 0)).collect(),
            tag_keys: tags.iter().map(|t| t.to_string()).collect(),
            ..Default::default()
        }
    }

    /// A key is new once: the schema that brings it is sent, the same schema
    /// again is not, and one that adds a field is.
    #[test]
    fn a_key_is_sent_once() {
        let g = gossip();
        assert!(g.take_new("db", "autogen", &meta(&["value"], &["host"]), 0));
        assert!(!g.take_new("db", "autogen", &meta(&["value"], &["host"]), 0));
        assert!(g.take_new("db", "autogen", &meta(&["value", "idle"], &["host"]), 0));
        // Another retention policy is another schema.
        assert!(g.take_new("db", "other", &meta(&["value"], &["host"]), 0));
    }

    /// A drop raises the registration epoch and forgets what was sent: a
    /// measurement dropped and written again sends its keys again, since
    /// the peers dropped them too (seed 3000000217: `free` never came back
    /// to the coordinators after `DROP MEASUREMENT mem`).
    #[test]
    fn a_key_is_sent_again_after_a_drop() {
        let g = gossip();
        assert!(g.take_new("db", "autogen", &meta(&["free"], &["host"]), 0));
        assert!(!g.take_new("db", "autogen", &meta(&["free"], &["host"]), 0));
        assert!(g.take_new("db", "autogen", &meta(&["free"], &["host"]), 1));
        assert!(!g.take_new("db", "autogen", &meta(&["free"], &["host"]), 1));
        // A peer's schema marked known after the drop stays known.
        g.mark_known("db", "autogen", &meta(&["used"], &[]), 2);
        assert!(!g.take_new("db", "autogen", &meta(&["used"], &[]), 2));
    }

    /// A schema a peer sent is known, so storing it does not send it back.
    #[test]
    fn a_schema_from_a_peer_is_not_sent_back() {
        let g = gossip();
        g.mark_known("db", "autogen", &meta(&["value", "idle"], &["host"]), 0);
        assert!(!g.take_new("db", "autogen", &meta(&["idle"], &["host"]), 0));
    }
}
