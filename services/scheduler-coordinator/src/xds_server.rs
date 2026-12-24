//! Embedded Envoy Delta-xDS Control Plane.
//!
//! Maintains the authoritative in-memory `virtual_shard_id -> Scheduler Node` routing
//! table, broadcasts incremental `< 50ms` `XdsDelta` updates on shard ownership changes,
//! reconciles against ScyllaDB `shard_leases`, and tracks per-Envoy ACK/NACK versions
//! to preserve last-known-good routing on config rejection.

use parking_lot::RwLock;
use scylla_kit::ShardLeaseRecord;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::broadcast;

/// Single route entry pushed via Envoy Delta-xDS (`x-virtual-shard-id -> Scheduler Node endpoint`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardRouteEntry {
    pub virtual_shard_id: u32,
    pub owner_node_id: String,
    pub owner_az: String,
    pub grpc_endpoint: String,
    pub fencing_token: u64,
}

/// Incremental Delta-xDS update pushed in `< 50ms` whenever a shard changes ownership or token.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct XdsDelta {
    pub version: u64,
    pub nonce: String,
    pub upserted: Vec<ShardRouteEntry>,
    pub removed_shards: Vec<u32>,
}

/// Full point-in-time xDS routing table snapshot (used for initial Envoy bootstrap & 30s audit).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct XdsSnapshot {
    pub version: u64,
    pub routes: BTreeMap<u32, ShardRouteEntry>,
}

#[derive(Debug, Clone, Default)]
struct XdsInner {
    version: u64,
    routes: BTreeMap<u32, ShardRouteEntry>,
    /// Tracks last ACKed version per Envoy proxy instance for NACK rollback safety.
    acked_versions: BTreeMap<String, u64>,
    nack_count: u64,
}

/// Native Envoy Delta-xDS Control Plane embedded in `scheduler-coordinator`.
#[derive(Clone)]
pub struct XdsControlPlane {
    inner: Arc<RwLock<XdsInner>>,
    delta_tx: broadcast::Sender<XdsDelta>,
}

impl Default for XdsControlPlane {
    fn default() -> Self {
        Self::new()
    }
}

impl XdsControlPlane {
    /// Initializes an empty xDS control plane at version 0 with a delta broadcast channel.
    pub fn new() -> Self {
        let (delta_tx, _) = broadcast::channel(256);
        Self {
            inner: Arc::new(RwLock::new(XdsInner::default())),
            delta_tx,
        }
    }

    /// Publishes an incremental Delta-xDS update (`upserted` routes) and notifies all Envoy subscribers.
    pub fn publish_upsert(&self, entries: Vec<ShardRouteEntry>) -> XdsDelta {
        // Bump version monotonically under the write lock so every delta has a unique
        // nonce and subscribers observe route updates in strict causal order.
        let mut st = self.inner.write();
        st.version += 1;
        for entry in &entries {
            st.routes.insert(entry.virtual_shard_id, entry.clone());
        }
        let delta = XdsDelta {
            version: st.version,
            nonce: format!("nonce-{}", st.version),
            upserted: entries,
            removed_shards: Vec::new(),
        };
        let _ = self.delta_tx.send(delta.clone());
        delta
    }

    /// Reconciles the in-memory xDS table against authoritative ScyllaDB `shard_leases` (30s audit).
    pub fn reconcile_from_leases(
        &self,
        leases: &[ShardLeaseRecord],
        endpoint_resolver: impl Fn(&str) -> String,
    ) -> Option<XdsDelta> {
        // Diff under a read lock first so steady-state 30s audits with zero drift
        // avoid acquiring a write lock or emitting redundant xDS version bumps.
        let mut changed = Vec::new();
        {
            let st = self.inner.read();
            for lease in leases {
                let candidate = ShardRouteEntry {
                    virtual_shard_id: lease.virtual_shard_id,
                    owner_node_id: lease.owner_node_id.clone(),
                    owner_az: lease.owner_az.clone(),
                    grpc_endpoint: endpoint_resolver(&lease.owner_node_id),
                    fencing_token: lease.fencing_token,
                };
                if st.routes.get(&lease.virtual_shard_id) != Some(&candidate) {
                    changed.push(candidate);
                }
            }
        }
        if changed.is_empty() {
            None
        } else {
            Some(self.publish_upsert(changed))
        }
    }

    /// Envoy ACK handler: records that `envoy_id` safely converged to `version`.
    pub fn handle_ack(&self, envoy_id: &str, version: u64) {
        self.inner
            .write()
            .acked_versions
            .insert(envoy_id.to_string(), version);
    }

    /// Envoy NACK handler: retains last-known-good `acked_version` (never corrupts Envoy routing)
    /// and returns the rollback version Envoy remains pinned to.
    pub fn handle_nack(&self, envoy_id: &str, _rejected_version: u64, _reason: &str) -> u64 {
        // Bump version monotonically under the write lock so every delta has a unique
        // nonce and subscribers observe route updates in strict causal order.
        let mut st = self.inner.write();
        st.nack_count += 1;
        *st.acked_versions.get(envoy_id).unwrap_or(&0)
    }

    /// Returns the cumulative number of Envoy NACKs recorded by this control plane.
    pub fn nack_count(&self) -> u64 {
        self.inner.read().nack_count
    }

    /// Returns a consistent point-in-time snapshot of all shard routes and the current version.
    pub fn snapshot(&self) -> XdsSnapshot {
        let st = self.inner.read();
        XdsSnapshot {
            version: st.version,
            routes: st.routes.clone(),
        }
    }

    /// Looks up the current route entry for a single `virtual_shard_id`.
    pub fn route_for_shard(&self, virtual_shard_id: u32) -> Option<ShardRouteEntry> {
        self.inner.read().routes.get(&virtual_shard_id).cloned()
    }

    /// Subscribes to incremental `XdsDelta` pushes emitted on every route mutation.
    pub fn subscribe_deltas(&self) -> broadcast::Receiver<XdsDelta> {
        self.delta_tx.subscribe()
    }
}
