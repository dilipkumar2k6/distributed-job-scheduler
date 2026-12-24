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
        // Broadcast the incremental delta to all connected Envoy subscribers.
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
        // Increment NACK telemetry and return the last-known-good ACKed version for rollback safety.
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

    /// Sanitizes a `scheduler-node` ID/hostname into a valid Envoy cluster name.
    pub fn envoy_cluster_name(owner_node_id: &str) -> String {
        let clean: String = owner_node_id
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect();
        format!("scheduler_node_{clean}")
    }

    /// Builds a native Envoy v3 REST-xDS **RDS** (`POST /v3/discovery:routes`) `DiscoveryResponse`.
    ///
    /// Produces a `RouteConfiguration` (`scheduler_shard_routes`) with one exact-header match rule
    /// per `virtual_shard_id` (`x-virtual-shard-id: "<shard_id>"`), routing directly to the owning
    /// `scheduler-node` Envoy cluster and stamping `x-shard-fencing-token: "<fencing_token>"` on
    /// the upstream request so `scheduler-node` enforces monotonic fencing without Ingress knowing
    /// pod topology.
    pub fn envoy_rds_v3_response(&self) -> serde_json::Value {
        // Read-lock the routing table once to emit a consistent version/nonce and route list.
        let st = self.inner.read();
        let version = st.version.to_string();
        let nonce = format!("rds-nonce-{}", st.version);

        // Build one exact-match `x-virtual-shard-id` route per shard, targeting its owning
        // CDS cluster and injecting `x-shard-fencing-token` for upstream monotonic fencing.
        let routes: Vec<serde_json::Value> = st
            .routes
            .values()
            .map(|entry| {
                let cluster = Self::envoy_cluster_name(&entry.owner_node_id);
                serde_json::json!({
                    "match": {
                        "prefix": "/",
                        "headers": [
                            {
                                "name": "x-virtual-shard-id",
                                "string_match": {
                                    "exact": entry.virtual_shard_id.to_string()
                                }
                            }
                        ]
                    },
                    "route": {
                        "cluster": cluster,
                        "timeout": "5s"
                    },
                    "request_headers_to_add": [
                        {
                            "header": {
                                "key": "x-shard-fencing-token",
                                "value": entry.fencing_token.to_string()
                            },
                            "append_action": "OVERWRITE_IF_EXISTS_OR_ADD"
                        }
                    ]
                })
            })
            .collect();

        // Wrap the shard routes in a standard Envoy v3 RDS `RouteConfiguration` DiscoveryResponse.
        serde_json::json!({
            "version_info": version,
            "nonce": nonce,
            "type_url": "type.googleapis.com/envoy.config.route.v3.RouteConfiguration",
            "resources": [
                {
                    "@type": "type.googleapis.com/envoy.config.route.v3.RouteConfiguration",
                    "name": "scheduler_shard_routes",
                    "virtual_hosts": [
                        {
                            "name": "scheduler_shards",
                            "domains": ["*"],
                            "routes": routes
                        }
                    ]
                }
            ]
        })
    }

    /// Builds a native Envoy v3 REST-xDS **CDS** (`POST /v3/discovery:clusters`) `DiscoveryResponse`.
    ///
    /// Produces one `STRICT_DNS` Envoy `Cluster` per unique owning `scheduler-node` pod so Envoy
    /// maintains warm HTTP/2 connection pools to every active `scheduler-node` (`:50051`).
    pub fn envoy_cds_v3_response(&self) -> serde_json::Value {
        // Read-lock the routing table and deduplicate unique owning scheduler-node endpoints.
        let st = self.inner.read();
        let version = st.version.to_string();
        let nonce = format!("cds-nonce-{}", st.version);

        let mut unique_nodes: BTreeMap<String, String> = BTreeMap::new();
        for entry in st.routes.values() {
            unique_nodes
                .entry(entry.owner_node_id.clone())
                .or_insert_with(|| entry.grpc_endpoint.clone());
        }

        // Emit one STRICT_DNS Envoy Cluster per unique scheduler-node host:port (defaulting to :50051).
        let resources: Vec<serde_json::Value> = unique_nodes
            .into_iter()
            .map(|(owner_node_id, endpoint)| {
                let cluster = Self::envoy_cluster_name(&owner_node_id);
                let (host, port) = endpoint
                    .rsplit_once(':')
                    .and_then(|(h, p)| p.parse::<u16>().ok().map(|port| (h.to_string(), port)))
                    .unwrap_or_else(|| (owner_node_id.clone(), 50051));
                serde_json::json!({
                    "@type": "type.googleapis.com/envoy.config.cluster.v3.Cluster",
                    "name": cluster,
                    "type": "STRICT_DNS",
                    "connect_timeout": "1s",
                    "lb_policy": "ROUND_ROBIN",
                    "load_assignment": {
                        "cluster_name": cluster,
                        "endpoints": [
                            {
                                "lb_endpoints": [
                                    {
                                        "endpoint": {
                                            "address": {
                                                "socket_address": {
                                                    "address": host,
                                                    "port_value": port
                                                }
                                            }
                                        }
                                    }
                                ]
                            }
                        ]
                    }
                })
            })
            .collect();

        // Wrap the cluster list in a standard Envoy v3 CDS DiscoveryResponse.
        serde_json::json!({
            "version_info": version,
            "nonce": nonce,
            "type_url": "type.googleapis.com/envoy.config.cluster.v3.Cluster",
            "resources": resources
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envoy_v3_rds_and_cds_emit_shard_header_routes_and_clusters() {
        let xds = XdsControlPlane::new();
        xds.publish_upsert(vec![
            ShardRouteEntry {
                virtual_shard_id: 7,
                owner_node_id: "scheduler-node-0".to_string(),
                owner_az: "us-east1-a".to_string(),
                grpc_endpoint: "scheduler-node-0.scheduler-node-headless:50051".to_string(),
                fencing_token: 3,
            },
            ShardRouteEntry {
                virtual_shard_id: 42,
                owner_node_id: "scheduler-node-1".to_string(),
                owner_az: "us-east1-b".to_string(),
                grpc_endpoint: "scheduler-node-1.scheduler-node-headless:50051".to_string(),
                fencing_token: 9,
            },
        ]);

        let rds = xds.envoy_rds_v3_response();
        assert_eq!(rds["version_info"], "1");
        let routes = rds["resources"][0]["virtual_hosts"][0]["routes"]
            .as_array()
            .unwrap();
        assert_eq!(routes.len(), 2);
        assert_eq!(
            routes[0]["match"]["headers"][0]["string_match"]["exact"],
            "7"
        );
        assert_eq!(routes[0]["route"]["cluster"], "scheduler_node_scheduler_node_0");
        assert_eq!(
            routes[0]["request_headers_to_add"][0]["header"]["key"],
            "x-shard-fencing-token"
        );
        assert_eq!(
            routes[0]["request_headers_to_add"][0]["header"]["value"],
            "3"
        );

        let cds = xds.envoy_cds_v3_response();
        let clusters = cds["resources"].as_array().unwrap();
        assert_eq!(clusters.len(), 2);
        assert_eq!(clusters[1]["name"], "scheduler_node_scheduler_node_1");
        assert_eq!(
            clusters[1]["load_assignment"]["endpoints"][0]["lb_endpoints"][0]["endpoint"]["address"]["socket_address"]["address"],
            "scheduler-node-1.scheduler-node-headless"
        );
        assert_eq!(
            clusters[1]["load_assignment"]["endpoints"][0]["lb_endpoints"][0]["endpoint"]["address"]["socket_address"]["port_value"],
            50051
        );
    }
}
