//! Dynamic runtime policy store backed by regional etcd snapshots.
//!
//! Enables live updates to per-tenant concurrency caps and dedicated partition
//! bindings across worker pods without requiring pod restarts.

use common_types::PartitionClass;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, warn};

/// Dynamic regional policy snapshot pushed from etcd Config Store (no pod restart required).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DynamicPolicySnapshot {
    /// Per-tenant custom `max_inflight_per_tenant` overrides (e.g., up to 100% on dedicated pods).
    #[serde(default)]
    pub tenant_inflight_overrides: std::collections::HashMap<String, usize>,
    /// Partition ID -> (PartitionClass, optional pinned tenant_id for Dedicated partitions).
    #[serde(default)]
    pub partition_classes: std::collections::HashMap<i32, PartitionBinding>,
}

/// Associates a Kafka partition with its isolation class and (if dedicated) its pinned tenant.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionBinding {
    pub class: PartitionClass,
    #[serde(default)]
    pub dedicated_tenant_id: Option<String>,
}

/// Thread-safe runtime view of dynamic etcd policies for a worker pod.
#[derive(Clone)]
pub struct DynamicConfigStore {
    default_tenant_cap: usize,
    max_worker_cap: usize,
    tenant_caps: Arc<DashMap<String, usize>>,
    partitions: Arc<DashMap<i32, PartitionBinding>>,
}

impl DynamicConfigStore {
    /// Creates an empty store with a fallback per-tenant cap and a hard pod-wide ceiling.
    pub fn new(default_tenant_cap: usize, max_worker_cap: usize) -> Self {
        Self {
            default_tenant_cap,
            max_worker_cap,
            tenant_caps: Arc::new(DashMap::new()),
            partitions: Arc::new(DashMap::new()),
        }
    }

    /// Replaces all cached overrides from a freshly fetched etcd policy snapshot.
    pub fn apply_snapshot(&self, snap: DynamicPolicySnapshot) {
        self.tenant_caps.clear();
        for (tenant, cap) in snap.tenant_inflight_overrides {
            // Clamp every override to `max_worker_cap` so a misconfigured etcd entry
            // cannot grant a single tenant more permits than the pod can safely execute.
            self.tenant_caps.insert(tenant, cap.min(self.max_worker_cap));
        }
        // Replace partition isolation bindings (Shared vs Dedicated) atomically per entry.
        self.partitions.clear();
        for (part, binding) in snap.partition_classes {
            self.partitions.insert(part, binding);
        }
    }

    /// Inserts or updates a per-tenant concurrency override, clamped to `max_worker_cap`.
    pub fn set_tenant_cap(&self, tenant_id: impl Into<String>, cap: usize) {
        self.tenant_caps
            .insert(tenant_id.into(), cap.min(self.max_worker_cap));
    }

    /// Marks `partition` as dedicated to a single noisy/anchor tenant (eligible for broker pause).
    pub fn set_dedicated_partition(&self, partition: i32, tenant_id: impl Into<String>) {
        self.partitions.insert(
            partition,
            PartitionBinding {
                class: PartitionClass::Dedicated,
                dedicated_tenant_id: Some(tenant_id.into()),
            },
        );
    }

    /// Returns the effective in-flight concurrency cap for `tenant_id`.
    pub fn tenant_cap(&self, tenant_id: &str) -> usize {
        self.tenant_caps
            .get(tenant_id)
            .map(|v| *v)
            .unwrap_or(self.default_tenant_cap)
    }

    /// Resolves whether `partition` is `Shared` or `Dedicated`.
    /// Authoritative etcd bindings take precedence over the Kafka message header hint.
    pub fn partition_class(&self, partition: i32, header_hint: Option<&str>) -> PartitionClass {
        // Authoritative etcd partition binding always overrides the producer header hint.
        if let Some(binding) = self.partitions.get(&partition) {
            return binding.class;
        }
        // Fall back to the Kafka `x-partition-class` header hint, defaulting to Shared.
        match header_hint.map(|s| s.to_ascii_lowercase()).as_deref() {
            Some("dedicated") => PartitionClass::Dedicated,
            _ => PartitionClass::Shared,
        }
    }

    /// Returns the pinned `tenant_id` if `partition` is bound as a dedicated partition.
    pub fn dedicated_tenant_for(&self, partition: i32) -> Option<String> {
        self.partitions
            .get(&partition)
            .and_then(|b| b.dedicated_tenant_id.clone())
    }

    /// Background poller against regional etcd HTTP gateway (`/v3/kv/range` or JSON config URL).
    pub fn spawn_etcd_poller(
        self,
        endpoint_url: String,
        poll_interval: Duration,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            // Short 3s HTTP timeout ensures a degraded etcd gateway never stalls the poller loop.
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(3))
                .build()
                .unwrap_or_default();
            let mut ticker = tokio::time::interval(poll_interval);
            loop {
                ticker.tick().await;
                // Fail-safe design: any non-200 response or network error retains the last
                // known-good in-memory policy rather than clearing tenant caps during an outage.
                match client.get(&endpoint_url).send().await {
                    Ok(resp) if resp.status().is_success() => {
                        match resp.json::<DynamicPolicySnapshot>().await {
                            Ok(snap) => {
                                debug!("applied dynamic etcd policy snapshot");
                                self.apply_snapshot(snap);
                            }
                            Err(e) => warn!(error = %e, "failed to parse etcd policy snapshot"),
                        }
                    }
                    Ok(resp) => {
                        debug!(status = %resp.status(), "etcd policy endpoint non-200; retaining cached policy");
                    }
                    Err(e) => {
                        debug!(error = %e, "etcd policy poll failed; retaining cached policy");
                    }
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dynamic_overrides_clamp_to_worker_cap_and_classify_partitions() {
        let store = DynamicConfigStore::new(100, 500);
        assert_eq!(store.tenant_cap("small-tenant"), 100);
        store.set_tenant_cap("anchor-payments", 999);
        assert_eq!(store.tenant_cap("anchor-payments"), 500);
        assert_eq!(store.partition_class(7, None), PartitionClass::Shared);
        assert_eq!(
            store.partition_class(7, Some("dedicated")),
            PartitionClass::Dedicated
        );
        store.set_dedicated_partition(42, "anchor-payments");
        assert_eq!(store.partition_class(42, None), PartitionClass::Dedicated);
        assert_eq!(
            store.dedicated_tenant_for(42).as_deref(),
            Some("anchor-payments")
        );
    }
}
