//! Core `IngressService` struct, dependency wiring, tenant quota policies, deterministic virtual
//! shard hashing, and priority tier clamping.
//!
//! API implementations live in dedicated per-service files:
//! - [`crate::batch_submit_jobs`]: `BatchSubmitJobs` (`submit_public_batch`, `submit_batch`)
//! - [`crate::cancel_job`]: `CancelJob` (`cancel_job` 4-phase distributed cancellation)
//! - [`crate::scheduler_node_router`]: `SchedulerNodeRouter`, `HttpSchedulerNodeRouter`
//! - [`crate::in_memory_test_scheduler_node_router`]: `InMemoryTestSchedulerNodeRouter` (tests / local fallback only)
//! - [`crate::in_memory_test_claim_check_store`]: `InMemoryTestClaimCheckStore` (tests / local fallback only)
//! - [`crate::payload_offload_store`]: S3/MinIO >2 KB Claim-Check payload offloading
//! - [`crate::ingress_models`]: `HorizonBand`, `TenantQuotaPolicy`, `SubmitJobItem`, `SubmitJobResult`, `CancelJobResult`

use crate::ingress_models::TenantQuotaPolicy;
use crate::payload_offload_store::ClaimCheckStore;
use crate::scheduler_node_router::SchedulerNodeRouter;
use common_types::PriorityTier;
use dashmap::DashMap;
use kafka_kit::producer::DispatchProducer;
use redis_kit::in_memory_test_edge_store::InMemoryTestEdgeStore;
use redis_kit::{EdgeStore, LeaseStore};
use scheduler_coordinator::xds_server::XdsControlPlane;
use scylla_kit::ShardStore;
use sha2::{Digest, Sha256};
use std::sync::Arc;

/// Core Ingress (`BatchSubmitJobs`) + 4-Phase Distributed Job Cancellation Service.
pub struct IngressService {
    pub(crate) local_region: String,
    pub(crate) total_shards: u32,
    pub(crate) store: Arc<dyn ShardStore>,
    pub(crate) redis: Arc<dyn LeaseStore>,
    pub(crate) producer: Arc<dyn DispatchProducer>,
    pub(crate) claim_check: Arc<dyn ClaimCheckStore>,
    pub(crate) xds: XdsControlPlane,
    pub(crate) router: Arc<dyn SchedulerNodeRouter>,
    pub(crate) tenant_policies: DashMap<String, TenantQuotaPolicy>,
    /// Regional `scheduler-edge-redis` store (atomic cross-pod edge idempotency + 10s RAW barrier).
    pub(crate) edge_store: Arc<dyn EdgeStore>,
    /// Optional extra cancellation hook `(tenant_id, job_id)` for tests.
    pub(crate) cancel_hook: Option<Arc<dyn Fn(&str, &str) + Send + Sync>>,
}

impl IngressService {
    /// Creates an `IngressService` wired to its storage, dispatch, xDS, and routing dependencies.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        total_shards: u32,
        store: Arc<dyn ShardStore>,
        redis: Arc<dyn LeaseStore>,
        producer: Arc<dyn DispatchProducer>,
        claim_check: Arc<dyn ClaimCheckStore>,
        xds: XdsControlPlane,
        router: Arc<dyn SchedulerNodeRouter>,
    ) -> Self {
        Self {
            local_region: "us-central1".to_string(),
            total_shards: total_shards.max(1),
            store,
            redis,
            producer,
            claim_check,
            xds,
            router,
            tenant_policies: DashMap::new(),
            edge_store: Arc::new(InMemoryTestEdgeStore::new()),
            cancel_hook: None,
        }
    }

    /// Attaches the production `scheduler-edge-redis` store (`RedisEdgeStore`) for cross-pod
    /// atomic edge idempotency (`24h` TTL) and 10s Edge Read-After-Write (RAW) caching.
    pub fn with_edge_store(mut self, edge_store: Arc<dyn EdgeStore>) -> Self {
        self.edge_store = edge_store;
        self
    }

    /// Sets the local cloud region (e.g. `us-east1`, `us-central1`, `us-west1`, `europe-west1`, `europe-east1`)
    /// enforced by the hard Data Sovereignty fence.
    pub fn with_local_region(mut self, region: impl Into<String>) -> Self {
        self.local_region = region.into();
        self
    }

    /// Returns the cloud region identifier enforced by this ingress instance.
    pub fn local_region(&self) -> &str {
        &self.local_region
    }

    /// Returns a handle to the regional ScyllaDB `ShardStore` (used by `GetJobStatus` Tier 3).
    pub fn shard_store(&self) -> Arc<dyn ShardStore> {
        self.store.clone()
    }

    /// Returns a handle to `scheduler-idemp-redis` (used by `GetJobStatus` Tier 1).
    pub fn lease_store(&self) -> Arc<dyn LeaseStore> {
        self.redis.clone()
    }

    /// Returns a handle to `scheduler-edge-redis` (used by `GetJobStatus` Tier 2).
    pub fn edge_store(&self) -> Arc<dyn EdgeStore> {
        self.edge_store.clone()
    }

    /// Attaches a direct Redis tombstone hook (e.g. `InMemoryTestLeaseStore::mark_cancelled`) for Phase 1 cancellation.
    pub fn with_cancel_hook(mut self, hook: Arc<dyn Fn(&str, &str) + Send + Sync>) -> Self {
        self.cancel_hook = Some(hook);
        self
    }

    /// Configures quota, priority-tier ceiling, and data residency rules for a tenant.
    pub fn set_tenant_policy(&self, tenant_id: impl Into<String>, policy: TenantQuotaPolicy) {
        self.tenant_policies.insert(tenant_id.into(), policy);
    }

    /// Deterministic virtual shard mapping: `SHA256(tenant_id:job_id) % total_shards`.
    pub fn compute_virtual_shard(&self, tenant_id: &str, job_id: &str) -> u32 {
        // Hash 'tenant_id:job_id' with SHA-256 and take the first 4 big-endian bytes modulo total_shards.
        let mut hasher = Sha256::new();
        hasher.update(tenant_id.as_bytes());
        hasher.update(b":");
        hasher.update(job_id.as_bytes());
        let d = hasher.finalize();
        let val = u32::from_be_bytes([d[0], d[1], d[2], d[3]]);
        val % self.total_shards
    }

    // Clamp requested tier to the tenant's configured ceiling (lower rank = higher priority)
    // so starter/lower-tier tenants cannot starve Tier-0 real-time workloads.
    pub(crate) fn clamp_tier(
        &self,
        tenant_id: &str,
        requested: PriorityTier,
    ) -> (PriorityTier, bool) {
        // Look up the tenant's maximum allowed priority tier (defaulting to Tier0).
        let max_allowed = self
            .tenant_policies
            .get(tenant_id)
            .map(|p| p.max_allowed_tier)
            .unwrap_or(PriorityTier::Tier0);
        // Map tiers to numeric ranks (lower rank = higher priority) and clamp if requested exceeds ceiling.
        let rank = |t: PriorityTier| match t {
            PriorityTier::Tier0 => 0u8,
            PriorityTier::Tier1 => 1u8,
            PriorityTier::Tier2 => 2u8,
        };
        if rank(requested) < rank(max_allowed) {
            (max_allowed, true)
        } else {
            (requested, false)
        }
    }
}
