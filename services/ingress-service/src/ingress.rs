//! Core job ingestion (`BatchSubmitJobs`) and 4-phase distributed cancellation logic.
//!
//! Enforces per-region Data Sovereignty fences, atomic edge idempotency, tenant priority clamping,
//! >2 KB Claim-Check payload offloading, and 4-band temporal horizon routing across Kafka, ScyllaDB,
//! and Scheduler Nodes (via Envoy Delta-xDS shard routes).

use crate::claim_check::ClaimCheckStore;
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use common_types::{
    DataResidency, ExecutionTarget, JobLifecycleState, LifecycleEvent, PayloadDescriptor,
    PriorityTier, RetryPolicy, TaskExecutionEnvelope, INLINE_PAYLOAD_MAX_BYTES,
};
use dashmap::DashMap;
use kafka_kit::producer::DispatchProducer;
use redis_kit::{EdgeStore, InMemoryEdgeStore, LeaseStore};
use scheduler_coordinator::xds_server::XdsControlPlane;
use scheduler_node::feeders::{StageTaskBatchRequest, StageTaskItem};
use scheduler_node::node::SchedulerNode;
use scylla_kit::{IngestMode, ScheduledJobRow, ShardStore};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;

/// 4-Band Temporal Horizon classification for incoming jobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum HorizonBand {
    /// `<= 1s`: Fast-path direct to Kafka `jobs.dispatch.<tier>` (complete ScyllaDB bypass).
    Band1Immediate,
    /// `1s < Δt <= 10s`: Complete ScyllaDB bypass — Kafka `jobs.staging.ephemeral` + Scheduler Node RAM.
    Band2NearFuture,
    /// `10s < Δt <= 30m`: ScyllaDB `ACTIVE_PUSH` + push to Scheduler Node RAM Timing Wheel.
    Band3ShortFuture,
    /// `> 30m`: ScyllaDB `COLD_SCAN` only (picked up at `T - 30m` by the Band 4 Frontier Loader).
    Band4FarFuture,
}

impl HorizonBand {
    /// Classifies a target execution timestamp into one of four temporal bands relative to `now_ms`
    /// (canonical Section 6 thresholds):
    /// - `<= 1s` (`1_000ms`): Band 1 — bypasses ScyllaDB & timing wheels entirely (direct to dispatch topic).
    /// - `1s..10s` (`10_000ms`): Band 2 — bypasses ScyllaDB (durable on `jobs.staging.ephemeral` + RAM wheel).
    /// - `10s..30m` (`1_800_000ms`): Band 3 — persisted in ScyllaDB (`ACTIVE_PUSH`) + pushed to RAM wheel.
    /// - `> 30m`: Band 4 — stored cold in ScyllaDB (`COLD_SCAN`) only until `T - 30m`.
    pub fn classify(scheduled_epoch_ms: i64, now_ms: i64) -> Self {
        let delta = scheduled_epoch_ms - now_ms;
        if delta <= 1_000 {
            Self::Band1Immediate
        } else if delta <= 10_000 {
            Self::Band2NearFuture
        } else if delta <= 1_800_000 {
            Self::Band3ShortFuture
        } else {
            Self::Band4FarFuture
        }
    }
}

/// Per-tenant ingress quota, priority clamping, and hard data residency policy.
#[derive(Debug, Clone)]
pub struct TenantQuotaPolicy {
    pub max_allowed_tier: PriorityTier,
    pub max_batch_size: usize,
    pub data_residency: DataResidency,
}

impl Default for TenantQuotaPolicy {
    fn default() -> Self {
        Self {
            max_allowed_tier: PriorityTier::Tier0,
            max_batch_size: 1_000,
            data_residency: DataResidency::Global,
        }
    }
}

/// Incoming job specification within a `BatchSubmitJobs` request.
///
/// ## `job_id` Semantics (Regular vs. Recurring Jobs)
/// - **Regular (one-off) jobs**: External callers **must NOT** choose `job_id`. The public
///   `/v1/jobs/batchSubmit` handler calls [`IngressService::submit_public_batch`], which strips
///   any client-supplied `job_id`/`parent_job_id` so the backend always mints a server-side
///   **UUIDv7** (`TaskExecutionEnvelope::mint_job_id`). External callers deduplicate retries via
///   `idempotency_key` only.
/// - **Recurring child jobs**: Only the internal `recurring-engine` supplies `job_id: Some(...)`
///   via the cluster-internal submission path (`/internal/v1/jobs/batchSubmit` or direct
///   [`IngressService::submit_batch`]), passing a deterministic **UUIDv5** derived from
///   `UUIDv5(recurring_job_id, next_run_epoch_ms)` so concurrent projection pods converge on the
///   exact same child `job_id`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitJobItem {
    /// Internal-only deterministic `job_id` (UUIDv5) supplied exclusively by `recurring-engine`.
    /// Stripped unconditionally by [`IngressService::submit_public_batch`] for external requests.
    #[serde(default)]
    pub job_id: Option<String>,
    pub tenant_id: String,
    pub idempotency_key: String,
    pub requested_tier: PriorityTier,
    pub scheduled_epoch_ms: i64,
    #[serde(default)]
    pub deadline_epoch_ms: Option<i64>,
    pub execution_target: ExecutionTarget,
    #[serde(default)]
    pub payload_bytes: Vec<u8>,
    #[serde(default)]
    pub retry_policy: RetryPolicy,
    #[serde(default)]
    pub is_recurring: bool,
    /// Internal-only parent schedule ID supplied by `recurring-engine` for baton-pass projection.
    /// Stripped unconditionally by [`IngressService::submit_public_batch`] for external requests.
    #[serde(default)]
    pub parent_job_id: Option<String>,
    #[serde(default)]
    pub data_residency: Option<DataResidency>,
}

/// Per-item outcome returned by `IngressService::submit_batch`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitJobResult {
    pub job_id: String,
    pub virtual_shard_id: u32,
    pub assigned_tier: PriorityTier,
    pub clamped: bool,
    pub band: HorizonBand,
    pub deduplicated: bool,
    pub claim_check_uri: Option<String>,
}

/// Per-phase execution report returned by `IngressService::cancel_job`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CancelJobResult {
    pub job_id: String,
    pub tenant_id: String,
    pub phase1_redis_tombstoned: bool,
    pub phase2_scylla_cancelled: bool,
    pub phase2_wheel_evicted: bool,
    pub phase3_lifecycle_emitted: bool,
}

/// Transport abstraction for pushing Band 2/3 batches & Phase 2 evictions to Scheduler Nodes
/// (in-process registry for local/E2E tests, HTTP/gRPC client in production).
#[async_trait]
pub trait SchedulerNodeRouter: Send + Sync {
    /// Pushes a batch of Band 2/3 tasks to the current shard owner with its xDS fencing token.
    async fn stage_batch(
        &self,
        owner_node_id: &str,
        req: StageTaskBatchRequest,
        now_ms: i64,
    ) -> Result<()>;

    /// Evicts a cancelled job from the owning Scheduler Node's in-memory timing wheel.
    async fn evict_job(&self, owner_node_id: &str, job_id: &str) -> Result<bool>;
}

/// In-process Scheduler Node router used for deterministic multi-node E2E tests.
#[derive(Default, Clone)]
pub struct LocalNodeRouter {
    nodes: Arc<DashMap<String, Arc<SchedulerNode>>>,
}

impl LocalNodeRouter {
    /// Creates an empty in-process node registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a `SchedulerNode` so ingress calls can route directly to its in-memory APIs.
    pub fn register(&self, node: Arc<SchedulerNode>) {
        self.nodes.insert(node.node_id.clone(), node);
    }
}

#[async_trait]
impl SchedulerNodeRouter for LocalNodeRouter {
    async fn stage_batch(
        &self,
        owner_node_id: &str,
        req: StageTaskBatchRequest,
        now_ms: i64,
    ) -> Result<()> {
        let node = self
            .nodes
            .get(owner_node_id)
            .ok_or_else(|| anyhow!("scheduler node {owner_node_id} not registered in router"))?
            .clone();
        node.stage_task_batch(req, now_ms)
            .await
            .map_err(|e| anyhow!("stage_task_batch rejected by {owner_node_id}: {e:?}"))?;
        Ok(())
    }

    async fn evict_job(&self, owner_node_id: &str, job_id: &str) -> Result<bool> {
        let Some(node) = self.nodes.get(owner_node_id) else {
            return Ok(false);
        };
        Ok(node.wheel.evict_job(job_id))
    }
}

/// Production HTTP/JSON `SchedulerNodeRouter` forwarding Band 2/3 `StageTaskBatch` pushes
/// and Phase 2 `EvictFromWheel` RPCs across pods to the owning `scheduler-node` (`:50051`).
#[derive(Clone)]
pub struct HttpNodeRouter {
    client: reqwest::Client,
    default_port: u16,
}

impl HttpNodeRouter {
    /// Creates an HTTP router using `default_port` (typically `50051`) when `owner_node_id`
    /// is a hostname/pod DNS name without an explicit port.
    pub fn new(default_port: u16) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        Ok(Self {
            client,
            default_port,
        })
    }

    fn base_url(&self, owner_node_id: &str) -> String {
        if owner_node_id.starts_with("http://") || owner_node_id.starts_with("https://") {
            owner_node_id.trim_end_matches('/').to_string()
        } else if owner_node_id.contains(':') {
            format!("http://{owner_node_id}")
        } else {
            format!("http://{owner_node_id}:{}", self.default_port)
        }
    }
}

#[async_trait]
impl SchedulerNodeRouter for HttpNodeRouter {
    async fn stage_batch(
        &self,
        owner_node_id: &str,
        req: StageTaskBatchRequest,
        _now_ms: i64,
    ) -> Result<()> {
        let url = format!("{}/v1/stage", self.base_url(owner_node_id));
        let resp = self.client.post(&url).json(&req).send().await?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "remote stage_batch to {} failed with HTTP {}",
                url,
                resp.status()
            ));
        }
        Ok(())
    }

    async fn evict_job(&self, owner_node_id: &str, job_id: &str) -> Result<bool> {
        let url = format!("{}/v1/evict/{}", self.base_url(owner_node_id), job_id);
        let resp = self.client.post(&url).send().await?;
        if !resp.status().is_success() {
            return Ok(false);
        }
        let body: serde_json::Value = resp.json().await.unwrap_or_default();
        Ok(body
            .get("evicted")
            .and_then(|v| v.as_bool())
            .unwrap_or(false))
    }
}

/// Core Ingress (`BatchSubmitJobs`) + 4-Phase Distributed Job Cancellation Service.
pub struct IngressService {
    local_region: String,
    total_shards: u32,
    store: Arc<dyn ShardStore>,
    redis: Arc<dyn LeaseStore>,
    producer: Arc<dyn DispatchProducer>,
    claim_check: Arc<dyn ClaimCheckStore>,
    xds: XdsControlPlane,
    router: Arc<dyn SchedulerNodeRouter>,
    tenant_policies: DashMap<String, TenantQuotaPolicy>,
    /// Regional `scheduler-edge-redis` store (atomic cross-pod edge idempotency + 10s RAW barrier).
    edge_store: Arc<dyn EdgeStore>,
    /// Optional extra cancellation hook for tests.
    cancel_hook: Option<Arc<dyn Fn(&str) + Send + Sync>>,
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
            edge_store: Arc::new(InMemoryEdgeStore::new()),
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

    /// Attaches a direct Redis tombstone hook (e.g. `InMemoryLeaseStore::mark_cancelled`) for Phase 1 cancellation.
    pub fn with_cancel_hook(mut self, hook: Arc<dyn Fn(&str) + Send + Sync>) -> Self {
        self.cancel_hook = Some(hook);
        self
    }

    /// Configures quota, priority-tier ceiling, and data residency rules for a tenant.
    pub fn set_tenant_policy(&self, tenant_id: impl Into<String>, policy: TenantQuotaPolicy) {
        self.tenant_policies.insert(tenant_id.into(), policy);
    }

    /// Deterministic virtual shard mapping: `SHA256(tenant_id:job_id) % total_shards`.
    pub fn compute_virtual_shard(&self, tenant_id: &str, job_id: &str) -> u32 {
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
    fn clamp_tier(&self, tenant_id: &str, requested: PriorityTier) -> (PriorityTier, bool) {
        let max_allowed = self
            .tenant_policies
            .get(tenant_id)
            .map(|p| p.max_allowed_tier)
            .unwrap_or(PriorityTier::Tier0);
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

    /// Public external `BatchSubmitJobs` entrypoint (`/v1/jobs/batchSubmit`).
    ///
    /// Security & Shard-Distribution Invariant: External clients are **never** allowed to choose
    /// their own `job_id` or spoof `parent_job_id` / `is_recurring`. This method strips those
    /// internal-only fields so every regular job receives a server-minted **UUIDv7**, preventing
    /// shard-skew attacks, non-monotonic IDs, and cross-tenant ID collisions.
    pub async fn submit_public_batch(
        &self,
        mut items: Vec<SubmitJobItem>,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
        for item in &mut items {
            item.job_id = None;
            item.parent_job_id = None;
            item.is_recurring = false;
        }
        self.submit_batch(items, now_ms).await
    }

    /// Internal `BatchSubmitJobs` entrypoint: validates, clamps tier, checks edge idempotency,
    /// offloads >2KB payloads via Claim-Check, routes across Bands 1–4, and emits `SUBMITTED`
    /// lifecycle events.
    ///
    /// Preserves `item.job_id` when supplied by internal `recurring-engine` (deterministic UUIDv5);
    /// mints a server-side UUIDv7 when `item.job_id` is `None`.
    pub async fn submit_batch(
        &self,
        items: Vec<SubmitJobItem>,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
        let mut results = Vec::with_capacity(items.len());
        // Group Band 2/3 pushes by `(virtual_shard_id)` for batched staging RPCs
        let mut pending_pushes: HashMap<u32, Vec<StageTaskItem>> = HashMap::new();

        for item in items {
            // Hard Data Sovereignty Fence: validate residency BEFORE any Redis, S3, ScyllaDB, or
            // Kafka write so regulated EU/US payloads never touch infrastructure outside their jurisdiction.
            let effective_residency = item.data_residency.unwrap_or_else(|| {
                self.tenant_policies
                    .get(&item.tenant_id)
                    .map(|p| p.data_residency)
                    .unwrap_or(DataResidency::Global)
            });
            if !effective_residency.allows_region(&self.local_region) {
                return Err(anyhow!(
                    "SOVEREIGNTY_VIOLATION: tenant '{}' requires {:?} residency (allowed: {:?}), rejected by local region '{}'",
                    item.tenant_id,
                    effective_residency,
                    effective_residency.failover_regions(),
                    self.local_region
                ));
            }

            // Atomic edge idempotency claim (24h TTL): SETNX-equivalent in regional edge Redis
            // ensures concurrent duplicate retries across ingress pods converge on the same job_id.
            let candidate_job_id = item
                .job_id
                .unwrap_or_else(TaskExecutionEnvelope::mint_job_id);
            let (job_id, deduplicated) = self
                .edge_store
                .claim_or_get_idempotency(
                    &item.tenant_id,
                    &item.idempotency_key,
                    &candidate_job_id,
                    86_400,
                )
                .await?;
            if deduplicated {
                // Return the original job_id without re-writing to ScyllaDB, S3, or Kafka.
                let shard = self.compute_virtual_shard(&item.tenant_id, &job_id);
                let (tier, clamped) = self.clamp_tier(&item.tenant_id, item.requested_tier);
                results.push(SubmitJobResult {
                    job_id,
                    virtual_shard_id: shard,
                    assigned_tier: tier,
                    clamped,
                    band: HorizonBand::classify(item.scheduled_epoch_ms, now_ms),
                    deduplicated: true,
                    claim_check_uri: None,
                });
                continue;
            }

            // Enforce per-tenant priority quota clamping, assign deterministic virtual shard,
            // and classify the job into its execution horizon band (Bands 1–4).
            let (assigned_tier, clamped) = self.clamp_tier(&item.tenant_id, item.requested_tier);
            let virtual_shard_id = self.compute_virtual_shard(&item.tenant_id, &job_id);
            let band = HorizonBand::classify(item.scheduled_epoch_ms, now_ms);

            // Payload Claim-Check offload if > 2 KB: keeps Kafka records and Scheduler Node RAM
            // wheels compact and predictable by storing large blobs in regional S3/MinIO.
            let (payload_descriptor, claim_check_uri) =
                if item.payload_bytes.len() > INLINE_PAYLOAD_MAX_BYTES {
                    let uri = self
                        .claim_check
                        .put_payload(&item.tenant_id, &job_id, &item.payload_bytes)
                        .await?;
                    (
                        PayloadDescriptor {
                            inline_payload: None,
                            claim_check_uri: Some(uri.clone()),
                            content_type: "application/octet-stream".to_string(),
                        },
                        Some(uri),
                    )
                } else {
                    (
                        PayloadDescriptor {
                            inline_payload: if item.payload_bytes.is_empty() {
                                None
                            } else {
                                Some(item.payload_bytes)
                            },
                            claim_check_uri: None,
                            content_type: "application/json".to_string(),
                        },
                        None,
                    )
                };

            // Assemble the self-describing execution envelope carried across ScyllaDB, timing wheels, and Kafka.
            let envelope = TaskExecutionEnvelope {
                job_id: job_id.clone(),
                tenant_id: item.tenant_id.clone(),
                idempotency_key: item.idempotency_key.clone(),
                priority_tier: assigned_tier,
                scheduled_epoch_ms: item.scheduled_epoch_ms,
                deadline_epoch_ms: item.deadline_epoch_ms,
                retry_count: 0,
                execution_target: item.execution_target,
                payload_descriptor,
                retry_policy: item.retry_policy,
                traceparent: None,
                tracestate: None,
                parent_job_id: item.parent_job_id,
                data_residency: effective_residency,
            };

            // Write a 10s Read-After-Write (RAW) status entry into shared regional `scheduler-edge-redis`
            // so any ingress pod across all 3 AZs observes SUBMITTED + priority_tier immediately
            // without keeping unbounded per-job state in local pod RAM.
            let raw_json = serde_json::json!({
                "job_id": job_id,
                "tenant_id": item.tenant_id,
                "status": "SUBMITTED",
                "virtual_shard_id": virtual_shard_id,
                "priority_tier": assigned_tier,
                "scheduled_epoch_ms": item.scheduled_epoch_ms,
            })
            .to_string();
            self.edge_store
                .put_raw_status(&item.tenant_id, &job_id, &raw_json, 10)
                .await?;

            match band {
                HorizonBand::Band1Immediate => {
                    // Band 1: Direct fast-path to Kafka jobs.dispatch.<tier>
                    // Partition key = `tenant_id:job_id` (prevents whale-tenant hot partitions!)
                    let payload = serde_json::to_vec(&envelope)?;
                    let headers = HashMap::new();
                    let partition_key = format!("{}:{}", item.tenant_id, job_id);
                    self.producer
                        .send(&assigned_tier.dispatch_topic(), &partition_key, &payload, &headers)
                        .await?;
                }
                HorizonBand::Band2NearFuture => {
                    // Band 2 (1s < Δt <= 10s): Complete ScyllaDB bypass (Section 6.1)!
                    // Persist durably onto Kafka `jobs.staging.ephemeral` (partitioned by
                    // `virtual_shard_id` for Now()-10s crash replay) AND stage into Scheduler Node RAM.
                    let payload = serde_json::to_vec(&envelope)?;
                    let headers = HashMap::new();
                    let shard_key = virtual_shard_id.to_string();
                    self.producer
                        .send("jobs.staging.ephemeral", &shard_key, &payload, &headers)
                        .await?;
                    pending_pushes
                        .entry(virtual_shard_id)
                        .or_default()
                        .push(StageTaskItem {
                            is_recurring: item.is_recurring,
                            envelope: envelope.clone(),
                        });
                }
                HorizonBand::Band3ShortFuture => {
                    // Band 3 (10s < Δt <= 30m): Durable ScyllaDB write (ACTIVE_PUSH) + staged push to Scheduler Node
                    let row = ScheduledJobRow {
                        tenant_id: item.tenant_id.clone(),
                        time_bucket: ScheduledJobRow::time_bucket_for_ms(item.scheduled_epoch_ms),
                        virtual_shard_id: virtual_shard_id as i32,
                        scheduled_time: item.scheduled_epoch_ms,
                        job_id: job_id.clone(),
                        idempotency_key: item.idempotency_key.clone(),
                        priority_tier: assigned_tier,
                        ingest_mode: IngestMode::ActivePush,
                        job_status: "SCHEDULED".to_string(),
                        is_recurring: item.is_recurring,
                        envelope: envelope.clone(),
                    };
                    self.store.upsert_scheduled_job(row).await?;
                    // Group Band 3 tasks by virtual shard so we flush one batched `StageTaskBatch`
                    // RPC per shard owner at the end of the loop instead of N single-task RPCs.
                    pending_pushes
                        .entry(virtual_shard_id)
                        .or_default()
                        .push(StageTaskItem {
                            is_recurring: item.is_recurring,
                            envelope: envelope.clone(),
                        });
                }
                HorizonBand::Band4FarFuture => {
                    // Band 4: Durable ScyllaDB write (COLD_SCAN) only — zero Scheduler Node RAM pressure
                    let row = ScheduledJobRow {
                        tenant_id: item.tenant_id.clone(),
                        time_bucket: ScheduledJobRow::time_bucket_for_ms(item.scheduled_epoch_ms),
                        virtual_shard_id: virtual_shard_id as i32,
                        scheduled_time: item.scheduled_epoch_ms,
                        job_id: job_id.clone(),
                        idempotency_key: item.idempotency_key.clone(),
                        priority_tier: assigned_tier,
                        ingest_mode: IngestMode::ColdScan,
                        job_status: "SCHEDULED".to_string(),
                        is_recurring: item.is_recurring,
                        envelope: envelope.clone(),
                    };
                    self.store.upsert_scheduled_job(row).await?;
                }
            }

            // Emit SUBMITTED lifecycle event onto jobs.events.lifecycle
            let ev = LifecycleEvent::new(
                &envelope,
                JobLifecycleState::Submitted,
                "ingress-service",
                0,
                "regional",
                None,
                None,
            );
            self.producer
                .send(
                    PriorityTier::lifecycle_topic(),
                    &envelope.job_id,
                    &serde_json::to_vec(&ev)?,
                    &HashMap::new(),
                )
                .await?;

            results.push(SubmitJobResult {
                job_id,
                virtual_shard_id,
                assigned_tier,
                clamped,
                band,
                deduplicated: false,
                claim_check_uri,
            });
        }

        // Flush batched Band 2/3 pushes via Envoy Delta-xDS routing table: grouping by shard
        // amortizes RPC overhead and attaches the shard's fencing token to prevent split-brain staging.
        for (shard_id, tasks) in pending_pushes {
            if let Some(route) = self.xds.route_for_shard(shard_id) {
                self.router
                    .stage_batch(
                        &route.owner_node_id,
                        StageTaskBatchRequest {
                            virtual_shard_id: shard_id,
                            fencing_token: route.fencing_token,
                            tasks,
                        },
                        now_ms,
                    )
                    .await?;
            }
        }

        Ok(results)
    }

    /// 4-Phase Distributed Job Cancellation Protocol:
    /// - Phase 1: Immediate Redis cancellation tombstone (`cancelled:{job_id}`)
    /// - Phase 2: Durable ScyllaDB `job_status = 'CANCELLED'` + RAM wheel `EvictFromWheel`
    /// - Phase 3: Emit `JobLifecycleState::Cancelled` onto `jobs.events.lifecycle`
    pub async fn cancel_job(&self, tenant_id: &str, job_id: &str) -> Result<CancelJobResult> {
        // Phase 1: Immediate Redis cancellation tombstone (`cancelled:{job_id}`, 24h TTL).
        // Set first so any worker about to execute an already-dispatched copy aborts in preflight.
        self.redis.set_cancelled_tombstone(job_id, 86_400).await?;
        if let Some(hook) = &self.cancel_hook {
            hook(job_id);
        }
        let phase1 = true;

        // Phase 2a: Durable ScyllaDB cancel
        self.store.mark_job_cancelled(tenant_id, job_id).await?;

        // Phase 2b: Statelessly recompute `virtual_shard_id` via deterministic SHA-256 hash
        // (works identically on any ingress pod in any AZ with zero per-job RAM), and resolve
        // `priority_tier` from shared `scheduler-edge-redis` if still within the 10s RAW window.
        let shard_id = self.compute_virtual_shard(tenant_id, job_id);
        let tier = self
            .edge_store
            .get_raw_status(tenant_id, job_id)
            .await
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
            .and_then(|v| v.get("priority_tier").cloned())
            .and_then(|t| serde_json::from_value::<PriorityTier>(t).ok())
            .unwrap_or(PriorityTier::Tier1);

        let wheel_evicted = if let Some(route) = self.xds.route_for_shard(shard_id) {
            self.router.evict_job(&route.owner_node_id, job_id).await?
        } else {
            false
        };

        // Phase 3: Emit Cancelled lifecycle event for Control Plane & cooperative workers
        let dummy_env = TaskExecutionEnvelope {
            job_id: job_id.to_string(),
            tenant_id: tenant_id.to_string(),
            idempotency_key: format!("cancel:{job_id}"),
            priority_tier: tier,
            scheduled_epoch_ms: chrono::Utc::now().timestamp_millis(),
            deadline_epoch_ms: None,
            retry_count: 0,
            execution_target: ExecutionTarget {
                invocation_type: common_types::InvocationType::HttpWebhook,
                target_endpoint: String::new(),
                http_method: "POST".to_string(),
                grpc_service: None,
                grpc_method: None,
                auth_provider: None,
                timeout_ms: 0,
                heartbeat_cadence_ms: 0,
                event_schema: None,
            },
            payload_descriptor: PayloadDescriptor::default(),
            retry_policy: RetryPolicy::default(),
            traceparent: None,
            tracestate: None,
            parent_job_id: None,
            data_residency: Default::default(),
        };
        let ev = LifecycleEvent::new(
            &dummy_env,
            JobLifecycleState::Cancelled,
            "ingress-cancel",
            0,
            "regional",
            None,
            None,
        );
        self.producer
            .send(
                PriorityTier::lifecycle_topic(),
                job_id,
                &serde_json::to_vec(&ev)?,
                &HashMap::new(),
            )
            .await?;

        Ok(CancelJobResult {
            job_id: job_id.to_string(),
            tenant_id: tenant_id.to_string(),
            phase1_redis_tombstoned: phase1,
            phase2_scylla_cancelled: true,
            phase2_wheel_evicted: wheel_evicted,
            phase3_lifecycle_emitted: true,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::claim_check::InMemoryClaimCheckStore;
    use kafka_kit::producer::InMemoryProducer;
    use redis_kit::InMemoryLeaseStore;
    use scylla_kit::InMemoryShardStore;

    fn mk_ingress() -> IngressService {
        IngressService::new(
            16,
            Arc::new(InMemoryShardStore::new()),
            Arc::new(InMemoryLeaseStore::new()),
            Arc::new(InMemoryProducer::new()),
            Arc::new(InMemoryClaimCheckStore::new()),
            XdsControlPlane::new(),
            Arc::new(LocalNodeRouter::new()),
        )
    }

    fn mk_item(job_id: Option<&str>, idemp: &str, scheduled_epoch_ms: i64) -> SubmitJobItem {
        SubmitJobItem {
            job_id: job_id.map(ToString::to_string),
            tenant_id: "acme".to_string(),
            idempotency_key: idemp.to_string(),
            requested_tier: PriorityTier::Tier0,
            scheduled_epoch_ms,
            deadline_epoch_ms: None,
            execution_target: ExecutionTarget {
                invocation_type: common_types::InvocationType::HttpWebhook,
                target_endpoint: "https://example.com/hook".to_string(),
                http_method: "POST".to_string(),
                grpc_service: None,
                grpc_method: None,
                auth_provider: None,
                timeout_ms: 5_000,
                heartbeat_cadence_ms: 0,
                event_schema: None,
            },
            payload_bytes: b"{}".to_vec(),
            retry_policy: RetryPolicy::default(),
            is_recurring: job_id.is_some(),
            parent_job_id: job_id.map(|_| "sched_parent_1".to_string()),
            data_residency: None,
        }
    }

    #[tokio::test]
    async fn public_batch_strips_client_job_id_and_mints_server_uuidv7() {
        let ingress = mk_ingress();
        let now_ms = 1_700_000_000_000;
        let spoofed = mk_item(Some("attacker-custom-id-123"), "idem-pub-1", now_ms + 200);

        let res = ingress
            .submit_public_batch(vec![spoofed], now_ms)
            .await
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_ne!(
            res[0].job_id, "attacker-custom-id-123",
            "public API must never accept a client-supplied job_id"
        );
        assert!(
            res[0].job_id.starts_with("job_"),
            "regular jobs must receive a server-minted UUIDv7 job_id"
        );
    }

    #[tokio::test]
    async fn internal_batch_preserves_recurring_deterministic_uuidv5() {
        let ingress = mk_ingress();
        let now_ms = 1_700_000_000_000;
        let deterministic_child = "job_550e8400-e29b-51d4-a716-446655440000";
        let recurring_item = mk_item(Some(deterministic_child), "sched_1#1700000000200", now_ms + 200);

        let res = ingress
            .submit_batch(vec![recurring_item], now_ms)
            .await
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(
            res[0].job_id, deterministic_child,
            "internal recurring-engine submission must preserve deterministic UUIDv5 child job_id"
        );
    }
}
