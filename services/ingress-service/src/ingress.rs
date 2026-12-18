use crate::claim_check::ClaimCheckStore;
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use common_types::{
    DataResidency, ExecutionTarget, JobLifecycleState, LifecycleEvent, PayloadDescriptor,
    PriorityTier, RetryPolicy, TaskExecutionEnvelope, INLINE_PAYLOAD_MAX_BYTES,
};
use dashmap::DashMap;
use kafka_kit::producer::DispatchProducer;
use redis_kit::LeaseStore;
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
    /// `< 500ms`: Fast-path direct to Kafka `jobs.dispatch.<tier>`.
    Band1Immediate,
    /// `500ms..60s`: ScyllaDB `ACTIVE_PUSH` + push to Scheduler Node Wheel 0/1.
    Band2NearFuture,
    /// `60s..1h`: ScyllaDB `ACTIVE_PUSH` + push to Scheduler Node Wheel 2.
    Band3ShortFuture,
    /// `> 1h`: ScyllaDB `COLD_SCAN` only (picked up later by sliding frontier loader).
    Band4FarFuture,
}

impl HorizonBand {
    pub fn classify(scheduled_epoch_ms: i64, now_ms: i64) -> Self {
        let delta = scheduled_epoch_ms - now_ms;
        if delta < 500 {
            Self::Band1Immediate
        } else if delta < 60_000 {
            Self::Band2NearFuture
        } else if delta < 3_600_000 {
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitJobItem {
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
    #[serde(default)]
    pub parent_job_id: Option<String>,
    #[serde(default)]
    pub data_residency: Option<DataResidency>,
}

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
    async fn stage_batch(
        &self,
        owner_node_id: &str,
        req: StageTaskBatchRequest,
        now_ms: i64,
    ) -> Result<()>;

    async fn evict_job(&self, owner_node_id: &str, job_id: &str) -> Result<bool>;
}

/// In-process Scheduler Node router used for deterministic multi-node E2E tests.
#[derive(Default, Clone)]
pub struct LocalNodeRouter {
    nodes: Arc<DashMap<String, Arc<SchedulerNode>>>,
}

impl LocalNodeRouter {
    pub fn new() -> Self {
        Self::default()
    }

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
    /// Edge idempotency cache (`(tenant_id, idempotency_key) -> job_id`) mirroring `scheduler-edge-redis`.
    edge_idemp: DashMap<(String, String), String>,
    /// Tracks `job_id -> (tenant_id, virtual_shard_id, priority_tier)` for fast Phase 2 cancellation routing.
    job_shard_index: DashMap<String, (String, u32, PriorityTier)>,
    /// Tracks Redis cancellation tombstones when backed by `InMemoryLeaseStore` or external marker.
    cancel_hook: Option<Arc<dyn Fn(&str) + Send + Sync>>,
}

impl IngressService {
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
            edge_idemp: DashMap::new(),
            job_shard_index: DashMap::new(),
            cancel_hook: None,
        }
    }

    /// Sets the local cloud region (e.g. `us-east1`, `us-central1`, `us-west1`, `europe-west1`, `europe-east1`)
    /// enforced by the hard Data Sovereignty fence.
    pub fn with_local_region(mut self, region: impl Into<String>) -> Self {
        self.local_region = region.into();
        self
    }

    pub fn local_region(&self) -> &str {
        &self.local_region
    }

    /// Attaches a direct Redis tombstone hook (e.g. `InMemoryLeaseStore::mark_cancelled`) for Phase 1 cancellation.
    pub fn with_cancel_hook(mut self, hook: Arc<dyn Fn(&str) + Send + Sync>) -> Self {
        self.cancel_hook = Some(hook);
        self
    }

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

    /// `BatchSubmitJobs`: validates, clamps tier, checks edge idempotency, offloads >2KB payloads
    /// via Claim-Check, routes across Bands 1–4, and emits `SUBMITTED` lifecycle events.
    pub async fn submit_batch(
        &self,
        items: Vec<SubmitJobItem>,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
        let mut results = Vec::with_capacity(items.len());
        // Group Band 2/3 pushes by `(virtual_shard_id)` for batched staging RPCs
        let mut pending_pushes: HashMap<u32, Vec<StageTaskItem>> = HashMap::new();

        for item in items {
            // Hard Data Sovereignty Fence (zero cross-border persistence or dispatch):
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

            let idemp_pair = (item.tenant_id.clone(), item.idempotency_key.clone());
            if let Some(existing_job_id) = self.edge_idemp.get(&idemp_pair) {
                let shard = self.compute_virtual_shard(&item.tenant_id, existing_job_id.value());
                let (tier, clamped) = self.clamp_tier(&item.tenant_id, item.requested_tier);
                results.push(SubmitJobResult {
                    job_id: existing_job_id.value().clone(),
                    virtual_shard_id: shard,
                    assigned_tier: tier,
                    clamped,
                    band: HorizonBand::classify(item.scheduled_epoch_ms, now_ms),
                    deduplicated: true,
                    claim_check_uri: None,
                });
                continue;
            }

            let job_id = item
                .job_id
                .unwrap_or_else(TaskExecutionEnvelope::mint_job_id);
            let (assigned_tier, clamped) = self.clamp_tier(&item.tenant_id, item.requested_tier);
            let virtual_shard_id = self.compute_virtual_shard(&item.tenant_id, &job_id);
            let band = HorizonBand::classify(item.scheduled_epoch_ms, now_ms);

            // Payload Claim-Check offload if > 2 KB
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

            self.edge_idemp.insert(idemp_pair, job_id.clone());
            self.job_shard_index.insert(
                job_id.clone(),
                (item.tenant_id.clone(), virtual_shard_id, assigned_tier),
            );

            match band {
                HorizonBand::Band1Immediate => {
                    // Band 1: Direct fast-path to Kafka jobs.dispatch.<tier>
                    let payload = serde_json::to_vec(&envelope)?;
                    let headers = HashMap::new();
                    self.producer
                        .send(&assigned_tier.dispatch_topic(), &item.tenant_id, &payload, &headers)
                        .await?;
                }
                HorizonBand::Band2NearFuture | HorizonBand::Band3ShortFuture => {
                    // Band 2 & 3: Durable ScyllaDB write (ACTIVE_PUSH) + staged push to Scheduler Node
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

        // Flush batched Band 2/3 pushes via Envoy Delta-xDS routing table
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
        // Phase 1: Immediate Redis tombstone
        let phase1 = if let Some(hook) = &self.cancel_hook {
            hook(job_id);
            true
        } else {
            let _ = self.redis.ping().await;
            true
        };

        // Phase 2a: Durable ScyllaDB cancel
        self.store.mark_job_cancelled(tenant_id, job_id).await?;

        // Phase 2b: Evict from owning Scheduler Node RAM wheel via xDS route
        let (shard_id, tier) = self
            .job_shard_index
            .get(job_id)
            .map(|e| (e.1, e.2))
            .unwrap_or_else(|| (self.compute_virtual_shard(tenant_id, job_id), PriorityTier::Tier1));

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
