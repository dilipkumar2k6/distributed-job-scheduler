//! 4-Phase Distributed Job Cancellation Protocol (`IngressService::cancel_job`).
//!
//! Coordinates immediate Redis tombstone fencing, durable ScyllaDB cancellation, stateless
//! xDS-routed RAM Timing Wheel eviction, and `CANCELLED` lifecycle event publication.

use crate::ingress_models::CancelJobResult;
use crate::ingress_service::IngressService;
use anyhow::Result;
use common_types::{
    ExecutionTarget, JobLifecycleState, LifecycleEvent, PayloadDescriptor, PriorityTier,
    RetryPolicy, TaskExecutionEnvelope,
};
use std::collections::HashMap;

impl IngressService {
    /// 4-Phase Distributed Job Cancellation Protocol:
    /// - Phase 1: Immediate tenant-namespaced Redis cancellation tombstone (`cancelled:{tenant_id:job_id}`)
    /// - Phase 2: Durable ScyllaDB `job_status = 'CANCELLED'` + RAM wheel `EvictFromWheel`
    /// - Phase 3: Emit `JobLifecycleState::Cancelled` onto `jobs.events.lifecycle`
    pub async fn cancel_job(&self, tenant_id: &str, job_id: &str) -> Result<CancelJobResult> {
        // Phase 1: Immediate tenant-namespaced Redis cancellation tombstone (`cancelled:{tenant_id:job_id}`, 24h TTL).
        // Set first so any worker about to execute an already-dispatched copy aborts in preflight,
        // while tenant-namespacing guarantees zero cross-tenant interference.
        self.redis
            .set_cancelled_tombstone(tenant_id, job_id, 86_400)
            .await?;
        // Invoke optional test/observer cancellation hook if configured.
        if let Some(hook) = &self.cancel_hook {
            hook(tenant_id, job_id);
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

        // Delegate shard-to-pod resolution to the Shard-Aware Smart Load Balancer (Envoy xDS).
        let wheel_evicted = self.router.evict_job(shard_id, job_id).await?;

        // Phase 3: Emit Cancelled lifecycle event for Control Plane & cooperative workers
        // Construct a minimal envelope for the terminal Cancelled event and publish to Kafka.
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
