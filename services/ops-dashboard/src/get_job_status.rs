//! Multi-Storage-Layer `GetJobStatus` Precedence Waterfall (Section 14.2).
//!
//! Resolves a job's live state without fanning out state updates across storage tiers:
//! 1. **Tier 1 (`scheduler-idemp-redis`)**: `CANCELLED` / `COMPLETED` / `DEAD_LETTERED` / `FAILED` / `EXECUTING`
//! 2. **Tier 2 (`scheduler-edge-redis`)**: `job:raw:{tenant_id}:{job_id}` (10s Read-After-Write barrier -> `SUBMITTED`)
//! 3. **Tier 3 (`ScyllaDB scheduler.job_lookup`)**: `SCHEDULED` / `CANCELLED` (Bands 3 & 4 durable index)
//! 4. **Tier 4 (`OpsDashboardStore` / ClickHouse)**: Historical lifecycle timeline & fallback

use crate::clickhouse_store::ClickHouseAnalyticsStore;
use crate::store::OpsDashboardStore;
use chrono::Utc;
use common_types::{JobLifecycleState, LifecycleEvent, PriorityTier};
use redis_kit::{EdgeStore, LeaseStore};
use scylla_kit::ShardStore;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tracing::warn;

/// Resolved multi-tier job status response returned by `GetJobStatus`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobStatusView {
    pub job_id: String,
    pub tenant_id: String,
    pub priority_tier: PriorityTier,
    pub current_state: JobLifecycleState,
    /// Which storage tier authoritatively answered (`scheduler-idemp-redis`,
    /// `scheduler-edge-redis`, `scylla-job-lookup`, or `ops-dashboard-store`).
    pub resolved_from: String,
    pub scheduled_epoch_ms: Option<i64>,
    pub virtual_shard_id: Option<i32>,
    pub last_updated_ms: i64,
    pub events: Vec<LifecycleEvent>,
}

fn parse_state(raw: &str) -> JobLifecycleState {
    match raw.trim().to_ascii_uppercase().as_str() {
        "SUBMITTED" => JobLifecycleState::Submitted,
        "SCHEDULED" | "STAGED" => JobLifecycleState::Staged,
        "DISPATCHED" => JobLifecycleState::Dispatched,
        "EXECUTING" | "CLAIMED" => JobLifecycleState::Executing,
        "COMPLETED" => JobLifecycleState::Completed,
        "RETRYING" => JobLifecycleState::Retrying,
        "FAILED" => JobLifecycleState::Failed,
        "DEAD_LETTERED" => JobLifecycleState::DeadLettered,
        "CANCELLED" => JobLifecycleState::Cancelled,
        "REPLAYED" => JobLifecycleState::Replayed,
        _ => JobLifecycleState::Submitted,
    }
}

/// Executes the deterministic 4-tier `GetJobStatus` precedence waterfall (Section 14.2):
/// `scheduler-idemp-redis` > `scheduler-edge-redis` > `ScyllaDB job_lookup` > `ClickHouse` / `OpsDashboardStore`.
pub async fn resolve_job_status(
    tenant_id_hint: Option<&str>,
    job_id: &str,
    lease_store: &Arc<dyn LeaseStore>,
    edge_store: &Arc<dyn EdgeStore>,
    shard_store: &Arc<dyn ShardStore>,
    dashboard_store: &Arc<OpsDashboardStore>,
    clickhouse: Option<&Arc<ClickHouseAnalyticsStore>>,
) -> Option<JobStatusView> {
    // Load any historical lifecycle timeline from Tier 4 (local cache or durable ClickHouse) up front
    // so we can enrich live states with event history and infer `tenant_id` when omitted.
    let mut cached = dashboard_store.get_job(job_id);
    let mut tier4_source = "ops-dashboard-store";
    if cached.is_none() {
        if let Some(ch) = clickhouse {
            match ch.query_job_record(job_id).await {
                Ok(Some(rec)) => {
                    cached = Some(rec);
                    tier4_source = "clickhouse";
                }
                Ok(None) => {}
                Err(err) => warn!(job_id, error = %err, "GetJobStatus Tier 4 (ClickHouse) lookup failed"),
            }
        }
    }
    let tenant_id = tenant_id_hint
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| cached.as_ref().map(|c| c.tenant_id.clone()));

    let events = cached.as_ref().map(|c| c.events.clone()).unwrap_or_default();
    let default_tier = cached
        .as_ref()
        .map(|c| c.priority_tier)
        .unwrap_or(PriorityTier::Tier1);
    let default_updated_ms = cached
        .as_ref()
        .map(|c| c.last_updated_ms)
        .unwrap_or_else(|| Utc::now().timestamp_millis());

    if let Some(ref tid) = tenant_id {
        // Tier 1: `scheduler-idemp-redis` (CANCELLED > COMPLETED/DEAD_LETTERED/FAILED > EXECUTING).
        match lease_store.get_job_live_status(tid, job_id).await {
            Ok(Some(status_str)) => {
                return Some(JobStatusView {
                    job_id: job_id.to_string(),
                    tenant_id: tid.clone(),
                    priority_tier: default_tier,
                    current_state: parse_state(&status_str),
                    resolved_from: "scheduler-idemp-redis".to_string(),
                    scheduled_epoch_ms: None,
                    virtual_shard_id: None,
                    last_updated_ms: default_updated_ms,
                    events,
                });
            }
            Ok(None) => {}
            Err(err) => warn!(job_id, error = %err, "GetJobStatus Tier 1 (idemp-redis) lookup failed; falling through"),
        }

        // Tier 2: `scheduler-edge-redis` 10s Read-After-Write barrier (`job:raw:{tenant_id}:{job_id}`).
        match edge_store.get_raw_status(tid, job_id).await {
            Ok(Some(raw_json)) => {
                let parsed: serde_json::Value =
                    serde_json::from_str(&raw_json).unwrap_or_default();
                let state = parsed
                    .get("state")
                    .and_then(|v| v.as_str())
                    .map(parse_state)
                    .unwrap_or(JobLifecycleState::Submitted);
                let shard = parsed
                    .get("virtual_shard_id")
                    .and_then(|v| v.as_i64())
                    .map(|v| v as i32);
                let sched = parsed.get("scheduled_epoch_ms").and_then(|v| v.as_i64());
                return Some(JobStatusView {
                    job_id: job_id.to_string(),
                    tenant_id: tid.clone(),
                    priority_tier: default_tier,
                    current_state: state,
                    resolved_from: "scheduler-edge-redis".to_string(),
                    scheduled_epoch_ms: sched,
                    virtual_shard_id: shard,
                    last_updated_ms: default_updated_ms,
                    events,
                });
            }
            Ok(None) => {}
            Err(err) => warn!(job_id, error = %err, "GetJobStatus Tier 2 (edge-redis) lookup failed; falling through"),
        }

        // Tier 3: ScyllaDB `scheduler.job_lookup` O(1) point lookup (Bands 3 & 4 durable index).
        match shard_store.lookup_job(tid, job_id).await {
            Ok(Some(row)) => {
                return Some(JobStatusView {
                    job_id: job_id.to_string(),
                    tenant_id: tid.clone(),
                    priority_tier: default_tier,
                    current_state: parse_state(&row.job_status),
                    resolved_from: "scylla-job-lookup".to_string(),
                    scheduled_epoch_ms: Some(row.scheduled_time),
                    virtual_shard_id: Some(row.virtual_shard_id),
                    last_updated_ms: default_updated_ms,
                    events,
                });
            }
            Ok(None) => {}
            Err(err) => warn!(job_id, error = %err, "GetJobStatus Tier 3 (scylla job_lookup) lookup failed; falling through"),
        }
    }

    // Tier 4: ClickHouse / `OpsDashboardStore` historical lifecycle index fallback.
    cached.map(|rec| JobStatusView {
        job_id: rec.job_id,
        tenant_id: rec.tenant_id,
        priority_tier: rec.priority_tier,
        current_state: rec.current_state,
        resolved_from: tier4_source.to_string(),
        scheduled_epoch_ms: None,
        virtual_shard_id: None,
        last_updated_ms: rec.last_updated_ms,
        events: rec.events,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use common_types::{
        DataResidency, ExecutionTarget, IngestMode, InvocationType, PayloadDescriptor, RetryPolicy,
        TaskExecutionEnvelope,
    };
    use redis_kit::in_memory_test_edge_store::InMemoryTestEdgeStore;
    use redis_kit::in_memory_test_lease_store::InMemoryTestLeaseStore;
    use scylla_kit::in_memory_test_shard_store::InMemoryTestShardStore;
    use scylla_kit::ScheduledJobRow;

    fn mk_row(tenant: &str, job_id: &str, sched_ms: i64) -> ScheduledJobRow {
        let env = TaskExecutionEnvelope {
            job_id: job_id.to_string(),
            tenant_id: tenant.to_string(),
            idempotency_key: format!("idem-{job_id}"),
            priority_tier: PriorityTier::Tier1,
            scheduled_epoch_ms: sched_ms,
            deadline_epoch_ms: None,
            retry_count: 0,
            execution_target: ExecutionTarget {
                invocation_type: InvocationType::HttpWebhook,
                target_endpoint: "http://acme.internal/hook".to_string(),
                http_method: "POST".to_string(),
                grpc_service: None,
                grpc_method: None,
                auth_provider: None,
                timeout_ms: 5_000,
                heartbeat_cadence_ms: 1_500,
                event_schema: None,
            },
            payload_descriptor: PayloadDescriptor::default(),
            retry_policy: RetryPolicy::default(),
            traceparent: None,
            tracestate: None,
            parent_job_id: None,
            data_residency: DataResidency::Us,
        };
        ScheduledJobRow {
            tenant_id: tenant.to_string(),
            time_bucket: ScheduledJobRow::time_bucket_for_ms(sched_ms),
            virtual_shard_id: 4,
            scheduled_time: sched_ms,
            job_id: job_id.to_string(),
            idempotency_key: env.idempotency_key.clone(),
            priority_tier: PriorityTier::Tier1,
            ingest_mode: IngestMode::ColdScan,
            job_status: "SCHEDULED".to_string(),
            is_recurring: false,
            envelope: env,
        }
    }

    #[tokio::test]
    async fn waterfall_precedence_idemp_redis_over_edge_redis_over_scylla_over_dashboard() {
        let lease: Arc<dyn LeaseStore> = Arc::new(InMemoryTestLeaseStore::new());
        let edge: Arc<dyn EdgeStore> = Arc::new(InMemoryTestEdgeStore::new());
        let scylla: Arc<dyn ShardStore> = Arc::new(InMemoryTestShardStore::new());
        let dash = Arc::new(OpsDashboardStore::new());

        // 1. Only Tier 4 (`OpsDashboardStore`) has the job -> resolves from ops-dashboard-store.
        dash.ingest_lifecycle_event(LifecycleEvent {
            event_id: "ev-1".to_string(),
            job_id: "job-wf".to_string(),
            tenant_id: "acme".to_string(),
            idempotency_key: "idem-wf".to_string(),
            priority_tier: PriorityTier::Tier0,
            state: JobLifecycleState::Submitted,
            event_epoch_ms: 1_700_000_000_000,
            worker_id: "ingress".to_string(),
            fencing_token: 0,
            attempt: 0,
            error_fingerprint: None,
            error_message: None,
            availability_zone: "us-east1-a".to_string(),
        });
        let r4 = resolve_job_status(Some("acme"), "job-wf", &lease, &edge, &scylla, &dash, None)
            .await
            .unwrap();
        assert_eq!(r4.resolved_from, "ops-dashboard-store");
        assert_eq!(r4.current_state, JobLifecycleState::Submitted);

        // 2. Add Tier 3 (ScyllaDB `job_lookup`) -> beats Tier 4.
        scylla
            .upsert_scheduled_job(mk_row("acme", "job-wf", 1_700_003_600_000))
            .await
            .unwrap();
        let r3 = resolve_job_status(Some("acme"), "job-wf", &lease, &edge, &scylla, &dash, None)
            .await
            .unwrap();
        assert_eq!(r3.resolved_from, "scylla-job-lookup");
        assert_eq!(r3.current_state, JobLifecycleState::Staged);
        assert_eq!(r3.virtual_shard_id, Some(4));

        // 3. Add Tier 2 (`scheduler-edge-redis` 10s RAW cache) -> beats Tier 3.
        edge.put_raw_status(
            "acme",
            "job-wf",
            r#"{"state":"SUBMITTED","virtual_shard_id":4}"#,
            10,
        )
        .await
        .unwrap();
        let r2 = resolve_job_status(Some("acme"), "job-wf", &lease, &edge, &scylla, &dash, None)
            .await
            .unwrap();
        assert_eq!(r2.resolved_from, "scheduler-edge-redis");
        assert_eq!(r2.current_state, JobLifecycleState::Submitted);

        // 4. Add Tier 1 (`scheduler-idemp-redis` active lease / terminal) -> beats Tier 2, 3, 4.
        let tok = match lease
            .preflight_and_acquire("job-wf", "acme", "idem-wf", "w-1", 5_000)
            .await
            .unwrap()
        {
            redis_kit::PreflightOutcome::Acquired { fencing_token } => fencing_token,
            other => panic!("unexpected preflight: {other:?}"),
        };
        let r1_exec =
            resolve_job_status(Some("acme"), "job-wf", &lease, &edge, &scylla, &dash, None)
                .await
                .unwrap();
        assert_eq!(r1_exec.resolved_from, "scheduler-idemp-redis");
        assert_eq!(r1_exec.current_state, JobLifecycleState::Executing);

        lease
            .finalize_terminal_cas("job-wf", "acme", "idem-wf", "w-1", tok, "COMPLETED", 3600)
            .await
            .unwrap();
        let r1_done = resolve_job_status(None, "job-wf", &lease, &edge, &scylla, &dash, None)
            .await
            .unwrap();
        assert_eq!(r1_done.resolved_from, "scheduler-idemp-redis");
        assert_eq!(r1_done.current_state, JobLifecycleState::Completed);
        assert_eq!(r1_done.events.len(), 1);
    }
}
