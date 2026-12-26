//! `POST /api/v1/dlq/simulate` RPC handler.
//!
//! **Invoked by**: Control Plane Dashboard UI (`Tab 4: Simulate Poison-Pill DLQ Entry` button)
//! for interactive testing.
//!
//! Injects a synthetic poison-pill DLQ entry for interactive dashboard testing of
//! error-fingerprint triage and safe replay workflows.

use crate::service::OpsDashboardService;
use crate::store::DlqEntry;
use axum::{extract::State, Json};
use chrono::Utc;
use common_types::{
    compute_error_fingerprint, ExecutionTarget, InvocationType, JobLifecycleState, LifecycleEvent,
    PayloadDescriptor, PriorityTier, RetryPolicy, TaskExecutionEnvelope,
};
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /api/v1/dlq/simulate`.
pub async fn handle(State(cp): State<Arc<OpsDashboardService>>) -> Json<Value> {
    // Construct a synthetic exhausted job envelope and normalized error fingerprint for triage testing.
    let job_id = format!("job_dlq_{}", Utc::now().timestamp_millis());
    let fp = compute_error_fingerprint("HTTP_500", "downstream_timeout");
    let env = TaskExecutionEnvelope {
        job_id: job_id.clone(),
        tenant_id: "payments".to_string(),
        idempotency_key: format!("idem_{job_id}"),
        priority_tier: PriorityTier::Tier1,
        scheduled_epoch_ms: Utc::now().timestamp_millis(),
        deadline_epoch_ms: None,
        retry_count: 5,
        execution_target: ExecutionTarget {
            invocation_type: InvocationType::HttpWebhook,
            target_endpoint: "http://mock-target:8080/webhook".to_string(),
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
        data_residency: Default::default(),
    };

    // Persist both the `DeadLettered` lifecycle event and un-replayed DLQ entry (ClickHouse + local cache).
    cp.record_lifecycle_event(LifecycleEvent::new(
        &env,
        JobLifecycleState::DeadLettered,
        "dispatch-worker-0",
        1,
        "us-central1-a",
        Some(fp.clone()),
        Some("HTTP 500 downstream timeout after 5 attempts".to_string()),
    ))
    .await;
    cp.record_dlq_entry(DlqEntry {
        job_id: job_id.clone(),
        tenant_id: env.tenant_id.clone(),
        priority_tier: env.priority_tier,
        error_fingerprint: fp,
        error_message: "HTTP 500 downstream timeout after 5 attempts".to_string(),
        envelope: env,
        replayed: false,
    })
    .await;

    Json(json!({ "job_id": job_id, "simulated_dlq_job_id": job_id }))
}
