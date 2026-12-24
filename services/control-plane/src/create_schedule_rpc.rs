//! `POST /api/v1/schedules` RPC handler.
//!
//! Creates a new recurring schedule via `RecurringEngine` and records initial
//! `Submitted` lifecycle events for projected occurrences in the Control Plane store.

use crate::service::ControlPlaneService;
use axum::{extract::State, http::StatusCode, Json};
use chrono::Utc;
use common_types::{JobLifecycleState, LifecycleEvent};
use recurring_engine::engine::RecurringSchedule;
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /api/v1/schedules`.
pub async fn handle(
    State(cp): State<Arc<ControlPlaneService>>,
    Json(sched): Json<RecurringSchedule>,
) -> (StatusCode, Json<Value>) {
    let now = Utc::now().timestamp_millis();
    match cp.recurring.create_schedule(sched, now).await {
        Ok((s, proj)) => {
            for p in &proj {
                cp.store.ingest_lifecycle_event(LifecycleEvent {
                    event_id: format!("ev-rec-{}", p.job_id),
                    job_id: p.job_id.clone(),
                    tenant_id: s.tenant_id.clone(),
                    idempotency_key: format!("rec:{}", s.schedule_id),
                    priority_tier: p.assigned_tier,
                    state: JobLifecycleState::Submitted,
                    event_epoch_ms: now,
                    worker_id: "recurring-engine".to_string(),
                    fencing_token: 0,
                    attempt: 0,
                    error_fingerprint: None,
                    error_message: None,
                    availability_zone: "local".to_string(),
                });
            }
            (
                StatusCode::OK,
                Json(json!({ "schedule": s, "projected": proj })),
            )
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": err.to_string() })),
        ),
    }
}
