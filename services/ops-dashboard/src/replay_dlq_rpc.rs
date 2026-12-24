//! `POST /api/v1/dlq/:job_id/replay` RPC handler.
//!
//! **Invoked by**: Control Plane Dashboard UI (`Tab 4: DLQ Triage & Replay -> Replay` button)
//! and SRE incident-response scripts.
//!
//! Safely replays a dead-lettered job back onto its tier's Kafka dispatch topic.

use crate::service::OpsDashboardService;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /api/v1/dlq/:job_id/replay`.
pub async fn handle(
    State(cp): State<Arc<OpsDashboardService>>,
    Path(job_id): Path<String>,
) -> (StatusCode, Json<Value>) {
    match cp.replay_dlq_job(&job_id).await {
        Ok(env) => (StatusCode::OK, Json(json!({ "replayed": env }))),
        Err(err) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": err.to_string() })),
        ),
    }
}
