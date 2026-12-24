//! `POST /api/v1/schedules/:id/pause` RPC handler.
//!
//! Pauses a recurring schedule so subsequent batons do not project new runs.

use crate::service::ControlPlaneService;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /api/v1/schedules/:id/pause`.
pub async fn handle(
    State(cp): State<Arc<ControlPlaneService>>,
    Path(id): Path<String>,
) -> (StatusCode, Json<Value>) {
    match cp.recurring.pause_schedule(&id) {
        Ok(sched) => (StatusCode::OK, Json(json!(sched))),
        Err(err) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": err.to_string() })),
        ),
    }
}
