//! `POST /api/v1/schedules/:id/pause` RPC handler.
//!
//! **Invoked by**: Control Plane Dashboard UI (`Tab 3: Recurring & Cron -> Pause` button)
//! and operator scripts.
//!
//! Pauses a recurring schedule so subsequent batons do not project new runs.

use crate::service::OpsDashboardService;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /api/v1/schedules/:id/pause`.
pub async fn handle(
    State(cp): State<Arc<OpsDashboardService>>,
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
