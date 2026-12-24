//! `GET /api/v1/jobs/:job_id` RPC handler.
//!
//! **Invoked by**: Operator diagnostics and API clients inspecting a single job's lifecycle timeline.
//!
//! Looks up a single job's lifecycle history from the Control Plane read store.

use crate::service::OpsDashboardService;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `GET /api/v1/jobs/:job_id`.
pub async fn handle(
    State(cp): State<Arc<OpsDashboardService>>,
    Path(job_id): Path<String>,
) -> (StatusCode, Json<Value>) {
    match cp.get_job(&job_id) {
        Some(rec) => (StatusCode::OK, Json(json!(rec))),
        None => (StatusCode::NOT_FOUND, Json(json!({ "error": "not found" }))),
    }
}
