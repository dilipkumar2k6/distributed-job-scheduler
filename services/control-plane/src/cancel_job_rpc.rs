//! `POST /api/v1/jobs/:tenant_id/:job_id/cancel` RPC handler.
//!
//! Executes the 4-phase distributed cancellation flow via `ControlPlaneService`.

use crate::service::ControlPlaneService;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /api/v1/jobs/:tenant_id/:job_id/cancel`.
pub async fn handle(
    State(cp): State<Arc<ControlPlaneService>>,
    Path((tenant_id, job_id)): Path<(String, String)>,
) -> (StatusCode, Json<Value>) {
    match cp.cancel_job(&tenant_id, &job_id).await {
        Ok(res) => (StatusCode::OK, Json(json!(res))),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": err.to_string() })),
        ),
    }
}
