//! `POST /api/v1/jobs/submit` RPC handler.
//!
//! Enforces public-API invariants on dashboard submissions (server always mints
//! UUIDv7 `job_id`, and `tenant_policies` remains the sole Data Sovereignty source
//! of truth), mapping sovereignty rejections to HTTP `451 Unavailable For Legal Reasons`.

use crate::service::ControlPlaneService;
use axum::{extract::State, http::StatusCode, Json};
use chrono::Utc;
use ingress_service::ingress_models::SubmitJobItem;
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /api/v1/jobs/submit`.
pub async fn handle(
    State(cp): State<Arc<ControlPlaneService>>,
    Json(mut items): Json<Vec<SubmitJobItem>>,
) -> (StatusCode, Json<Value>) {
    for item in &mut items {
        item.job_id = None;
        item.parent_job_id = None;
        item.is_recurring = false;
        item.data_residency = None;
    }

    match cp.submit_jobs(items, Utc::now().timestamp_millis()).await {
        Ok(res) => (StatusCode::OK, Json(json!({ "results": res }))),
        Err(err) => {
            let status = if err.to_string().contains("SOVEREIGNTY_VIOLATION") {
                StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS
            } else {
                StatusCode::BAD_REQUEST
            };
            (status, Json(json!({ "error": err.to_string() })))
        }
    }
}
