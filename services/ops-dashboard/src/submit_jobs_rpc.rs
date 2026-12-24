//! `POST /api/v1/jobs/submit` RPC handler.
//!
//! **Invoked by**: Control Plane Dashboard UI (`Tab 1: Submit Job` form) and operator API scripts.
//!
//! Enforces public-API invariants on dashboard submissions (server always mints
//! UUIDv7 `job_id`, and `tenant_policies` remains the sole Data Sovereignty source
//! of truth), mapping sovereignty rejections to HTTP `451 Unavailable For Legal Reasons`.

use crate::service::OpsDashboardService;
use axum::{extract::State, http::StatusCode, Json};
use chrono::Utc;
use ingress_service::ingress_models::SubmitJobItem;
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /api/v1/jobs/submit`.
pub async fn handle(
    State(cp): State<Arc<OpsDashboardService>>,
    Json(mut items): Json<Vec<SubmitJobItem>>,
) -> (StatusCode, Json<Value>) {
    // Enforce public-API invariants: strip recurring flags and defer data residency solely to `tenant_policies`.
    // (`job_id` is not accepted on `SubmitJobItem` and is always minted server-side by `ingress-service`.)
    for item in &mut items {
        item.parent_job_id = None;
        item.is_recurring = false;
        item.data_residency = None;
    }

    // Submit the batch via Control Plane and map sovereignty rejections to HTTP 451.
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
