//! `POST /internal/v1/jobs/batchSubmit` cluster-internal RPC handler.
//!
//! Restricted via Envoy/mTLS to `recurring-engine`. Preserves deterministic UUIDv5
//! `job_id` and `parent_job_id` for recurring child projections, while still enforcing
//! Data Sovereignty (HTTP `451 Unavailable For Legal Reasons` on violations).

use crate::ingress_models::SubmitJobItem;
use crate::ingress_service::IngressService;
use axum::{extract::State, http::StatusCode, Json};
use chrono::Utc;
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /internal/v1/jobs/batchSubmit`.
pub async fn handle(
    State(svc): State<Arc<IngressService>>,
    Json(items): Json<Vec<SubmitJobItem>>,
) -> (StatusCode, Json<Value>) {
    match svc.submit_batch(items, Utc::now().timestamp_millis()).await {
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
