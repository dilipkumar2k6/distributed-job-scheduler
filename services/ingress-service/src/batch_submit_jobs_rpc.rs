//! `POST /v1/jobs/batchSubmit` public RPC handler.
//!
//! Strips any client-supplied `job_id`, `parent_job_id`, `is_recurring`, and
//! `data_residency` so regular jobs always receive a server-minted UUIDv7 and
//! `tenant_policies` remains the sole Data Sovereignty source of truth.
//! Maps `SOVEREIGNTY_VIOLATION` rejections to HTTP `451 Unavailable For Legal Reasons`.

use crate::ingress_models::SubmitJobItem;
use crate::ingress_service::IngressService;
use axum::{extract::State, http::StatusCode, Json};
use chrono::Utc;
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /v1/jobs/batchSubmit`.
pub async fn handle(
    State(svc): State<Arc<IngressService>>,
    Json(items): Json<Vec<SubmitJobItem>>,
) -> (StatusCode, Json<Value>) {
    match svc
        .submit_public_batch(items, Utc::now().timestamp_millis())
        .await
    {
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
