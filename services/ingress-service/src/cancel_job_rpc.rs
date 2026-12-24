//! `POST /v1/jobs/:tenant_id/:job_id/cancel` RPC handler.
//!
//! Executes the 4-phase distributed cancellation protocol (Redis tombstone +
//! Envoy xDS wheel eviction + ScyllaDB `CANCELLED` status + lifecycle audit).

use crate::ingress_service::IngressService;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /v1/jobs/:tenant_id/:job_id/cancel`.
pub async fn handle(
    State(svc): State<Arc<IngressService>>,
    Path((tenant_id, job_id)): Path<(String, String)>,
) -> (StatusCode, Json<Value>) {
    match svc.cancel_job(&tenant_id, &job_id).await {
        Ok(res) => (StatusCode::OK, Json(json!(res))),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": err.to_string() })),
        ),
    }
}
