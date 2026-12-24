//! `POST /v1/stage` RPC handler (`StageTaskBatch`).
//!
//! Receives Band 1/2 staging batches routed by Envoy Shard-Router (`ENVOY_XDS_ROUTER_URL`).
//! When Ingress leaves `fencing_token == 0`, reads the authoritative `x-shard-fencing-token`
//! header injected by Envoy RDS, then validates shard ownership and inserts due tasks into
//! the local `HierarchicalTimingWheel`.

use crate::feeders::{StageError, StageTaskBatchRequest};
use crate::node::SchedulerNode;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json,
};
use chrono::Utc;
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /v1/stage`.
pub async fn handle(
    State(node): State<Arc<SchedulerNode>>,
    headers: HeaderMap,
    Json(mut req): Json<StageTaskBatchRequest>,
) -> (StatusCode, Json<Value>) {
    // When routed through Envoy Shard-Router (`ENVOY_XDS_ROUTER_URL`), Ingress
    // leaves `fencing_token == 0` and Envoy RDS injects `x-shard-fencing-token`.
    if req.fencing_token == 0 {
        if let Some(tok) = headers
            .get("x-shard-fencing-token")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
        {
            req.fencing_token = tok;
        }
    }

    match node.stage_task_batch(req, Utc::now().timestamp_millis()).await {
        Ok(resp) => (StatusCode::OK, Json(json!(resp))),
        // Map stale fencing tokens to 409 CONFLICT so Ingress / Envoy refreshes its
        // xDS route cache, and other ownership/watchdog errors to 503.
        Err(err @ StageError::StaleFencingToken { .. }) => {
            (StatusCode::CONFLICT, Json(json!({ "error": err })))
        }
        Err(err) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": err })),
        ),
    }
}
