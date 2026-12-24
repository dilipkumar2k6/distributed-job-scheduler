//! `POST /v1/nodes/:node_id/drain` RPC handler.
//!
//! Gracefully migrates all virtual shards owned by a target `scheduler-node`
//! onto healthy peer nodes (with monotonic `fencing_token` increments in
//! ScyllaDB `shard_leases` and an Envoy xDS route refresh) prior to pod shutdown.

use crate::coordinator::SchedulerCoordinator;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /v1/nodes/:node_id/drain`.
pub async fn handle(
    State(coord): State<Arc<SchedulerCoordinator>>,
    Path(node_id): Path<String>,
) -> (StatusCode, Json<Value>) {
    match coord.drain_node(&node_id).await {
        Ok(migrated) => (StatusCode::OK, Json(json!({ "migrated": migrated }))),
        Err(err) => (
            StatusCode::CONFLICT,
            Json(json!({ "error": err.to_string() })),
        ),
    }
}
