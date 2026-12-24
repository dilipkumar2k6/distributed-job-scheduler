//! `POST /v1/nodes/heartbeat` RPC handler.
//!
//! Processes `500ms` liveness and load heartbeats from `scheduler-node` pods.
//! Standby replicas reject heartbeats with HTTP `409 Conflict` and include the
//! current `leader_id` from `etcd` so nodes automatically re-pin to the Primary.

use crate::coordinator::{HeartbeatRequest, SchedulerCoordinator};
use axum::{extract::State, http::StatusCode, Json};
use chrono::Utc;
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /v1/nodes/heartbeat`.
pub async fn handle(
    State(coord): State<Arc<SchedulerCoordinator>>,
    Json(req): Json<HeartbeatRequest>,
) -> (StatusCode, Json<Value>) {
    if !coord.is_leader() {
        let leader_id = coord.current_leader_id().await;
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "accepted": false,
                "is_leader": false,
                "leader_id": leader_id,
            })),
        );
    }

    let ok = coord.record_heartbeat(req, Utc::now().timestamp_millis());
    (
        StatusCode::OK,
        Json(json!({
            "accepted": ok,
            "is_leader": true,
            "leader_id": coord.config.coordinator_id,
        })),
    )
}
