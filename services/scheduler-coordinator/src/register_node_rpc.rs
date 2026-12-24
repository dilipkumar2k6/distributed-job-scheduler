//! `POST /v1/nodes/register` RPC handler.
//!
//! Registers a `scheduler-node` pod (its `node_id`, `availability_zone`,
//! `grpc_endpoint`, and `capacity_shards`) with the elected Primary Coordinator.
//! Standby replicas reject writes with HTTP `409 Conflict` and return `leader_id`
//! so the calling `scheduler-node` can redirect to the Primary via headless DNS.

use crate::coordinator::{RegisterNodeRequest, SchedulerCoordinator};
use axum::{extract::State, http::StatusCode, Json};
use chrono::Utc;
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /v1/nodes/register`.
pub async fn handle(
    State(coord): State<Arc<SchedulerCoordinator>>,
    Json(req): Json<RegisterNodeRequest>,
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

    coord.register_node(req, Utc::now().timestamp_millis());
    (
        StatusCode::OK,
        Json(json!({
            "accepted": true,
            "is_leader": true,
            "leader_id": coord.config.coordinator_id,
        })),
    )
}
