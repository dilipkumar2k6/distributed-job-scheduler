//! `GET /v1/leader` RPC handler.
//!
//! Exposes the replica's local leadership state and the current 3-AZ `etcd` Raft
//! elected leader ID for operator diagnostics and leader discovery.

use crate::coordinator::SchedulerCoordinator;
use axum::{extract::State, Json};
use serde_json::{json, Value};
use std::sync::Arc;

/// Returns `{ "is_leader", "coordinator_id", "leader_id" }`.
pub async fn handle(State(coord): State<Arc<SchedulerCoordinator>>) -> Json<Value> {
    let leader_id = coord.current_leader_id().await;
    Json(json!({
        "is_leader": coord.is_leader(),
        "coordinator_id": coord.config.coordinator_id,
        "leader_id": leader_id,
    }))
}
