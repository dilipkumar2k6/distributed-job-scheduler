//! `POST /v1/evict/:job_id` RPC handler (`EvictFromWheel`).
//!
//! Invoked during Phase 2 of `CancelJob` (routed via Envoy Shard-Router on
//! `x-virtual-shard-id`) to immediately evict a cancelled job from this node's
//! in-memory `HierarchicalTimingWheel` in O(1) time.

use crate::node::SchedulerNode;
use axum::{
    extract::{Path, State},
    Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /v1/evict/:job_id`.
pub async fn handle(
    State(node): State<Arc<SchedulerNode>>,
    Path(job_id): Path<String>,
) -> Json<Value> {
    let evicted = node.wheel.evict_job(&job_id);
    Json(json!({ "job_id": job_id, "evicted": evicted }))
}
