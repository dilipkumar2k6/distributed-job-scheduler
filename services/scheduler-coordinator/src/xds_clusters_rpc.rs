//! `POST /v3/discovery:clusters` RPC handler (`:18000`, Envoy v3 REST-xDS CDS).
//!
//! Returns the Envoy `Cluster` definitions registering each owning `scheduler-node`
//! pod endpoint (`:50051`) referenced by the RDS shard routes.

use crate::coordinator::SchedulerCoordinator;
use axum::{extract::State, Json};
use serde_json::Value;
use std::sync::Arc;

/// Handles `POST /v3/discovery:clusters`.
pub async fn handle(State(coord): State<Arc<SchedulerCoordinator>>) -> Json<Value> {
    Json(coord.xds.envoy_cds_v3_response())
}
