//! `POST /v3/discovery:routes` RPC handler (`:18000`, Envoy v3 REST-xDS RDS).
//!
//! Returns the Envoy `RouteConfiguration` mapping `x-virtual-shard-id` headers
//! to owning `scheduler-node` CDS clusters and injecting `x-shard-fencing-token`.

use crate::coordinator::SchedulerCoordinator;
use axum::{extract::State, Json};
use serde_json::Value;
use std::sync::Arc;

/// Handles `POST /v3/discovery:routes`.
pub async fn handle(State(coord): State<Arc<SchedulerCoordinator>>) -> Json<Value> {
    Json(coord.xds.envoy_rds_v3_response())
}
