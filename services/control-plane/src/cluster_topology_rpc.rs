//! `GET /api/v1/cluster/topology` RPC handler.
//!
//! Returns the live Envoy xDS shard-to-node routing snapshot observed by the Control Plane.

use crate::service::ControlPlaneService;
use axum::{extract::State, Json};
use scheduler_coordinator::xds_server::XdsSnapshot;
use std::sync::Arc;

/// Handles `GET /api/v1/cluster/topology`.
pub async fn handle(State(cp): State<Arc<ControlPlaneService>>) -> Json<XdsSnapshot> {
    Json(cp.cluster_topology())
}
