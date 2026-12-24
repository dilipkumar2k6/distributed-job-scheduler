//! `GET /api/v1/cluster/topology` RPC handler.
//!
//! **Invoked by**: Control Plane Dashboard UI (`refreshAll()` -> `Tab 5: Cluster & SLOs`
//! Envoy Delta-xDS shard routing view).
//!
//! Returns the live Envoy xDS shard-to-node routing snapshot observed by the Control Plane.

use crate::service::OpsDashboardService;
use axum::{extract::State, Json};
use scheduler_coordinator::xds_server::XdsSnapshot;
use std::sync::Arc;

/// Handles `GET /api/v1/cluster/topology`.
pub async fn handle(State(cp): State<Arc<OpsDashboardService>>) -> Json<XdsSnapshot> {
    Json(cp.cluster_topology())
}
