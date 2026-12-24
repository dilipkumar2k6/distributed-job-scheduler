//! `GET /xds/snapshot` RPC handler (`:18000`).
//!
//! Returns the raw human-readable `XdsSnapshot { version, routes }` for the
//! Control Plane Dashboard and SRE topology debugging.

use crate::coordinator::SchedulerCoordinator;
use crate::xds_server::XdsSnapshot;
use axum::{extract::State, Json};
use std::sync::Arc;

/// Handles `GET /xds/snapshot`.
pub async fn handle(State(coord): State<Arc<SchedulerCoordinator>>) -> Json<XdsSnapshot> {
    Json(coord.xds.snapshot())
}
