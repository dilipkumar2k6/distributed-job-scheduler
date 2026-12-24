//! `POST /xds/ack` RPC handler (`:18000`).
//!
//! Records per-Envoy ACK versions or NACK rollback versions for config convergence safety.

use crate::coordinator::SchedulerCoordinator;
use axum::{extract::State, Json};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

/// Request body sent by Envoy proxies to ACK or NACK a pushed xDS version.
#[derive(Deserialize)]
pub struct XdsAckBody {
    pub envoy_id: String,
    pub version: u64,
    #[serde(default)]
    pub nack_reason: Option<String>,
}

/// Handles `POST /xds/ack`.
pub async fn handle(
    State(coord): State<Arc<SchedulerCoordinator>>,
    Json(body): Json<XdsAckBody>,
) -> Json<Value> {
    if let Some(reason) = body.nack_reason {
        let rollback = coord.xds.handle_nack(&body.envoy_id, body.version, &reason);
        Json(json!({ "status": "nack_recorded", "rollback_version": rollback }))
    } else {
        coord.xds.handle_ack(&body.envoy_id, body.version);
        Json(json!({ "status": "acked", "version": body.version }))
    }
}
