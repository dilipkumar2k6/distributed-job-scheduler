//! `GET /api/v1/dlq` RPC handler.
//!
//! Lists dead-lettered jobs currently queued for triage and replay.

use crate::service::ControlPlaneService;
use crate::store::DlqEntry;
use axum::{extract::State, Json};
use std::sync::Arc;

/// Handles `GET /api/v1/dlq`.
pub async fn handle(State(cp): State<Arc<ControlPlaneService>>) -> Json<Vec<DlqEntry>> {
    Json(cp.store.list_dlq(None))
}
