//! `GET /api/v1/dlq` RPC handler.
//!
//! **Invoked by**: Control Plane Dashboard UI (`refreshAll()` -> `Tab 4: DLQ Triage & Replay`)
//! and SRE triage tooling.
//!
//! Lists dead-lettered jobs currently queued for triage and replay.

use crate::service::OpsDashboardService;
use crate::store::DlqEntry;
use axum::{extract::State, Json};
use std::sync::Arc;

/// Handles `GET /api/v1/dlq`.
pub async fn handle(State(cp): State<Arc<OpsDashboardService>>) -> Json<Vec<DlqEntry>> {
    Json(cp.store.list_dlq(None))
}
