//! `GET /api/v1/dlq` RPC handler (supports optional `?fingerprint=` query filter).
//!
//! **Invoked by**: Control Plane Dashboard UI (`refreshAll()` -> `Tab 4: DLQ Triage & Replay`)
//! and SRE triage tooling.
//!
//! Lists dead-lettered jobs currently queued for triage and replay.

use crate::service::OpsDashboardService;
use crate::store::DlqEntry;
use axum::{
    extract::{Query, State},
    Json,
};
use serde::Deserialize;
use std::sync::Arc;

#[derive(Debug, Deserialize)]
pub struct ListDlqQuery {
    pub fingerprint: Option<String>,
}

/// Handles `GET /api/v1/dlq`.
pub async fn handle(
    State(cp): State<Arc<OpsDashboardService>>,
    Query(query): Query<ListDlqQuery>,
) -> Json<Vec<DlqEntry>> {
    let fp = query
        .fingerprint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    Json(cp.store.list_dlq(fp))
}
