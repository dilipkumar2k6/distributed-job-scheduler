//! `GET /api/v1/analytics/summary` RPC handler.
//!
//! Returns aggregate job lifecycle counters (submitted, completed, cancelled, DLQ, replayed).

use crate::service::ControlPlaneService;
use crate::store::AnalyticsSummary;
use axum::{extract::State, Json};
use std::sync::Arc;

/// Handles `GET /api/v1/analytics/summary`.
pub async fn handle(State(cp): State<Arc<ControlPlaneService>>) -> Json<AnalyticsSummary> {
    Json(cp.analytics())
}
