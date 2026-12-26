//! `GET /api/v1/analytics/summary` RPC handler.
//!
//! **Invoked by**: Control Plane Dashboard UI (`refreshAll()` -> top live analytics stat cards)
//! and monitoring scripts.
//!
//! Returns aggregate job lifecycle counters (submitted, completed, cancelled, DLQ, replayed).

use crate::service::OpsDashboardService;
use crate::store::AnalyticsSummary;
use axum::{extract::State, Json};
use std::sync::Arc;

/// Handles `GET /api/v1/analytics/summary` (backed by ClickHouse OLAP when configured).
pub async fn handle(State(cp): State<Arc<OpsDashboardService>>) -> Json<AnalyticsSummary> {
    Json(cp.analytics_live().await)
}
