//! `GET /api/v1/analytics/slos` RPC handler.
//!
//! **Invoked by**: Control Plane Dashboard UI (`refreshAll()` -> `Tab 5: Cluster & SLOs`
//! and top SLO Health badge) and SRE alerting checks.
//!
//! Evaluates Google SRE multi-window SLO error-budget burn rates across priority tiers.

use crate::service::OpsDashboardService;
use crate::slo::SloEvaluation;
use axum::{extract::State, Json};
use std::sync::Arc;

/// Handles `GET /api/v1/analytics/slos` (backed by ClickHouse OLAP when configured).
pub async fn handle(State(cp): State<Arc<OpsDashboardService>>) -> Json<Vec<SloEvaluation>> {
    Json(cp.evaluate_slos_live().await)
}
