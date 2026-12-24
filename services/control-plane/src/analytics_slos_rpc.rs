//! `GET /api/v1/analytics/slos` RPC handler.
//!
//! Evaluates Google SRE multi-window SLO error-budget burn rates across priority tiers.

use crate::service::ControlPlaneService;
use crate::slo::SloEvaluation;
use axum::{extract::State, Json};
use std::sync::Arc;

/// Handles `GET /api/v1/analytics/slos`.
pub async fn handle(State(cp): State<Arc<ControlPlaneService>>) -> Json<Vec<SloEvaluation>> {
    Json(cp.evaluate_slos())
}
