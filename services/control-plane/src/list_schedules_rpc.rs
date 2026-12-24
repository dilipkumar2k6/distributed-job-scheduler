//! `GET /api/v1/schedules` RPC handler.
//!
//! Lists recurring cron/interval schedules managed through the Control Plane.

use crate::service::ControlPlaneService;
use axum::{extract::State, Json};
use recurring_engine::engine::RecurringSchedule;
use std::sync::Arc;

/// Handles `GET /api/v1/schedules`.
pub async fn handle(State(cp): State<Arc<ControlPlaneService>>) -> Json<Vec<RecurringSchedule>> {
    Json(cp.list_schedules())
}
