//! `GET /api/v1/schedules` RPC handler.
//!
//! **Invoked by**: Control Plane Dashboard UI (`refreshAll()` -> `Tab 3: Recurring & Cron`)
//! and operator scripts.
//!
//! Lists recurring cron/interval schedules managed through the Control Plane.

use crate::service::OpsDashboardService;
use axum::{extract::State, Json};
use recurring_engine::engine::RecurringSchedule;
use std::sync::Arc;

/// Handles `GET /api/v1/schedules`.
pub async fn handle(State(cp): State<Arc<OpsDashboardService>>) -> Json<Vec<RecurringSchedule>> {
    Json(cp.list_schedules())
}
