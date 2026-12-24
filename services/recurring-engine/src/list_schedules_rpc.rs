//! `GET /v1/schedules` RPC handler.
//!
//! Lists all active and paused recurring schedules tracked by this `RecurringEngine`.

use crate::engine::{RecurringEngine, RecurringSchedule};
use axum::{extract::State, Json};
use std::sync::Arc;

/// Handles `GET /v1/schedules`.
pub async fn handle(State(engine): State<Arc<RecurringEngine>>) -> Json<Vec<RecurringSchedule>> {
    Json(engine.list_schedules())
}
