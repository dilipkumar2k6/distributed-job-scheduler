//! `POST /v1/schedules` RPC handler.
//!
//! Creates a new cron or interval recurring schedule, persists it to ScyllaDB,
//! and projects the initial deterministic UUIDv5 child occurrence via `IngressService`.

use crate::engine::{RecurringEngine, RecurringSchedule};
use axum::{extract::State, http::StatusCode, Json};
use chrono::Utc;
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /v1/schedules`.
pub async fn handle(
    State(engine): State<Arc<RecurringEngine>>,
    Json(schedule): Json<RecurringSchedule>,
) -> (StatusCode, Json<Value>) {
    match engine
        .create_schedule(schedule, Utc::now().timestamp_millis())
        .await
    {
        Ok((sched, res)) => (
            StatusCode::OK,
            Json(json!({ "schedule": sched, "projected": res })),
        ),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": err.to_string() })),
        ),
    }
}
