//! `POST /v1/schedules/:id/pause` RPC handler.
//!
//! Transitions a recurring schedule to `PAUSED` so future batons do not project new runs.

use crate::engine::RecurringEngine;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /v1/schedules/:id/pause`.
pub async fn handle(
    State(engine): State<Arc<RecurringEngine>>,
    Path(id): Path<String>,
) -> (StatusCode, Json<Value>) {
    match engine.pause_schedule(&id) {
        Ok(sched) => (StatusCode::OK, Json(json!(sched))),
        Err(err) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": err.to_string() })),
        ),
    }
}
