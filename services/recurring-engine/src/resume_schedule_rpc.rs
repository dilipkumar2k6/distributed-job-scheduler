//! `POST /v1/schedules/:id/resume` RPC handler.
//!
//! Transitions a paused recurring schedule back to `ACTIVE`.

use crate::engine::RecurringEngine;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /v1/schedules/:id/resume`.
pub async fn handle(
    State(engine): State<Arc<RecurringEngine>>,
    Path(id): Path<String>,
) -> (StatusCode, Json<Value>) {
    match engine.resume_schedule(&id) {
        Ok(sched) => (StatusCode::OK, Json(json!(sched))),
        Err(err) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": err.to_string() })),
        ),
    }
}
