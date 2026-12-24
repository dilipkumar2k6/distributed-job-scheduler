//! `POST /v1/baton` RPC handler.
//!
//! Receives a recurring baton pass (after a child job finishes) and projects the next
//! deterministic UUIDv5 occurrence according to the schedule's overlap/misfire policy.

use crate::engine::{RecurringBaton, RecurringEngine};
use axum::{extract::State, http::StatusCode, Json};
use chrono::Utc;
use serde_json::{json, Value};
use std::sync::Arc;

/// Handles `POST /v1/baton`.
pub async fn handle(
    State(engine): State<Arc<RecurringEngine>>,
    Json(baton): Json<RecurringBaton>,
) -> (StatusCode, Json<Value>) {
    match engine
        .handle_baton(baton, Utc::now().timestamp_millis())
        .await
    {
        Ok(res) => (StatusCode::OK, Json(json!({ "projected": res }))),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": err.to_string() })),
        ),
    }
}
