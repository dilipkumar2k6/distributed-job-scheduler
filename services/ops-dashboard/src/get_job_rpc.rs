//! `GET /api/v1/jobs/:job_id` (optional `?tenant_id=...`) and `GET /api/v1/jobs/:tenant_id/:job_id`
//! RPC handlers.
//!
//! **Invoked by**: Operator diagnostics and API clients inspecting a single job's live status and
//! lifecycle timeline via the Section 14.2 4-Tier Multi-Storage Waterfall:
//! `scheduler-idemp-redis` > `scheduler-edge-redis` > `ScyllaDB job_lookup` > `OpsDashboardStore`.

use crate::service::OpsDashboardService;
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

#[derive(Debug, Deserialize)]
pub struct GetJobQuery {
    pub tenant_id: Option<String>,
}

/// Handles `GET /api/v1/jobs/:job_id` (with optional `?tenant_id=<tenant>`).
pub async fn handle(
    State(cp): State<Arc<OpsDashboardService>>,
    Path(job_id): Path<String>,
    Query(query): Query<GetJobQuery>,
) -> (StatusCode, Json<Value>) {
    match cp
        .get_job_status(query.tenant_id.as_deref(), &job_id)
        .await
    {
        Some(rec) => (StatusCode::OK, Json(json!(rec))),
        None => (StatusCode::NOT_FOUND, Json(json!({ "error": "not found" }))),
    }
}

/// Handles `GET /api/v1/jobs/:tenant_id/:job_id` for direct tenant-scoped 4-tier waterfall lookup.
pub async fn handle_with_tenant(
    State(cp): State<Arc<OpsDashboardService>>,
    Path((tenant_id, job_id)): Path<(String, String)>,
) -> (StatusCode, Json<Value>) {
    match cp.get_job_status(Some(&tenant_id), &job_id).await {
        Some(rec) => (StatusCode::OK, Json(json!(rec))),
        None => (StatusCode::NOT_FOUND, Json(json!({ "error": "not found" }))),
    }
}
