//! `GET /api/v1/jobs` RPC handler.
//!
//! **Invoked by**: Control Plane Dashboard UI (`refreshAll()` -> `Tab 2: Job Explorer`)
//! and operator API scripts.
//!
//! Returns all tracked job lifecycle records from the decoupled Control Plane read store.

use crate::service::OpsDashboardService;
use crate::store::JobRecord;
use axum::{extract::State, Json};
use std::sync::Arc;

/// Handles `GET /api/v1/jobs`.
pub async fn handle(State(cp): State<Arc<OpsDashboardService>>) -> Json<Vec<JobRecord>> {
    Json(cp.store.search_jobs(None, None, None))
}
