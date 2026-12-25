//! `GET /api/v1/jobs` RPC handler (supports optional `?tenant_id=&state=&tier=` query filters).
//!
//! **Invoked by**: Control Plane Dashboard UI (`refreshAll()` -> `Tab 2: Job Explorer`)
//! and operator API scripts.
//!
//! Returns tracked job lifecycle records from the decoupled Control Plane read store,
//! filtered by optional tenant, lifecycle state, and priority tier query parameters.

use crate::service::OpsDashboardService;
use crate::store::JobRecord;
use axum::{
    extract::{Query, State},
    Json,
};
use common_types::{JobLifecycleState, PriorityTier};
use serde::Deserialize;
use std::sync::Arc;

#[derive(Debug, Deserialize)]
pub struct ListJobsQuery {
    pub tenant_id: Option<String>,
    pub state: Option<String>,
    pub tier: Option<String>,
}

fn parse_state_filter(raw: &str) -> Option<JobLifecycleState> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "SUBMITTED" => Some(JobLifecycleState::Submitted),
        "STAGED" | "SCHEDULED" => Some(JobLifecycleState::Staged),
        "DISPATCHED" => Some(JobLifecycleState::Dispatched),
        "EXECUTING" => Some(JobLifecycleState::Executing),
        "COMPLETED" => Some(JobLifecycleState::Completed),
        "RETRYING" => Some(JobLifecycleState::Retrying),
        "FAILED" => Some(JobLifecycleState::Failed),
        "DEAD_LETTERED" => Some(JobLifecycleState::DeadLettered),
        "CANCELLED" => Some(JobLifecycleState::Cancelled),
        "REPLAYED" => Some(JobLifecycleState::Replayed),
        _ => None,
    }
}

/// Handles `GET /api/v1/jobs`.
pub async fn handle(
    State(cp): State<Arc<OpsDashboardService>>,
    Query(query): Query<ListJobsQuery>,
) -> Json<Vec<JobRecord>> {
    let tenant = query
        .tenant_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let state = query.state.as_deref().and_then(parse_state_filter);
    let tier = query
        .tier
        .as_deref()
        .and_then(|s| s.trim().parse::<PriorityTier>().ok());
    Json(cp.store.search_jobs(tenant, state, tier))
}
