//! gRPC `SchedulerCoordinatorService/GetLeader` RPC handler (`:50052`).
//!
//! **Invoked by**: SREs, operational diagnostics, and cluster tooling checking which
//! replica holds the 3-AZ `etcd` Raft leader lease.

use crate::coordinator::SchedulerCoordinator;
use proto_gen::scheduler::v1 as pb;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// Handles `scheduler.v1.SchedulerCoordinatorService/GetLeader`.
pub async fn handle(
    coord: &Arc<SchedulerCoordinator>,
    _request: Request<pb::GetLeaderRequest>,
) -> Result<Response<pb::GetLeaderResponse>, Status> {
    let leader_id = coord.current_leader_id().await.unwrap_or_default();
    Ok(Response::new(pb::GetLeaderResponse {
        is_leader: coord.is_leader(),
        coordinator_id: coord.config.coordinator_id.clone(),
        leader_id,
    }))
}
