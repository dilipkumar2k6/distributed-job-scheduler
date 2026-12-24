//! gRPC `SchedulerCoordinatorService/DrainNode` RPC handler (`:50052`).
//!
//! **Invoked by**: Kubernetes `PreStop` lifecycle hooks, cluster autoscaler / rolling-upgrade
//! operators, and SRE maintenance scripts prior to terminating a `scheduler-node` pod.

use crate::coordinator::SchedulerCoordinator;
use proto_gen::scheduler::v1 as pb;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// Handles `scheduler.v1.SchedulerCoordinatorService/DrainNode`.
pub async fn handle(
    coord: &Arc<SchedulerCoordinator>,
    request: Request<pb::DrainNodeRequest>,
) -> Result<Response<pb::DrainNodeResponse>, Status> {
    let req = request.into_inner();
    match coord.drain_node(&req.node_id).await {
        Ok(migrated) => Ok(Response::new(pb::DrainNodeResponse {
            draining_started: true,
            migrating_shard_count: migrated.len() as u32,
        })),
        Err(err) => Err(Status::failed_precondition(err.to_string())),
    }
}
