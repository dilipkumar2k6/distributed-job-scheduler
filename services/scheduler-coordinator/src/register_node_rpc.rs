//! gRPC `SchedulerCoordinatorService/RegisterSchedulerNode` RPC handler (`:50052`).
//!
//! **Invoked by**: `scheduler-node` pods (`coordinator_heartbeat_client::spawn_loop` on
//! startup and after any leader failover via `COORDINATOR_URL` /
//! `scheduler-coordinator-headless:50052`).

use crate::coordinator::{RegisterNodeRequest, SchedulerCoordinator};
use chrono::Utc;
use proto_gen::scheduler::v1 as pb;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// Handles `scheduler.v1.SchedulerCoordinatorService/RegisterSchedulerNode`.
pub async fn handle(
    coord: &Arc<SchedulerCoordinator>,
    request: Request<pb::RegisterSchedulerNodeRequest>,
) -> Result<Response<pb::RegisterSchedulerNodeResponse>, Status> {
    // Reject writes on standby replicas and return `leader_id` so the caller redirects via headless DNS.
    if !coord.is_leader() {
        let leader_id = coord.current_leader_id().await.unwrap_or_default();
        return Ok(Response::new(pb::RegisterSchedulerNodeResponse {
            accepted: false,
            leader_id,
            initial_assignments: Vec::new(),
        }));
    }

    let req = request.into_inner();
    coord.register_node(
        RegisterNodeRequest {
            node_id: req.node_id,
            availability_zone: req.availability_zone,
            grpc_endpoint: req.endpoint,
            max_shards_capacity: if req.capacity_shards == 0 {
                64
            } else {
                req.capacity_shards
            },
        },
        Utc::now().timestamp_millis(),
    );

    Ok(Response::new(pb::RegisterSchedulerNodeResponse {
        accepted: true,
        leader_id: coord.config.coordinator_id.clone(),
        initial_assignments: Vec::new(),
    }))
}
