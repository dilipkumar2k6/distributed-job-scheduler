//! gRPC `InternalStagingService/EvictFromWheel` RPC handler (`:50051`).
//!
//! **Invoked by**: `ingress-service` (`cancel_job` Phase 2, routed through
//! `envoy-shard-router` on `x-virtual-shard-id`) to immediately evict a cancelled job
//! from this node's in-memory `HierarchicalTimingWheel` in O(1) time.

use crate::node::SchedulerNode;
use proto_gen::scheduler::v1 as pb;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// Handles `scheduler.v1.InternalStagingService/EvictFromWheel`.
pub async fn handle(
    node: &Arc<SchedulerNode>,
    request: Request<pb::EvictFromWheelRequest>,
) -> Result<Response<pb::EvictFromWheelResponse>, Status> {
    let req = request.into_inner();
    let evicted = node.wheel.evict_job(&req.job_id);
    Ok(Response::new(pb::EvictFromWheelResponse { evicted }))
}
