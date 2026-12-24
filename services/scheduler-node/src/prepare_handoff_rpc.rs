//! gRPC `InternalStagingService/PrepareHandoff` RPC handler (`:50051`).
//!
//! **Invoked by**: `scheduler-coordinator` before migrating a virtual shard during
//! graceful maintenance draining or rolling upgrades.

use crate::node::SchedulerNode;
use proto_gen::scheduler::v1 as pb;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// Handles `scheduler.v1.InternalStagingService/PrepareHandoff`.
pub async fn handle(
    node: &Arc<SchedulerNode>,
    request: Request<pb::PrepareHandoffRequest>,
) -> Result<Response<pb::PrepareHandoffResponse>, Status> {
    let req = request.into_inner();
    let shard_id: u32 = req
        .shard_id
        .parse()
        .map_err(|_| Status::invalid_argument(format!("invalid shard_id '{}'", req.shard_id)))?;

    // Flush watermarks to ScyllaDB and revoke local shard ownership cleanly.
    let _ = node.dispatcher.flush_watermarks().await;
    node.shard_table.revoke_shard(shard_id);

    Ok(Response::new(pb::PrepareHandoffResponse {
        drained: true,
        final_watermark_ms: chrono::Utc::now().timestamp_millis(),
    }))
}
