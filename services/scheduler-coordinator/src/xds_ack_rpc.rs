//! gRPC `XdsInspectionService/RecordAck` RPC handler (`:18000`).
//!
//! **Invoked by**: Envoy xDS config-convergence agents and integration test harnesses
//! reporting ACKed xDS versions or NACK rollback reasons to `XdsControlPlane`.

use crate::coordinator::SchedulerCoordinator;
use proto_gen::scheduler::v1 as pb;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// Handles `scheduler.v1.XdsInspectionService/RecordAck`.
pub async fn handle(
    coord: &Arc<SchedulerCoordinator>,
    request: Request<pb::RecordXdsAckRequest>,
) -> Result<Response<pb::RecordXdsAckResponse>, Status> {
    let body = request.into_inner();
    if !body.nack_reason.is_empty() {
        let rollback = coord
            .xds
            .handle_nack(&body.envoy_id, body.version, &body.nack_reason);
        Ok(Response::new(pb::RecordXdsAckResponse {
            status: "nack_recorded".to_string(),
            version: body.version,
            rollback_version: rollback,
        }))
    } else {
        coord.xds.handle_ack(&body.envoy_id, body.version);
        Ok(Response::new(pb::RecordXdsAckResponse {
            status: "acked".to_string(),
            version: body.version,
            rollback_version: 0,
        }))
    }
}
