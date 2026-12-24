//! gRPC `JobSchedulerService/CancelJob` RPC handler (`:50050`).
//!
//! **Invoked by**: External client SDKs via Regional Envoy Geo-LB / API Gateway (`:50050`),
//! `recurring-engine` (`GrpcBatchSubmitClient`), and `tools/sovereign-e2e`.
//!
//! Executes the 4-phase distributed cancellation protocol (Redis tombstone +
//! Envoy xDS wheel eviction + ScyllaDB `CANCELLED` status + lifecycle audit).

use crate::ingress_service::IngressService;
use proto_gen::scheduler::v1 as pb;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// Handles `scheduler.v1.JobSchedulerService/CancelJob`.
pub async fn handle(
    svc: &Arc<IngressService>,
    request: Request<pb::CancelJobRequest>,
) -> Result<Response<pb::CancelJobResponse>, Status> {
    let req = request.into_inner();
    match svc.cancel_job(&req.tenant_id, &req.job_id).await {
        Ok(res) => Ok(Response::new(pb::CancelJobResponse {
            job_id: res.job_id,
            cancelled: res.phase1_redis_tombstoned,
            phase1_redis_tombstoned: res.phase1_redis_tombstoned,
            phase2_scylla_cancelled: res.phase2_scylla_cancelled,
            phase2_wheel_evicted: res.phase2_wheel_evicted,
            phase3_lifecycle_emitted: res.phase3_lifecycle_emitted,
        })),
        Err(err) => Err(Status::internal(err.to_string())),
    }
}
