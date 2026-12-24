//! gRPC `RecurringScheduleService/HandleBaton` RPC handler (`:50053`).
//!
//! **Invoked by**: `dispatch-worker` (or gRPC baton relays / integration tests) after a
//! recurring child job finishes; note that the primary async production path consumes
//! batons from Kafka topic `jobs.recurring.project`.

use crate::proto_conv::submit_result_to_proto;
use crate::recurring_engine::{RecurringBaton, RecurringEngine};
use chrono::Utc;
use proto_gen::scheduler::v1 as pb;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// Handles `scheduler.v1.RecurringScheduleService/HandleBaton`.
pub async fn handle(
    engine: &Arc<RecurringEngine>,
    request: Request<pb::HandleBatonRequest>,
) -> Result<Response<pb::HandleBatonResponse>, Status> {
    let req = request.into_inner();
    let baton = RecurringBaton {
        schedule_id: req.schedule_id,
        fired_epoch_ms: req.fired_epoch_ms,
    };
    match engine
        .handle_baton(baton, Utc::now().timestamp_millis())
        .await
    {
        Ok(res) => Ok(Response::new(pb::HandleBatonResponse {
            projected: res.into_iter().map(submit_result_to_proto).collect(),
        })),
        Err(err) => Err(Status::invalid_argument(err.to_string())),
    }
}
