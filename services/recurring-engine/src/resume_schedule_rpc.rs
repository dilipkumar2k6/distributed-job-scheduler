//! gRPC `RecurringScheduleService/ResumeSchedule` RPC handler (`:50053`).
//!
//! **Invoked by**: External client SDKs and `ops-dashboard` operators resuming a paused schedule.

use crate::proto_conv::schedule_to_proto;
use crate::recurring_engine::RecurringEngine;
use proto_gen::scheduler::v1 as pb;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// Handles `scheduler.v1.RecurringScheduleService/ResumeSchedule`.
pub async fn handle(
    engine: &Arc<RecurringEngine>,
    request: Request<pb::ScheduleIdRequest>,
) -> Result<Response<pb::ScheduleMutationResponse>, Status> {
    let id = request.into_inner().schedule_id;
    match engine.resume_schedule(&id) {
        Ok(sched) => Ok(Response::new(pb::ScheduleMutationResponse {
            schedule: Some(schedule_to_proto(&sched)),
        })),
        Err(err) => Err(Status::not_found(err.to_string())),
    }
}
