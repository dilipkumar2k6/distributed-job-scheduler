//! gRPC `RecurringScheduleService/CreateSchedule` RPC handler (`:50053`).
//!
//! **Invoked by**: External client SDKs, `ops-dashboard`, and `tools/sovereign-e2e`
//! to register a new cron or interval recurring schedule.

use crate::proto_conv::{schedule_from_proto, schedule_to_proto, submit_result_to_proto};
use crate::recurring_engine::RecurringEngine;
use chrono::Utc;
use proto_gen::scheduler::v1 as pb;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// Handles `scheduler.v1.RecurringScheduleService/CreateSchedule`.
pub async fn handle(
    engine: &Arc<RecurringEngine>,
    request: Request<pb::CreateScheduleRequest>,
) -> Result<Response<pb::CreateScheduleResponse>, Status> {
    let proto_sched = request
        .into_inner()
        .schedule
        .ok_or_else(|| Status::invalid_argument("missing schedule"))?;
    let schedule = schedule_from_proto(proto_sched);

    match engine
        .create_schedule(schedule, Utc::now().timestamp_millis())
        .await
    {
        Ok((sched, res)) => Ok(Response::new(pb::CreateScheduleResponse {
            schedule: Some(schedule_to_proto(&sched)),
            projected: res.into_iter().map(submit_result_to_proto).collect(),
        })),
        Err(err) => Err(Status::invalid_argument(err.to_string())),
    }
}
