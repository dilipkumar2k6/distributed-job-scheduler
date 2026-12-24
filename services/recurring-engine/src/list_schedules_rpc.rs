//! gRPC `RecurringScheduleService/ListSchedules` RPC handler (`:50053`).
//!
//! **Invoked by**: External client SDKs, `ops-dashboard`, and `tools/sovereign-e2e`
//! querying active and paused recurring schedules.

use crate::proto_conv::schedule_to_proto;
use crate::recurring_engine::RecurringEngine;
use proto_gen::scheduler::v1 as pb;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// Handles `scheduler.v1.RecurringScheduleService/ListSchedules`.
pub async fn handle(
    engine: &Arc<RecurringEngine>,
    _request: Request<pb::ListSchedulesRequest>,
) -> Result<Response<pb::ListSchedulesResponse>, Status> {
    let schedules = engine
        .list_schedules()
        .iter()
        .map(schedule_to_proto)
        .collect();
    Ok(Response::new(pb::ListSchedulesResponse { schedules }))
}
