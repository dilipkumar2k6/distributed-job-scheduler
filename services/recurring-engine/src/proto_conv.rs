//! Domain-to-Protobuf conversion helpers for `RecurringSchedule` and `SubmitJobResult`.

use crate::recurring_engine::{RecurringSchedule, ScheduleStatus};
use crate::schedule_spec::{MisfirePolicy, OverlapPolicy};
use ingress_service::ingress_models::{HorizonBand, SubmitJobResult};
use proto_gen::scheduler::v1 as pb;
use proto_gen::{
    retry_from_proto, retry_to_proto, target_from_proto, target_to_proto, tier_from_proto,
    tier_to_proto,
};

pub fn schedule_to_proto(s: &RecurringSchedule) -> pb::RecurringScheduleProto {
    let overlap = match s.overlap_policy {
        OverlapPolicy::Skip => "SKIP",
        OverlapPolicy::Queue => "QUEUE",
        OverlapPolicy::Replace => "REPLACE",
    };
    let misfire = match s.misfire_policy {
        MisfirePolicy::SkipMissed => "SKIP_MISSED",
        MisfirePolicy::FireOne => "FIRE_ONE",
        MisfirePolicy::CatchUpAll { .. } => "CATCH_UP_ALL",
    };
    let status = match s.status {
        ScheduleStatus::Active => "ACTIVE",
        ScheduleStatus::Paused => "PAUSED",
        ScheduleStatus::Cancelled => "CANCELLED",
        ScheduleStatus::Completed => "COMPLETED",
    };
    pb::RecurringScheduleProto {
        schedule_id: s.schedule_id.clone(),
        tenant_id: s.tenant_id.clone(),
        schedule_expr: s.schedule_expr.clone(),
        priority_tier: tier_to_proto(s.priority_tier),
        execution_target: Some(target_to_proto(&s.execution_target)),
        payload_bytes: s.payload_bytes.clone(),
        retry_policy: Some(retry_to_proto(&s.retry_policy)),
        overlap_policy: overlap.to_string(),
        misfire_policy: misfire.to_string(),
        max_runs: s.max_runs.unwrap_or(0),
        end_epoch_ms: s.end_epoch_ms.unwrap_or(0),
        runs_projected: s.runs_projected,
        status: status.to_string(),
        last_projected_epoch_ms: s.last_projected_epoch_ms.unwrap_or(0),
        active_child_job_id: s.active_child_job_id.clone().unwrap_or_default(),
    }
}

pub fn schedule_from_proto(p: pb::RecurringScheduleProto) -> RecurringSchedule {
    let overlap_policy = match p.overlap_policy.as_str() {
        "QUEUE" => OverlapPolicy::Queue,
        "REPLACE" => OverlapPolicy::Replace,
        _ => OverlapPolicy::Skip,
    };
    let misfire_policy = match p.misfire_policy.as_str() {
        "FIRE_ONE" => MisfirePolicy::FireOne,
        "CATCH_UP_ALL" | "FIRE_ALL" => MisfirePolicy::CatchUpAll { max_catchup: 10 },
        _ => MisfirePolicy::SkipMissed,
    };
    let status = match p.status.as_str() {
        "PAUSED" => ScheduleStatus::Paused,
        "CANCELLED" => ScheduleStatus::Cancelled,
        "COMPLETED" => ScheduleStatus::Completed,
        _ => ScheduleStatus::Active,
    };
    RecurringSchedule {
        schedule_id: p.schedule_id,
        tenant_id: p.tenant_id,
        schedule_expr: p.schedule_expr,
        priority_tier: tier_from_proto(p.priority_tier),
        execution_target: target_from_proto(p.execution_target),
        payload_bytes: p.payload_bytes,
        retry_policy: retry_from_proto(p.retry_policy),
        overlap_policy,
        misfire_policy,
        max_runs: if p.max_runs == 0 {
            None
        } else {
            Some(p.max_runs)
        },
        end_epoch_ms: if p.end_epoch_ms == 0 {
            None
        } else {
            Some(p.end_epoch_ms)
        },
        runs_projected: p.runs_projected,
        status,
        last_projected_epoch_ms: if p.last_projected_epoch_ms == 0 {
            None
        } else {
            Some(p.last_projected_epoch_ms)
        },
        active_child_job_id: if p.active_child_job_id.is_empty() {
            None
        } else {
            Some(p.active_child_job_id)
        },
    }
}

pub fn submit_result_to_proto(r: SubmitJobResult) -> pb::SubmitJobResult {
    let band = match r.band {
        HorizonBand::Band1Immediate => "BAND1_IMMEDIATE",
        HorizonBand::Band2NearFuture => "BAND2_NEAR_FUTURE",
        HorizonBand::Band3ShortFuture => "BAND3_SHORT_FUTURE",
        HorizonBand::Band4FarFuture => "BAND4_FAR_FUTURE",
    };
    pb::SubmitJobResult {
        job_id: r.job_id,
        idempotency_key: String::new(),
        deduplicated: r.deduplicated,
        error: String::new(),
        virtual_shard_id: r.virtual_shard_id,
        assigned_tier: tier_to_proto(r.assigned_tier),
        clamped: r.clamped,
        band: band.to_string(),
        claim_check_uri: r.claim_check_uri.unwrap_or_default(),
    }
}
