//! Generated `tonic` + `prost` gRPC clients/servers and domain-to-proto conversions
//! for `scheduler.v1` and `envoy.service.{discovery,route,cluster}.v3`.

pub mod scheduler {
    pub mod v1 {
        tonic::include_proto!("scheduler.v1");
    }
}

pub mod envoy {
    pub mod service {
        pub mod discovery {
            pub mod v3 {
                tonic::include_proto!("envoy.service.discovery.v3");
            }
        }
        pub mod route {
            pub mod v3 {
                tonic::include_proto!("envoy.service.route.v3");
            }
        }
        pub mod cluster {
            pub mod v3 {
                tonic::include_proto!("envoy.service.cluster.v3");
            }
        }
    }
}

use common_types::{
    ExecutionTarget, InvocationType, PayloadDescriptor, PriorityTier, RetryPolicy,
    TaskExecutionEnvelope,
};
use scheduler::v1 as pb;

/// Converts a domain `PriorityTier` to its protobuf enum representation.
pub fn tier_to_proto(t: PriorityTier) -> i32 {
    match t {
        PriorityTier::Tier0 => pb::PriorityTier::PriorityTier0 as i32,
        PriorityTier::Tier1 => pb::PriorityTier::PriorityTier1 as i32,
        PriorityTier::Tier2 => pb::PriorityTier::PriorityTier2 as i32,
    }
}

/// Converts a protobuf `PriorityTier` integer into the domain enum (defaulting to `Tier1`).
pub fn tier_from_proto(v: i32) -> PriorityTier {
    match pb::PriorityTier::try_from(v).unwrap_or(pb::PriorityTier::PriorityTier1) {
        pb::PriorityTier::PriorityTier0 => PriorityTier::Tier0,
        pb::PriorityTier::PriorityTier2 => PriorityTier::Tier2,
        _ => PriorityTier::Tier1,
    }
}

/// Converts a domain `InvocationType` to its protobuf enum representation.
pub fn invocation_to_proto(i: InvocationType) -> i32 {
    match i {
        InvocationType::HttpWebhook => pb::InvocationType::HttpWebhook as i32,
        InvocationType::Grpc => pb::InvocationType::Grpc as i32,
        InvocationType::TenantQueue => pb::InvocationType::TenantQueue as i32,
        InvocationType::ServerlessContainer => pb::InvocationType::ServerlessContainer as i32,
        InvocationType::EventTopic => pb::InvocationType::EventTopic as i32,
    }
}

/// Converts a protobuf `InvocationType` integer into the domain enum (defaulting to `HttpWebhook`).
pub fn invocation_from_proto(v: i32) -> InvocationType {
    match pb::InvocationType::try_from(v).unwrap_or(pb::InvocationType::HttpWebhook) {
        pb::InvocationType::Grpc => InvocationType::Grpc,
        pb::InvocationType::TenantQueue => InvocationType::TenantQueue,
        pb::InvocationType::ServerlessContainer => InvocationType::ServerlessContainer,
        pb::InvocationType::EventTopic => InvocationType::EventTopic,
        _ => InvocationType::HttpWebhook,
    }
}

/// Converts a domain `ExecutionTarget` to protobuf.
pub fn target_to_proto(t: &ExecutionTarget) -> pb::ExecutionTarget {
    pb::ExecutionTarget {
        invocation_type: invocation_to_proto(t.invocation_type),
        target_endpoint: t.target_endpoint.clone(),
        http_method: t.http_method.clone(),
        grpc_service: t.grpc_service.clone().unwrap_or_default(),
        grpc_method: t.grpc_method.clone().unwrap_or_default(),
        auth_provider: t.auth_provider.clone().unwrap_or_default(),
        timeout_ms: t.timeout_ms,
        heartbeat_cadence_ms: t.heartbeat_cadence_ms,
        event_schema: t.event_schema.clone().unwrap_or_default(),
    }
}

/// Converts a protobuf `ExecutionTarget` to the domain struct.
pub fn target_from_proto(p: Option<pb::ExecutionTarget>) -> ExecutionTarget {
    let p = p.unwrap_or_default();
    let opt = |s: String| if s.is_empty() { None } else { Some(s) };
    ExecutionTarget {
        invocation_type: invocation_from_proto(p.invocation_type),
        target_endpoint: p.target_endpoint,
        http_method: if p.http_method.is_empty() {
            "POST".to_string()
        } else {
            p.http_method
        },
        grpc_service: opt(p.grpc_service),
        grpc_method: opt(p.grpc_method),
        auth_provider: opt(p.auth_provider),
        timeout_ms: if p.timeout_ms == 0 { 5_000 } else { p.timeout_ms },
        heartbeat_cadence_ms: if p.heartbeat_cadence_ms == 0 {
            1_500
        } else {
            p.heartbeat_cadence_ms
        },
        event_schema: opt(p.event_schema),
    }
}

/// Converts a domain `RetryPolicy` to protobuf.
pub fn retry_to_proto(r: &RetryPolicy) -> pb::RetryPolicy {
    pb::RetryPolicy {
        max_attempts: r.max_attempts,
        initial_backoff_ms: r.initial_backoff_ms,
        max_backoff_ms: r.max_backoff_ms,
        backoff_multiplier: r.backoff_multiplier,
    }
}

/// Converts a protobuf `RetryPolicy` to the domain struct.
pub fn retry_from_proto(p: Option<pb::RetryPolicy>) -> RetryPolicy {
    match p {
        Some(r) if r.max_attempts > 0 => RetryPolicy {
            max_attempts: r.max_attempts,
            initial_backoff_ms: if r.initial_backoff_ms == 0 {
                500
            } else {
                r.initial_backoff_ms
            },
            max_backoff_ms: if r.max_backoff_ms == 0 {
                30_000
            } else {
                r.max_backoff_ms
            },
            backoff_multiplier: if r.backoff_multiplier <= 0.0 {
                2.0
            } else {
                r.backoff_multiplier
            },
        },
        _ => RetryPolicy::default(),
    }
}

/// Converts a domain `PayloadDescriptor` to protobuf.
pub fn payload_to_proto(p: &PayloadDescriptor) -> pb::PayloadDescriptor {
    pb::PayloadDescriptor {
        inline_payload: p.inline_payload.clone().unwrap_or_default(),
        claim_check_uri: p.claim_check_uri.clone().unwrap_or_default(),
        content_type: p.content_type.clone(),
    }
}

/// Converts a protobuf `PayloadDescriptor` to the domain struct.
pub fn payload_from_proto(p: Option<pb::PayloadDescriptor>) -> PayloadDescriptor {
    let p = p.unwrap_or_default();
    PayloadDescriptor {
        inline_payload: if p.inline_payload.is_empty() {
            None
        } else {
            Some(p.inline_payload)
        },
        claim_check_uri: if p.claim_check_uri.is_empty() {
            None
        } else {
            Some(p.claim_check_uri)
        },
        content_type: if p.content_type.is_empty() {
            "application/json".to_string()
        } else {
            p.content_type
        },
    }
}

/// Converts a domain `TaskExecutionEnvelope` to protobuf.
pub fn envelope_to_proto(e: &TaskExecutionEnvelope) -> pb::TaskExecutionEnvelope {
    pb::TaskExecutionEnvelope {
        job_id: e.job_id.clone(),
        tenant_id: e.tenant_id.clone(),
        idempotency_key: e.idempotency_key.clone(),
        priority_tier: tier_to_proto(e.priority_tier),
        scheduled_epoch_ms: e.scheduled_epoch_ms,
        deadline_epoch_ms: e.deadline_epoch_ms.unwrap_or(0),
        retry_count: e.retry_count,
        execution_target: Some(target_to_proto(&e.execution_target)),
        payload_descriptor: Some(payload_to_proto(&e.payload_descriptor)),
        retry_policy: Some(retry_to_proto(&e.retry_policy)),
        traceparent: e.traceparent.clone().unwrap_or_default(),
        tracestate: e.tracestate.clone().unwrap_or_default(),
        parent_job_id: e.parent_job_id.clone().unwrap_or_default(),
    }
}

/// Converts a protobuf `TaskExecutionEnvelope` to the domain struct.
pub fn envelope_from_proto(p: pb::TaskExecutionEnvelope) -> TaskExecutionEnvelope {
    let opt = |s: String| if s.is_empty() { None } else { Some(s) };
    TaskExecutionEnvelope {
        job_id: p.job_id,
        tenant_id: p.tenant_id,
        idempotency_key: p.idempotency_key,
        priority_tier: tier_from_proto(p.priority_tier),
        scheduled_epoch_ms: p.scheduled_epoch_ms,
        deadline_epoch_ms: if p.deadline_epoch_ms == 0 {
            None
        } else {
            Some(p.deadline_epoch_ms)
        },
        retry_count: p.retry_count,
        execution_target: target_from_proto(p.execution_target),
        payload_descriptor: payload_from_proto(p.payload_descriptor),
        retry_policy: retry_from_proto(p.retry_policy),
        traceparent: opt(p.traceparent),
        tracestate: opt(p.tracestate),
        parent_job_id: opt(p.parent_job_id),
        data_residency: Default::default(),
    }
}
