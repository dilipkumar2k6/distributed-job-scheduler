//! Async forwarding pipeline for matured `jobs.dispatch.<tier>.deferred` Kafka records.
//!
//! **Triggered by**: `deferred-forwarder` binary (`src/main.rs`) consuming `.deferred` topics.
//! Re-enqueues matured tasks back to `jobs.dispatch.<tier>` or breaks infinite deflection
//! cycles / expired deadlines straight into `jobs.dlq.<tier>` with a `DeadLettered` lifecycle event.

use crate::decision::{evaluate_deferred_record, ForwardDecision};
use anyhow::Result;
use common_types::{
    compute_error_fingerprint, now_epoch_ms, JobLifecycleState, LifecycleEvent, PriorityTier,
    TaskExecutionEnvelope, HEADER_DEFER_COUNT, HEADER_ERROR_FINGERPRINT,
};
use kafka_kit::producer::DispatchProducer;
use std::collections::HashMap;
use std::sync::Arc;
use telemetry_kit::WorkerMetrics;

/// Processes a single matured deferred record: forwards to active `jobs.dispatch.<tier>`
/// or breaks infinite cycles straight into `jobs.dlq.<tier>`.
#[allow(clippy::too_many_arguments)]
pub async fn forward_or_dlq(
    tier: PriorityTier,
    worker_id: &str,
    az: &str,
    raw_payload: &[u8],
    defer_count: u32,
    deliver_after_ms: i64,
    max_defer_hops: u32,
    producer: &Arc<dyn DispatchProducer>,
    metrics: &Arc<WorkerMetrics>,
) -> Result<ForwardDecision> {
    // Deserialize deferred payload; isolate corrupt poison pills straight into DLQ.
    let env: TaskExecutionEnvelope = match serde_json::from_slice(raw_payload) {
        Ok(e) => e,
        Err(e) => {
            // Corrupt deferred record (poison pill) -> isolate straight into DLQ so it cannot block the partition.
            let fp = compute_error_fingerprint("DEFER_PARSE_ERROR", &e.to_string());
            let mut hdrs = HashMap::new();
            hdrs.insert(HEADER_ERROR_FINGERPRINT.to_string(), fp.clone());
            producer
                .send(&tier.dlq_topic(), "poison-pill", raw_payload, &hdrs)
                .await?;
            metrics
                .dlq_routed_total
                .with_label_values(&[tier.as_slug(), "unknown", &fp])
                .inc();
            return Ok(ForwardDecision::RouteToDlq);
        }
    };

    // Evaluate maturity timestamp, hop-count loop breaker, and hard deadline.
    let decision = evaluate_deferred_record(
        now_epoch_ms(),
        deliver_after_ms,
        defer_count,
        max_defer_hops,
        env.deadline_epoch_ms,
    );

    match decision {
        // Not yet mature: propagate bounded wait slice to the consumer loop.
        ForwardDecision::WaitMs(ms) => Ok(ForwardDecision::WaitMs(ms)),
        ForwardDecision::ReEnqueueActive => {
            // Preserve `x-defer-count` across hops so the loop breaker accurately counts total deflections.
            let mut hdrs = HashMap::new();
            hdrs.insert(HEADER_DEFER_COUNT.to_string(), defer_count.to_string());
            producer
                .send(&tier.dispatch_topic(), &env.job_id, raw_payload, &hdrs)
                .await?;
            metrics
                .deferred_forwarded_total
                .with_label_values(&[tier.as_slug(), "re_enqueued"])
                .inc();
            Ok(ForwardDecision::ReEnqueueActive)
        }
        ForwardDecision::RouteToDlq => {
            // Compute error fingerprint and publish dead-lettered record to the tier DLQ.
            let fp = compute_error_fingerprint("DEFER_DEADLINE_EXCEEDED", &env.tenant_id);
            let mut hdrs = HashMap::new();
            hdrs.insert(HEADER_ERROR_FINGERPRINT.to_string(), fp.clone());
            hdrs.insert(HEADER_DEFER_COUNT.to_string(), defer_count.to_string());
            producer
                .send(&tier.dlq_topic(), &env.job_id, raw_payload, &hdrs)
                .await?;
            // Emit terminal DeadLettered lifecycle event for audit and control-plane tracking.
            let event = LifecycleEvent::new(
                &env,
                JobLifecycleState::DeadLettered,
                worker_id,
                0,
                az,
                Some(fp.clone()),
                Some(format!("exceeded max_defer_hops ({defer_count}) or deadline")),
            );
            if let Ok(ev_bytes) = serde_json::to_vec(&event) {
                let _ = producer
                    .send(
                        PriorityTier::lifecycle_topic(),
                        &env.job_id,
                        &ev_bytes,
                        &HashMap::new(),
                    )
                    .await;
            }
            // Record deferred forwarding and DLQ routing counters.
            metrics
                .deferred_forwarded_total
                .with_label_values(&[tier.as_slug(), "dlq"])
                .inc();
            metrics
                .dlq_routed_total
                .with_label_values(&[tier.as_slug(), &env.tenant_id, &fp])
                .inc();
            Ok(ForwardDecision::RouteToDlq)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common_types::{ExecutionTarget, InvocationType, PayloadDescriptor, RetryPolicy};
    use kafka_kit::in_memory_test_dispatch_producer::InMemoryTestDispatchProducer;

    fn sample_env(deadline: Option<i64>) -> TaskExecutionEnvelope {
        TaskExecutionEnvelope {
            job_id: "job_defer_1".into(),
            tenant_id: "tenant-a".into(),
            idempotency_key: "idem_defer_1".into(),
            priority_tier: PriorityTier::Tier1,
            scheduled_epoch_ms: now_epoch_ms(),
            deadline_epoch_ms: deadline,
            retry_count: 0,
            execution_target: ExecutionTarget {
                invocation_type: InvocationType::HttpWebhook,
                target_endpoint: "http://mock-target/execute".into(),
                http_method: "POST".into(),
                grpc_service: None,
                grpc_method: None,
                auth_provider: None,
                timeout_ms: 5_000,
                heartbeat_cadence_ms: 1_500,
                event_schema: None,
            },
            payload_descriptor: PayloadDescriptor {
                inline_payload: Some(b"{}".to_vec()),
                claim_check_uri: None,
                content_type: "application/json".into(),
            },
            retry_policy: RetryPolicy::default(),
            traceparent: None,
            tracestate: None,
            parent_job_id: None,
            data_residency: Default::default(),
        }
    }

    #[tokio::test]
    async fn forward_or_dlq_routes_matured_to_active_and_max_hops_to_dlq() {
        let producer = Arc::new(InMemoryTestDispatchProducer::new());
        let prod_dyn: Arc<dyn DispatchProducer> = producer.clone();
        let metrics = Arc::new(WorkerMetrics::new().unwrap());
        let payload = serde_json::to_vec(&sample_env(None)).unwrap();

        let d1 = forward_or_dlq(
            PriorityTier::Tier1,
            "fwd-1",
            "us-central1-a",
            &payload,
            2,
            0,
            20,
            &prod_dyn,
            &metrics,
        )
        .await
        .unwrap();
        assert_eq!(d1, ForwardDecision::ReEnqueueActive);
        assert_eq!(producer.messages_for_topic("jobs.dispatch.tier1").len(), 1);

        let d2 = forward_or_dlq(
            PriorityTier::Tier1,
            "fwd-1",
            "us-central1-a",
            &payload,
            20,
            0,
            20,
            &prod_dyn,
            &metrics,
        )
        .await
        .unwrap();
        assert_eq!(d2, ForwardDecision::RouteToDlq);
        assert_eq!(producer.messages_for_topic("jobs.dlq.tier1").len(), 1);
        assert_eq!(producer.messages_for_topic("jobs.events.lifecycle").len(), 1);
    }
}
