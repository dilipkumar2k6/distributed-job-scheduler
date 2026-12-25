//! Tenant Private Queue (BYOW) & CloudEvent Topic execution adapter (Section 9.3.2 & 9.4.3).
//!
//! Handles both `InvocationType::TenantQueue` (delegating long-running GPU/CPU compute to a
//! tenant's private Kafka topic) and `InvocationType::EventTopic` (attaching CloudEvents
//! `ce-type` metadata from `event_schema` for fan-out subscribers).

use super::ExecutionOutcome;
use bytes::Bytes;
use common_types::TaskExecutionEnvelope;
use kafka_kit::producer::DispatchProducer;
use std::collections::HashMap;
use std::sync::Arc;

/// Forwards `payload` with job correlation + CloudEvents headers onto the tenant's Kafka topic.
pub async fn execute(
    producer: &Arc<dyn DispatchProducer>,
    env: &TaskExecutionEnvelope,
    payload: Bytes,
) -> ExecutionOutcome {
    // Extract target Kafka topic from `kafka://broker/topic` or direct topic name.
    let topic = env
        .execution_target
        .target_endpoint
        .rsplit('/')
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or(&env.execution_target.target_endpoint);

    // Populate job correlation headers and optional CloudEvents type metadata.
    let mut headers = HashMap::new();
    headers.insert("x-job-id".to_string(), env.job_id.clone());
    headers.insert("x-tenant-id".to_string(), env.tenant_id.clone());
    headers.insert("x-idempotency-key".to_string(), env.idempotency_key.clone());
    if let Some(ref schema) = env.execution_target.event_schema {
        headers.insert("ce-type".to_string(), schema.clone());
    }

    // Produce payload to tenant Kafka topic; broker failures retry as transient errors.
    match producer.send(topic, &env.job_id, &payload, &headers).await {
        Ok(()) => ExecutionOutcome::Success,
        Err(e) => ExecutionOutcome::TransientError {
            reason: format!("tenant queue forward failed: {e}"),
            retry_after_ms: None,
        },
    }
}
