//! Pluggable downstream execution adapters and protocol status classifiers.
//!
//! Translates heterogeneous target protocols (HTTP/2 webhooks, gRPC, tenant Kafka queues,
//! ephemeral sandboxes, and CloudEvent topics) into a unified [`ExecutionOutcome`] so the
//! worker pool can apply consistent retry, circuit-breaker, and DLQ policies.

use async_trait::async_trait;
use bytes::Bytes;
use common_types::{InvocationType, TaskExecutionEnvelope};
use kafka_kit::producer::DispatchProducer;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Standardized adapter execution outcome (Section 7 / 9.4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionOutcome {
    /// HTTP 200-299, gRPC OK, Queue ACK, Sandbox exit 0.
    Success,
    /// HTTP 429/503/5xx, gRPC UNAVAILABLE/DEADLINE_EXCEEDED, timeout -> retry with jitter.
    TransientError {
        reason: String,
        retry_after_ms: Option<u64>,
    },
    /// HTTP 4xx (excl. 429), gRPC INVALID_ARGUMENT, malformed payload -> immediate DLQ.
    NonRetryableError {
        category: String,
        reason: String,
    },
}

/// Uniform async interface implemented by downstream task invocation backends.
#[async_trait]
pub trait ExecutionAdapter: Send + Sync {
    /// Invokes the target described in `env` with `payload`, aborting promptly if `cancel` fires.
    async fn execute(
        &self,
        env: &TaskExecutionEnvelope,
        payload: Bytes,
        cancel: CancellationToken,
    ) -> ExecutionOutcome;
}

/// Unified adapter router supporting all 5 enterprise paradigms from README Section 9.3/9.4:
/// 1. HTTP/2 Webhook (mTLS / OTel traceparent injection)
/// 2. gRPC HTTP/2 Invocation
/// 3. Tenant Private Queue (BYOW Kafka forwarder)
/// 4. Ephemeral Sandbox / Serverless Container (Firecracker / K8s Job / isolated subprocess)
/// 5. CloudEvent / Event Topic fan-out
pub struct AdapterRegistry {
    http_client: reqwest::Client,
    producer: Arc<dyn DispatchProducer>,
    sandbox_gateway_url: Option<String>,
}

impl AdapterRegistry {
    /// Builds an adapter registry with a pooled keep-alive HTTP client for low-latency webhooks/gRPC.
    pub fn new(producer: Arc<dyn DispatchProducer>, sandbox_gateway_url: Option<String>) -> Self {
        // Configure pooled HTTP/2 keep-alive client for low-latency outbound invocations.
        let http_client = reqwest::Client::builder()
            .pool_max_idle_per_host(128)
            .tcp_keepalive(Duration::from_secs(30))
            .build()
            .unwrap_or_default();
        Self {
            http_client,
            producer,
            sandbox_gateway_url,
        }
    }

    async fn exec_http_webhook(
        &self,
        env: &TaskExecutionEnvelope,
        payload: Bytes,
        cancel: CancellationToken,
    ) -> ExecutionOutcome {
        // Build outbound HTTP request with job metadata, timeout, and W3C trace context headers.
        let method = reqwest::Method::from_bytes(env.execution_target.http_method.as_bytes())
            .unwrap_or(reqwest::Method::POST);
        let timeout = Duration::from_millis(env.execution_target.timeout_ms.max(100));

        let mut req = self
            .http_client
            .request(method, &env.execution_target.target_endpoint)
            .timeout(timeout)
            .header("content-type", &env.payload_descriptor.content_type)
            .header("x-job-id", &env.job_id)
            .header("x-tenant-id", &env.tenant_id)
            .header("x-idempotency-key", &env.idempotency_key)
            .body(payload);

        if let Some(ref tp) = env.traceparent {
            req = req.header("traceparent", tp);
        }
        if let Some(ref ts) = env.tracestate {
            req = req.header("tracestate", ts);
        }

        // Race the outbound HTTP request against lease-loss/shutdown cancellation so a
        // zombie worker aborts promptly instead of completing after losing its Redis fence.
        let resp = tokio::select! {
            _ = cancel.cancelled() => {
                return ExecutionOutcome::TransientError {
                    reason: "execution cancelled (lease lost or shutdown)".to_string(),
                    retry_after_ms: None,
                };
            }
            res = req.send() => res,
        };

        // Map HTTP response status (with Retry-After) or transport errors into ExecutionOutcome.
        match resp {
            Ok(r) => map_http_status(r.status().as_u16(), parse_retry_after_ms(r.headers())),
            Err(e) if e.is_timeout() || e.is_connect() => ExecutionOutcome::TransientError {
                reason: format!("http transport error: {e}"),
                retry_after_ms: None,
            },
            Err(e) => ExecutionOutcome::TransientError {
                reason: format!("http request failed: {e}"),
                retry_after_ms: None,
            },
        }
    }

    async fn exec_grpc(
        &self,
        env: &TaskExecutionEnvelope,
        payload: Bytes,
        cancel: CancellationToken,
    ) -> ExecutionOutcome {
        // HTTP/2 gRPC-compatible invocation with grpc-status header mapping.
        let service = env
            .execution_target
            .grpc_service
            .as_deref()
            .unwrap_or("scheduler.v1.TaskHandler");
        let method = env
            .execution_target
            .grpc_method
            .as_deref()
            .unwrap_or("Execute");
        let base = env.execution_target.target_endpoint.trim_end_matches('/');
        let url = if base.starts_with("http://") || base.starts_with("https://") {
            format!("{base}/{service}/{method}")
        } else {
            format!("http://{base}/{service}/{method}")
        };
        let timeout = Duration::from_millis(env.execution_target.timeout_ms.max(100));

        let req = self
            .http_client
            .post(&url)
            .timeout(timeout)
            .header("content-type", "application/grpc+json")
            .header("x-job-id", &env.job_id)
            .header("x-tenant-id", &env.tenant_id)
            .header("x-idempotency-key", &env.idempotency_key)
            .body(payload);

        // Race the outbound HTTP request against lease-loss/shutdown cancellation so a
        // zombie worker aborts promptly instead of completing after losing its Redis fence.
        let resp = tokio::select! {
            _ = cancel.cancelled() => {
                return ExecutionOutcome::TransientError {
                    reason: "grpc cancelled".to_string(),
                    retry_after_ms: None,
                };
            }
            res = req.send() => res,
        };

        match resp {
            Ok(r) => {
                // Prefer the explicit `grpc-status` trailer/header when present; fall back to
                // HTTP status mapping when a proxy/load-balancer rejected the request upstream.
                if let Some(grpc_status) = r
                    .headers()
                    .get("grpc-status")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<u16>().ok())
                {
                    map_grpc_status(grpc_status)
                } else {
                    map_http_status(r.status().as_u16(), parse_retry_after_ms(r.headers()))
                }
            }
            Err(e) => ExecutionOutcome::TransientError {
                reason: format!("grpc transport error: {e}"),
                retry_after_ms: None,
            },
        }
    }

    async fn exec_tenant_queue(
        &self,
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
        match self
            .producer
            .send(topic, &env.job_id, &payload, &headers)
            .await
        {
            Ok(()) => ExecutionOutcome::Success,
            Err(e) => ExecutionOutcome::TransientError {
                reason: format!("tenant queue forward failed: {e}"),
                retry_after_ms: None,
            },
        }
    }

    async fn exec_sandbox(
        &self,
        env: &TaskExecutionEnvelope,
        payload: Bytes,
        cancel: CancellationToken,
    ) -> ExecutionOutcome {
        // Routes to Firecracker / K8s Ephemeral Job gateway when configured, or target_endpoint directly.
        let endpoint = self
            .sandbox_gateway_url
            .as_deref()
            .unwrap_or(&env.execution_target.target_endpoint);
        let timeout = Duration::from_millis(env.execution_target.timeout_ms.max(500));

        let req = self
            .http_client
            .post(endpoint)
            .timeout(timeout)
            .header("x-sandbox-target", &env.execution_target.target_endpoint)
            .header("x-job-id", &env.job_id)
            .header("x-tenant-id", &env.tenant_id)
            .body(payload);

        // Race the outbound HTTP request against lease-loss/shutdown cancellation so a
        // zombie worker aborts promptly instead of completing after losing its Redis fence.
        let resp = tokio::select! {
            _ = cancel.cancelled() => {
                return ExecutionOutcome::TransientError {
                    reason: "sandbox execution cancelled".to_string(),
                    retry_after_ms: None,
                };
            }
            res = req.send() => res,
        };

        // Translate sandbox gateway HTTP status or transport failure into ExecutionOutcome.
        match resp {
            Ok(r) => map_http_status(r.status().as_u16(), parse_retry_after_ms(r.headers())),
            Err(e) => ExecutionOutcome::TransientError {
                reason: format!("sandbox runner error: {e}"),
                retry_after_ms: None,
            },
        }
    }
}

#[async_trait]
impl ExecutionAdapter for AdapterRegistry {
    async fn execute(
        &self,
        env: &TaskExecutionEnvelope,
        payload: Bytes,
        cancel: CancellationToken,
    ) -> ExecutionOutcome {
        // Dispatch to the protocol-specific adapter matching the task's invocation type.
        match env.execution_target.invocation_type {
            InvocationType::HttpWebhook => self.exec_http_webhook(env, payload, cancel).await,
            InvocationType::Grpc => self.exec_grpc(env, payload, cancel).await,
            InvocationType::TenantQueue | InvocationType::EventTopic => {
                self.exec_tenant_queue(env, payload).await
            }
            InvocationType::ServerlessContainer => self.exec_sandbox(env, payload, cancel).await,
        }
    }
}

/// Maps an HTTP response status code (and optional `Retry-After` hint) into an [`ExecutionOutcome`].
///
/// 2xx succeeds; 429 and 5xx are transient (retryable); other 4xx are treated as permanent
/// client/payload errors and routed straight to the DLQ.
pub fn map_http_status(code: u16, retry_after_ms: Option<u64>) -> ExecutionOutcome {
    // Classify 2xx as success, 429/5xx as transient retries, and other 4xx as permanent DLQ errors.
    match code {
        200..=299 => ExecutionOutcome::Success,
        429 | 500 | 502 | 503 | 504 => ExecutionOutcome::TransientError {
            reason: format!("http status {code}"),
            retry_after_ms,
        },
        400..=499 => ExecutionOutcome::NonRetryableError {
            category: format!("HTTP_{code}"),
            reason: format!("non-retryable client error {code}"),
        },
        _ => ExecutionOutcome::TransientError {
            reason: format!("unexpected http status {code}"),
            retry_after_ms,
        },
    }
}

/// Maps a numeric gRPC status code into an [`ExecutionOutcome`].
///
/// `OK` (0) succeeds; transient transport/load codes (`DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`,
/// `ABORTED`, `INTERNAL`, `UNAVAILABLE`) retry; all other codes route straight to the DLQ.
pub fn map_grpc_status(code: u16) -> ExecutionOutcome {
    match code {
        0 => ExecutionOutcome::Success,                                        // OK
        4 | 8 | 10 | 13 | 14 => ExecutionOutcome::TransientError {             // DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED, ABORTED, INTERNAL, UNAVAILABLE
            reason: format!("grpc transient code {code}"),
            retry_after_ms: None,
        },
        _ => ExecutionOutcome::NonRetryableError {                             // INVALID_ARGUMENT (3), PERMISSION_DENIED (7), etc.
            category: format!("GRPC_{code}"),
            reason: format!("grpc non-retryable code {code}"),
        },
    }
}

/// Parses an integer `Retry-After` header (in seconds) into milliseconds for backoff scheduling.
fn parse_retry_after_ms(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    headers
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|secs| secs * 1_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_and_grpc_status_mapping_matches_spec() {
        assert_eq!(map_http_status(200, None), ExecutionOutcome::Success);
        assert_eq!(map_http_status(204, None), ExecutionOutcome::Success);
        assert!(matches!(
            map_http_status(429, Some(3_000)),
            ExecutionOutcome::TransientError { retry_after_ms: Some(3_000), .. }
        ));
        assert!(matches!(
            map_http_status(400, None),
            ExecutionOutcome::NonRetryableError { .. }
        ));
        assert_eq!(map_grpc_status(0), ExecutionOutcome::Success);
        assert!(matches!(
            map_grpc_status(14),
            ExecutionOutcome::TransientError { .. }
        ));
        assert!(matches!(
            map_grpc_status(3),
            ExecutionOutcome::NonRetryableError { .. }
        ));
    }
}
