//! Pluggable downstream execution adapters and protocol status classifiers (Section 9.3 & 9.4).
//!
//! Organizes each enterprise invocation paradigm into its own focused module and translates
//! heterogeneous target protocols (HTTP/2 webhooks, gRPC, tenant Kafka queues, ephemeral
//! sandboxes, and CloudEvent topics) into a unified [`ExecutionOutcome`].

/// Outbound `auth_provider` header injection (`mtls_mesh`, `spiffe_mesh`, `aws_iam_role`, `oidc_bearer`).
pub mod auth;
/// High-performance HTTP/2 gRPC invocation adapter (`InvocationType::Grpc`).
pub mod grpc;
/// Pooled HTTP/2 webhook invocation adapter (`InvocationType::HttpWebhook`).
pub mod http_webhook;
/// Ephemeral sandbox / serverless container gateway adapter (`InvocationType::ServerlessContainer`).
pub mod sandbox;
/// BYOW tenant private Kafka queue & CloudEvents fan-out adapter (`TenantQueue` / `EventTopic`).
pub mod tenant_queue;

use async_trait::async_trait;
use bytes::Bytes;
use common_types::{InvocationType, TaskExecutionEnvelope};
use kafka_kit::producer::DispatchProducer;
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

/// Unified adapter router supporting all 5 enterprise paradigms from Section 9.3 & 9.4:
/// 1. HTTP/2 Webhook (`http_webhook.rs`)
/// 2. gRPC HTTP/2 Invocation (`grpc.rs`)
/// 3. Tenant Private Queue / BYOW Kafka forwarder (`tenant_queue.rs`)
/// 4. Ephemeral Sandbox / Serverless Container (`sandbox.rs`)
/// 5. CloudEvent / Event Topic fan-out (`tenant_queue.rs`)
pub struct AdapterRegistry {
    pub(crate) http_client: reqwest::Client,
    pub(crate) producer: Arc<dyn DispatchProducer>,
    pub(crate) sandbox_gateway_url: Option<String>,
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
}

#[async_trait]
impl ExecutionAdapter for AdapterRegistry {
    async fn execute(
        &self,
        env: &TaskExecutionEnvelope,
        payload: Bytes,
        cancel: CancellationToken,
    ) -> ExecutionOutcome {
        // Dispatch to the protocol-specific adapter module matching `invocation_type`.
        match env.execution_target.invocation_type {
            InvocationType::HttpWebhook => {
                http_webhook::execute(&self.http_client, env, payload, cancel).await
            }
            InvocationType::Grpc => grpc::execute(&self.http_client, env, payload, cancel).await,
            InvocationType::TenantQueue | InvocationType::EventTopic => {
                tenant_queue::execute(&self.producer, env, payload).await
            }
            InvocationType::ServerlessContainer => {
                sandbox::execute(
                    &self.http_client,
                    self.sandbox_gateway_url.as_deref(),
                    env,
                    payload,
                    cancel,
                )
                .await
            }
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
pub(crate) fn parse_retry_after_ms(headers: &reqwest::header::HeaderMap) -> Option<u64> {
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
            ExecutionOutcome::TransientError {
                retry_after_ms: Some(3_000),
                ..
            }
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
