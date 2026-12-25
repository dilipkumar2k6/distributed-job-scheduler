//! HTTP/2 Webhook execution adapter (`InvocationType::HttpWebhook`, Section 9.4.1).
//!
//! Invokes tenant microservice webhooks over a pooled HTTP/2 keep-alive client, injects
//! job correlation, W3C OpenTelemetry trace context (`traceparent`/`tracestate`), and
//! `auth_provider` headers, and aborts promptly if the worker loses its Redis lease fence.

use super::auth::apply_auth_headers;
use super::{map_http_status, parse_retry_after_ms, ExecutionOutcome};
use bytes::Bytes;
use common_types::TaskExecutionEnvelope;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Executes an `HttpWebhook` task and translates the HTTP response into an [`ExecutionOutcome`].
pub async fn execute(
    http_client: &reqwest::Client,
    env: &TaskExecutionEnvelope,
    payload: Bytes,
    cancel: CancellationToken,
) -> ExecutionOutcome {
    // Build outbound HTTP request with job metadata, timeout, auth, and W3C trace headers.
    let method = reqwest::Method::from_bytes(env.execution_target.http_method.as_bytes())
        .unwrap_or(reqwest::Method::POST);
    let timeout = Duration::from_millis(env.execution_target.timeout_ms.max(100));

    let mut req = http_client
        .request(method, &env.execution_target.target_endpoint)
        .timeout(timeout)
        .header("content-type", &env.payload_descriptor.content_type)
        .header("x-job-id", &env.job_id)
        .header("x-tenant-id", &env.tenant_id)
        .header("x-idempotency-key", &env.idempotency_key)
        .body(payload);

    req = apply_auth_headers(req, env);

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
