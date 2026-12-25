//! High-performance gRPC execution adapter (`InvocationType::Grpc`, Section 9.4.2).
//!
//! Invokes downstream tenant gRPC services over HTTP/2 (`/{grpc_service}/{grpc_method}`),
//! injects correlation + `auth_provider` headers, and maps `grpc-status` codes directly into
//! [`ExecutionOutcome`] transitions.

use super::auth::apply_auth_headers;
use super::{map_grpc_status, map_http_status, parse_retry_after_ms, ExecutionOutcome};
use bytes::Bytes;
use common_types::TaskExecutionEnvelope;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Executes a `Grpc` task over HTTP/2 and maps `grpc-status` into an [`ExecutionOutcome`].
pub async fn execute(
    http_client: &reqwest::Client,
    env: &TaskExecutionEnvelope,
    payload: Bytes,
    cancel: CancellationToken,
) -> ExecutionOutcome {
    // Build canonical HTTP/2 gRPC URL: `{endpoint}/{service}/{method}`.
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

    let req = http_client
        .post(&url)
        .timeout(timeout)
        .header("content-type", "application/grpc+json")
        .header("x-job-id", &env.job_id)
        .header("x-tenant-id", &env.tenant_id)
        .header("x-idempotency-key", &env.idempotency_key)
        .body(payload);
    let req = apply_auth_headers(req, env);

    // Race the outbound RPC against lease-loss/shutdown cancellation so a zombie worker
    // aborts promptly instead of completing after losing its Redis fence.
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
            // HTTP status mapping when an upstream proxy/LB rejected the request.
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
