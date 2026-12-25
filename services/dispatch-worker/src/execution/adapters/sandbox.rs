//! Ephemeral Sandbox / Serverless Container execution adapter (`InvocationType::ServerlessContainer`, Section 9.4.4).
//!
//! Dispatches untrusted workloads or serverless functions to a configured Firecracker microVM /
//! Kubernetes Ephemeral Job / Lambda invocation gateway (`SANDBOX_GATEWAY_URL`), injecting
//! `auth_provider` headers and aborting promptly on lease-loss cancellation.

use super::auth::apply_auth_headers;
use super::{map_http_status, parse_retry_after_ms, ExecutionOutcome};
use bytes::Bytes;
use common_types::TaskExecutionEnvelope;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Invokes the sandbox / serverless gateway for `env` and maps the response to [`ExecutionOutcome`].
pub async fn execute(
    http_client: &reqwest::Client,
    sandbox_gateway_url: Option<&str>,
    env: &TaskExecutionEnvelope,
    payload: Bytes,
    cancel: CancellationToken,
) -> ExecutionOutcome {
    // Route to Firecracker / K8s Ephemeral Job gateway when configured, or target_endpoint directly.
    let endpoint = sandbox_gateway_url.unwrap_or(&env.execution_target.target_endpoint);
    let timeout = Duration::from_millis(env.execution_target.timeout_ms.max(500));

    let req = http_client
        .post(endpoint)
        .timeout(timeout)
        .header("x-sandbox-target", &env.execution_target.target_endpoint)
        .header("x-job-id", &env.job_id)
        .header("x-tenant-id", &env.tenant_id)
        .body(payload);
    let req = apply_auth_headers(req, env);

    // Race the outbound sandbox invocation against lease-loss/shutdown cancellation.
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
