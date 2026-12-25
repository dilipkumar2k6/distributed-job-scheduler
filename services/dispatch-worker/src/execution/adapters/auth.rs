//! Outbound authentication header injection for `ExecutionTarget.auth_provider` (Section 9.3.1).
//!
//! Honors the envelope's declared `auth_provider` (`mtls_mesh`, `spiffe_mesh`, `aws_iam_role`,
//! `oidc_bearer`, or custom provider) by attaching identity / bearer / mesh headers onto
//! outbound HTTP, gRPC, and Sandbox requests without embedding tenant secrets in job envelopes.

use common_types::TaskExecutionEnvelope;

/// Computes outbound authentication headers for `env.execution_target.auth_provider`.
///
/// Reads optional runtime credentials from environment variables (`WORKER_OIDC_BEARER_TOKEN`,
/// `WORKER_SPIFFE_ID`, `WORKER_AWS_IAM_ROLE`) so worker pods inject workload identity cleanly
/// while remaining 100% deterministic in unit tests.
pub fn resolve_auth_headers(env: &TaskExecutionEnvelope) -> Vec<(String, String)> {
    let Some(provider_raw) = env.execution_target.auth_provider.as_deref() else {
        return Vec::new();
    };
    let provider = provider_raw.trim();
    if provider.is_empty() {
        return Vec::new();
    }

    // Always stamp `x-auth-provider` so downstream gateways/meshes can audit the auth mode.
    let mut headers = vec![("x-auth-provider".to_string(), provider.to_string())];

    match provider.to_ascii_lowercase().as_str() {
        "mtls_mesh" | "spiffe_mesh" => {
            // Attach workload SPIFFE identity consumed by Envoy/Istio mTLS sidecars.
            let spiffe_id = std::env::var("WORKER_SPIFFE_ID").unwrap_or_else(|_| {
                format!(
                    "spiffe://scheduler.internal/ns/scheduler/sa/dispatch-worker/tenant/{}",
                    env.tenant_id
                )
            });
            headers.push(("x-spiffe-id".to_string(), spiffe_id));
        }
        "aws_iam_role" => {
            // Attach IAM role context for SigV4 signing sidecars / Lambda invocation gateways.
            let role = std::env::var("WORKER_AWS_IAM_ROLE")
                .unwrap_or_else(|_| format!("arn:aws:iam::scheduler:role/{}", env.tenant_id));
            headers.push(("x-aws-iam-role".to_string(), role));
        }
        "oidc_bearer" | "bearer" => {
            // Attach short-lived OIDC workload bearer token when provisioned on the worker pod.
            if let Ok(token) = std::env::var("WORKER_OIDC_BEARER_TOKEN") {
                if !token.trim().is_empty() {
                    headers.push(("authorization".to_string(), format!("Bearer {}", token.trim())));
                }
            }
        }
        _ => {}
    }

    headers
}

/// Applies all resolved `auth_provider` headers onto an outbound `reqwest::RequestBuilder`.
pub fn apply_auth_headers(
    mut req: reqwest::RequestBuilder,
    env: &TaskExecutionEnvelope,
) -> reqwest::RequestBuilder {
    for (k, v) in resolve_auth_headers(env) {
        req = req.header(k, v);
    }
    req
}

#[cfg(test)]
mod tests {
    use super::*;
    use common_types::{
        DataResidency, ExecutionTarget, InvocationType, PayloadDescriptor, PriorityTier,
        RetryPolicy,
    };

    fn mk_env(auth_provider: Option<&str>) -> TaskExecutionEnvelope {
        TaskExecutionEnvelope {
            job_id: "job-auth-1".to_string(),
            tenant_id: "acme".to_string(),
            idempotency_key: "idem-auth-1".to_string(),
            priority_tier: PriorityTier::Tier0,
            scheduled_epoch_ms: 1_700_000_000_000,
            deadline_epoch_ms: None,
            retry_count: 0,
            execution_target: ExecutionTarget {
                invocation_type: InvocationType::HttpWebhook,
                target_endpoint: "https://acme.internal/hook".to_string(),
                http_method: "POST".to_string(),
                grpc_service: None,
                grpc_method: None,
                auth_provider: auth_provider.map(ToString::to_string),
                timeout_ms: 5_000,
                heartbeat_cadence_ms: 1_500,
                event_schema: None,
            },
            payload_descriptor: PayloadDescriptor::default(),
            retry_policy: RetryPolicy::default(),
            traceparent: None,
            tracestate: None,
            parent_job_id: None,
            data_residency: DataResidency::Us,
        }
    }

    #[test]
    fn injects_spiffe_and_iam_headers_when_auth_provider_is_set() {
        assert!(resolve_auth_headers(&mk_env(None)).is_empty());

        let spiffe = resolve_auth_headers(&mk_env(Some("spiffe_mesh")));
        assert!(spiffe.iter().any(|(k, v)| k == "x-auth-provider" && v == "spiffe_mesh"));
        assert!(spiffe.iter().any(|(k, v)| k == "x-spiffe-id" && v.contains("acme")));

        let iam = resolve_auth_headers(&mk_env(Some("aws_iam_role")));
        assert!(iam.iter().any(|(k, v)| k == "x-auth-provider" && v == "aws_iam_role"));
        assert!(iam.iter().any(|(k, v)| k == "x-aws-iam-role" && v.contains("acme")));
    }
}
