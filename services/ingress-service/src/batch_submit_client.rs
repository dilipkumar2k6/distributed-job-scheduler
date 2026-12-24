//! Transport interface for internal services (e.g., `recurring-engine`) to submit recurring child
//! jobs and trigger 4-phase cancellation against `ingress-service`.
//!
//! - Production implementation: [`HttpBatchSubmitClient`] (calls `/internal/v1/jobs/batchSubmit`
//!   and `/v1/jobs/:tenant_id/:job_id/cancel` over HTTP so `recurring-engine` stays decoupled from
//!   `ingress-service`'s storage/broker connections).
//! - In-process implementation: `IngressService` itself implements [`BatchSubmitClient`] for
//!   deterministic single-process E2E tests and embedded local dev.

use crate::ingress_models::{CancelJobResult, SubmitJobItem, SubmitJobResult};
use crate::ingress_service::IngressService;
use anyhow::{anyhow, Result};
use async_trait::async_trait;

/// Client interface for internal callers submitting batches or cancelling jobs via `ingress-service`.
#[async_trait]
pub trait BatchSubmitClient: Send + Sync {
    /// Submits an internal batch (preserving deterministic UUIDv5 `job_id` for recurring children).
    async fn submit_batch(
        &self,
        items: Vec<SubmitJobItem>,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>>;

    /// Triggers 4-phase distributed cancellation for `(tenant_id, job_id)`.
    async fn cancel_job(&self, tenant_id: &str, job_id: &str) -> Result<CancelJobResult>;
}

#[async_trait]
impl BatchSubmitClient for IngressService {
    async fn submit_batch(
        &self,
        items: Vec<SubmitJobItem>,
        now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
        IngressService::submit_batch(self, items, now_ms).await
    }

    async fn cancel_job(&self, tenant_id: &str, job_id: &str) -> Result<CancelJobResult> {
        IngressService::cancel_job(self, tenant_id, job_id).await
    }
}

/// Production HTTP client calling `ingress-service`'s cluster-internal `/internal/v1/jobs/batchSubmit`
/// and `/v1/jobs/:tenant_id/:job_id/cancel` endpoints.
#[derive(Clone)]
pub struct HttpBatchSubmitClient {
    base_url: String,
    client: reqwest::Client,
}

impl HttpBatchSubmitClient {
    /// Creates an HTTP client targeting `ingress_base_url` (e.g. `http://ingress-service:8080`).
    pub fn new(ingress_base_url: &str) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        Ok(Self {
            base_url: ingress_base_url.trim_end_matches('/').to_string(),
            client,
        })
    }
}

#[async_trait]
impl BatchSubmitClient for HttpBatchSubmitClient {
    async fn submit_batch(
        &self,
        items: Vec<SubmitJobItem>,
        _now_ms: i64,
    ) -> Result<Vec<SubmitJobResult>> {
        let url = format!("{}/internal/v1/jobs/batchSubmit", self.base_url);
        let resp = self.client.post(&url).json(&items).send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "remote /internal/v1/jobs/batchSubmit failed with HTTP {status}: {text}"
            ));
        }
        let body: serde_json::Value = resp.json().await?;
        let results: Vec<SubmitJobResult> = serde_json::from_value(
            body.get("results")
                .cloned()
                .ok_or_else(|| anyhow!("missing 'results' field in ingress response"))?,
        )?;
        Ok(results)
    }

    async fn cancel_job(&self, tenant_id: &str, job_id: &str) -> Result<CancelJobResult> {
        let url = format!("{}/v1/jobs/{tenant_id}/{job_id}/cancel", self.base_url);
        let resp = self.client.post(&url).send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "remote cancel_job failed with HTTP {status}: {text}"
            ));
        }
        Ok(resp.json().await?)
    }
}
