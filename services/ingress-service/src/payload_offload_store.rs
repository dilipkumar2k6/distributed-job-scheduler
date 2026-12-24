//! Production Claim-Check object storage abstraction for offloading job payloads larger than 2 KB.
//!
//! Offloading oversized payloads to regional object storage (S3/MinIO) keeps Kafka messages,
//! ScyllaDB rows, and Scheduler Node timing wheels small and uniform in memory footprint.
//!
//! For unit and E2E tests, see [`crate::in_memory_test_claim_check_store::InMemoryTestClaimCheckStore`].

use anyhow::{anyhow, Result};
use async_trait::async_trait;
use std::time::Duration;

/// Object-storage Claim-Check abstraction for payloads > 2 KB (`INLINE_PAYLOAD_MAX_BYTES`).
#[async_trait]
pub trait ClaimCheckStore: Send + Sync {
    /// Stores `payload` under a deterministic tenant/job key and returns its `s3://` URI.
    async fn put_payload(&self, tenant_id: &str, job_id: &str, payload: &[u8]) -> Result<String>;
    /// Fetches a previously offloaded payload by its `s3://` URI, returning `None` on 404.
    async fn get_payload(&self, uri: &str) -> Result<Option<Vec<u8>>>;
}

/// Production HTTP/S3 Claim-Check store backed by regional MinIO / S3 (`S3_ENDPOINT`).
#[derive(Clone)]
pub struct S3ClaimCheckStore {
    endpoint: String,
    bucket: String,
    client: reqwest::Client,
}

impl S3ClaimCheckStore {
    /// Creates an S3/MinIO HTTP client with a bounded 10s request timeout so slow object storage
    /// cannot stall ingress worker threads indefinitely.
    pub fn new(endpoint: impl Into<String>, bucket: impl Into<String>) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            endpoint: endpoint.into().trim_end_matches('/').to_string(),
            bucket: bucket.into(),
            client,
        })
    }

    fn object_url(&self, tenant_id: &str, job_id: &str) -> String {
        format!("{}/{}/{}/{}.bin", self.endpoint, self.bucket, tenant_id, job_id)
    }
}

#[async_trait]
impl ClaimCheckStore for S3ClaimCheckStore {
    async fn put_payload(&self, tenant_id: &str, job_id: &str, payload: &[u8]) -> Result<String> {
        // PUT raw payload bytes to the deterministic tenant/job object URL.
        let url = self.object_url(tenant_id, job_id);
        let resp = self
            .client
            .put(&url)
            .header("content-type", "application/octet-stream")
            .body(payload.to_vec())
            .send()
            .await?;
        // Fail on non-2xx storage responses; otherwise return canonical s3:// claim-check URI.
        if !resp.status().is_success() {
            return Err(anyhow!(
                "S3ClaimCheckStore PUT {} failed with HTTP {}",
                url,
                resp.status()
            ));
        }
        Ok(format!("s3://{}/{}/{}.bin", self.bucket, tenant_id, job_id))
    }

    async fn get_payload(&self, uri: &str) -> Result<Option<Vec<u8>>> {
        // Translate canonical `s3://<bucket>/<key>` URI back to the configured regional HTTP endpoint.
        let stripped = uri
            .strip_prefix("s3://")
            .ok_or_else(|| anyhow!("invalid claim-check URI: {uri}"))?;
        let url = format!("{}/{}", self.endpoint, stripped);
        let resp = self.client.get(&url).send().await?;
        // Treat 404 as absent (Ok(None)), error on other non-2xx statuses, and return payload bytes.
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            return Err(anyhow!(
                "S3ClaimCheckStore GET {} failed with HTTP {}",
                url,
                resp.status()
            ));
        }
        Ok(Some(resp.bytes().await?.to_vec()))
    }
}
