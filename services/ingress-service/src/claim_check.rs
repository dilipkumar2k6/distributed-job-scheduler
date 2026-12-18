use anyhow::Result;
use async_trait::async_trait;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;

/// Object-storage Claim-Check abstraction for payloads > 2 KB (`INLINE_PAYLOAD_MAX_BYTES`).
#[async_trait]
pub trait ClaimCheckStore: Send + Sync {
    async fn put_payload(&self, tenant_id: &str, job_id: &str, payload: &[u8]) -> Result<String>;
    async fn get_payload(&self, uri: &str) -> Result<Option<Vec<u8>>>;
}

/// Deterministic in-memory S3/GCS Claim-Check store for local dev & E2E tests.
#[derive(Default, Clone)]
pub struct InMemoryClaimCheckStore {
    objects: Arc<RwLock<HashMap<String, Vec<u8>>>>,
}

impl InMemoryClaimCheckStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn object_count(&self) -> usize {
        self.objects.read().len()
    }
}

#[async_trait]
impl ClaimCheckStore for InMemoryClaimCheckStore {
    async fn put_payload(&self, tenant_id: &str, job_id: &str, payload: &[u8]) -> Result<String> {
        let uri = format!("s3://scheduler-claim-check/{tenant_id}/{job_id}.bin");
        self.objects.write().insert(uri.clone(), payload.to_vec());
        Ok(uri)
    }

    async fn get_payload(&self, uri: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.objects.read().get(uri).cloned())
    }
}
