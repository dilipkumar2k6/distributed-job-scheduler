//! In-memory test double for [`ClaimCheckStore`], kept separate from production S3/MinIO code.

use crate::payload_offload_store::ClaimCheckStore;
use anyhow::Result;
use async_trait::async_trait;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;

/// Deterministic in-memory test double for [`ClaimCheckStore`], used exclusively by unit/E2E tests
/// (and empty-config local dev runs). Production always uses
/// [`crate::payload_offload_store::S3ClaimCheckStore`].
#[derive(Default, Clone)]
pub struct InMemoryTestClaimCheckStore {
    objects: Arc<RwLock<HashMap<String, Vec<u8>>>>,
}

impl InMemoryTestClaimCheckStore {
    /// Creates an empty in-memory test Claim-Check store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of stored payload objects (used by E2E assertions).
    pub fn object_count(&self) -> usize {
        self.objects.read().len()
    }
}

#[async_trait]
impl ClaimCheckStore for InMemoryTestClaimCheckStore {
    async fn put_payload(&self, tenant_id: &str, job_id: &str, payload: &[u8]) -> Result<String> {
        let uri = format!("s3://scheduler-claim-check/{tenant_id}/{job_id}.bin");
        self.objects.write().insert(uri.clone(), payload.to_vec());
        Ok(uri)
    }

    async fn get_payload(&self, uri: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.objects.read().get(uri).cloned())
    }
}
