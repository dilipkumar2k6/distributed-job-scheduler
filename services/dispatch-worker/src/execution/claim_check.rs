//! Two-tier Claim-Check payload resolver for `dispatch-worker`.
//!
//! Keeps Kafka dispatch records small by carrying payloads <= 2KB inline while fetching
//! larger blobs on demand from a regional S3/MinIO/GCS HTTP gateway with a bounded LRU cache.

use anyhow::{anyhow, Result};
use bytes::Bytes;
use common_types::PayloadDescriptor;
use lru::LruCache;
use parking_lot::Mutex;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

/// Two-tier Claim-Check Payload Resolver:
/// 1. Inline payload (<= 2KB, 92% of jobs): zero extra I/O.
/// 2. External Claim-Check URI (> 2KB): fetches from regional S3/MinIO/GCS endpoint
///    backed by a bounded local LRU cache.
#[derive(Clone)]
pub struct PayloadResolver {
    http: reqwest::Client,
    s3_gateway_base: String,
    cache: Arc<Mutex<LruCache<String, Bytes>>>,
}

impl PayloadResolver {
    /// Creates a resolver targeting `s3_gateway_base` with an LRU cache capped at `cache_entries` blobs.
    pub fn new(s3_gateway_base: impl Into<String>, cache_entries: usize) -> Self {
        // Guard against a zero capacity (which `NonZeroUsize::new` would reject).
        let cap = NonZeroUsize::new(cache_entries.max(1)).unwrap();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_default();
        Self {
            http,
            s3_gateway_base: s3_gateway_base.into().trim_end_matches('/').to_string(),
            cache: Arc::new(Mutex::new(LruCache::new(cap))),
        }
    }

    /// Resolves task payload bytes via the inline fast path or the cached claim-check store.
    pub async fn resolve(&self, descriptor: &PayloadDescriptor) -> Result<Bytes> {
        // Tier 1 (fast path): inline payload avoids any object-storage network hop.
        if let Some(ref inline) = descriptor.inline_payload {
            if !inline.is_empty() {
                return Ok(Bytes::copy_from_slice(inline));
            }
        }
        let uri = descriptor
            .claim_check_uri
            .as_deref()
            .ok_or_else(|| anyhow!("payload_descriptor missing both inline_payload and claim_check_uri"))?;

        // Tier 2 (cache hit): clone `Bytes` (cheap Arc refcount bump) to avoid redundant S3 GETs on retries.
        if let Some(cached) = self.cache.lock().get(uri).cloned() {
            return Ok(cached);
        }

        // Tier 2 (cache miss): fetch from regional object gateway and populate bounded LRU.
        let fetch_url = self.translate_uri(uri);
        let resp = self.http.get(&fetch_url).send().await?;
        // Validate HTTP response and cache fetched payload bytes in the local LRU.
        if !resp.status().is_success() {
            return Err(anyhow!(
                "claim-check fetch failed ({}) for {}",
                resp.status(),
                fetch_url
            ));
        }
        let payload = resp.bytes().await?;
        self.cache.lock().put(uri.to_string(), payload.clone());
        Ok(payload)
    }

    /// Maps `s3://bucket/key` or `gs://bucket/key` onto the regional S3/MinIO HTTP gateway.
    fn translate_uri(&self, uri: &str) -> String {
        // Pass HTTP(S) URLs through verbatim; rewrite s3://, gs://, or relative keys onto the regional gateway.
        if uri.starts_with("http://") || uri.starts_with("https://") {
            uri.to_string()
        } else if let Some(rest) = uri.strip_prefix("s3://") {
            format!("{}/{}", self.s3_gateway_base, rest)
        } else if let Some(rest) = uri.strip_prefix("gs://") {
            format!("{}/{}", self.s3_gateway_base, rest)
        } else {
            format!("{}/{}", self.s3_gateway_base, uri.trim_start_matches('/'))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn inline_payload_bypasses_object_storage() {
        let resolver = PayloadResolver::new("http://minio:9000", 64);
        let desc = PayloadDescriptor {
            inline_payload: Some(b"{\"order_id\":42}".to_vec()),
            claim_check_uri: None,
            content_type: "application/json".to_string(),
        };
        let bytes = resolver.resolve(&desc).await.unwrap();
        assert_eq!(&bytes[..], b"{\"order_id\":42}");
    }

    #[test]
    fn translates_s3_and_gs_uris_to_regional_gateway() {
        let resolver = PayloadResolver::new("http://minio.scheduler.svc:9000", 64);
        assert_eq!(
            resolver.translate_uri("s3://scheduler-payloads/t1/job.bin"),
            "http://minio.scheduler.svc:9000/scheduler-payloads/t1/job.bin"
        );
        assert_eq!(
            resolver.translate_uri("gs://eu-payloads/t2/job.bin"),
            "http://minio.scheduler.svc:9000/eu-payloads/t2/job.bin"
        );
    }
}
