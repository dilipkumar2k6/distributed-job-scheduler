//! 3-AZ Raft leader election abstractions for Coordinator groups.
//!
//! Provides a production `etcd` v3 HTTP-gateway implementation using atomic Compare-And-Swap
//! transactions (`/v3/lease/grant` + `/v3/kv/txn` with `create_revision == 0`, `/v3/kv/range`,
//! `/v3/lease/keepalive`, and `/v3/lease/revoke`).
//!
//! For unit and E2E tests, see [`crate::in_memory_test_leader_elector::InMemoryTestLeaderElector`].

use anyhow::Result;
use async_trait::async_trait;
use parking_lot::Mutex;
use std::collections::HashMap;
use tokio::sync::broadcast;

/// Leader election abstraction backed by the Regional 3-AZ `etcd` Raft cluster in production
/// and [`crate::in_memory_test_leader_elector::InMemoryTestLeaderElector`] in tests.
#[async_trait]
pub trait LeaderElector: Send + Sync {
    /// Attempts to acquire leadership for `group_id` on behalf of `candidate_id` (`TTL` in ms).
    /// Returns `Ok(true)` if `candidate_id` is now (or remains) the active leader.
    async fn try_acquire_leadership(
        &self,
        group_id: &str,
        candidate_id: &str,
        ttl_ms: u64,
    ) -> Result<bool>;

    /// Renews the active leader lease (`etcd` `KeepAlive`). Returns `false` if leadership was lost.
    async fn renew_leadership(&self, group_id: &str, candidate_id: &str, ttl_ms: u64)
        -> Result<bool>;

    /// Releases leadership gracefully (e.g., on `SIGTERM` or simulated AZ loss).
    async fn resign_leadership(&self, group_id: &str, candidate_id: &str) -> Result<()>;

    /// Returns the current leader ID for `group_id`, if any.
    async fn current_leader(&self, group_id: &str) -> Result<Option<String>>;

    /// Subscribes to push notifications emitted whenever leadership changes or is released.
    fn subscribe_watch(&self) -> broadcast::Receiver<String>;
}

/// Minimal RFC 4648 base64 encoder for `etcd` v3 HTTP-gateway JSON `key`/`value` fields.
fn b64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    // Pack each 3-byte chunk into a 24-bit triple and emit 4 base64 characters with '=' padding.
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((triple >> 6) & 0x3f) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(triple & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// Minimal RFC 4648 base64 decoder for `etcd` v3 HTTP-gateway JSON `kvs[].value` fields.
fn b64_decode(input: &str) -> Option<Vec<u8>> {
    fn val(b: u8) -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    // Strip ASCII whitespace and reject malformed inputs that are not 4-character aligned.
    let bytes: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if bytes.len() % 4 != 0 {
        return None;
    }
    // Decode each 4-character quantum back into 1-3 raw bytes, respecting trailing '=' padding.
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for chunk in bytes.chunks_exact(4) {
        let v0 = val(chunk[0])? as u32;
        let v1 = val(chunk[1])? as u32;
        let v2 = if chunk[2] == b'=' { 0 } else { val(chunk[2])? as u32 };
        let v3 = if chunk[3] == b'=' { 0 } else { val(chunk[3])? as u32 };
        let triple = (v0 << 18) | (v1 << 12) | (v2 << 6) | v3;
        out.push(((triple >> 16) & 0xff) as u8);
        if chunk[2] != b'=' {
            out.push(((triple >> 8) & 0xff) as u8);
        }
        if chunk[3] != b'=' {
            out.push((triple & 0xff) as u8);
        }
    }
    Some(out)
}

/// Production `etcd` v3 HTTP-gateway leader elector using atomic `LeaseGrant` + `KV Txn`
/// (`create_revision == 0` CAS on `/scheduler/leaders/{group_id}`) + `KeepAlive` + `Revoke`.
pub struct EtcdLeaderElector {
    endpoint: String,
    http: reqwest::Client,
    watch_tx: broadcast::Sender<String>,
    leases: Mutex<HashMap<String, String>>,
}

impl EtcdLeaderElector {
    /// Creates an `etcd` v3 HTTP-gateway elector targeting `endpoint`.
    pub fn new(endpoint: impl Into<String>) -> Self {
        let (watch_tx, _) = broadcast::channel(64);
        Self {
            endpoint: endpoint.into().trim_end_matches('/').to_string(),
            http: reqwest::Client::new(),
            watch_tx,
            leases: Mutex::new(HashMap::new()),
        }
    }

    fn leader_key(group_id: &str) -> String {
        format!("/scheduler/leaders/{group_id}")
    }

    async fn revoke_lease(&self, lease_id: &str) {
        // Best-effort lease revocation in etcd to immediately release any attached leader keys.
        let url = format!("{}/v3/lease/revoke", self.endpoint);
        let _ = self
            .http
            .post(&url)
            .json(&serde_json::json!({ "ID": lease_id }))
            .send()
            .await;
    }
}

#[async_trait]
impl LeaderElector for EtcdLeaderElector {
    async fn try_acquire_leadership(
        &self,
        group_id: &str,
        candidate_id: &str,
        ttl_ms: u64,
    ) -> Result<bool> {
        // 1. Grant an ephemeral lease (clamped >= 2s for etcd v3 & 3-AZ Raft failover budget).
        let ttl_secs = (ttl_ms / 1000).max(2);
        let grant_url = format!("{}/v3/lease/grant", self.endpoint);
        let resp = self
            .http
            .post(&grant_url)
            .json(&serde_json::json!({ "TTL": ttl_secs }))
            .send()
            .await?;

        if !resp.status().is_success() {
            return Ok(false);
        }
        let body: serde_json::Value = resp.json().await?;
        let lease_id = body
            .get("ID")
            .and_then(|v| v.as_str().map(ToString::to_string).or_else(|| v.as_i64().map(|n| n.to_string())))
            .unwrap_or_else(|| "0".to_string());
        if lease_id == "0" {
            return Ok(false);
        }

        // 2. Atomic etcd KV Txn CAS: claim `/scheduler/leaders/{group_id}` ONLY IF `create_revision == 0`
        //    (key does not exist). Guarantees strictly one leader across all 3 AZ replicas.
        let key_b64 = b64_encode(Self::leader_key(group_id).as_bytes());
        let val_b64 = b64_encode(candidate_id.as_bytes());
        let txn_url = format!("{}/v3/kv/txn", self.endpoint);
        let txn_resp = self
            .http
            .post(&txn_url)
            .json(&serde_json::json!({
                "compare": [{
                    "target": "CREATE",
                    "key": key_b64,
                    "create_revision": 0
                }],
                "success": [{
                    "request_put": {
                        "key": key_b64,
                        "value": val_b64,
                        "lease": lease_id
                    }
                }],
                "failure": [{
                    "request_range": {
                        "key": key_b64
                    }
                }]
            }))
            .send()
            .await?;

        if !txn_resp.status().is_success() {
            self.revoke_lease(&lease_id).await;
            return Ok(false);
        }

        let txn_body: serde_json::Value = txn_resp.json().await?;
        let succeeded = txn_body
            .get("succeeded")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        // CAS won: persist the active lease ID for KeepAlive renewals and notify local watchers.
        if succeeded {
            self.leases.lock().insert(group_id.to_string(), lease_id);
            let _ = self
                .watch_tx
                .send(format!("elected:{group_id}:{candidate_id}"));
            return Ok(true);
        }

        // CAS lost: revoke the unused lease immediately so we never leak orphan leases in etcd.
        self.revoke_lease(&lease_id).await;

        // Idempotent check: if we already hold the key from a previous acquisition, return true.
        let current_holder = txn_body
            .pointer("/responses/0/response_range/kvs/0/value")
            .and_then(|v| v.as_str())
            .and_then(b64_decode)
            .and_then(|b| String::from_utf8(b).ok());
        Ok(current_holder.as_deref() == Some(candidate_id))
    }

    async fn renew_leadership(
        &self,
        group_id: &str,
        _candidate_id: &str,
        _ttl_ms: u64,
    ) -> Result<bool> {
        // Clone the lease ID and drop the mutex before issuing the async HTTP KeepAlive.
        let lease_id = self.leases.lock().get(group_id).cloned();
        let Some(id) = lease_id else {
            return Ok(false);
        };
        let url = format!("{}/v3/lease/keepalive", self.endpoint);
        let resp = self
            .http
            .post(&url)
            .json(&serde_json::json!({ "ID": id }))
            .send()
            .await?;
        if !resp.status().is_success() {
            return Ok(false);
        }
        // etcd v3 HTTP KeepAlive returns `result.TTL` (0 or absent if lease already expired).
        let body: serde_json::Value = resp.json().await.unwrap_or_default();
        let ttl = body
            .pointer("/result/TTL")
            .or_else(|| body.get("TTL"))
            .and_then(|v| v.as_str().and_then(|s| s.parse::<i64>().ok()).or_else(|| v.as_i64()))
            .unwrap_or(0);
        if ttl <= 0 {
            self.leases.lock().remove(group_id);
            return Ok(false);
        }
        Ok(true)
    }

    async fn resign_leadership(&self, group_id: &str, candidate_id: &str) -> Result<()> {
        // Remove the tracked lease locally, revoke it in etcd so standbys can promote, and notify watchers.
        let lease_id = self.leases.lock().remove(group_id);
        if let Some(id) = lease_id {
            self.revoke_lease(&id).await;
            let _ = self
                .watch_tx
                .send(format!("resigned:{group_id}:{candidate_id}"));
        }
        Ok(())
    }

    async fn current_leader(&self, group_id: &str) -> Result<Option<String>> {
        // Query `/scheduler/leaders/{group_id}` via etcd v3 HTTP range RPC.
        let url = format!("{}/v3/kv/range", self.endpoint);
        let key_b64 = b64_encode(Self::leader_key(group_id).as_bytes());
        let resp = self
            .http
            .post(&url)
            .json(&serde_json::json!({ "key": key_b64 }))
            .send()
            .await?;
        if !resp.status().is_success() {
            return Ok(None);
        }
        // Base64-decode the first KV value returned by etcd into the active leader ID.
        let body: serde_json::Value = resp.json().await?;
        let leader = body
            .pointer("/kvs/0/value")
            .and_then(|v| v.as_str())
            .and_then(b64_decode)
            .and_then(|b| String::from_utf8(b).ok());
        Ok(leader)
    }

    fn subscribe_watch(&self) -> broadcast::Receiver<String> {
        self.watch_tx.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{extract::State, routing::post, Json, Router};
    use std::sync::Arc;

    #[derive(Default)]
    struct MockEtcdState {
        next_lease_id: u64,
        /// key_b64 -> (val_b64, lease_id)
        kv: HashMap<String, (String, String)>,
        revoked_leases: Vec<String>,
    }

    #[tokio::test]
    async fn etcd_elector_enforces_single_leader_cas_and_revokes_losing_lease() {
        let state = Arc::new(Mutex::new(MockEtcdState::default()));

        let app = Router::new()
            .route(
                "/v3/lease/grant",
                post(|State(st): State<Arc<Mutex<MockEtcdState>>>| async move {
                    let mut g = st.lock();
                    g.next_lease_id += 1;
                    Json(serde_json::json!({ "ID": g.next_lease_id.to_string(), "TTL": "2" }))
                }),
            )
            .route(
                "/v3/kv/txn",
                post(
                    |State(st): State<Arc<Mutex<MockEtcdState>>>,
                     Json(body): Json<serde_json::Value>| async move {
                        let key = body["compare"][0]["key"].as_str().unwrap().to_string();
                        let mut g = st.lock();
                        if !g.kv.contains_key(&key) {
                            let put = &body["success"][0]["request_put"];
                            let val = put["value"].as_str().unwrap().to_string();
                            let lease = put["lease"].as_str().unwrap().to_string();
                            g.kv.insert(key, (val, lease));
                            Json(serde_json::json!({ "succeeded": true, "responses": [] }))
                        } else {
                            let existing_val = g.kv.get(&key).map(|(v, _)| v.clone()).unwrap();
                            Json(serde_json::json!({
                                "succeeded": false,
                                "responses": [{
                                    "response_range": {
                                        "kvs": [{ "key": key, "value": existing_val }]
                                    }
                                }]
                            }))
                        }
                    },
                ),
            )
            .route(
                "/v3/kv/range",
                post(
                    |State(st): State<Arc<Mutex<MockEtcdState>>>,
                     Json(body): Json<serde_json::Value>| async move {
                        let key = body["key"].as_str().unwrap().to_string();
                        let g = st.lock();
                        if let Some((val, _)) = g.kv.get(&key) {
                            Json(serde_json::json!({ "kvs": [{ "key": key, "value": val }] }))
                        } else {
                            Json(serde_json::json!({ "kvs": [] }))
                        }
                    },
                ),
            )
            .route(
                "/v3/lease/keepalive",
                post(
                    |State(st): State<Arc<Mutex<MockEtcdState>>>,
                     Json(body): Json<serde_json::Value>| async move {
                        let id = body["ID"].as_str().unwrap().to_string();
                        let g = st.lock();
                        let active = g.kv.values().any(|(_, l)| l == &id);
                        Json(serde_json::json!({ "result": { "ID": id, "TTL": if active { "2" } else { "0" } } }))
                    },
                ),
            )
            .route(
                "/v3/lease/revoke",
                post(
                    |State(st): State<Arc<Mutex<MockEtcdState>>>,
                     Json(body): Json<serde_json::Value>| async move {
                        let id = body["ID"].as_str().unwrap().to_string();
                        let mut g = st.lock();
                        g.revoked_leases.push(id.clone());
                        g.kv.retain(|_, (_, l)| l != &id);
                        Json(serde_json::json!({}))
                    },
                ),
            )
            .with_state(state.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let endpoint = format!("http://{addr}");
        let elector_a = EtcdLeaderElector::new(&endpoint);
        let elector_b = EtcdLeaderElector::new(&endpoint);

        // Replica A wins CAS lock
        assert!(elector_a
            .try_acquire_leadership("group-a", "coord-a", 2_000)
            .await
            .unwrap());
        // Replica B loses CAS lock and immediately revokes its unused lease
        assert!(!elector_b
            .try_acquire_leadership("group-a", "coord-b", 2_000)
            .await
            .unwrap());
        assert_eq!(state.lock().revoked_leases.len(), 1);
        assert_eq!(
            elector_b.current_leader("group-a").await.unwrap().as_deref(),
            Some("coord-a")
        );
        // Active renewal succeeds
        assert!(elector_a
            .renew_leadership("group-a", "coord-a", 2_000)
            .await
            .unwrap());

        // Replica A resigns -> Replica B immediately wins leadership
        elector_a.resign_leadership("group-a", "coord-a").await.unwrap();
        assert!(elector_b
            .try_acquire_leadership("group-a", "coord-b", 2_000)
            .await
            .unwrap());
        assert_eq!(
            elector_a.current_leader("group-a").await.unwrap().as_deref(),
            Some("coord-b")
        );
    }
}
