//! 3-AZ Raft leader election abstractions for Coordinator groups.
//!
//! Provides a production `etcd` v3 HTTP-gateway implementation (LeaseGrant / KeepAlive /
//! Revoke) and a deterministic in-memory elector with instant broadcast push watches
//! for unit and end-to-end failover testing.

use anyhow::Result;
use async_trait::async_trait;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::broadcast;

/// Leader election abstraction backed by the Regional 3-AZ `etcd` Raft cluster in production
/// and an in-memory push-watch coordinator in tests.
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

/// Production `etcd` v3 HTTP-gateway leader elector using LeaseGrant + KeepAlive.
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
}

#[async_trait]
impl LeaderElector for EtcdLeaderElector {
    async fn try_acquire_leadership(
        &self,
        group_id: &str,
        candidate_id: &str,
        ttl_ms: u64,
    ) -> Result<bool> {
        // Clamp TTL to >= 2s because etcd v3 rejects sub-second lease grants and
        // 2s aligns with the Coordinator's 3-AZ Raft leader failover budget.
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
            .and_then(|v| v.as_str())
            .unwrap_or("0")
            .to_string();

        self.leases.lock().insert(group_id.to_string(), lease_id);
        let _ = self
            .watch_tx
            .send(format!("elected:{group_id}:{candidate_id}"));
        Ok(true)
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
        Ok(resp.status().is_success())
    }

    async fn resign_leadership(&self, group_id: &str, candidate_id: &str) -> Result<()> {
        let lease_id = self.leases.lock().remove(group_id);
        if let Some(id) = lease_id {
            let url = format!("{}/v3/lease/revoke", self.endpoint);
            let _ = self
                .http
                .post(&url)
                .json(&serde_json::json!({ "ID": id }))
                .send()
                .await;
            let _ = self
                .watch_tx
                .send(format!("resigned:{group_id}:{candidate_id}"));
        }
        Ok(())
    }

    async fn current_leader(&self, group_id: &str) -> Result<Option<String>> {
        Ok(self.leases.lock().get(group_id).cloned())
    }

    fn subscribe_watch(&self) -> broadcast::Receiver<String> {
        self.watch_tx.subscribe()
    }
}

/// Deterministic in-memory 3-AZ `etcd` leader elector with instant push Watch notifications.
#[derive(Clone)]
pub struct InMemoryLeaderElector {
    leaders: Arc<Mutex<HashMap<String, String>>>,
    watch_tx: broadcast::Sender<String>,
}

impl Default for InMemoryLeaderElector {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryLeaderElector {
    /// Creates an empty in-memory elector with a broadcast watch channel.
    pub fn new() -> Self {
        let (watch_tx, _) = broadcast::channel(128);
        Self {
            leaders: Arc::new(Mutex::new(HashMap::new())),
            watch_tx,
        }
    }

    /// Simulates sudden leader crash / lease expiry (`etcd` Raft deletes the ephemeral key
    /// and pushes a `DELETE` watch event to standby replicas in other AZs).
    pub fn force_expire_leader(&self, group_id: &str) {
        if let Some(old) = self.leaders.lock().remove(group_id) {
            let _ = self.watch_tx.send(format!("expired:{group_id}:{old}"));
        }
    }
}

#[async_trait]
impl LeaderElector for InMemoryLeaderElector {
    async fn try_acquire_leadership(
        &self,
        group_id: &str,
        candidate_id: &str,
        _ttl_ms: u64,
    ) -> Result<bool> {
        // Idempotent if `candidate_id` already holds the lock; otherwise strictly
        // single-leader per `group_id` to mirror etcd Compare-And-Swap semantics.
        let mut map = self.leaders.lock();
        match map.get(group_id) {
            Some(existing) if existing == candidate_id => Ok(true),
            Some(_) => Ok(false),
            None => {
                map.insert(group_id.to_string(), candidate_id.to_string());
                let _ = self
                    .watch_tx
                    .send(format!("elected:{group_id}:{candidate_id}"));
                Ok(true)
            }
        }
    }

    async fn renew_leadership(
        &self,
        group_id: &str,
        candidate_id: &str,
        _ttl_ms: u64,
    ) -> Result<bool> {
        let map = self.leaders.lock();
        Ok(map
            .get(group_id)
            .map(|l| l == candidate_id)
            .unwrap_or(false))
    }

    async fn resign_leadership(&self, group_id: &str, candidate_id: &str) -> Result<()> {
        // Idempotent if `candidate_id` already holds the lock; otherwise strictly
        // single-leader per `group_id` to mirror etcd Compare-And-Swap semantics.
        let mut map = self.leaders.lock();
        if map
            .get(group_id)
            .map(|l| l == candidate_id)
            .unwrap_or(false)
        {
            map.remove(group_id);
            let _ = self
                .watch_tx
                .send(format!("resigned:{group_id}:{candidate_id}"));
        }
        Ok(())
    }

    async fn current_leader(&self, group_id: &str) -> Result<Option<String>> {
        Ok(self.leaders.lock().get(group_id).cloned())
    }

    fn subscribe_watch(&self) -> broadcast::Receiver<String> {
        self.watch_tx.subscribe()
    }
}
