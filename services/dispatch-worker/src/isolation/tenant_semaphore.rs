use config_kit::DynamicConfigStore;
use dashmap::DashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Manages nested global worker concurrency cap (`max_inflight_per_worker`) and
/// hard per-pod per-tenant concurrency caps (`max_inflight_per_tenant`, default 20% per pod,
/// dynamically overridable via etcd up to 100% for dedicated-partition tenants).
#[derive(Clone)]
pub struct TenantSemaphoreManager {
    max_worker_inflight: usize,
    global_inflight: Arc<AtomicUsize>,
    tenant_inflight: Arc<DashMap<String, Arc<AtomicUsize>>>,
    config: DynamicConfigStore,
}

#[derive(Debug)]
pub struct ConcurrencyPermit {
    tenant_id: String,
    global: Arc<AtomicUsize>,
    tenant: Arc<AtomicUsize>,
}

impl Drop for ConcurrencyPermit {
    fn drop(&mut self) {
        self.tenant.fetch_sub(1, Ordering::AcqRel);
        self.global.fetch_sub(1, Ordering::AcqRel);
    }
}

impl ConcurrencyPermit {
    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireFailure {
    WorkerSaturated,
    TenantSaturated,
}

impl TenantSemaphoreManager {
    pub fn new(max_worker_inflight: usize, config: DynamicConfigStore) -> Self {
        Self {
            max_worker_inflight,
            global_inflight: Arc::new(AtomicUsize::new(0)),
            tenant_inflight: Arc::new(DashMap::new()),
            config,
        }
    }

    /// Non-blocking atomic acquisition of both a global worker permit and a hard per-tenant permit.
    pub fn try_acquire(&self, tenant_id: &str) -> Result<ConcurrencyPermit, AcquireFailure> {
        // 1. Check global worker semaphore
        let mut cur_global = self.global_inflight.load(Ordering::Acquire);
        loop {
            if cur_global >= self.max_worker_inflight {
                return Err(AcquireFailure::WorkerSaturated);
            }
            match self.global_inflight.compare_exchange_weak(
                cur_global,
                cur_global + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur_global = actual,
            }
        }

        // 2. Check hard per-tenant semaphore (default 20%, overridable via etcd)
        let tenant_cap = self.config.tenant_cap(tenant_id);
        let counter = self
            .tenant_inflight
            .entry(tenant_id.to_string())
            .or_insert_with(|| Arc::new(AtomicUsize::new(0)))
            .clone();

        let mut cur_tenant = counter.load(Ordering::Acquire);
        loop {
            if cur_tenant >= tenant_cap {
                self.global_inflight.fetch_sub(1, Ordering::AcqRel);
                return Err(AcquireFailure::TenantSaturated);
            }
            match counter.compare_exchange_weak(
                cur_tenant,
                cur_tenant + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(ConcurrencyPermit {
                        tenant_id: tenant_id.to_string(),
                        global: self.global_inflight.clone(),
                        tenant: counter,
                    })
                }
                Err(actual) => cur_tenant = actual,
            }
        }
    }

    pub fn global_inflight(&self) -> usize {
        self.global_inflight.load(Ordering::Acquire)
    }

    pub fn tenant_inflight(&self, tenant_id: &str) -> usize {
        self.tenant_inflight
            .get(tenant_id)
            .map(|c| c.load(Ordering::Acquire))
            .unwrap_or(0)
    }

    pub fn is_tenant_at_or_above_cap(&self, tenant_id: &str) -> bool {
        self.tenant_inflight(tenant_id) >= self.config.tenant_cap(tenant_id)
    }

    pub fn is_tenant_below_low_watermark(&self, tenant_id: &str) -> bool {
        let cap = self.config.tenant_cap(tenant_id);
        let lwm = ((cap as f64) * 0.70).floor() as usize;
        self.tenant_inflight(tenant_id) <= lwm
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hard_per_tenant_cap_preserves_capacity_for_healthy_peers() {
        let cfg = DynamicConfigStore::new(2, 10);
        let mgr = TenantSemaphoreManager::new(10, cfg);

        let p1 = mgr.try_acquire("tenant-a").unwrap();
        let p2 = mgr.try_acquire("tenant-a").unwrap();
        assert_eq!(mgr.try_acquire("tenant-a").unwrap_err(), AcquireFailure::TenantSaturated);

        // Healthy tenant-b still gets immediate permits!
        let pb = mgr.try_acquire("tenant-b").unwrap();
        assert_eq!(mgr.global_inflight(), 3);
        assert_eq!(mgr.tenant_inflight("tenant-a"), 2);

        drop(p1);
        assert_eq!(mgr.tenant_inflight("tenant-a"), 1);
        assert!(mgr.try_acquire("tenant-a").is_ok());
        drop(p2);
        drop(pb);
    }
}
