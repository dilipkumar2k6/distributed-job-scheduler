//! Canonical 5-Region (3 US + 2 EU) + Sovereign Envoy Geo-LB topology descriptor for live E2E tests.

/// Network & storage endpoints for one self-contained 3-AZ regional scheduler stack.
#[derive(Debug, Clone)]
pub struct RegionEndpoints {
    pub region: String,
    pub jurisdiction: String,
    pub namespace: String,
    pub ingress_url: String,
    pub coordinator_control_url: String,
    pub coordinator_xds_url: String,
    pub envoy_shard_router_url: String,
    pub envoy_shard_router_admin_url: String,
    pub scheduler_node_url: String,
    pub recurring_engine_url: String,
    pub ops_dashboard_url: String,
    pub scylla_contact_point: String,
    pub edge_redis_url: String,
    pub idemp_redis_url: String,
}

impl RegionEndpoints {
    /// Builds standard in-cluster Kubernetes DNS endpoints for a regional namespace.
    pub fn for_k8s_region(jurisdiction: &str, region: &str, namespace: &str) -> Self {
        let dns = format!("{namespace}.svc.cluster.local");
        Self {
            region: region.to_string(),
            jurisdiction: jurisdiction.to_string(),
            namespace: namespace.to_string(),
            ingress_url: format!("http://ingress-service.{dns}:50050"),
            coordinator_control_url: format!("http://scheduler-coordinator.{dns}:50052"),
            coordinator_xds_url: format!("http://scheduler-coordinator.{dns}:18000"),
            envoy_shard_router_url: format!("http://envoy-shard-router.{dns}:15001"),
            envoy_shard_router_admin_url: format!("http://envoy-shard-router.{dns}:9901"),
            scheduler_node_url: format!("http://scheduler-node-0.scheduler-node-headless.{dns}:50051"),
            recurring_engine_url: format!("http://recurring-engine.{dns}:50053"),
            ops_dashboard_url: format!("http://ops-dashboard.{dns}:8090"),
            scylla_contact_point: format!("scylla-0.scylla-headless.{dns}:9042"),
            edge_redis_url: format!(
                "redis://scheduler-edge-redis-0.scheduler-edge-redis-headless.{dns}:6379,\
                 redis://scheduler-edge-redis-1.scheduler-edge-redis-headless.{dns}:6379,\
                 redis://scheduler-edge-redis-2.scheduler-edge-redis-headless.{dns}:6379"
            ),
            idemp_redis_url: format!(
                "redis://scheduler-idemp-redis-0.scheduler-idemp-redis-headless.{dns}:6379,\
                 redis://scheduler-idemp-redis-1.scheduler-idemp-redis-headless.{dns}:6379,\
                 redis://scheduler-idemp-redis-2.scheduler-idemp-redis-headless.{dns}:6379"
            ),
        }
    }
}

/// Complete 2-Jurisdiction (US: 3 regions, EU: 2 regions) + Envoy Geo-LB topology.
#[derive(Debug, Clone)]
pub struct SovereignTopology {
    pub geo_lb_url: String,
    pub us_regions: Vec<RegionEndpoints>,
    pub eu_regions: Vec<RegionEndpoints>,
}

impl SovereignTopology {
    /// Default in-cluster K8s topology matching `deploy/k8s/environments/local-region-*` + `geo-lb`.
    pub fn k8s_default(geo_lb_url: String) -> Self {
        Self {
            geo_lb_url: geo_lb_url.trim_end_matches('/').to_string(),
            us_regions: vec![
                RegionEndpoints::for_k8s_region("us", "us-east1", "scheduler-us-east1"),
                RegionEndpoints::for_k8s_region("us", "us-central1", "scheduler-us-central1"),
                RegionEndpoints::for_k8s_region("us", "us-west1", "scheduler-us-west1"),
            ],
            eu_regions: vec![
                RegionEndpoints::for_k8s_region("eu", "europe-west1", "scheduler-eu-west1"),
                RegionEndpoints::for_k8s_region("eu", "europe-east1", "scheduler-eu-east1"),
            ],
        }
    }

    /// Returns all 5 regions (3 US + 2 EU).
    pub fn all_regions(&self) -> Vec<&RegionEndpoints> {
        self.us_regions
            .iter()
            .chain(self.eu_regions.iter())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn k8s_default_topology_has_two_jurisdictions_and_five_isolated_regions() {
        let topo = SovereignTopology::k8s_default(
            "http://envoy-geo-lb.geo-edge.svc.cluster.local:8088".to_string(),
        );
        assert_eq!(topo.us_regions.len(), 3);
        assert_eq!(topo.eu_regions.len(), 2);
        assert_eq!(topo.all_regions().len(), 5);
        assert!(topo.us_regions.iter().all(|r| r.jurisdiction == "us"));
        assert!(topo.eu_regions.iter().all(|r| r.jurisdiction == "eu"));
        assert!(topo.us_regions[0]
            .envoy_shard_router_url
            .contains("envoy-shard-router.scheduler-us-east1"));
        assert!(topo.eu_regions[0]
            .envoy_shard_router_url
            .contains("envoy-shard-router.scheduler-eu-west1"));
    }
}
