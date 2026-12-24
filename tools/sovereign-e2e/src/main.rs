//! Live 5-Region (3 US + 2 EU) Sovereign End-to-End Test Runner.
//!
//! Executes functional & storage-hop E2E suites against a real deployed 5-region K8s cluster
//! (Envoy Geo-LB + Regional Envoy v3 Shard-Routers + ScyllaDB 2026.2 + Redis 7.4 + Dual Kafka + MinIO).

mod suites;
mod topology;

use anyhow::Result;
use clap::Parser;
use suites::{
    e2e_1_five_region_health_and_sovereignty, e2e_2_envoy_v3_xds_shard_router,
    e2e_3_four_band_storage_hops_claim_check_security_and_dedup, e2e_4_four_phase_cancellation,
    e2e_5_recurring_engine_uuidv5_and_persistence,
    e2e_6_control_plane_apis_and_regional_isolation, e2e_7_sovereign_regional_failover_check,
    E2eContext,
};
use topology::SovereignTopology;
use tracing::info;

#[derive(Parser, Debug)]
#[command(name = "sovereign-e2e")]
struct Args {
    /// Sovereign Envoy Geo-LB base URL.
    #[arg(
        long,
        env = "GEO_LB_URL",
        default_value = "http://envoy-geo-lb.geo-edge.svc.cluster.local:8088"
    )]
    geo_lb_url: String,

    /// Optional comma-separated suite filter (e.g. `e2e1,e2e2`). Empty runs all suites.
    #[arg(long, env = "E2E_SUITES", default_value = "")]
    suites: String,

    /// Also run sovereign failover probes (intended to be paired with regional pod scale-down).
    #[arg(long, env = "E2E_CHAOS", default_value_t = false)]
    chaos: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let topo = SovereignTopology::k8s_default(args.geo_lb_url);
    let ctx = E2eContext::new(topo)?;

    let filter: Vec<String> = args
        .suites
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_lowercase)
        .collect();
    let should_run = |id: &str| filter.is_empty() || filter.iter().any(|f| f == id);

    if should_run("e2e1") {
        e2e_1_five_region_health_and_sovereignty(&ctx).await?;
    }
    if should_run("e2e2") {
        e2e_2_envoy_v3_xds_shard_router(&ctx).await?;
    }
    if should_run("e2e3") {
        e2e_3_four_band_storage_hops_claim_check_security_and_dedup(&ctx).await?;
    }
    if should_run("e2e4") {
        e2e_4_four_phase_cancellation(&ctx).await?;
    }
    if should_run("e2e5") {
        e2e_5_recurring_engine_uuidv5_and_persistence(&ctx).await?;
    }
    if should_run("e2e6") {
        e2e_6_control_plane_apis_and_regional_isolation(&ctx).await?;
    }
    if args.chaos || should_run("e2e7") && !filter.is_empty() {
        e2e_7_sovereign_regional_failover_check(&ctx, "us", "US").await?;
        e2e_7_sovereign_regional_failover_check(&ctx, "eu", "EU").await?;
    }

    info!("ALL LIVE 5-REGION SOVEREIGN E2E SUITES PASSED!");
    Ok(())
}
