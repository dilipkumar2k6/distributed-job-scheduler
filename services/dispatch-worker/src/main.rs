//! Binary entrypoint for `dispatch-worker`.
//!
//! Bootstraps structured tracing, Prometheus metrics, dynamic etcd policy polling,
//! Redis lease coordination, Kafka dispatch producer, isolation controls, and the
//! KIP-392 rack-aware Kafka `StreamConsumer` event loop.

use anyhow::Result;
use clap::Parser;
use common_types::PriorityTier;
use config_kit::DynamicConfigStore;
use dispatch_worker::dispatch_loop::run_dispatch_loop;
use dispatch_worker::execution::adapters::AdapterRegistry;
use dispatch_worker::execution::claim_check::PayloadResolver;
use dispatch_worker::execution::lease_reaper::LeaseReaper;
use dispatch_worker::execution::task_executor::TaskExecutor;
use dispatch_worker::isolation::circuit_breaker::TenantCircuitBreaker;
use dispatch_worker::isolation::tenant_semaphore::TenantSemaphoreManager;
use kafka_kit::producer::KafkaDispatchProducer;
use redis_kit::RedisLeaseStore;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use telemetry_kit::{init_tracing, serve_metrics, WorkerMetrics};
use tokio_util::sync::CancellationToken;
use tracing::info;

#[derive(Parser, Debug)]
#[command(name = "dispatch-worker", about = "Worker-Tier Kafka Dispatch Consumer")]
struct Args {
    #[arg(long, env = "WORKER_TIER", default_value = "tier0")]
    tier: PriorityTier,

    #[arg(long, env = "KAFKA_BROKERS", default_value = "localhost:9092")]
    kafka_brokers: String,

    #[arg(long, env = "REDIS_URL", default_value = "redis://127.0.0.1:6379")]
    redis_url: String,

    #[arg(long, env = "NODE_ZONE", default_value = "us-central1-a")]
    availability_zone: String,

    #[arg(long, env = "NODE_ZONE_FILE")]
    availability_zone_file: Option<String>,

    #[arg(long, env = "WORKER_ID", default_value = "dispatch-worker-local")]
    worker_id: String,

    #[arg(long, env = "S3_GATEWAY_URL", default_value = "http://minio:9000")]
    s3_gateway_url: String,

    #[arg(long, env = "ETCD_POLICY_URL")]
    etcd_policy_url: Option<String>,

    #[arg(long, env = "SANDBOX_GATEWAY_URL")]
    sandbox_gateway_url: Option<String>,

    #[arg(long, env = "INGRESS_RESUBMIT_URL")]
    ingress_resubmit_url: Option<String>,

    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9091")]
    metrics_addr: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();
    // Prefer the Downward API / init-container zone file over the static env fallback
    // so KIP-392 `client.rack` always reflects the node's actual cloud availability zone,
    // keeping Kafka fetches local to the same AZ and avoiding cross-AZ transfer costs.
    let availability_zone = args
        .availability_zone_file
        .as_deref()
        .and_then(|path| std::fs::read_to_string(path).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| args.availability_zone.clone());
    // Load tier-specific defaults (in-flight caps, poll timeouts, drain grace period).
    let profile = args.tier.defaults();

    info!(
        tier = %args.tier,
        az = %availability_zone,
        worker_id = %args.worker_id,
        max_inflight_worker = profile.max_inflight_per_worker,
        default_tenant_cap = profile.default_max_inflight_per_tenant,
        "starting dispatch-worker"
    );

    // Expose Prometheus metrics asynchronously so scraping never blocks task dispatch.
    let metrics = Arc::new(WorkerMetrics::new()?);
    let metrics_server = metrics.clone();
    tokio::spawn(async move {
        let _ = serve_metrics(args.metrics_addr, metrics_server).await;
    });

    // Dynamic policy store holds per-tenant concurrency overrides and dedicated-partition
    // mappings; when an etcd URL is provided, poll every 5s for zero-downtime hot updates.
    let config_store = DynamicConfigStore::new(
        profile.default_max_inflight_per_tenant,
        profile.max_inflight_per_worker,
    );
    if let Some(url) = args.etcd_policy_url {
        config_store
            .clone()
            .spawn_etcd_poller(url, Duration::from_secs(5));
    }

    // Wire up shared runtime dependencies: Redis lease/fencing store, Kafka producer for
    // `.deferred`/DLQ/lifecycle topics, bounded LRU claim-check resolver, and adapters.
    let lease_store = Arc::new(RedisLeaseStore::connect(&args.redis_url).await?);
    let producer = Arc::new(KafkaDispatchProducer::new(&args.kafka_brokers)?);
    let payload_resolver = PayloadResolver::new(args.s3_gateway_url, 1_024);
    let adapter = Arc::new(AdapterRegistry::new(
        producer.clone(),
        args.sandbox_gateway_url,
    ));
    let circuit_breaker = TenantCircuitBreaker::new();
    let semaphores = TenantSemaphoreManager::new(
        profile.max_inflight_per_worker,
        config_store.clone(),
    );

    let lease_reaper = LeaseReaper::new(
        args.tier,
        args.worker_id.clone(),
        availability_zone.clone(),
        lease_store.clone(),
        producer.clone(),
        metrics.clone(),
    );

    let executor = TaskExecutor::new(
        args.worker_id,
        availability_zone.clone(),
        args.tier,
        lease_store,
        producer,
        payload_resolver,
        adapter,
        circuit_breaker.clone(),
        metrics.clone(),
        args.ingress_resubmit_url,
    )
    .with_lease_reaper(lease_reaper.clone());

    // Propagate SIGINT/SIGTERM via a shared CancellationToken so the dispatch loop and
    // lease reaper can pause partitions, drain in-flight tasks, and exit cleanly.
    let shutdown = CancellationToken::new();
    let sig_cancel = shutdown.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        sig_cancel.cancel();
    });
    lease_reaper.spawn_loop(shutdown.clone());

    run_dispatch_loop(
        args.tier,
        &args.kafka_brokers,
        &availability_zone,
        config_store,
        semaphores,
        circuit_breaker,
        executor,
        metrics,
        shutdown,
    )
    .await
}
