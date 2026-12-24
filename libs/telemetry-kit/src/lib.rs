//! Observability primitives for worker and scheduler pods:
//! canonical Prometheus metrics, structured JSON `tracing` setup, and the
//! lightweight Axum HTTP server exposing `/metrics`, `/healthz`, and `/readyz`.

use axum::{routing::get, Router};
use prometheus::{
    Encoder, GaugeVec, HistogramOpts, HistogramVec, IntCounterVec, IntGaugeVec, Opts, Registry,
    TextEncoder,
};
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::info;

/// All canonical Worker-Tier Prometheus metrics aligned with Section 17 & Design Section 8.
#[derive(Clone)]
pub struct WorkerMetrics {
    pub registry: Registry,
    pub dispatch_e2e_latency_ms: HistogramVec,
    pub worker_inflight_tasks: IntGaugeVec,
    pub worker_ram_utilization_ratio: GaugeVec,
    pub worker_paused_partitions: IntGaugeVec,
    pub tenant_deflections_total: IntCounterVec,
    pub redis_preflight_outcome_total: IntCounterVec,
    pub lease_fencing_rejections_total: IntCounterVec,
    pub dlq_routed_total: IntCounterVec,
    pub deferred_forwarded_total: IntCounterVec,
}

impl WorkerMetrics {
    /// Registers all canonical worker-tier Prometheus metrics into a dedicated [`Registry`].
    pub fn new() -> anyhow::Result<Self> {
        // Use an isolated per-instance Registry rather than the global default registry
        // so parallel unit tests can construct independent `WorkerMetrics` without collisions.
        let registry = Registry::new();

        // Core dispatch latency and pod resource/concurrency gauges.
        let dispatch_e2e_latency_ms = HistogramVec::new(
            HistogramOpts::new(
                "dispatch_e2e_latency_ms",
                "End-to-end dispatch delay (Now() - scheduled_epoch_ms) in milliseconds",
            )
            .buckets(vec![
                1.0, 2.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 500.0, 1000.0, 5000.0,
            ]),
            &["tier", "az"],
        )?;

        let worker_inflight_tasks = IntGaugeVec::new(
            Opts::new(
                "worker_inflight_tasks",
                "Current concurrent in-flight tasks on this worker pod",
            ),
            &["tier", "az"],
        )?;

        let worker_ram_utilization_ratio = GaugeVec::new(
            Opts::new(
                "worker_ram_utilization_ratio",
                "Current pod RSS / cgroup memory limit ratio (0.0 - 1.0)",
            ),
            &["tier", "az"],
        )?;

        // Backpressure, noisy-tenant deflection, and Redis lease/fencing counters.
        let worker_paused_partitions = IntGaugeVec::new(
            Opts::new(
                "worker_paused_partitions",
                "Number of currently paused Kafka partitions by reason",
            ),
            &["tier", "reason"],
        )?;

        let tenant_deflections_total = IntCounterVec::new(
            Opts::new(
                "tenant_deflections_total",
                "Total shared-partition tasks deflected to .deferred (feeds noisy-tenant quarantine)",
            ),
            &["tier", "tenant_id", "reason"],
        )?;

        let redis_preflight_outcome_total = IntCounterVec::new(
            Opts::new(
                "redis_preflight_outcome_total",
                "Pre-flight Redis barrier outcomes (acquired|cancelled|duplicate|contention)",
            ),
            &["tier", "outcome"],
        )?;

        let lease_fencing_rejections_total = IntCounterVec::new(
            Opts::new(
                "lease_fencing_rejections_total",
                "Stale zombie-worker fencing rejections during heartbeat or terminal finalization",
            ),
            &["tier"],
        )?;

        // DLQ poison-pill routing and deferred-forwarder re-enqueue counters.
        let dlq_routed_total = IntCounterVec::new(
            Opts::new(
                "dlq_routed_total",
                "Total poison-pill or max-retry tasks routed to jobs.dlq.<tier>",
            ),
            &["tier", "tenant_id", "error_fingerprint"],
        )?;

        let deferred_forwarded_total = IntCounterVec::new(
            Opts::new(
                "deferred_forwarded_total",
                "Total matured deferred tasks re-enqueued to active jobs.dispatch.<tier>",
            ),
            &["tier", "outcome"],
        )?;

        // Register every collector with the isolated registry so `/metrics` exposes them together.
        registry.register(Box::new(dispatch_e2e_latency_ms.clone()))?;
        registry.register(Box::new(worker_inflight_tasks.clone()))?;
        registry.register(Box::new(worker_ram_utilization_ratio.clone()))?;
        registry.register(Box::new(worker_paused_partitions.clone()))?;
        registry.register(Box::new(tenant_deflections_total.clone()))?;
        registry.register(Box::new(redis_preflight_outcome_total.clone()))?;
        registry.register(Box::new(lease_fencing_rejections_total.clone()))?;
        registry.register(Box::new(dlq_routed_total.clone()))?;
        registry.register(Box::new(deferred_forwarded_total.clone()))?;

        Ok(Self {
            registry,
            dispatch_e2e_latency_ms,
            worker_inflight_tasks,
            worker_ram_utilization_ratio,
            worker_paused_partitions,
            tenant_deflections_total,
            redis_preflight_outcome_total,
            lease_fencing_rejections_total,
            dlq_routed_total,
            deferred_forwarded_total,
        })
    }

    /// Encodes all registered metrics into Prometheus text exposition format (`0.0.4`).
    pub fn render_prometheus_text(&self) -> String {
        // Gather all registered metric families and serialize into Prometheus 0.0.4 text format.
        let metric_families = self.registry.gather();
        let encoder = TextEncoder::new();
        let mut buf = Vec::new();
        let _ = encoder.encode(&metric_families, &mut buf);
        String::from_utf8(buf).unwrap_or_default()
    }
}

/// Initializes structured JSON logging controlled by `RUST_LOG` (defaulting to `info`).
pub fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    // `try_init()` safely no-ops if a global subscriber was already installed (e.g., in tests).
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .json()
        .try_init();
}

/// Spawns lightweight `/metrics` and `/healthz` HTTP server for Prometheus & K8s probes.
pub async fn serve_metrics(addr: SocketAddr, metrics: Arc<WorkerMetrics>) -> anyhow::Result<()> {
    // Wire K8s liveness/readiness probes alongside the Prometheus `/metrics` scrape endpoint.
    let m = metrics.clone();
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(|| async { "ready" }))
        .route("/metrics", get(move || async move { m.render_prometheus_text() }));

    // Bind the TCP listener and serve telemetry requests until process shutdown.
    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!(%addr, "telemetry HTTP server listening (/metrics, /healthz)");
    axum::serve(listener, app).await?;
    Ok(())
}
