# Observability, SLIs/SLOs & Multi-Zone Operational Runbooks (`services/canary-prober` + `deploy/k8s/observability/`) — Technical Implementation Specification

> **Canonical Architecture Reference**: `Planet_Scale_Distributed_Job_Scheduler` ([README.md](README.md) Sections 17.1–17.4).
> **Status**: Ready for Review & Sign-Off Prior to Implementation.

---

## 1. Multi-Zone Sovereign Telemetry Architecture

Observability never shares a single-AZ failure domain with the scheduler and never leaks PII across sovereign regional borders (`us-central1`, `europe-west3`):

```text
AZ-a / AZ-b / AZ-c (Per-AZ Local Collection — Zero Cross-AZ Scrape Egress)
├── Prometheus Active-Active StatefulSet (replicas: 3, 1/AZ, external_labels.prometheus_replica)
│     ├──► Alertmanager 3-AZ Gossip Cluster (deduplicates identical alerts across 3 replicas)
│     └──► Regional Metrics Backend (Managed Prometheus / Thanos / VictoriaMetrics — deduplicates on replica)
├── OpenTelemetry Collector DaemonSet (1/node, W3C traceparent/tracestate)
│     └──► Regional Trace & Log Store (Cloud Trace / Regional Tempo + ClickHouse)
└── services/canary-prober (3-AZ Daemon/Deployment, 10s synthetic tasks across all 4 Bands)
```

---

## 2. Zone-Aware SLIs, SLOs & Concrete PromQL Alert Rules

Every metric carries `{region, az, band, tier, tenant_id}` labels. Alerting rules live in `deploy/k8s/observability/prometheus-rules.yaml`:

| # | SLI / Metric | SLO / Threshold | Severity | Concrete PromQL Rule |
| :--- | :--- | :--- | :--- | :--- |
| **1** | **Scheduling Precision Drift** (`scheduler_dispatch_drift_ms`) | Tier 0 $P99 \le 20\text{ms}$; Tier 1 $P99 \le 200\text{ms}$ | **P0 Page** (`for: 2m`) | `histogram_quantile(0.99, sum by (az, le) (rate(scheduler_dispatch_drift_ms_bucket{tier="tier0"}[1m]))) > 20` |
| **2** | **Kafka ISR Shrinkage** (`kafka_under_replicated_partitions`) | `ISR == 3` steady; `ISR < 2` = write stall risk | **P0 Page** | `min by (topic, partition) (kafka_topic_partition_in_sync_replica) < 2` |
| **3** | **ScyllaDB `LOCAL_QUORUM` & xDS Lag** (`smartlb_xds_sync_lag_ms`) | ScyllaDB `W=2 < 5ms`; xDS delta `< 100ms` | **P0 Page** | `histogram_quantile(0.99, rate(smartlb_xds_sync_lag_ms_bucket[1m])) > 100` |
| **4** | **Zonal Dispatch Lag & Rack Fallback** (`kafka_consumer_lag`) | Tier 0 lag `< 100ms`; `client.rack` local fetch `> 99%` | **P1 Warn** | `max by (az) (kafka_consumergroup_lag{group="worker-dispatch-tier0"}) > 5000` |
| **5** | **Lease Expiry & Fencing Rejections** (`lease_fencing_rejections_total`) | Near-zero steady state; single-AZ spike = zonal GC/net fault | **P1 Warn** | `sum by (az) (rate(lease_fencing_rejections_total[5m])) > 5` |

---

## 3. Distributed Tracing (`W3C traceparent` Propagation)

`crates/telemetry-kit` wires `tracing-opentelemetry` across every microservice hop:
* **Mandatory Span Attributes**: `cloud.region`, `ingress.az`, `scheduler.az`, `worker.az`, `kafka.client_rack`, `tenant.id`, `job.id`, `job.band`, `job.priority`, `scheduler.shard_id`, `scheduler.fencing_token`, `execution.duration_ms`.
* **Tail-Based Sampling (OTel Collector)**: Samples `1%` of healthy `200 OK` traces at 1.5M QPS, but retains **`100%` of error traces, `DEAD_LETTERED` jobs, fencing rejections, and Tier 0 drift `> 20ms` traces**.

---

## 4. Per-AZ Synthetic Canary Prober (`services/canary-prober`)

A lightweight Rust service deployed `1 pod/AZ` (`replicas: 3`, `topologySpreadConstraints`) that submits synthetic canary jobs every **`10s`** across **all 4 Bands** targeting its own local HTTP/2 echo callback:
* Measures true end-to-end wall-clock drift (`actual_callback_ms - scheduled_epoch_ms`) per `(az, band, tier)`.
* Exports `canary_e2e_success_ratio{az, band}` and `canary_e2e_drift_ms{az, band}`—immediately catching silent zonal blackholes or grey failures before real tenants notice.

---

## 5. Executable Multi-Zone Incident Runbooks (`deploy/runbooks/`)

1. **AZ Blackhole (`Zone 1 Dark`)**: Verify NLB drained AZ-a (`< 500ms`), Kafka `ISR=2`, Redis Cluster `cluster_state:ok`, Coordinator `2/3` quorum; do **not** manually intervene unless recovery exceeds `10s`.
2. **Noisy Tenant Flood**: Confirm `tenant_deflections_total` rising for offending tenant while Tier 0 P99 stays `< 20ms`; optionally lower tenant cap live in `etcd` (`/scheduler/policies/tenants/<id>/max_inflight`) or promote to `DEDICATED` partition.
3. **xDS / Coordinator Split-Brain**: Check `coordinator_is_leader` (must be `1` per group), `smartlb_xds_sync_lag_ms`, and `scheduler_stale_fencing_rejections_total`; bounce stale Envoy pod if `NACK` sticks.

---

## 6. Monorepo Blueprint & Verification

```text
services/canary-prober/          # Rust: 10s per-AZ 4-band synthetic prober + callback verifier
deploy/k8s/observability/
├── prometheus-rules.yaml        # All 5 core SLI PromQL alert rules + burn-rate alerts
├── alertmanager.yaml            # 3-AZ gossip mesh Alertmanager StatefulSet
├── otel-collector.yaml          # Per-node DaemonSet with tail-based sampling
└── grafana-dashboards/          # JSON dashboards (Regional SLOs, Worker Isolation, HTW & Coordinator)
```

* **Verification**: `promtool check rules deploy/k8s/observability/prometheus-rules.yaml`, unit tests for `canary-prober` drift math, and `kind` chaos drill verifying `Alertmanager` fires exactly 1 deduplicated alert when `Tier 0` mock target latency is injected above `20ms`.
