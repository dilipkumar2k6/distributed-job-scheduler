# Planet-Scale Distributed Job Scheduler

A multi-AZ, multi-region **Distributed Job Scheduler** written in Rust and deployed on Kubernetes. Designed for **10B+ jobs/day**, **1.5M peak QPS**, sub-20ms Tier 0 precision, **4-band temporal routing**, **hard US/EU data sovereignty**, and **zero-duplicate execution**.

> Looking for the full system design & trade-off analysis? Read [docs/Planet_Scale_Distributed_Job_Scheduler.md](docs/Planet_Scale_Distributed_Job_Scheduler.md).

---

## Architecture at a Glance

![Planet-Scale Distributed Job Scheduler — Architecture at a Glance](docs/assets/architecture_at_a_glance.png)

### Microservices (`services/`)

| Service | Local Port | Metrics | What It Does |
| :--- | :---: | :---: | :--- |
| **`control-plane`** | `:8090` | `:9097` | Web Dashboard UI, job explorer, DLQ triage/replay, and multi-window SLO burn-rate engine. |
| **`ingress-service`** | `:8080` | `:9095` | 4-band job submission, priority clamping, `> 2KB` S3 Claim-Check, `HTTP 451` sovereignty fence, and 4-phase cancellation. |
| **`scheduler-coordinator`** | `:50052` / `:18000` | `:9094` | 3-AZ `etcd` Raft leader election, Paxos LWT `shard_leases`, `1.5s` failover, and Envoy Delta-xDS server (`:18000`). |
| **`scheduler-node`** | `:50051` | `:9093` | 64-byte cache-aligned Hierarchical Timing Wheel (`10ms`/`1s`/`1m`), Band 4 loader, `< 2s` crash recovery, WFQ shaper, and `1.5s` watchdog. |
| **`dispatch-worker`** | — | `:9091` | Rack-aware Kafka consumer, anti-OOM pause/resume, per-tenant semaphore & circuit breaker, Redis Lua fencing, and HTTP/gRPC execution. |
| **`deferred-forwarder`** | — | `:9092` | Enforces `.deferred` backoff delays and breaks infinite retry loops (`max_defer_hops`) into DLQ. |
| **`recurring-engine`** | `:8082` | `:9096` | 5-field cron & interval engine, `UUIDv5` idempotent projection, `Skip`/`Replace`/`Queue` overlap policies, and self-healing reconciliation. |

---

## Quick Start (30 Seconds)

**Prerequisites:** [Docker](https://orbstack.dev/) (or Docker Desktop). *No local Rust toolchain required.*

### 1. Run the Full Stack Locally

```bash
docker compose up -d --build
```

Open the interactive Control Plane Web UI: **http://localhost:8090/**

### 2. Run All Unit & End-to-End Tests

```bash
docker build --target test --progress=plain .
```

This compiles all 14 workspace packages and runs every unit test plus all **11 full-system E2E suites** (4-band routing, Claim-Check, 4-phase cancellation, recurring cron & self-healing, DLQ replay, chaos failover, WFQ fairness, HLC clock skew, and US/EU data sovereignty).

---

## Try It in the Web UI (`http://localhost:8090/`)

Once `docker compose up -d` is running, test every workflow directly from the dashboard:

1. **Submit a Job & Test Deduplication** *(Tab 1 — Submit Job)*
   - Click **Submit Job** with delay `0s` (Band 1 Immediate) → inspect the returned `job_id`, `band`, and `virtual_shard_id`.
   - Click **Submit Job** again with the same `Idempotency Key` → confirm `deduplicated: true`.
   - Click **Generate New Idempotency Key**, set delay to `60s` (Band 3), and submit again.
2. **Inspect Progress & Cancel a Job** *(Tab 2 — Job Explorer & Cancel)*
   - View live job states and click **Cancel (4-Phase)** on any active job to watch its badge switch to `CANCELLED`.
3. **Create & Pause a Cron Schedule** *(Tab 3 — Recurring & Cron)*
   - Create a schedule (`every:30s` or `*/5 * * * *`) → confirm `Runs Projected = 1`, then test **Pause** and **Resume**.
4. **Triage & Replay DLQ Failures** *(Tab 4 — DLQ Triage & Replay)*
   - Click **Simulate Poison-Pill DLQ Entry**, watch the **SLO Health** card react, then click **Replay** to re-enqueue it.
5. **Inspect SLOs & Shard Topology** *(Tab 5 — Cluster & SLOs)*
   - Inspect live multi-window SRE error-budget burn rates and the Envoy Delta-xDS shard routing snapshot.

To stop the local stack: `docker compose down`.

---

## Repository Layout

```text
├── Cargo.toml           # 14-package Rust workspace
├── Dockerfile           # Multi-stage build (test runner + 8 slim runtime images)
├── docker-compose.yml   # One-command local dev stack
├── proto/scheduler/v1/  # Versioned gRPC & wire contracts (jobs, envelope, stage, coordinator, lifecycle)
├── libs/                # 6 shared libraries (common-types, kafka-kit, redis-kit, scylla-kit, config-kit, telemetry-kit)
├── services/            # 7 Rust microservices + unit & multi-stage E2E tests
├── tools/job-gen/       # Synthetic load & burst generator CLI
├── deploy/k8s/          # Kubernetes manifests (3-AZ infra, services, HPAs, Geo-LB, 5-region environments)
└── docs/                # Canonical system design, microservice specs & architecture diagrams (assets/)
```

---

## Local Kubernetes Deployment (`kind` — 5-Region Data Sovereignty)

For full multi-region sovereign Kubernetes testing, install `kind`, `kubectl`, and `jq` (`brew install kind kubectl jq`).

Hard jurisdictional boundaries:
- **US Sovereign Pool**: `us-east1` → `us-central1` → `us-west1` *(never fails over to EU)*
- **EU Sovereign Pool**: `europe-west1` → `europe-east1` *(never fails over to US / strict GDPR)*
- Cross-border requests are rejected at ingress with **`HTTP 451 Unavailable For Legal Reasons`**.

```bash
# 1. Create the 5-region sovereign kind cluster
kind create cluster --config deploy/k8s/kind-5region-sovereign-cluster.yaml
kubectl get nodes -L topology.kubernetes.io/jurisdiction,topology.kubernetes.io/region

# 2. Build & load all 7 microservice images into kind
for svc in dispatch-worker deferred-forwarder scheduler-coordinator scheduler-node ingress-service recurring-engine control-plane; do
  docker build --target "$svc" -t "${svc}:local" .
  kind load docker-image "${svc}:local" --name scheduler-sovereign-5region
done

# 3. Deploy all 5 regions (full infra + services each) & Sovereign Envoy Geo-LB
for env in local-region-us-east local-region-us-central local-region-us-west local-region-eu-west local-region-eu-east; do
  kubectl apply -k "deploy/k8s/environments/${env}"
done
kubectl apply -k deploy/k8s/geo-lb

# 4. Forward Envoy Geo-LB (:8088 / :9901) & test sovereign routing
kubectl port-forward -n geo-edge svc/envoy-geo-lb 8088:8088 9901:9901 &
curl -i -H "x-client-jurisdiction: us" http://localhost:8088/api/v1/analytics/summary
curl -i -H "x-client-jurisdiction: eu" http://localhost:8088/api/v1/analytics/summary
```

**Teardown:** `kind delete cluster --name scheduler-sovereign-5region`.

---

## Autoscaling (`autoscaling/v2` HPA & KEDA)

Every regional deployment includes **10 HPAs** (plus **1 HPA** on `envoy-geo-lb`). See [docs/HPA_AUTOSCALING_GUIDE.md](docs/HPA_AUTOSCALING_GUIDE.md) for details.

| Service | Replicas (Min → Max) | Primary Signal | Key Guardrail |
| :--- | :---: | :--- | :--- |
| **`envoy-geo-lb`** | `2 → 12` | CPU `60%` | Fast scale-up (`100%/60s`) |
| **`ingress-service`** | `3 → 30` | CPU `60%`, RAM `75%` | Fast scale-up (`100%/60s`) |
| **`scheduler-node`** | `3 → 30` | CPU `65%`, RAM `75%` | Slow scale-down (`10%/120s`) to limit shard churn |
| **`dispatch-worker`** *(Tier 0/1/2)* | `max <= P` | CPU/RAM or Kafka lag (KEDA) | Capped at partition count `P`; Tier 0 keeps `N+1` headroom |
| **`deferred-forwarder`** *(Tier 0/1/2)* | `max <= P` | CPU/RAM | Scales independently during downstream outage storms |
| **`recurring-engine`** | `3 → 12` | CPU `65%` | Capped at `jobs.recurring.project` partitions (`P=12`) |
| **`control-plane`** | `3 → 15` | CPU `65%` | Decoupled read-path scaling |

> **Fixed-replica tiers (no HPA):** `scheduler-coordinator` (3-AZ Raft quorum per shard range) and stateful clusters (`kafka-realtime`, `kafka-bulk`, 3 Redis Clusters, `etcd`, 3-AZ `scylla`, HA `prometheus`).

---

## Design Documentation (`docs/`)

| Document | Topic |
| :--- | :--- |
| [Planet_Scale_Distributed_Job_Scheduler.md](docs/Planet_Scale_Distributed_Job_Scheduler.md) | Canonical end-to-end architecture, 4-band routing, multi-AZ/multi-region topology, SLOs & FMEA |
| [INGRESS_BATCH_SUBMIT_DESIGN.md](docs/INGRESS_BATCH_SUBMIT_DESIGN.md) | `BatchSubmitJobs` 4-band ingress, tier clamping, edge dedup & `> 2KB` Claim-Check |
| [SCHEDULER_COORDINATOR_DESIGN.md](docs/SCHEDULER_COORDINATOR_DESIGN.md) | 3-AZ etcd Raft leader election, Paxos LWT `shard_leases` & Envoy Delta-xDS |
| [SCHEDULER_NODE_DESIGN.md](docs/SCHEDULER_NODE_DESIGN.md) | 64-byte Hierarchical Timing Wheels, Band 4 frontier loader & `< 2s` crash recovery |
| [KAFKA_DISPATCH_CONSUMER_DESIGN.md](docs/KAFKA_DISPATCH_CONSUMER_DESIGN.md) | Rack-aware Kafka workers, anti-OOM hysteresis, Redis Lua fencing, `.deferred` & DLQ |
| [RECURRING_CRON_ENGINE_DESIGN.md](docs/RECURRING_CRON_ENGINE_DESIGN.md) | Cron/interval projection, DST handling, overlap/misfire policies & `UUIDv5` dedup |
| [JOB_CANCELLATION_PROTOCOL_DESIGN.md](docs/JOB_CANCELLATION_PROTOCOL_DESIGN.md) | 4-Phase Distributed Job Cancellation Protocol (zero ghost dispatches) |
| [CONTROL_PLANE_DASHBOARD_DESIGN.md](docs/CONTROL_PLANE_DASHBOARD_DESIGN.md) | Decoupled `jobs.events.lifecycle` read path & 7-module operational console |
| [OBSERVABILITY_SLOS_RUNBOOKS_DESIGN.md](docs/OBSERVABILITY_SLOS_RUNBOOKS_DESIGN.md) | Multi-AZ HA Prometheus, OpenTelemetry, multi-window SRE burn-rate alerts & runbooks |
| [HPA_AUTOSCALING_GUIDE.md](docs/HPA_AUTOSCALING_GUIDE.md) | Kubernetes `autoscaling/v2` HPA & KEDA lag-based scaling guide |
| [SCYLLADB_ARCHITECTURE.md](docs/SCYLLADB_ARCHITECTURE.md) | Multi-jurisdiction, 5-region & 3-AZ ScyllaDB `2026.2` 3-plane architecture, read/write paths & AZ failover |
| [KAFKA_ARCHITECTURE.md](docs/KAFKA_ARCHITECTURE.md) | Multi-jurisdiction, 5-region & 3-AZ Kafka KRaft 3-plane architecture (`kafka-realtime` + `kafka-bulk`), KIP-392 reads & AZ failover |
| [REDIS_ARCHITECTURE.md](docs/REDIS_ARCHITECTURE.md) | Multi-jurisdiction, 5-region & 3-AZ Redis Cluster 3-plane architecture (3 isolated 6-node clusters), Lua fencing & `< 1s` failover |
| [KAFKA_PULL_VS_CLOUD_TASKS_PUSH_ARCHITECTURE.md](docs/KAFKA_PULL_VS_CLOUD_TASKS_PUSH_ARCHITECTURE.md) | Architectural & unit-economics comparison: Pull Kafka vs. Push Cloud Tasks |
