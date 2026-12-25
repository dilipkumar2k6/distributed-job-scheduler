# Planet-Scale Distributed Job Scheduler

A multi-AZ, multi-region **Distributed Job Scheduler** written in Rust and deployed on Kubernetes. Designed for **10B+ jobs/day**, **1.5M peak QPS**, sub-20ms Tier 0 precision, **4-band temporal routing**, **hard US/EU data sovereignty**, and **zero-duplicate execution**.

> Looking for the full system design & trade-off analysis? Read [docs/Planet_Scale_Distributed_Job_Scheduler.md](docs/Planet_Scale_Distributed_Job_Scheduler.md).

---

## Architecture at a Glance

![Planet-Scale Distributed Job Scheduler — Architecture at a Glance](docs/assets/architecture_at_a_glance.png)

### Microservices (`services/`)

| Service | Local Port | Metrics | What It Does |
| :--- | :---: | :---: | :--- |
| **`ops-dashboard`** | `:8090` | `:9097` | Web Dashboard UI, job explorer, DLQ triage/replay, and multi-window SLO burn-rate engine. |
| **`ingress-service`** | `:50050` *(gRPC)* | `:9095` | 4-band job submission (`JobSchedulerService`), priority clamping, `> 2KB` S3 Claim-Check, sovereignty fence, and 4-phase cancellation. |
| **`scheduler-coordinator`** | `:50052` / `:18000` *(gRPC)* | `:9094` | 3-AZ `etcd` Raft leader election, Paxos LWT `shard_leases`, `1.5s` failover, and native Envoy v3 gRPC Delta-xDS server (`:18000`). |
| **`scheduler-node`** | `:50051` *(gRPC)* | `:9093` | 64-byte cache-aligned Hierarchical Timing Wheel (`10ms`/`1s`/`1m`), Band 4 loader, `< 2s` crash recovery, WFQ shaper, and `1.5s` watchdog. |
| **`dispatch-worker`** | — | `:9091` | Rack-aware Kafka consumer, anti-OOM pause/resume, per-tenant semaphore & circuit breaker, Redis Lua fencing, and HTTP/gRPC execution. |
| **`deferred-forwarder`** | — | `:9092` | Enforces `.deferred` backoff delays and breaks infinite retry loops (`max_defer_hops`) into DLQ. |
| **`ephemeral-staging-consumer`** | — | `:9098` | Stateless Band 2 (`1s < Δt <= 10s`) Kafka consumer (`jobs.staging.ephemeral` → Envoy Delta-xDS `StageTaskBatch`, zero ScyllaDB writes). |
| **`buffered-ingestion-consumer`** | — | `:9099` | Stateless Band 3/4 Kafka consumer (`jobs.ingress.buffered` → ScyllaDB `scheduled_jobs` + Band 3 Envoy Delta-xDS `StageTaskBatch`). |
| **`recurring-engine`** | `:50053` *(gRPC)* | `:9096` | 5-field cron & interval engine (`RecurringScheduleService`), server-side `UUIDv5` projection, `Skip`/`Replace`/`Queue` overlap policies, and self-healing reconciliation. |

---

## Quick Start (End-to-End Kubernetes)

**Prerequisites:** [Docker](https://orbstack.dev/) (or Docker Desktop), `kind`, `kubectl`, and `jq` (`brew install kind kubectl jq`). *No local Rust toolchain required.*

### 1. Run All Unit & In-Process Integration Tests

```bash
docker build --target test --progress=plain .
```

This compiles all **18 workspace packages** (including `libs/proto-gen` generated from `proto/`) and runs every unit test plus all **12 deterministic in-process integration suites** (`services/ops-dashboard/tests/in_process_integration_test.rs`: 4-band routing, Claim-Check, 4-phase cancellation, recurring cron & self-healing, DLQ replay, chaos failover, WFQ fairness, HLC clock skew, US/EU data sovereignty, and P0/P1 restart hydration).

### 2. Deploy the Full 5-Region Sovereign Kubernetes Cluster (`kind`)

See [Local Kubernetes Deployment (`kind` — 5-Region Data Sovereignty)](#local-kubernetes-deployment-kind--5-region-data-sovereignty) below to spin up all 5 regions (3 US + 2 EU), Envoy Geo-LB, regional Envoy v3 gRPC Delta-xDS Shard-Routers, ScyllaDB, Redis, Kafka, and MinIO, then run `make e2e-live` for full live-cluster verification.

---

## Try It in the Ops Dashboard Web UI (`http://localhost:8088/`)

Once the Kubernetes cluster is deployed and `envoy-geo-lb` is port-forwarded (`kubectl port-forward -n geo-edge svc/envoy-geo-lb 8088:8088 9901:9901`), open **http://localhost:8088/** (or port-forward any regional `ops-dashboard` on `:8090`) to test every workflow:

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

---

## Repository Layout

```text
├── Cargo.toml           # 16-package Rust workspace
├── Dockerfile           # Multi-stage build (test runner + 9 slim runtime images)
├── proto/               # Versioned gRPC contracts (`scheduler/v1/*.proto` + Envoy v3 Delta-xDS protos)
├── libs/                # 7 shared libraries (common-types, proto-gen, kafka-kit, redis-kit, scylla-kit, config-kit, telemetry-kit)
├── services/            # 7 Rust microservices + unit & in-process integration tests
├── tools/job-gen/       # Synthetic load & burst generator CLI
├── tools/sovereign-e2e/ # Live 5-region (3 US + 2 EU) Kubernetes Sovereign E2E test runner
├── deploy/k8s/          # Kubernetes manifests (3-AZ infra, services, Envoy shard-router, HPAs, Geo-LB, e2e-job.yaml)
└── docs/                # Canonical system design, microservice specs & architecture diagrams (assets/)
```

---

## Local Kubernetes Deployment (`kind` — 5-Region Data Sovereignty)

Hard jurisdictional boundaries:
- **US Sovereign Pool**: `us-east1` → `us-central1` → `us-west1` *(never fails over to EU)*
- **EU Sovereign Pool**: `europe-west1` → `europe-east1` *(never fails over to US / strict GDPR)*
- Cross-border requests are rejected at ingress (`Status::permission_denied` over gRPC / `HTTP 451` via `ops-dashboard`).

### System Requirements

Running all **5 sovereign regions simultaneously** (`16 kind nodes`: 1 control-plane + 15 AZ workers, with 3-AZ `etcd` Raft, 3-AZ Redis Clusters, ScyllaDB, dual Kafka, MinIO, Envoy Delta-xDS, and all 7 Rust services per region) requires:

| Resource | Minimum (with `local-dev-sizing`) | Recommended |
| :--- | :--- | :--- |
| **Container VM RAM** (OrbStack / Docker Desktop) | **12 GB** (~8–9 GB active RSS) | **16 GB+** (leaves headroom for parallel Docker builds) |
| **CPU** | **8 cores** | **12+ cores** (Apple Silicon / modern x86_64) |
| **Free Disk Space** | **25 GB** (Rust build cache + 16 node images + infra images) | **40 GB+** |
| **Container Runtime** | OrbStack (recommended on macOS) or Docker Desktop 4.30+ | OrbStack (macOS) / native Docker Engine (Linux) |
| **CLI Tools** | `docker`, `kind` ≥ 0.24, `kubectl` ≥ 1.30, `jq` | + `make` |

> **Tip**: If your laptop has < 12 GB RAM for Docker/OrbStack, deploy 1 US + 1 EU region (`local-region-us-east` and `local-region-eu-west`) instead of all 5 regions, or run `make test-docker` for the fast in-process suite.

### 0. Install Prerequisites (macOS / Homebrew)

```bash
brew install kind kubectl jq
```

*(Ensure Docker / OrbStack is running before continuing.)*

### 1. Create the 5-Region Sovereign `kind` Cluster

Raise `inotify` limits inside the Docker/OrbStack Linux VM (required for 16 concurrent `kind` nodes):

```bash
docker run --rm --privileged --pid=host alpine sysctl -w fs.inotify.max_user_instances=8192 fs.inotify.max_user_watches=524288
```

Then create the 16-node cluster (1 control-plane + 15 AZ worker nodes):

```bash
kind create cluster --config deploy/k8s/kind-5region-sovereign-cluster.yaml
kubectl config use-context kind-scheduler-sovereign-5region
kubectl get nodes -L scheduler.io/jurisdiction,topology.kubernetes.io/region
```

### 2. Build & Load All 9 Microservice Images into `kind`

```bash
for svc in dispatch-worker deferred-forwarder ephemeral-staging-consumer buffered-ingestion-consumer scheduler-coordinator scheduler-node ingress-service recurring-engine ops-dashboard; do
  docker build --target "$svc" -t "${svc}:local" .
  kind load docker-image "${svc}:local" --name scheduler-sovereign-5region
done
```

### 3. Deploy All 5 Regions & Sovereign Envoy Geo-LB

> **Laptop sizing note**: The 5 `local-region-*` overlays automatically include [`deploy/k8s/environments/local-dev-sizing/kustomization.yaml`](deploy/k8s/environments/local-dev-sizing/kustomization.yaml) so all 5 sovereign regions (including 3-AZ `etcd` Raft, 3-AZ Redis Clusters, ScyllaDB, dual Kafka, MinIO, Envoy Delta-xDS, and all 9 Rust services) fit inside a ~12 GB laptop VM while production base manifests under `deploy/k8s/infra/` and `deploy/k8s/services/` keep full 3-AZ production sizing.

```bash
for env in local-region-us-east local-region-us-central local-region-us-west local-region-eu-west local-region-eu-east; do
  kubectl apply -k "deploy/k8s/environments/${env}"
done
kubectl apply -k deploy/k8s/geo-lb
```

Wait until `envoy-geo-lb` and `ops-dashboard` pods are `Running`:

```bash
kubectl get pods -n geo-edge
kubectl get pods -n scheduler-us-east1
kubectl get pods -n scheduler-eu-west1
```

### 4. Open the Ops Dashboard & Test Sovereign Routing

Forward Envoy Geo-LB (`:8088` data plane / `:9901` admin):

```bash
kubectl port-forward -n geo-edge svc/envoy-geo-lb 8088:8088 9901:9901
```

In another terminal, test hard US vs. EU sovereign routing:

```bash
curl -i -H "x-client-jurisdiction: us" http://localhost:8088/api/v1/analytics/summary
curl -i -H "x-client-jurisdiction: eu" http://localhost:8088/api/v1/analytics/summary
```

To open the interactive **Ops Dashboard UI** in your browser for US and EU side-by-side:

```bash
# US (us-east1) -> http://localhost:8090
kubectl port-forward -n scheduler-us-east1 svc/ops-dashboard 8090:8090

# EU (europe-west1) -> http://localhost:8091
kubectl port-forward -n scheduler-eu-west1 svc/ops-dashboard 8091:8090
```

*(You can also open **http://localhost:8088** for the Envoy Geo-LB UI and **http://localhost:9901** for the Envoy Admin console.)*

### 5. Teardown & Free Local Resources

Destroy the 16-node `kind` cluster (immediately frees all ~8–9 GB RAM, CPU, and node containers):

```bash
kind delete cluster --name scheduler-sovereign-5region
# (or: make k8s-down)
```

*(Optional)* Also remove locally built `:local` images and Docker build cache to reclaim disk space:

```bash
docker rmi -f dispatch-worker:local deferred-forwarder:local ephemeral-staging-consumer:local \
  buffered-ingestion-consumer:local scheduler-coordinator:local scheduler-node:local \
  ingress-service:local recurring-engine:local ops-dashboard:local sovereign-e2e:local
docker builder prune -f
```

---

## Live 5-Region Sovereign E2E Suite (`tools/sovereign-e2e`)

Unlike the fast in-process integration suite (`make test-docker`), **`tools/sovereign-e2e`** runs against the **real 5-region Kubernetes cluster** (`3 US + 2 EU`, 15 AZs) with **zero `InMemoryTest*` doubles**. It executes inside the cluster as a Kubernetes `Job` ([deploy/k8s/e2e-job.yaml](deploy/k8s/e2e-job.yaml)) with direct DNS access to `envoy-geo-lb.geo-edge:8088` and every regional namespace (`scheduler-us-east1`, `scheduler-us-central1`, `scheduler-us-west1`, `scheduler-eu-west1`, `scheduler-eu-east1`).

### Run Against Your Live Cluster

```bash
# Build sovereign-e2e image, load into kind, run K8s Job, and stream test logs
make e2e-live
```

Optional CLI / env flags on `sovereign-e2e`:
- `--geo-lb-url <URL>` (`GEO_LB_URL`): override the Envoy Geo-LB endpoint.
- `--suites e2e1,e2e3` (`E2E_SUITES`): run a subset of suites (empty runs `e2e1`–`e2e6`).
- `--chaos` (`E2E_CHAOS=true`): also run `E2E-7` sovereign failover probes.

### Covered Use Cases (`E2E-1` – `E2E-7`)

| Suite | Use Cases & Real Storage Hops Verified |
| :--- | :--- |
| **`E2E-1`** *(5-Region Health & Sovereignty)* | Health-checks all **30 regional services** across 3 US + 2 EU regions (`ingress-service`, `scheduler-coordinator`, `scheduler-node`, `recurring-engine`, `ops-dashboard`, `envoy-shard-router`). Submits US & EU jobs via `envoy-geo-lb:8088`, asserts `x-sovereign-jurisdiction: US\|EU`, queries **real ScyllaDB** across all 5 regions to prove **zero cross-border data leakage**, and verifies direct cross-border calls fail closed with **`HTTP 451`**. |
| **`E2E-2`** *(Live Envoy v3 REST-xDS Shard-Router)* | Queries `scheduler-coordinator:18000` (`/v3/discovery:routes` RDS & `/v3/discovery:clusters` CDS) and live `envoy-shard-router:9901/config_dump` in both US and EU to confirm real Envoy converged on `scheduler_shard_routes` (`x-virtual-shard-id` routing + `x-shard-fencing-token` injection). |
| **`E2E-3`** *(4-Band Routing, Claim-Check, Security & Dedup)* | Submits **Band 1** (`+200ms`), **Band 2** (`+5s`), **Band 3** (`+20s`), **Band 4** (`+45m`), and a **`> 2KB` S3/MinIO Claim-Check** payload in both US and EU. Verifies public API strips spoofed `job_id` (mints `job_<uuidv7>`), replays for Edge Redis idempotency dedup, checks real **Edge Redis** `job:raw:*`, and queries **real ScyllaDB** to confirm Band 3 & Band 4 are persisted while **Band 1 & Band 2 have 0 ScyllaDB rows** (complete ScyllaDB bypass). |
| **`E2E-4`** *(4-Phase Distributed Cancellation)* | Submits a Band 3 job, cancels via `/v1/jobs/:tenant/:job/cancel`, asserts all 4 cancellation phases, verifies the tenant-namespaced **real Redis** tombstone (`cancelled:{tenant:job}`), and confirms **real ScyllaDB** `job_status = 'CANCELLED'`. |
| **`E2E-5`** *(Recurring Engine & UUIDv5)* | Registers a cron/interval schedule on `recurring-engine` (EU), verifies durable persistence in **real ScyllaDB** `scheduler_strong.recurring_job_definitions`, verifies server-derived deterministic `job_rec_<uuidv5>` child projection over HTTP to `ingress-service:/v1/jobs/batchSubmit`, and tests pause & series cancel. |
| **`E2E-6`** *(Ops Dashboard APIs & Isolation)* | Verifies all 5 decoupled Ops Dashboard read APIs (`/api/v1/jobs`, `/api/v1/analytics`, `/api/v1/slo`, `/api/v1/xds`, `/api/v1/dlq`) in both US and EU regions. |
| **`E2E-7`** *(Sovereign Failover — `--chaos`)* | Probes `envoy-geo-lb:8088` under regional pod scale-down to confirm US traffic fails over strictly within US (`us-east1` → `us-central1` → `us-west1`) and EU traffic strictly within EU (`europe-west1` → `europe-east1`). |

---

## Autoscaling (`autoscaling/v2` HPA & KEDA)

Every regional deployment includes **12 HPAs** (plus **1 HPA** on `envoy-geo-lb`). See [docs/HPA_AUTOSCALING_GUIDE.md](docs/HPA_AUTOSCALING_GUIDE.md) for details.

| Service | Replicas (Min → Max) | Primary Signal | Key Guardrail |
| :--- | :---: | :--- | :--- |
| **`envoy-geo-lb`** | `2 → 12` | CPU `60%` | Fast scale-up (`100%/60s`) |
| **`ingress-service`** | `3 → 30` | CPU `60%`, RAM `75%` | Fast scale-up (`100%/60s`) |
| **`ephemeral-staging-consumer`** | `3 → 30` | CPU `60%` | Stateless Band 2 consumer (`jobs.staging.ephemeral`) |
| **`buffered-ingestion-consumer`** | `3 → 30` | CPU `60%` | Stateless Band 3/4 consumer (`jobs.ingress.buffered`) |
| **`scheduler-node`** | `3 → 30` | CPU `65%`, RAM `75%` | Slow scale-down (`10%/120s`) to limit shard churn |
| **`dispatch-worker`** *(Tier 0/1/2)* | `max <= P` | CPU/RAM or Kafka lag (KEDA) | Capped at partition count `P`; Tier 0 keeps `N+1` headroom |
| **`deferred-forwarder`** *(Tier 0/1/2)* | `max <= P` | CPU/RAM | Scales independently during downstream outage storms |
| **`recurring-engine`** | `3 → 12` | CPU `65%` | Capped at `jobs.recurring.project` partitions (`P=12`) |
| **`ops-dashboard`** | `3 → 15` | CPU `65%` | Decoupled read-path scaling |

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
