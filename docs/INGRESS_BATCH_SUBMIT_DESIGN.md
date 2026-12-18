# Ingress Gateway (`BatchSubmitJobs` / `GetJobStatus`) & Ingestion/Ephemeral Consumer Fleets — Technical Implementation Specification

> **Canonical Architecture Reference**: `Planet_Scale_Distributed_Job_Scheduler` ([README.md](README.md) Sections 4.1, 6, 9.3.4, 10.2.1, 12.1.1, 14.1–14.2).
> **Status**: Ready for Review & Sign-Off Prior to Implementation.

---

## 1. Purpose & Service Boundaries

This specification covers the **three stateless Rust microservices** that form the front door and ingestion pipeline of the 1.5M+ QPS scheduler:
1. **`services/ingress-api` (`BatchSubmitJobs` & `GetJobStatus`)**: Sits behind **Envoy API Gateway** (which terminates mTLS, validates signed `home_region` JWT claims for data sovereignty, and enforces sliding-window rate limits via `envoy-rls-redis`). Performs vectorized 4-Band admission, `> 2 KB` S3 Claim-Check upload, durability-first Kafka produce, `scheduler-edge-redis` 10s RAW cache writes, and 3-tier `GetJobStatus()` reads.
2. **`services/ephemeral-consumer` (Band 2: $1\text{s} < \Delta t \le 10\text{s}$)**: Consumes `jobs.staging.ephemeral` and pushes batches via **Envoy Smart LB (xDS)** to the owning Scheduler Node's `StageTaskBatch()` gRPC endpoint (zero ScyllaDB writes).
3. **`services/ingestion-consumer` (Bands 3 & 4: $\Delta t > 10\text{s}$)**: Consumes `jobs.ingress.buffered` in `1,000–2,000` task micro-batches, bulk-writes `scheduled_jobs` + `job_lookup` into ScyllaDB (`LOCAL_QUORUM`), and for **Band 3** ($\Delta t \le 30\text{m}$) simultaneously pushes `StageTaskBatch()` through the Envoy Smart LB.

```text
Client gRPC (BatchSubmitJobs / GetJobStatus)
   │
   ▼
Envoy API Gateway (mTLS + JWT home_region Sovereignty + envoy-rls-redis Rate Limit)
   │
   ▼
services/ingress-api (Rust / tonic)
   ├── [> 2 KB payload (~8%)] ──► Regional S3/GCS Claim-Check (SHA-256 content-addressed URI)
   ├── Band 1 (Δt ≤ 1s)  ──► Kafka jobs.dispatch.<tier> (acks=all FIRST) ──► scheduler-edge-redis (10s)
   ├── Band 2 (1s–10s)   ──► Kafka jobs.staging.ephemeral (acks=all)     ──► ephemeral-consumer ──► Smart LB ──► Scheduler Node
   ├── Band 3 (10s–30m)  ──► Kafka jobs.ingress.buffered (acks=all)      ──► ingestion-consumer ──► ScyllaDB WAL + Smart LB
   └── Band 4 (> 30m)    ──► Kafka jobs.ingress.buffered (acks=all)      ──► ingestion-consumer ──► ScyllaDB NVMe (COLD_SCAN)
```

---

## 2. `BatchSubmitJobs` Admission & Durability-First Commit Protocol

### 2.1. Per-Task Admission & Clamping (Vectorized Batch up to `1,000` Tasks)
1. **Priority Clamping**: Validate requested `priority` (`CRITICAL/HIGH → tier0`, `STANDARD → tier1`, `BULK → tier2`) against tenant's entitled ceiling cached from `etcd` (`config-kit`); downgrade or reject unauthorized Tier 0 claims.
2. **Identity Minting (`README.md` Section 10.2.1)**:
   * Server always mints `job_id = UUIDv7::now_v7()` (unless recurring consumer passes deterministic `UUIDv5(idempotency_key)`).
   * If client omitted `idempotency_key`, synthesize fallback `SHA256(tenant_id || job_id || scheduled_epoch_ms)`.
3. **Optional Pre-Ingress Dedup Read**: Pipelined `MGET idemp:{tenant_id}:{idempotency_key}` against `scheduler-idemp-redis` immediately returns `DUPLICATE_SKIPPED` for retried client submissions.
4. **S3 Claim-Check (`> 2 KB` payloads only)**: Upload immutable blob to `s3://<regional-bucket>/<tenant_id>/<YYYY-MM-DD>/sha256-<hex>` **before** Kafka produce; replace inline bytes with `claim_check_uri`.
5. **Durability-First Commit Order (Zero Silent Job Loss)**:
   * **Step 1**: Synchronously produce each task to its band's Kafka topic (`acks=all, R=3, min.insync.replicas=2`).
   * **Step 2**: **Only after** Kafka `acks=all` succeeds, write best-effort `job:raw:{tenant_id}:{job_id} = SUBMITTED` (`10s` TTL) to `scheduler-edge-redis` and emit async `SUBMITTED` (and `DISPATCHED` for Band 1) to `jobs.events.lifecycle`.
   * **Step 3**: Return vectorized per-item `BatchSubmitJobsResponse` (`job_id`, `assigned_band`, `assigned_tier`, `status`).

---

## 3. `GetJobStatus` — Deterministic 3-Tier Storage Read Waterfall

Any AZ's `ingress-api` pod serves `GetJobStatus(tenant_id, job_id)` with zero zone affinity:
1. **Tier 1 — Hot Redis Pipeline (`< 1ms`, parallel 1-RTT across 3-AZ Redis Clusters)**:
   * Query `scheduler-idemp-redis` (`EXISTS cancelled:{job_id}`, `GET lease:{job_id}`, `GET job:term:{tenant_id}:{job_id}`) + `scheduler-edge-redis` (`GET job:raw:{tenant_id}:{job_id}`).
   * Precedence: `cancelled:` → **`CANCELLED`**; `job:term:` → **`COMPLETED`/`FAILED`/`DEAD_LETTERED`**; active `lease:` → **`EXECUTING`**; `job:raw:` → **`SUBMITTED`**.
2. **Tier 2 — ScyllaDB `job_lookup` Point Read (`< 2ms`, Bands 3 & 4)**:
   * Query `SELECT time_bucket, virtual_shard_id, scheduled_epoch_ms, idempotency_key FROM async_tier_global.job_lookup WHERE tenant_id = ? AND job_id = ?`.
   * If hit → check `scheduled_jobs` (`SCHEDULED` vs `CANCELLED`); also cross-check `idemp:{tenant}:{key}` in Redis.
3. **Tier 3 — ClickHouse OLAP (`< 30ms`, Historical `> 7d` / `> 30d`)**:
   * Query `SELECT status, updated_at_ms, attempt_count, error_code FROM jobs_lifecycle_latest FINAL WHERE tenant_id = ? AND job_id = ?` (falls back to S3/Parquet for `90–365d` cold compliance queries).

---

## 4. Ingestion Consumer Fleet (Bands 3 & 4) & Ephemeral Consumer Fleet (Band 2)

### 4.1. `services/ephemeral-consumer` (Band 2)
* Consumes `jobs.staging.ephemeral` (`client.rack=<az>`, `enable.auto.commit=false`, `CooperativeStickyAssignor`).
* Pre-filters `EXISTS cancelled:{job_id}` in `scheduler-idemp-redis` (Phase 1 Cancellation — drops cancelled Band 2 jobs before touching Scheduler RAM).
* Computes `shard_id = (tenant_id, time_bucket, murmur3(job_id) % 64)` and invokes `StageTaskBatch()` through **Envoy Smart LB** (`x-shard-id`). On `STALE_FENCING_TOKEN`, retries immediately with the updated route (`< 5ms`). Commits Kafka offset only after `StageTaskBatch` ACK.

### 4.2. `services/ingestion-consumer` (Bands 3 & 4)
* Consumes `jobs.ingress.buffered` in `1,000–2,000` record micro-batches (`linger` up to `25ms`).
* Pre-filters `job:raw` / `cancelled:{job_id}` in Redis (Phase 1 Cancellation — **zero ScyllaDB disk writes** for cancelled in-flight jobs).
* Groups records by `(tenant_id, time_bucket, virtual_shard_id)` and issues pipelined ScyllaDB `LOCAL_QUORUM` writes into `scheduled_jobs` (stamping `ingest_mode = 'ACTIVE_PUSH'` for Band 3 vs. `'COLD_SCAN'` for Band 4) and `job_lookup` (`30d` TTL).
* For **Band 3** records ($\Delta t \le 30\text{m}$), immediately invokes `StageTaskBatch()` via Envoy Smart LB alongside the ScyllaDB WAL commit, then commits Kafka offsets.

---

## 5. Monorepo Blueprint, K8s Deployment & Verification

```text
services/
├── ingress-api/          # tonic gRPC :50050 + HTTP/JSON gateway, 4-band router, Claim-Check, GetJobStatus 3-tier waterfall
├── ephemeral-consumer/   # Band 2 Kafka -> Envoy Smart LB -> Scheduler Node StageTaskBatch
└── ingestion-consumer/   # Band 3/4 Kafka -> ScyllaDB bulk WAL (scheduled_jobs + job_lookup) + Band 3 Smart LB push
```

* **Kubernetes (`deploy/k8s/services/{ingress-api,ephemeral-consumer,ingestion-consumer}/`)**: Stateless 3-AZ `Deployment`s with `topologySpreadConstraints`, HPA (`maxReplicas <= P` for both consumer fleets), and isolated `envoy-rls-redis` + `scheduler-edge-redis` 6-node 3-AZ Redis Clusters added to `deploy/k8s/infra/base.yaml`.
* **Verification**: Unit tests for 4-band routing, priority clamping, UUIDv7/fallback idempotency key generation, Claim-Check threshold, and `GetJobStatus` precedence waterfall; E2E `kind` tests verifying `Kafka acks=all` crash safety and `0` ScyllaDB writes for Bands 1 & 2.
