# Pull-Based Streaming (Apache Kafka) vs. Push-Based HTTP/REST Callbacks (GCP Cloud Tasks): Deep Planet-Scale Architectural Analysis

> **Executive Summary**: The core divide between **Apache Kafka** and **GCP Cloud Tasks** is not merely "managed vs. open-source"—it is a fundamental inversion of **control, backpressure, and developer ownership** (**Consumer-Driven Pull** vs. **Broker-Driven HTTP Push**).
> - **GCP Cloud Tasks (Push-to-REST)** delivers vastly superior **developer ergonomics** (teams write plain REST/gRPC handlers with `2xx`/`4xx`/`5xx` ACK/NACK and zero consumer-group plumbing, with native scale-to-zero), **but** hits hard throughput ceilings (`500 tasks/sec` per queue), steep op-based economics (`~$1.55M+/mo` at 1.5M QPS), retry-storm fragility, and zero log replay.
> - **Apache Kafka (Pull Consumers)** dominates **planet-scale physics** (millions of msgs/sec via zero-copy sequential NVMe I/O, natural buffer-backed backpressure, log replay, predictable infra cost, and **KIP-932 Share Groups** GA in Kafka 4.2 for per-record ACK/NACK), **but** imposes heavy operational tax if every product team must build and run dedicated consumer fleets.
> - **The Unbiased Planet-Scale Verdict (Pull vs. Push)**: **Push-Based Cloud Tasks** runs on Google's planetary-scale infrastructure and wins on **zero-consumer developer ergonomics at any scale**—its constraints for a single sustained 1.5M+ QPS scheduler are **product-level per-queue caps (`500/s` per queue), op-based unit economics (`~$1.55M+/mo` at sustained 1.5M QPS), the `30-day` schedule ceiling, and lack of log replay**, not an inability of GCP to scale. **Pull-Based Kafka** wins when a single platform needs sustained millions of QPS at infrastructure-bound cost, natural consumer-driven NVMe backpressure, log replay, and custom execution fencing. In our Distributed Job Scheduler (`README.md` Section 9.2), **broker-to-worker delivery is 100% Pull-Based (Kafka → `dispatch-worker`, zero broker push)** for those exact throughput, cost, backpressure, and fencing guarantees.

---

## Table of Contents

1. [Core Architectural Inversion: Pull vs. Push](#1-core-architectural-inversion-pull-vs-push)
2. [Deep-Dive Technical Comparison Across 12 Dimensions](#2-deep-dive-technical-comparison-across-12-dimensions)
3. [Planet-Scale Stress Test (1.5M QPS / 100B Scheduled Tasks)](#3-planet-scale-stress-test-15m-qps--100b-scheduled-tasks)
4. [Modern Evolution: Does Kafka 4.2 KIP-932 Close the Gap?](#4-modern-evolution-does-kafka-42-kip-932-close-the-gap)
5. [Unbiased Verdict: Platform Team vs. Downstream Teams (Who Pays the Consumer Complexity?)](#5-unbiased-verdict-platform-team-vs-downstream-teams-who-pays-the-consumer-complexity)
6. [Open-Source Alternatives to GCP Cloud Tasks (HTTP/REST Push + Status-Code ACK/NACK)](#6-open-source-alternatives-to-gcp-cloud-tasks-httprest-push--status-code-acknack)
7. [Decision Matrix: When to Pick What](#7-decision-matrix-when-to-pick-what)

---

## 1. Core Architectural Inversion: Pull vs. Push

```text
MODEL A: APACHE KAFKA (Consumer-Driven Pull)
┌──────────────┐   append   ┌─────────────────────────┐   poll(batch)   ┌─────────────────────────┐
│   Producer   │ ─────────► │  Kafka Partitioned Log  │ ◄────────────── │  Dedicated Consumer Pod │
└──────────────┘            │  [P0] [P1] ... [Pn]     │ ──────────────► │  (App Team Owns Fleet)  │
                            └─────────────────────────┘   commit(off)   └─────────────────────────┘
                            • Broker is passive; Consumer controls pace.
                            • ACK = advancing partition offset (or KIP-932 per-record ACCEPT).
                            • Developers MUST build, deploy, and operate a Consumer runtime.

MODEL B: GCP CLOUD TASKS (Broker-Driven HTTP/REST Push)
┌──────────────┐  enqueue   ┌─────────────────────────┐  HTTP POST /api ┌─────────────────────────┐
│   Producer   │ ─────────► │  Cloud Tasks Dispatcher │ ──────────────► │  Standard REST Service  │
└──────────────┘            │  (Token Bucket + Retry) │ ◄────────────── │  (Cloud Run / K8s API)  │
                            └─────────────────────────┘  200 OK / 503   └─────────────────────────┘
                            • Dispatcher is active; Receiver is passive.
                            • ACK = HTTP 2xx; NACK = 4xx/5xx/timeout (auto-retry with backoff).
                            • Developers write ONLY standard REST endpoints — zero Consumer service.
```

### Why Developers Love the Cloud Tasks Model
In a typical microservice organization with 100+ teams, **every team already knows how to build, test, secure, load-balance, and autoscale an HTTP/REST or gRPC API**.
* **Zero New Runtime Paradigm**: Adding async background execution requires adding one endpoint (`POST /internal/tasks/charge-card`) instead of scaffolding a separate Kafka consumer deployment, configuring `group.id`, `max.poll.interval.ms`, `CooperativeStickyAssignor`, rebalance listeners, offset tracking, and graceful `SIGTERM` drains.
* **Uniform Infrastructure**: The exact same API Gateway, Envoy/Ingress TLS, OIDC/JWT auth middleware, request logging, OpenTelemetry HTTP spans, and horizontal pod autoscaler (HPA / Cloud Run 0→N) serve both synchronous user traffic and asynchronous task callbacks.
* **Per-Task Semantics Out of the Box**: Returning `HTTP 200` ACKs *that single task*; returning `HTTP 503` NACKs *only that single task* without blocking the 999 other tasks in the queue.

---

## 2. Deep-Dive Technical Comparison Across 12 Dimensions

| Dimension | **Apache Kafka (Pull Consumer)** | **GCP Cloud Tasks (HTTP/REST Push)** | **Winner** |
| :--- | :--- | :--- | :--- |
| **1. Developer Experience (DX)** | High cognitive load: teams must maintain consumer loops, rebalance hooks, manual offset commits, and poison-pill handling. | Exceptional: expose any standard REST/gRPC endpoint; return `2xx` (ACK) or non-`2xx` (NACK/retry). | **Cloud Tasks** |
| **2. Backpressure** | **Natural & lossless**: slow consumers simply stop calling `poll()` or call `pause()`. Backlog buffers safely on broker NVMe disks. | **Inverted ("Firehose to Teacup")**: dispatcher pushes at configured rate; relies on `max-dispatches-per-second`, `max-concurrent-dispatches`, and automatic backoff on `429`/`5xx`. Misconfigured limits can DDoS struggling targets. | **Kafka** |
| **3. Throughput & Batching** | **Massive**: binary TCP protocol, zero-copy `sendfile()`, amortizes network/CPU across 100–500 record batches (`millions of msgs/sec` per cluster). | **Per-request HTTP overhead**: 1 task = 1 HTTP/TLS/L7 load-balancer round-trip. Hard limit of **`500 tasks/sec` & `5,000` concurrent** per queue (requires manual multi-queue sharding above 500/s). | **Kafka** |
| **4. Head-of-Line (HoL) Blocking** | **High risk (classic consumer groups)**: 1 slow/poison message blocks the entire partition's offset commit unless you build out-of-order tracking + `.deferred` deflection (or use Kafka 4.2 KIP-932 Share Groups). | **Low risk**: each task is tracked and ACK/NACKed independently. Slow task #1 does not block task #2 (up to `max-concurrent-dispatches`). | **Cloud Tasks** |
| **5. Delayed / Scheduled Execution** | **Not native**: Kafka is an immediate append-only log. Arbitrary future delays require an external timing wheel / ScyllaDB / `.deferred` forwarder tier. | **First-class native** (up to **30 days** max schedule horizon; longer horizons require self-rescheduling hacks). | **Cloud Tasks** *(≤ 30d)* |
| **6. Strict Ordering** | **Guaranteed per partition key** (e.g., all events for `account_id` strictly ordered). | **None** (best-effort delivery; concurrent HTTP dispatches arrive out of order). | **Kafka** |
| **7. Replay & Time Travel** | **First-class**: log retention (hours/days/compacted/tiered S3) lets consumers rewind offsets and replay historical streams for bug fixes or ML backfill. | **None**: tasks are deleted immediately upon `2xx` ACK. Replay requires building a separate archival pipeline. | **Kafka** |
| **8. Scale-to-Zero & Serverless** | **Awkward**: consumers must hold open TCP connections and heartbeats to stay in a consumer group (requires KEDA to scale 0↔N with cold-start lag). | **Native**: targets (Cloud Run, Lambda, Knative) scale to `0` pods when idle and wake instantly on inbound HTTP POST. | **Cloud Tasks** |
| **9. Multi-Tenant & Cross-Org Boundaries** | **In-VPC bound**: exposing Kafka brokers to external SaaS customers or untrusted networks is an operational and security nightmare. | **Internet-native**: pushes cleanly across VPCs, clouds, and external customer webhooks using standard HTTPS + OIDC / HMAC signatures. | **Cloud Tasks** |
| **10. Retry & Backoff Granularity** | **Manual**: classic Kafka has no per-message retry timer; requires retry topics (`retry-5s`, `retry-1m`, `.deferred`) + DLQ topics. | **Built-in**: per-queue `maxAttempts`, `minBackoff`, `maxBackoff`, `maxDoublings`, and automatic `429`/`5xx` rate throttling. | **Cloud Tasks** |
| **11. Payload Size & Fan-Out** | Supports multi-MB records (typically capped at `1 MB` default, or `> 2KB` Claim-Check to S3); supports **multiple independent consumer groups** reading the same event stream. | `1 MiB` max task size; **point-to-point only** (1 task → 1 HTTP URL; no pub/sub fan-out without Pub/Sub in front). | **Kafka** |
| **12. Cost at Planet Scale** | **Infrastructure-bound (predictable, low unit cost)**: amortized NVMe + compute costs fractions of a cent per million messages at high utilization. | **Operation-bound (\$0.40 / million ops, 32 KB chunks)**: cheap at low/bursty volume; astronomically expensive at sustained millions of QPS. | **Kafka** *(at scale)* / **Cloud Tasks** *(low/bursty)* |

---

## 3. Planet-Scale Stress Test (1.5M QPS / 100B Scheduled Tasks)

Let's evaluate both architectures **without bias** against the concrete planet-scale requirements of our scheduler (**1.5M tasks/sec peak**, **100B+ scheduled tasks**, **multi-tenant**, **Tier 0 P99 < 20ms**, **multi-AZ sovereignty**):

### 3.1. Apples-to-Apples Multi-Tenant Comparison: Per-Tenant Cloud Tasks Queues vs. 3 Shared Kafka Tier Topics
*(Note: GCP Cloud Tasks itself is a globally scaled Google service serving massive aggregate traffic across all GCP customers. Comparing **1 Cloud Tasks queue (`500/s`)** against **1 whole Kafka topic (`1.5M/s` across 1,200 partitions)** would be apples-to-oranges—the fair unit comparison is **1 Cloud Tasks Queue (`500/s`) vs. 1 Kafka Partition (`~10K–50K/s`)**, and **1 Queue per Tenant vs. 3 Shared Tier Topics (`tier0`, `tier1`, `tier2`)**.)*

#### Where Per-Tenant Cloud Tasks Queues Actually Beat Shared Kafka Topics
* **Native Per-Tenant Isolation (for `≤ 500 tasks/sec` tenants)**: Giving every normal tenant its own Cloud Tasks queue provides out-of-the-box per-tenant rate limits, independent retry policies, and **zero cross-tenant Head-of-Line blocking**. In Kafka, creating `15,000` separate per-tenant topics would explode broker partition metadata—which is *precisely why* our Kafka design multiplexes tenants into **3 shared tier topics (`tier0`, `tier1`, `tier2`)** and must build custom isolation on top (`20%` per-tenant semaphore, `.deferred` deflection, and circuit breakers).

#### Where Cloud Tasks Still Hits Real Limits (Even With 1 Queue Per Tenant)
1. **Whale / Anchor Tenants (`> 500 tasks/sec` for a Single Tenant) & Project Queue Quotas**:
   * Per Google Cloud's official [Cloud Tasks Quotas & Limits](https://cloud.google.com/tasks/docs/quotas), a single queue has a **hard, non-increasable system limit of `500 dispatches/sec`** (`max-dispatches-per-second`) and **`5,000 concurrent dispatches`**, with a default quota of **`1,000 queues/region` per project**.
   * For a normal tenant (`< 500/s`), 1 queue is plenty—but if a single enterprise/whale tenant spikes to **`50,000 tasks/sec`** (e.g., Black Friday checkout), that tenant must be sharded across **100+ queues** (vs. just `2–5` dedicated Kafka partitions). Similarly, serving `15,000` tenants + sharded whale tenants exceeds the `1,000 queues/region` default quota and requires large quota increases or multi-project sharding.
2. **Unit Economics Don't Change With Queue Count**:
   * Whether traffic flows through 1 queue or 15,000 per-tenant queues, Cloud Tasks bills **`$0.40` per million operations** (`32 KB` payload chunks):
     * `1.5M tasks/sec × 86,400 sec/day × 30 days = 3.888 trillion tasks/month`.
     * Even counting just 1 billable operation per task (ignoring retries, `DeleteTask` cancellations, `GetTask`, and `>32 KB` chunk multipliers):
       `3,888,000 million ops × $0.40 = ~$1.55 Million / month` **per region** (easily `$3M–$5M/month` with retries and cancellations) — compared to a self-hosted multi-AZ Kafka + Rust worker fleet costing a small fraction of that.
3. **30-Day Schedule Horizon Ceiling**:
   * Cloud Tasks rejects any task scheduled more than **30 days** in the future. Annual billing renewals, compliance reminders, and long-horizon recurring jobs cannot be stored natively.
4. **L7 Load Balancer & Connection-Pool Amplification**:
   * Pushing 1.5M individual HTTP/TLS requests/sec through external/internal L7 load balancers, Envoy sidecars, and TLS handshakes burns massive CPU compared to batched binary TCP fetches over persistent connections—and a single downstream blip can trigger a **thundering-herd retry storm** across thousands of queues unless every queue's token bucket is tuned precisely.
5. **No Replay, No Multi-Consumer Fan-Out, Vendor Lock-In**:
   * Once `200 OK` returns, the task vanishes. You cannot replay a 10-minute window after a bad deployment, nor fan out lifecycle streams to ClickHouse OLAP and audit archives without adding Kafka/Pub/Sub alongside it anyway.

### 3.2. Where Pure Kafka (Direct to Every Product Team) Breaks at Planet Scale
1. **Organizational & Developer Tax**:
   * Asking 200 product microservice teams to each build, tune, and operate a dedicated Kafka consumer fleet (managing `rdkafka`/Java consumer groups, `max.poll.interval.ms` rebalance storms, anti-OOM `pause()/resume()`, out-of-order offset tracking, and Redis fencing tokens) results in **200 subtly broken re-implementations** of distributed systems primitives.
2. **Partition-Count Ceiling & Cluster Metadata Overhead**:
   * If every tenant or job type gets its own topic/partitions, a cluster easily blows past tens/hundreds of thousands of partitions, inflating KRaft controller metadata, rebalance latency, and broker RAM/FD usage.
3. **No Native Scale-to-Zero**:
   * Low-volume tenants (e.g., 5 jobs/day) cannot cheaply keep dedicated Kafka consumer pods warm 24/7.
4. **Cross-Boundary / External Execution**:
   * You cannot hand internal Kafka mTLS credentials to external SaaS webhook receivers, serverless FaaS functions, or third-party partners.

---

## 4. Modern Evolution: Does Kafka 4.2 KIP-932 Close the Gap?

**Apache Kafka 4.2** promoted **KIP-932 ("Queues for Kafka" / Share Groups)** to **production-ready (GA)**, solving one of Kafka's biggest historical weaknesses:
* Multiple consumers in a **Share Group** can now read from the **same partition concurrently**.
* Consumers ACK/NACK **individual records** (`ACCEPT`, `RELEASE`, `REJECT`, plus `RENEW` for long-running tasks) instead of advancing a single linear partition offset—**eliminating partition-level Head-of-Line blocking** and decoupling consumer pod count from partition count!

**However, KIP-932 still does NOT eliminate the Developer Experience difference:**
* Product teams **still** have to run a dedicated long-lived Kafka pull-consumer service (`KafkaShareConsumer`), manage TCP connections, handle `RENEW` heartbeats, and cannot natively scale-to-zero or receive plain HTTP/REST callbacks.
* **Where KIP-932 *does* shine**: Inside the **platform's own dispatch layer**, KIP-932 can eventually simplify our `PartitionOffsetTracker` and shared-partition HoL blocking—while still keeping the HTTP/REST push abstraction for tenant developers!

---

## 5. Unbiased Verdict: Platform Team vs. Downstream Teams (Who Pays the Consumer Complexity?)

Here is the most important distinction when evaluating Kafka vs. Cloud Tasks without bias—**you must separate the Platform Team's perspective from the Downstream Product Team's perspective**:

> **GCP Cloud Tasks itself is NOT a push-only system under the hood.** Internally, Google's platform team runs distributed storage/queues plus a **Google-owned pull-dispatcher fleet** that reads due tasks in batches, applies token-bucket rate limiting, and **pushes HTTP/REST requests** to your service.

When designing our Distributed Job Scheduler (`README.md` Section 9.2), our **Platform Team** faces three concrete architectural choices for broker-to-worker dispatch:

| Platform Team Choice | Delivery Model | Who Runs the Pull Consumer? | Planet-Scale Trade-Off (`1.5M+ QPS`, Tier 0 `< 20ms` P99) |
| :--- | :--- | :--- | :--- |
| **Option 1: Replace `Kafka + dispatch-worker` with GCP Cloud Tasks** | **Broker Push** (HTTP `200` ACK / `5xx` retry) | **Google** (zero consumer code for our platform team) | **Breaks at planet scale**: hits `500/s` per-queue cap (`3,000+` sharded queues), `~$1.55M+/mo` op pricing, `30-day` schedule ceiling, and gives up custom Redis monotonic fencing (`INCR fence:{job_id}`) & `20%` per-tenant semaphore. |
| **Option 2: Keep Kafka, Replace `dispatch-worker` with an OSS Push Bridge** *(Knative Eventing Kafka Broker / Dapr / Convoy)* | **Broker Pull → HTTP Push** | **OSS Bridge** (less custom consumer code to maintain) | **Strong up to ~10K–100K QPS**, but sacrifices fine-grained control over zero-GC Rust Tier-0 `< 20ms` P99 latency, custom `{job_id}` Redis Lua fencing, and `SHARED` vs. `DEDICATED` partition `.deferred` deflection. |
| **Option 3: Pull-Based Kafka + Platform-Owned `dispatch-worker` (Our Design in `README.md` Sec 9.2)** | **100% Broker Pull** (`poll()`/`pause()`, zero broker push) | **Our Platform Team** (`dispatch-worker`) | **Optimal at 1.5M+ QPS**: gives us Kafka's NVMe backpressure, infra-bound cost, and full control over custom Redis Lua fencing & per-tenant isolation, while confining consumer complexity to one platform fleet. |

```text
                100% PULL-BASED BROKER DELIVERY (ZERO BROKER PUSH)
┌──────────────┐   append   ┌──────────────────────┐  poll/pause   ┌────────────────────┐
│  Schedulers  │ ─────────► │  Kafka (Pull Broker) │ ◄───────────► │  Universal Rust    │
│  (HTW/Bands) │            │  jobs.dispatch.<tier>│               │  dispatch-worker   │
└──────────────┘            │  • 1.5M+ QPS NVMe    │               │  (Pull Consumer)   │
                            │  • Natural backpress │               │  • Anti-OOM pause  │
                            │  • Replayable log    │               │  • Redis fencing   │
                            └──────────────────────┘               │  • Circuit breaker │
                                                                   │  • Retry + DLQ     │
                                                                   └────────────────────┘
```

### Why Pull-Based Kafka Wins for Our Planet-Scale Scheduler
1. **Zero Broker-to-Worker Push Backpressure Risk**: Broker delivery is strictly consumer-driven `poll()`/`pause()`. When workers slow down, backlog buffers safely on Kafka's NVMe disks instead of triggering push retry storms.
2. **Consumer Complexity Is Paid Once (Platform Team Only)**: One battle-tested Rust `dispatch-worker` fleet handles `1.5M+ QPS`, `client.rack` local-AZ follower fetching, `100%/70%` anti-OOM `pause()/resume()`, per-tenant circuit breakers, and Redis atomic fencing—at **infrastructure cost** instead of `$0.40/M` op pricing, with **no 500/s queue cap** and **no 30-day schedule limit**.

---

## 6. Open-Source Alternatives to GCP Cloud Tasks (HTTP/REST Push + Status-Code ACK/NACK)

Yes—there is a rich open-source ecosystem that provides **Cloud Tasks-style HTTP/REST push delivery with `2xx` ACK / non-`2xx` NACK + retries + DLQ**. They fall into four distinct categories:

### Category A: Kubernetes-Native "Kafka Pull → HTTP Push" Bridges *(Closest to Planet Scale)*
These combine Kafka's durability/scale with Cloud Tasks' REST-API developer experience:

| Project | License | Backing Store | How HTTP Push & ACK/NACK Works | Planet-Scale Fit |
| :--- | :--- | :--- | :--- | :--- |
| **[Knative Eventing](https://knative.dev/docs/eventing/)** *(CNCF)* | Apache-2.0 | **Apache Kafka** (Kafka Broker), RabbitMQ, NATS | Platform-managed `kafka-broker-dispatcher` pulls from Kafka and pushes **CloudEvents via HTTP POST** to any K8s Service/URL. `2xx` = ACK, `429`/`5xx`/timeout = exponential backoff retry → Dead-Letter Sink. Pairs with Knative Serving for **0→N scale-to-zero**. | **High** (Kafka-backed, K8s-native, battle-tested at Google/Red Hat/IBM). |
| **[Dapr Pub/Sub & Bindings](https://dapr.io/)** *(CNCF)* | Apache-2.0 | **Kafka**, Redis Streams, RabbitMQ, Pulsar, NATS | Sidecar pulls from Kafka/broker and pushes HTTP/gRPC POST to your app's REST route. App returns JSON/HTTP status: `200` (`SUCCESS` = ACK), `404` (`DROP`), `500` (`RETRY`). Zero Kafka SDK in app code. | **High** (great for polyglot microservices; adds sidecar RAM/CPU overhead per pod). |

### Category B: Direct Open-Source Drop-In Clones of GCP Cloud Tasks
Built specifically to replicate Cloud Tasks' exact "enqueue HTTP request → push with rate limit, delay, retry, DLQ" API off GCP:

| Project | License | Backing Store | Key Features | Planet-Scale Fit |
| :--- | :--- | :--- | :--- | :--- |
| **[Workly](https://workly.run/)** | Apache-2.0 | Postgres / Redis | Direct conceptual replacement for GCP Cloud Tasks: enqueue HTTP requests via REST API, per-queue rate limits, concurrency caps, delayed scheduling, idempotency keys, and full delivery audit trail. | **Small–Medium** (excellent Cloud Tasks DX off GCP; not built for 1.5M QPS). |
| **[SimpleQ](https://simpleq.io/)** | Open Source | Dedicated queue storage | High-reliability HTTP push task queue with custom ACK modes for long-running tasks, jittered backoff, `Retry-After` header support, API rate limiting, and built-in DLQ dashboard. | **Small–Medium** (great for SaaS/mid-scale workloads). |

### Category C: High-Throughput Open-Source HTTP Push / Webhook Gateways
Originally built for outbound webhooks, these are fundamentally **industrial-grade HTTP push engines** with status-code ACK/NACK, circuit breaking, and rate limiting:

| Project | License | Language & Backing Store | Key Features | Planet-Scale Fit |
| :--- | :--- | :--- | :--- | :--- |
| **[Svix](https://github.com/svix/svix-webhooks)** | **MIT** (Core Server) | **Rust** + Postgres + Redis/Kafka | Enterprise-grade HTTP push dispatcher written in Rust: exponential retries, FIFO ordering, per-endpoint rate limits, HMAC signing, delivery logs, and automatic endpoint disabling on sustained failures. | **Medium–Large** (Rust engine handles very high outbound HTTP fan-out cleanly). |
| **[Convoy](https://github.com/frain-dev/convoy)** | Open-Core (OSS core + EE) | **Go** + Postgres + **Kafka / Redis** | Pulls from Kafka/Redis and pushes HTTP requests with exponential/constant backoff, per-endpoint rate limiting, circuit breakers, and replay UI. | **Medium–Large** (Kafka-backed ingestion + Go HTTP dispatcher). |

### Category D: Durable Execution & Workflow HTTP-Push Engines
For workloads that need multi-step durability, sleep/delays beyond 30 days, and automatic state checkpointing over HTTP:

| Project | License | How It Works | Planet-Scale Fit |
| :--- | :--- | :--- | :--- |
| **[Inngest](https://github.com/inngest/inngest)** | Open-Source Core (Self-hostable) | Event bus pushes HTTP POST to your app's `/api/inngest` endpoint; manages step-by-step retries, concurrency limits, throttling, debouncing, and multi-month sleeps via standard HTTP handlers. | **Medium–Large** (outstanding DX for serverless/REST teams). |
| **[Restate](https://github.com/restatedev/restate)** | BSL / Open-Source | Rust-based durable execution runtime using an internal distributed log; invokes services over standard HTTP/2 or Lambda with exact-once durable retries, timers, and virtual-object locking. | **Large** (Rust core + Raft/log storage; very close to modern durable push architecture). |

---

## 7. Decision Matrix: When to Pick What

| Your Scenario / Scale | Best Choice | Why |
| :--- | :--- | :--- |
| **Startup / Mid-Scale on GCP** (`< 10K tasks/sec`, `≤ 30d` delay, Cloud Run / App Engine) | **GCP Cloud Tasks** | Zero infra ops, pennies/month, native OIDC + scale-to-zero, developers write plain REST APIs. |
| **Startup / Mid-Scale Off-GCP / Self-Hosted** (want exact Cloud Tasks DX) | **Workly**, **Svix** (MIT Rust), or **Inngest** | Same HTTP-push + `2xx`/`5xx` ACK/NACK DX without GCP lock-in. |
| **Kubernetes Microservices** (`10K–100K QPS`, already running Kafka) | **Knative Eventing (Kafka Broker)** or **Dapr Pub/Sub** | Keeps Kafka durability & replay while letting app teams expose plain HTTP endpoints. |
| **Pure Streaming / Event Sourcing / Analytics** (`> 100K QPS`, strict ordering, multi-consumer fan-out, replay) | **Apache Kafka (Direct Pull Consumers + KIP-932 Share Groups where queue semantics fit)** | Eliminates HTTP serialization & L7 proxy overhead; maximum throughput per dollar. |
| **Planet-Scale Multi-Tenant Job Scheduler (`1.5M+ QPS`, `100B+` tasks, `> 30d` horizon, Tier 0 `< 20ms` P99)** | **Pull-Based Apache Kafka + Platform-Owned `dispatch-worker`** | Strictly pull-based broker delivery preserves Kafka's 1.5M QPS NVMe backpressure, zero-GC Rust cost efficiency, Redis fencing, and unlimited scheduling horizon—while confining consumer complexity to a single platform-owned worker fleet. |
