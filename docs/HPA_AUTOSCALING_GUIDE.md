# Kubernetes Horizontal Pod Autoscaler (HPA) — Concept & Implementation Guide

## 1. What Is HPA?

The **Horizontal Pod Autoscaler (HPA)** is a built-in Kubernetes control loop (`autoscaling/v2`) that automatically increases or decreases the number of pods (`replicas`) in a `Deployment` or `StatefulSet` based on observed load (CPU, memory, or custom/external metrics like Kafka consumer lag).

Instead of statically over-provisioning pods for peak traffic 24/7—or manually running `kubectl scale` during traffic spikes—HPA continuously evaluates every `15` seconds:

```text
desiredReplicas = ceil[ currentReplicas × ( currentMetricValue / targetMetricValue ) ]
```

```text
┌────────────────────┐   scrapes CPU/RAM    ┌───────────────────────┐
│ Worker Pods (M)    │ ◄─────────────────── │ metrics-server / KEDA │
│ (requests/limits)  │                      └───────────┬───────────┘
└─────────▲──────────┘                                  │ metrics every 15s
          │ adjusts spec.replicas                       ▼
┌─────────┴──────────┐   writes scale       ┌───────────────────────┐
│ K8s Deployment     │ ◄─────────────────── │ HPA Controller        │
│ (e.g. tier0: 3→12) │                      │ (min..max + behavior) │
└────────────────────┘                      └───────────────────────┘
```

> **Prerequisite**: Resource-based HPA (CPU/Memory utilization %) **requires** `resources.requests` to be defined on the container (otherwise Kubernetes cannot compute `%` utilization) and **`metrics-server`** running in the cluster.

---

## 2. Three Critical Gotchas When Using HPA With Kafka Consumers

Autoscaling stateless HTTP servers is easy; autoscaling **Kafka consumer fleets** (`dispatch-worker`) has three traps that our implementation explicitly solves:

### Gotcha 1: The Partition Ceiling (`maxReplicas <= P`)
In a Kafka Consumer Group, **each partition can be assigned to at most ONE consumer pod**.
* If your topic has `P = 12` partitions and HPA scales your Deployment to `20` pods, **8 pods sit 100% idle** wasting RAM and CPU.
* **Our Solution (Over-Partitioning, `KAFKA_DISPATCH_CONSUMER_DESIGN.md` Section 2.2)**:
  * In `local-kind`, we provision `P = 12` partitions for `3` steady-state pods (`4` partitions/pod) and cap HPA at `maxReplicas: 12` (`4×` instant scale).
  * In `gke-prod`, we provision `P = 1,200` partitions for `300` steady-state pods (`4` partitions/pod) and cap HPA at `maxReplicas: 1200` (`4×` instant scale without re-partitioning Kafka).

### Gotcha 2: Scale-Down Rebalance Storms
If traffic briefly dips for 20 seconds and HPA immediately terminates pods, Kafka triggers a consumer-group rebalance—only for traffic to bounce back 30 seconds later and trigger *another* rebalance.
* **Our Solution (Asymmetric `behavior` Stabilization)**:
  * **Fast Scale-Up** (`stabilizationWindowSeconds: 15–30s`, up to `100%–200%` burst): absorbs sudden job bursts immediately.
  * **Slow Scale-Down** (`stabilizationWindowSeconds: 300s` = 5 minutes, max `10%–20%` per minute): ensures load has genuinely subsided before draining pods gracefully (`SIGTERM` → `LeaveGroup`).

### Gotcha 3: CPU vs. Kafka Lag (Why KEDA Exists)
Our Rust `dispatch-worker` is heavily **async I/O-bound** (waiting on Redis, HTTP/2, and gRPC sockets via Tokio). A pod handling 500 slow HTTP webhooks can be **100% saturated on concurrency permits** while using only **20% CPU**—meaning a CPU-only HPA might not scale up even as Kafka lag grows!
* **Our Solution (Dual Support: Built-in HPA + Optional KEDA `ScaledObject`)**:
  * **Baseline (`hpa.yaml`)**: Standard Kubernetes `autoscaling/v2` HPAs on CPU + Memory work out-of-the-box in every cluster (`kind`, GKE, EKS) with zero extra CRDs.
  * **Lag-Driven (`keda-scaledobjects.yaml`)**: Optional **KEDA** `ScaledObject` manifests scale directly from **Kafka consumer-group lag** (`lagThreshold: 500 / 2000 / 5000`), ideal for I/O-bound bursts and Tier 2 Spot fleets.

---

## 3. How We Implemented HPA in This Repo

### 3.1. File Layout (Kustomize Base + Overlays)

```text
deploy/k8s/
├── services/
│   ├── dispatch-worker/
│   │   ├── deployments.yaml          # Tier 0/1/2 Deployments (with CPU/RAM requests & limits)
│   │   ├── hpa.yaml                  # autoscaling/v2 HPAs for Tier 0/1/2 (local-kind bounds: max 12)
│   │   ├── keda-scaledobjects.yaml   # Optional Kafka-lag KEDA ScaledObjects (Tier 0/1/2)
│   │   └── kustomization.yaml        # Bundles deployments.yaml + hpa.yaml
│   └── deferred-forwarder/
│       ├── deployments.yaml          # Stateless Delay-Forwarder Deployments (Tier 0/1/2)
│       ├── hpa.yaml                  # autoscaling/v2 HPAs (2 -> 6 pods/tier)
│       └── kustomization.yaml        # Bundles deployments.yaml + hpa.yaml
└── overlays/
    ├── local-kind/
    │   └── kustomization.yaml        # Applies base Deployments + HPAs (P = 12 bounds)
    └── gke-prod/
        ├── kustomization.yaml        # Applies base + production HPA patch
        └── hpa-patch.yaml            # Patches worker HPAs to P = 1,200 bounds (300/300/10 -> 1200)
```

### 3.2. Tier-by-Tier HPA Configuration Summary

| Workload | `local-kind` (`P=12`) | `gke-prod` (`P=1200`) | Target Metrics | Scale-Up Window | Scale-Down Window | Design Rationale |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`worker-dispatch-tier0`** | `3 → 12` | `300 → 1200` | CPU `60%`, RAM `80%` | `15s` (`+100%` or `+3` pods) | `300s` (max `-10%` or `-1` pod/min) | `60%` CPU target preserves Tier 0's `<= 66%` `N+1` AZ-loss headroom; ultra-conservative scale-down avoids rebalances. |
| **`worker-dispatch-tier1`** | `3 → 12` | `300 → 1200` | CPU `70%`, RAM `80%` | `30s` (`+100%`) | `300s` (max `-15%`/min) | Balances fair-share throughput and cost efficiency. |
| **`worker-dispatch-tier2`** | `2 → 12` | `10 → 1200` | CPU `75%`, RAM `80%` | `30s` (`+200%`) | `300s` (max `-20%`/min) | Aggressive elastic burst on Spot VMs (`+200%`) to drain bulk backlogs fast. |
| **`deferred-forwarder-tier0/1/2`** | `2 → 6` | `2 → 6` | CPU `65% / 70% / 75%` | Default | `300s` | Lightweight stateless header-forwarding pods (`2–6` pods/tier per Section 2.2). |

### 3.3. Switching to KEDA Kafka-Lag Autoscaling (Optional)
If your cluster has [KEDA](https://keda.sh/) installed, **never run both a manual `HorizontalPodAutoscaler` and a KEDA `ScaledObject` against the same Deployment** (KEDA creates and owns its own underlying HPA). To enable KEDA:
1. Swap `hpa.yaml` for `keda-scaledobjects.yaml` in `deploy/k8s/services/dispatch-worker/kustomization.yaml` (or exclude `hpa.yaml` in your prod overlay).
2. KEDA will poll Kafka consumer-group lag (`worker-dispatch-tier0/1/2`) every `10–15s` and scale pods smoothly between `minReplicaCount` and `maxReplicaCount: 1200`.

---

## 4. How to Verify HPA Locally & in Production

```bash
# 1. Verify rendered Kustomize manifests (no cluster required)
kubectl kustomize deploy/k8s/overlays/local-kind
kubectl kustomize deploy/k8s/overlays/gke-prod

# 2. On local `kind`, install metrics-server (GKE has it pre-installed)
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
# Patch insecure kubelet TLS for local kind nodes:
kubectl patch -n kube-system deployment metrics-server --type=json \
  -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'

# 3. Watch live HPA scaling decisions and current CPU/Memory utilization
kubectl get hpa -n scheduler -w
kubectl describe hpa worker-dispatch-tier0 -n scheduler

# 4. Trigger scale-up under load using job-gen
cargo run --bin job-gen -- --tier tier0 --tenant payments --count 10000
# Expected: worker-dispatch-tier0 scales 3 -> up to 12 pods (never exceeding P=12),
# then holds steady for 300s after load stops before gradually scaling back to 3.
```
