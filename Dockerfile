# Multi-stage Rust Cargo Workspace build (zero local toolchain required)
FROM rust:bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    cmake \
    pkg-config \
    libssl-dev \
    protobuf-compiler \
    clang \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace
COPY Cargo.toml ./
COPY proto ./proto
COPY libs ./libs
COPY services ./services
COPY tools ./tools

# Stage: test (run `docker build --target test .` to execute full workspace unit tests)
FROM builder AS test
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/workspace/target \
    cargo test --workspace

# Stage: release binaries (uses BuildKit cache mounts for fast incremental rebuilds)
FROM builder AS build-release
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/workspace/target \
    cargo build --release \
      --bin dispatch-worker \
      --bin deferred-forwarder \
      --bin ephemeral-staging-consumer \
      --bin buffered-ingestion-consumer \
      --bin scheduler-coordinator \
      --bin scheduler-node \
      --bin ingress-service \
      --bin recurring-engine \
      --bin ops-dashboard \
      --bin job-gen \
      --bin sovereign-e2e && \
    mkdir -p /out && \
    cp /workspace/target/release/dispatch-worker \
       /workspace/target/release/deferred-forwarder \
       /workspace/target/release/ephemeral-staging-consumer \
       /workspace/target/release/buffered-ingestion-consumer \
       /workspace/target/release/scheduler-coordinator \
       /workspace/target/release/scheduler-node \
       /workspace/target/release/ingress-service \
       /workspace/target/release/recurring-engine \
       /workspace/target/release/ops-dashboard \
       /workspace/target/release/job-gen \
       /workspace/target/release/sovereign-e2e /out/

# Runtime image: dispatch-worker
FROM debian:bookworm-slim AS dispatch-worker
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /out/dispatch-worker /usr/local/bin/dispatch-worker
EXPOSE 9091
ENTRYPOINT ["/usr/local/bin/dispatch-worker"]

# Runtime image: deferred-forwarder
FROM debian:bookworm-slim AS deferred-forwarder
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /out/deferred-forwarder /usr/local/bin/deferred-forwarder
EXPOSE 9092
ENTRYPOINT ["/usr/local/bin/deferred-forwarder"]

# Runtime image: ephemeral-staging-consumer
FROM debian:bookworm-slim AS ephemeral-staging-consumer
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /out/ephemeral-staging-consumer /usr/local/bin/ephemeral-staging-consumer
EXPOSE 9098
ENTRYPOINT ["/usr/local/bin/ephemeral-staging-consumer"]

# Runtime image: buffered-ingestion-consumer
FROM debian:bookworm-slim AS buffered-ingestion-consumer
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /out/buffered-ingestion-consumer /usr/local/bin/buffered-ingestion-consumer
EXPOSE 9099
ENTRYPOINT ["/usr/local/bin/buffered-ingestion-consumer"]

# Runtime image: scheduler-coordinator
FROM debian:bookworm-slim AS scheduler-coordinator
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /out/scheduler-coordinator /usr/local/bin/scheduler-coordinator
EXPOSE 50052 18000 9094
ENTRYPOINT ["/usr/local/bin/scheduler-coordinator"]

# Runtime image: scheduler-node
FROM debian:bookworm-slim AS scheduler-node
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /out/scheduler-node /usr/local/bin/scheduler-node
EXPOSE 50051 9093
ENTRYPOINT ["/usr/local/bin/scheduler-node"]

# Runtime image: ingress-service
FROM debian:bookworm-slim AS ingress-service
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /out/ingress-service /usr/local/bin/ingress-service
EXPOSE 8080 9095
ENTRYPOINT ["/usr/local/bin/ingress-service"]

# Runtime image: recurring-engine
FROM debian:bookworm-slim AS recurring-engine
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /out/recurring-engine /usr/local/bin/recurring-engine
EXPOSE 8082 9096
ENTRYPOINT ["/usr/local/bin/recurring-engine"]

# Runtime image: ops-dashboard
FROM debian:bookworm-slim AS ops-dashboard
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /out/ops-dashboard /usr/local/bin/ops-dashboard
EXPOSE 8090 9097
ENTRYPOINT ["/usr/local/bin/ops-dashboard"]

# Runtime image: job-gen (load & test generator CLI)
FROM debian:bookworm-slim AS job-gen
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /out/job-gen /usr/local/bin/job-gen
ENTRYPOINT ["/usr/local/bin/job-gen"]

# Fast dedicated build stage for sovereign-e2e (reuses BuildKit Cargo cache without rebuilding all 8 services)
FROM builder AS build-e2e
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/workspace/target \
    cargo build --release --bin sovereign-e2e && \
    mkdir -p /out && \
    cp /workspace/target/release/sovereign-e2e /out/

# Runtime image: sovereign-e2e (live 5-region K8s sovereign E2E test runner)
FROM debian:bookworm-slim AS sovereign-e2e
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-e2e /out/sovereign-e2e /usr/local/bin/sovereign-e2e
ENTRYPOINT ["/usr/local/bin/sovereign-e2e"]
