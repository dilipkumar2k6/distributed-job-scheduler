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
RUN cargo test --workspace

# Stage: release binaries
FROM builder AS build-release
RUN cargo build --release \
    --bin dispatch-worker \
    --bin deferred-forwarder \
    --bin scheduler-coordinator \
    --bin scheduler-node \
    --bin ingress-service \
    --bin recurring-engine \
    --bin control-plane \
    --bin job-gen \
    --bin sovereign-e2e

# Runtime image: dispatch-worker
FROM debian:bookworm-slim AS dispatch-worker
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /workspace/target/release/dispatch-worker /usr/local/bin/dispatch-worker
EXPOSE 9091
ENTRYPOINT ["/usr/local/bin/dispatch-worker"]

# Runtime image: deferred-forwarder
FROM debian:bookworm-slim AS deferred-forwarder
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /workspace/target/release/deferred-forwarder /usr/local/bin/deferred-forwarder
EXPOSE 9092
ENTRYPOINT ["/usr/local/bin/deferred-forwarder"]

# Runtime image: scheduler-coordinator
FROM debian:bookworm-slim AS scheduler-coordinator
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /workspace/target/release/scheduler-coordinator /usr/local/bin/scheduler-coordinator
EXPOSE 50052 18000 9094
ENTRYPOINT ["/usr/local/bin/scheduler-coordinator"]

# Runtime image: scheduler-node
FROM debian:bookworm-slim AS scheduler-node
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /workspace/target/release/scheduler-node /usr/local/bin/scheduler-node
EXPOSE 50051 9093
ENTRYPOINT ["/usr/local/bin/scheduler-node"]

# Runtime image: ingress-service
FROM debian:bookworm-slim AS ingress-service
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /workspace/target/release/ingress-service /usr/local/bin/ingress-service
EXPOSE 8080 9095
ENTRYPOINT ["/usr/local/bin/ingress-service"]

# Runtime image: recurring-engine
FROM debian:bookworm-slim AS recurring-engine
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /workspace/target/release/recurring-engine /usr/local/bin/recurring-engine
EXPOSE 8082 9096
ENTRYPOINT ["/usr/local/bin/recurring-engine"]

# Runtime image: control-plane
FROM debian:bookworm-slim AS control-plane
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /workspace/target/release/control-plane /usr/local/bin/control-plane
EXPOSE 8090 9097
ENTRYPOINT ["/usr/local/bin/control-plane"]

# Runtime image: job-gen (load & test generator CLI)
FROM debian:bookworm-slim AS job-gen
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /workspace/target/release/job-gen /usr/local/bin/job-gen
ENTRYPOINT ["/usr/local/bin/job-gen"]

# Runtime image: sovereign-e2e (live 5-region K8s sovereign E2E test runner)
FROM debian:bookworm-slim AS sovereign-e2e
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build-release /workspace/target/release/sovereign-e2e /usr/local/bin/sovereign-e2e
ENTRYPOINT ["/usr/local/bin/sovereign-e2e"]
