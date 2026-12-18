CLUSTER_NAME ?= scheduler-3az
NS ?= scheduler

.PHONY: test test-docker build-images k8s-up deploy-workers k8s-down

## Fast local Rust workspace tests (requires local cargo)
test:
	cargo test --workspace

## Containerized Rust workspace tests (works with Docker only)
test-docker:
	docker build --target test --progress=plain .

## Build slim production images for dispatch-worker & deferred-forwarder
build-images:
	docker build --target dispatch-worker -t scheduler/dispatch-worker:local .
	docker build --target deferred-forwarder -t scheduler/deferred-forwarder:local .

## Provision 3-AZ kind cluster + infra (Kafka RF=3, Redis, etcd, MinIO, Prometheus, Mock Target)
k8s-up:
	kind create cluster --name $(CLUSTER_NAME) --config deploy/k8s/kind-3az.yaml || true
	kubectl apply -f deploy/k8s/infra/base.yaml
	kubectl wait --for=condition=ready pod -l app=scheduler-idemp-redis -n $(NS) --timeout=120s
	kubectl wait --for=condition=complete job/scheduler-idemp-redis-cluster-init -n $(NS) --timeout=120s
	kubectl wait --for=condition=ready pod -l app=etcd -n $(NS) --timeout=120s
	kubectl wait --for=condition=ready pod -l app=prometheus -n $(NS) --timeout=120s
	kubectl wait --for=condition=ready pod -l app=kafka -n $(NS) --timeout=180s

## Load locally built images into kind and deploy Tier 0/1/2 workers + deferred-forwarders
deploy-workers: build-images
	kind load docker-image scheduler/dispatch-worker:local --name $(CLUSTER_NAME)
	kind load docker-image scheduler/deferred-forwarder:local --name $(CLUSTER_NAME)
	kubectl apply -k deploy/k8s/overlays/local-kind
	kubectl get pods -n $(NS) -o wide

## Tear down local 3-AZ kind cluster
k8s-down:
	kind delete cluster --name $(CLUSTER_NAME)
