CLUSTER_NAME ?= scheduler-sovereign-5region
SERVICES := dispatch-worker deferred-forwarder ephemeral-staging-consumer buffered-ingestion-consumer scheduler-coordinator scheduler-node ingress-service recurring-engine ops-dashboard
REGIONS := local-region-us-east local-region-us-central local-region-us-west local-region-eu-west local-region-eu-east

.PHONY: test test-docker build-images k8s-up deploy-all e2e-live k8s-down

## Fast local Rust workspace tests (requires local cargo)
test:
	cargo test --workspace

## Containerized Rust workspace tests (works with Docker only)
test-docker:
	docker build --target test --progress=plain .

## Build slim production images for all 9 microservices
build-images:
	for svc in $(SERVICES); do \
		docker build --target "$$svc" -t "$$svc:local" .; \
	done

## Provision 5-region, 15-AZ sovereign kind cluster (3 US + 2 EU regions, 3 AZs each)
k8s-up:
	kind create cluster --config deploy/k8s/kind-5region-sovereign-cluster.yaml || true
	kubectl get nodes -L scheduler.io/jurisdiction,topology.kubernetes.io/region,topology.kubernetes.io/zone

## Load all 9 images into kind and deploy all 5 sovereign regions + Envoy Geo-LB
deploy-all: build-images
	for svc in $(SERVICES); do \
		kind load docker-image "$$svc:local" --name $(CLUSTER_NAME); \
	done
	for env in $(REGIONS); do \
		kubectl apply -k "deploy/k8s/environments/$$env"; \
	done
	kubectl apply -k deploy/k8s/geo-lb

## Run real 5-region (3 US + 2 EU) live-cluster Sovereign E2E test suite inside Kubernetes
e2e-live:
	docker build --target sovereign-e2e -t sovereign-e2e:local .
	kind load docker-image sovereign-e2e:local --name $(CLUSTER_NAME)
	kubectl delete job sovereign-e2e-runner -n geo-edge --ignore-not-found
	kubectl apply -f deploy/k8s/e2e-job.yaml
	kubectl wait --for=condition=complete --timeout=300s job/sovereign-e2e-runner -n geo-edge
	kubectl logs -n geo-edge job/sovereign-e2e-runner

## Tear down local 5-region sovereign kind cluster
k8s-down:
	kind delete cluster --name $(CLUSTER_NAME)
