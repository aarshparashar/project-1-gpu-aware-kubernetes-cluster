.PHONY: test vet build compose-up compose-down smoke kind-up kind-down load

test:
	go test -race ./...

vet:
	go vet ./...

build:
	mkdir -p build
	CGO_ENABLED=0 go build -o build/control-plane ./control_plane
	CGO_ENABLED=0 go build -o build/worker ./worker

compose-up:
	docker compose -f deploy/compose/docker-compose.yml up -d --build

compose-down:
	docker compose -f deploy/compose/docker-compose.yml down -v

smoke:
	bash scripts/smoke_test.sh

load:
	bash scripts/load_gen.sh

kind-up:
	kind create cluster --config deploy/kind/kind-config.yaml
	docker build -t gpu-control-plane:dev -f control_plane/Dockerfile .
	docker build -t gpu-worker:dev -f worker/Dockerfile .
	kind load docker-image gpu-control-plane:dev gpu-worker:dev --name gpu-sim
	kubectl apply -k deploy/k8s/base
	kubectl -n gpu-sim rollout status deploy/control-plane --timeout=180s
	kubectl -n gpu-sim rollout status deploy/prometheus --timeout=180s
	kubectl -n gpu-sim rollout status statefulset/worker-a100 --timeout=180s

kind-down:
	kind delete cluster --name gpu-sim
