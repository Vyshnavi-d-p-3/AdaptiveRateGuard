.PHONY: all build test run proto clean docker-up docker-down

# Default
all: build test

# Generate Go code from proto definitions
proto:
	protoc --go_out=. --go_opt=paths=source_relative \
	       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
	       proto/ratelimit.proto

# Build the gRPC server binary
build:
	go build -o bin/server ./cmd/server

# Run all Go tests
test:
	go test ./... -v -race -timeout 30s

# Run locally (requires Redis on localhost:6379)
run:
	CONFIG_PATH=configs/rules.yaml go run ./cmd/server

# Start full stack with Docker Compose
docker-up:
	docker-compose up --build -d
	@echo "gRPC:       localhost:50051"
	@echo "Prometheus: localhost:9091"
	@echo "Grafana:    localhost:3000  (admin/admin)"

# Stop Docker stack
docker-down:
	docker-compose down

# Install Python predictor dependencies
predictor-install:
	pip install -r requirements.txt

# Run Python predictor
predictor-run:
	python internal/predictor/predictor.py \
		--redis-url redis://localhost:6379 \
		--history-file data/traffic_history.json \
		--poll-interval 30

# Lint Go code
lint:
	golangci-lint run ./...

clean:
	rm -rf bin/
