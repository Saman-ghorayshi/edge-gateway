SHELL := /bin/bash
GO    := go

.PHONY: build test bench race vet tidy run compose-up compose-down certs clean

build:
	$(GO) build -o bin/gateway.exe ./cmd/gateway
	$(GO) build -o bin/mockupstream.exe ./cmd/mockupstream

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

bench:
	$(GO) test -bench=. -benchmem -run=^$$ -race ./internal/proxy ./internal/limiter

vet:
	$(GO) vet ./...

tidy:
	$(GO) mod tidy

run:
	$(GO) run ./cmd/gateway

compose-up:
	docker compose -f deploy/docker-compose.yml up --build -d

compose-down:
	docker compose -f deploy/docker-compose.yml down -v

certs:
	bash deploy/certs/gen-certs.sh

clean:
	rm -rf bin
