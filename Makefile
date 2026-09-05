SHELL := /bin/bash
GO    := go

# The Go race detector needs CGO with a 64-bit C toolchain. Windows boxes
# that only ship a 32-bit MinGW can point W64DEVKIT at a portable
# w64devkit install (see README); on Linux/macOS these vars are ignored.
W64DEVKIT ?= ../.tools/w64devkit/w64devkit
GOCC      ?= $(W64DEVKIT)/bin/gcc.exe
RACEENV   := CGO_ENABLED=1 CC="$(GOCC)" PATH="$(W64DEVKIT)/bin:$$PATH"

.PHONY: build test bench race vet tidy run compose-up compose-down certs clean

build:
	$(GO) build -o bin/gateway.exe ./cmd/gateway
	$(GO) build -o bin/mockupstream.exe ./cmd/mockupstream

test:
	$(GO) test ./...

race:
	$(RACEENV) $(GO) test -race ./...

bench:
	$(RACEENV) $(GO) test -bench=. -benchmem -run=^$$ -race ./internal/proxy ./internal/limiter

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
