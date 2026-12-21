SHELL := /usr/bin/env bash

GO ?= go
GOFLAGS ?= $(if $(wildcard vendor),-mod=vendor,)
LEAN ?= /root/.elan/bin/lean

.PHONY: test vet fuzz-oracle build-oracle gen-contracts check-contracts verify-lean build-orcad build-orca build-desktop build-frontend

test:
	$(GO) test $(GOFLAGS) -race ./...

vet:
	$(GO) vet $(GOFLAGS) ./...

fuzz-oracle:
	$(GO) test $(GOFLAGS) -tags leanoracle -fuzz=. -fuzztime=15s ./...

build-oracle:
	./scripts/build-lean-oracle.sh

gen-contracts:
	$(GO) run $(GOFLAGS) ./scripts/gen-contracts

check-contracts:
	$(GO) run $(GOFLAGS) ./scripts/gen-contracts --check

verify-lean:
	@set -euo pipefail; \
	for f in formal/*.lean; do \
		echo "Checking $$f"; \
		$(LEAN) "$$f"; \
	done; \
	if grep -rnE '\b(sorry|axiom|native_decide)\b' formal/*.lean; then \
		echo "ERROR: forbidden Lean keyword found in formal/*.lean" >&2; \
		exit 1; \
	fi

build-orcad:
	CGO_ENABLED=0 $(GO) build $(GOFLAGS) -o bin/orcad ./cmd/orcad

build-orca:
	CGO_ENABLED=0 $(GO) build $(GOFLAGS) -o bin/orca ./cmd/orca

build-desktop:
	$(GO) build $(GOFLAGS) -tags desktop -o bin/orca-desktop ./cmd/orca-desktop

build-frontend:
	cd upstream && ./node_modules/.bin/vite build --config ../frontend/vite.config.ts
