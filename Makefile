SHELL := /bin/sh
.DEFAULT_GOAL := help

BIN_DIR ?= bin
GO ?= go

GOTESTSUM_VERSION ?= v1.13.0
GOLANGCI_LINT_VERSION ?= v2.14.0

.PHONY: help install-tools test test-integration lint

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*## "}; /^[a-zA-Z0-9_.-]+:.*## / {printf "  make %-18s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

install-tools: ## Install gotestsum and golangci-lint into ./$(BIN_DIR)
	mkdir -p $(BIN_DIR)
	GOBIN=$(abspath $(BIN_DIR)) $(GO) install gotest.tools/gotestsum@$(GOTESTSUM_VERSION)
	GOBIN=$(abspath $(BIN_DIR)) $(GO) install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

test: ## Run unit tests
	$(BIN_DIR)/gotestsum -- ./...

test-integration: ## Run the Postgres store and leader tests (requires Docker)
	$(GO) test -tags=integration -count=1 ./...

lint: ## Run golangci-lint
	$(BIN_DIR)/golangci-lint run ./...
