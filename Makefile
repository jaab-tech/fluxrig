# Versioning
VERSION ?= $(shell cat VERSION)
COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo "none")
DATE := $(shell date -u +"%Y-%m-%dT%H:%M:%SZ")
# Check if dirty
ifneq ($(shell git status --porcelain 2>/dev/null),)
	DIRTY := -dirty
endif

MODULE_NAME := github.com/jaab-tech/fluxrig

# Go settings
GO_FLAGS ?= -v
# Honour an explicit GOMODCACHE; otherwise use Go's shared module cache. A
# cache inside the checkout made every fresh worktree download its own copy
# (about 750 MB), read-only, which then blocked removing the worktree.
GOMODCACHE ?= $(shell go env GOMODCACHE)
export GOMODCACHE

LDFLAGS := -w -s \
	-X '$(MODULE_NAME)/pkg/version.Version=$(VERSION)' \
	-X '$(MODULE_NAME)/pkg/version.Commit=$(COMMIT)' \
	-X '$(MODULE_NAME)/pkg/version.BuildDate=$(DATE)' \
	-X '$(MODULE_NAME)/pkg/version.Dirty=$(DIRTY)'

ifeq ($(shell uname -s),Darwin)
	LDFLAGS += -extldflags=-Wl,-w
endif

.PHONY: all build build-bin test lint clean distclean help catalog

all: lint test build

# Binary-specific targets to allow parallel builds (make -j)
# Every binary links most of pkg/, so a change there must rebuild it. Depending
# only on cmd/<x> (as these rules once did) left a binary stale after a pkg edit,
# and a stale binary makes a test exercise the old code silently. The generated
# OpenAPI docs are excluded: they are a build output, not an input.
GO_LIB := $(shell find pkg -name "*.go" -not -path "pkg/mixer/api/docs/*")

bin/fluxrig: catalog $(shell find cmd/fluxrig -name "*.go") $(GO_LIB)
	@echo "Building fluxrig..."
	@mkdir -p bin
	CGO_ENABLED=0 go build $(GO_FLAGS) -ldflags "$(LDFLAGS)" -o bin/fluxrig ./cmd/fluxrig

bin/fluxrig-mixer: catalog openapi $(shell find cmd/fluxrig-mixer -name "*.go") $(GO_LIB)
	@echo "Building fluxrig-mixer..."
	@mkdir -p bin
	go build $(GO_FLAGS) -ldflags "$(LDFLAGS)" -o bin/fluxrig-mixer ./cmd/fluxrig-mixer

bin/iso8583-tool: $(shell find cmd/iso8583-tool -name "*.go") $(GO_LIB)
	@echo "Building iso8583-tool..."
	@mkdir -p bin
	go build -o bin/iso8583-tool ./cmd/iso8583-tool

# ── Lean variant (-tags nobento) ─────────────────────────────────────────────
# The Bento gear is ~15 MiB of the ~39 MiB stripped Rack binary (~39%, linux/amd64)
# and pulls protobuf, cue, avro and gojq transitively. Deployments that do not use the
# `bento` gear can ship these instead. A scenario declaring `type: bento` fails
# loudly ("unknown gear type: bento") on a lean binary rather than misbehaving.
bin/fluxrig-lite: catalog $(shell find cmd/fluxrig -name "*.go")
	@echo "Building fluxrig-lite (no bento)..."
	@mkdir -p bin
	CGO_ENABLED=0 go build $(GO_FLAGS) -tags nobento -ldflags "$(LDFLAGS)" -o bin/fluxrig-lite ./cmd/fluxrig

# Only the Rack has a lean variant. The Mixer links pkg/gears too, for the gear
# catalog it serves, so it carries Bento as well and a `nobento` Mixer is a
# different, smaller binary. No target builds one.
build-lite: bin/fluxrig-lite ## Build the lean Rack without the Bento gear
	@echo "--------------------------------------------------"
	@echo "Lean Build Complete (-tags nobento)"
	@ls -lh bin/fluxrig-lite | awk '{printf "  %-28s %s\n", $$9, $$5}'
	@echo "--------------------------------------------------"

build-all-variants: build-bin build-lite ## Build all variants: full and lean
	@echo "--------------------------------------------------"
	@ls -lh bin/fluxrig bin/fluxrig-lite bin/fluxrig-mixer 2>/dev/null | awk '{printf "  %-28s %s\n", $$9, $$5}'
	@echo "--------------------------------------------------"

build: lint bin/fluxrig bin/fluxrig-mixer bin/iso8583-tool ## Build all binaries
	@echo "--------------------------------------------------"
	@echo "Build Complete ($(VERSION))"
	@echo "--------------------------------------------------"

build-bin: bin/fluxrig bin/fluxrig-mixer bin/iso8583-tool ## Build all binaries without linting
	@echo "--------------------------------------------------"
	@echo "Build Complete (No Lint)"
	@echo "--------------------------------------------------"

# Workspace sync destinations — set in .env.local (gitignored, never committed).
# Copy .env.local.example to .env.local and set paths for your local setup.
# Targets that use these variables skip silently when left unset.
-include .env.local
LOG_CATALOG   ?=
OPENAPI_DEST  ?=
STATIC_SYNC_DIR ?=
GEAR_DOCS_DIR ?=

# sim_source and sim_responder are enterprise gears: this binary does not contain
# them, and fluxrig-ent refreshes their pages with its own `make gear-docs`.
gear-docs: build-bin ## Refresh AUTOGEN manifest sections in the gear reference docs
	@if [ -z "$(GEAR_DOCS_DIR)" ]; then \
		echo "Skipping gear docs (GEAR_DOCS_DIR not set — configure .env.local)"; \
	else \
		echo "Refreshing gear manifest docs in $(GEAR_DOCS_DIR)..."; \
		./bin/fluxrig gears doc --write "$(GEAR_DOCS_DIR)" --skip-types sim_source,sim_responder,sim_load; \
	fi

catalog: ## Generate log message catalog
	@# The redirect target MUST stay quoted. The shell parses this whole if/else
	@# before running it, so an unquoted empty $(LOG_CATALOG) becomes `> ` — a
	@# syntax error that kills the recipe even when the skip branch would be taken
	@# (i.e. `make build` failed on any checkout without .env.local, such as CI).
	@if [ -z "$(LOG_CATALOG)" ]; then \
		echo "Skipping log catalog (LOG_CATALOG not set — configure .env.local)"; \
	else \
		echo "Generating log catalog..."; \
		go run scripts/catalog_logs.go > "$(LOG_CATALOG)" || true; \
	fi

test: ## Run unit tests with race detection and coverage
	@echo "Running tests..."
	@mkdir -p test/test_logs
	go test -race -ldflags "$(LDFLAGS)" -coverprofile=test/test_logs/coverage.out $$(go list ./... | grep -v '/test/utils' | grep -v 'cmd/fluxrig$$' | grep -v 'cmd/fluxrig-mixer$$')
	@go tool cover -func=test/test_logs/coverage.out | grep total | awk '{print "Total Coverage: " $$3}'

check-no-binaries: ## Fail if a compiled executable is tracked in git
	@./scripts/check_no_binaries.sh

check-no-internal-leaks: ## Fail if a mirrored file names internal-only infrastructure
	@./scripts/check_no_internal_leaks.sh

# The Rack is built with CGO_ENABLED=0 so it runs from a scratch container and
# on any Linux. One import of the DuckDB store, however indirect, breaks that and
# triples its size, and nothing else fails: the guard names the chain instead.
check-rack-no-cgo: ## Fail if the Rack binary links a package that needs cgo
	@if go list -deps ./cmd/fluxrig | grep -q 'duckdb'; then \
		echo "check-rack-no-cgo: cmd/fluxrig links DuckDB. Find the import with:"; \
		echo "  go list -deps -f '{{.ImportPath}}: {{join .Imports \" \"}}' ./cmd/fluxrig | grep store/duckdb"; \
		exit 1; \
	fi
	@CGO_ENABLED=0 go build -o /dev/null ./cmd/fluxrig

lint: check-no-binaries check-no-internal-leaks check-rack-no-cgo ## Run golangci-lint
	@echo "Linting..."
	@if command -v golangci-lint >/dev/null; then \
		golangci-lint run ./...; \
	else \
		$(shell go env GOPATH)/bin/golangci-lint run ./...; \
	fi

install: build ## Install binaries to $GOPATH/bin
	@echo "Installing..."
	cp bin/fluxrig $(shell go env GOPATH)/bin/fluxrig
	cp bin/fluxrig-mixer $(shell go env GOPATH)/bin/fluxrig-mixer
	@echo "Installed to $(shell go env GOPATH)/bin"

verify: build ## Run quick E2E verification script
	@./test/debug_e2e.sh

regression: build ## Run full E2E regression suite (Consolidated Runner)
	@echo "--------------------------------------------------"
# The suites shell out to a few tools. Without them they fail on their own terms:
# a missing duckdb reports "Rack not found in DB snapshot", which reads as a Rack
# that never registered rather than as a missing tool. Say what is absent first.
	@missing=""; \
	command -v duckdb  >/dev/null || missing="$$missing\n  duckdb   reads the Mixer store        (group_a, group_b, segments)                       https://duckdb.org/docs/installation/"; \
	command -v zig     >/dev/null || missing="$$missing\n  zig      builds the Wasm payload      (12_wasm_polyglot)                                https://ziglang.org/download/"; \
	command -v tshark  >/dev/null || missing="$$missing\n  tshark   replays the PCAP samples     (group_a's ISO 8583 phases)                        apt install tshark"; \
	command -v nc      >/dev/null || missing="$$missing\n  nc       talks to a gear's TCP port   (coatcheck, io_tcp)                                apt install netcat-openbsd"; \
	command -v lsof    >/dev/null || missing="$$missing\n  lsof     clears the test ports        (every segment)                                    apt install lsof"; \
	if [ -n "$$missing" ]; then \
		echo "Missing prerequisites for the regression suite:"; \
		printf "$$missing\n"; \
		exit 1; \
	fi
	@echo "Running Regression Suite (Consolidated)..."
	@test/e2e/run_consolidated.sh

clean: ## Remove local build artifacts (Fast)
	@echo "Cleaning local artifacts..."
	rm -rf bin/
	rm -rf test/test_logs/
	@# /tmp/fluxrig is left alone: it holds the runs, and the evidence, of every
	@# checkout and session on the host.
	# Clean E2E test artifacts (recursive data/logs)
	find test/e2e -name "data" -type d -exec rm -rf {} +
	find test/e2e -name "logs" -type d -exec rm -rf {} +
	find test/e2e -name "*.log" -delete
	rm -rf test/e2e/*/work
	rm -rf test/e2e/*/work_*
	# Clean comprehensive test artifacts
	rm -rf pkg/ingest/comprehensive-mixer/
	rm -rf pkg/ingest/test-mixer/
	$(MAKE) clean-robot
	rm -rf test_data/
	rm -rf data/
	rm -rf logs/
	rm -f coverage.out
	rm -f *.log
	rm -f stdout
	rm -f mixer_debug.pid
	rm -f fluxrig_test.toml
	rm -f cluster.key
	rm -f cluster.key.pub
	@# LOG_CATALOG is deliberately not removed here. It resolves to a path inside
	@# the ops repository where the catalog is a tracked file, so deleting it makes
	@# `make clean` stage a deletion in a sibling repo. `make catalog` regenerates it.
	rm -f pkg/mixer/api/docs/.generated

distclean: clean ## Full cleanup including caches (Slow)
	@echo "Cleaning caches..."
	@# An older checkout may still hold an in-tree module cache. Clean that
	@# one by path: a bare `go clean -modcache` now empties the shared cache
	@# every checkout and agent on this machine uses.
	@if [ -d .gomod_cache ]; then GOMODCACHE=$(CURDIR)/.gomod_cache go clean -modcache; fi
	rm -rf .gomod_cache
	go clean -cache

examples-validate: ## Validate example configuration files
	@echo "Validating example configs..."
	go run scripts/validate_examples/main.go examples/configs/fluxrig.toml.example
	go run scripts/validate_examples/main.go examples/configs/fluxrig-mixer.toml.example

# Python / Test Automation
VENV := .venv
PIP := $(VENV)/bin/pip
ROBOT := $(VENV)/bin/robot

$(VENV):
	@echo "Creating Python virtual environment..."
	python3 -m venv $(VENV)
	$(PIP) install --upgrade pip
	$(PIP) install -r test/robot/requirements.txt

test-api: $(VENV) build ## Run Robot Framework API tests
	@echo "Running API tests..."
	# Start Mixer in background
	@mkdir -p test/test_logs
	@./bin/fluxrig-mixer > test/test_logs/mixer.log 2>&1 & echo $$! > mixer.pid; \
	PID=$$(cat mixer.pid); \
	echo "Mixer started with PID $$PID"; \
	sleep 2; \
	$(ROBOT) --outputdir test/robot/api test/robot/api/api_tests.robot || EXIT_CODE=$$?; \
	kill $$PID; \
	rm mixer.pid; \
	exit $$EXIT_CODE

test-scenarios: $(VENV) build ## Run Robot Framework Scenarios (Multi-Rack)
	@echo "Running Scenario tests..."
	@mkdir -p test/robot/scenarios
	$(ROBOT) --outputdir test/robot/scenarios test/robot/scenarios/setup_scenarios.robot

# Each Robot target checks the ports its own suite binds, just before it runs:
# a suite that finds one taken would talk to somebody else's service.
# The ports are written unmoved; FLUXRIG_TEST_PORT_OFFSET moves them, as it moves
# the suite's own (test/robot/README.md).
PORTS_FREE := bash test/robot/ports_free.sh

robot-prep: ## Check that the ports the Robot suites share are free (kills nothing)
	@$(PORTS_FREE) 4222 8090 8583 8590 54321

ROBOT_VENV := test/robot/.venv

.PHONY: test-robot-events

test-robot-events: ## Check the Robot run events listener (no binaries, no ports)
	@test -d $(ROBOT_VENV) || (python3 -m venv $(ROBOT_VENV) && $(ROBOT_VENV)/bin/python3 -m pip install -q -r test/robot/requirements.txt)
	@$(ROBOT_VENV)/bin/python3 test/robot/lib/run_events_check.py

help: ## Display this help screen
	@grep -h -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-30s\033[0m %s\n", $$1, $$2}'
# Robot Framework (Validation)
.PHONY: robot
robot: build-bin iso8583-tool ## Run Robot Framework validation suite
	@echo "Running Robot Framework tests..."
	@cd test/robot && ./run.sh




.PHONY: clean-robot
clean-robot: ## Clean Robot Framework artifacts
	@rm -rf test/robot/.venv
	@rm -rf test/robot/results # Legacy symlink
	@rm -f test/robot/log.html test/robot/report.html test/robot/output.xml
	@find test/robot -name "results" -type l -delete
	@find test/robot -name "work" -type l -delete

.PHONY: openapi
openapi: pkg/mixer/api/docs/.generated ## Generate the OpenAPI specification

# The spec is generated straight from main.go, whose @version annotation stays
# at the 0.0.0-dev placeholder. Stamping the real version here would make the
# checked-in swagger.yaml and docs.go differ from HEAD on every build between
# releases, and the release refuses to run against a dirty tree. The served
# spec reports the real version instead: pkg/mixer/api/server.go assigns it to
# docs.SwaggerInfo.Version from the same ldflag the rest of the binary uses.
# Every API source file carries swag annotations, and the spec also describes
# the config structs, so it depends on both. A missing file leaves the spec
# stale without a word.
pkg/mixer/api/docs/.generated: cmd/fluxrig-mixer/main.go $(filter-out %_test.go,$(wildcard pkg/mixer/api/*.go)) $(filter-out %_test.go,$(wildcard pkg/config/*.go))
	@echo "Generating OpenAPI spec..."
	@mkdir -p pkg/mixer/api/docs
	@if command -v swag >/dev/null; then \
		swag init -g main.go -d cmd/fluxrig-mixer,pkg/mixer/api --parseDependency --parseInternal --packagePrefix $(MODULE_NAME) -o pkg/mixer/api/docs --outputTypes yaml,go; \
	else \
		$(shell go env GOPATH)/bin/swag init -g main.go -d cmd/fluxrig-mixer,pkg/mixer/api --parseDependency --parseInternal --packagePrefix $(MODULE_NAME) -o pkg/mixer/api/docs --outputTypes yaml,go; \
	fi
	@touch pkg/mixer/api/docs/.generated
	@echo "Spec generated at pkg/mixer/api/docs/"

# Copying the spec into the sibling docs repositories is deliberate, not a
# side effect of building: the copy there is a release artifact carrying a real
# version, and a developer build overwriting it with the placeholder leaves
# those repositories dirty. The release publishes its own stamped copy.
.PHONY: openapi-sync
openapi-sync: openapi ## Copy the generated spec into the docs repos (needs OPENAPI_DEST in .env.local)
	@if [ -z "$(OPENAPI_DEST)" ]; then \
		echo "Nothing to sync — OPENAPI_DEST not set in .env.local"; \
	else \
		mkdir -p $$(dirname $(OPENAPI_DEST)); \
		cp pkg/mixer/api/docs/swagger.yaml $(OPENAPI_DEST); \
		if [ -n "$(STATIC_SYNC_DIR)" ]; then \
			mkdir -p $(STATIC_SYNC_DIR); \
			cp pkg/mixer/api/docs/swagger.yaml $(STATIC_SYNC_DIR)/openapi.yaml; \
			echo "Synced static spec to $(STATIC_SYNC_DIR)/openapi.yaml"; \
		fi; \
		echo "Synced spec to $(OPENAPI_DEST)"; \
	fi

.PHONY: iso8583-tool
iso8583-tool: ## Build iso8583-tool (Load Gen & Echo Server)
	@echo "Building iso8583-tool..."
	@go build -o bin/iso8583-tool ./cmd/iso8583-tool

test-robot-perf: build-bin iso8583-tool ## Run Robot Performance Suite
	@echo "Running Robot Performance Suite (Staged Load)..."
	@./test/robot/run.sh test/robot/suites/iso8583/server_staged_load.robot

test-robot-iso: build-bin iso8583-tool ## Run Robot ISO8583 Suite
	@$(PORTS_FREE) 4222 8090 8583
	@echo "Running Robot ISO8583 Suite (Validation)..."
	@./test/robot/run.sh test/robot/suites/iso8583/server_validation.robot

test-robot-validation-rules: robot-prep build-bin ## Run Robot Spec Validation Suite (what a spec's rules do to real traffic)
	@$(PORTS_FREE) 4222 8090 8601 8602 8603
	@echo "Running Spec Validation Rules Suite..."
	@cd test/robot && ./run.sh suites/iso8583/validation_rules.robot

test-robot-tlv: build-bin iso8583-tool ## Run Robot ISO8583 TLV Fidelity Suite
	@$(PORTS_FREE) 4222 8090 8583
	@echo "Running Robot ISO8583 TLV Fidelity Suite..."
	@./test/robot/run.sh test/robot/suites/iso8583/tlv_fidelity.robot

test-robot-coatcheck: build-bin ## Run Robot Coatcheck Suite
	@$(PORTS_FREE) 4222 8090 8583 54321
	@echo "Running Robot Coatcheck Suite..."
	@./test/robot/run.sh test/robot/suites/iso8583/coatcheck_loop.robot

test-robot-topology: robot-prep build-bin ## Run Robot Topology Suite
	@$(PORTS_FREE) 4222 8090 9110
	@echo "Running Topology Test..."
	@cd test/robot && ./run.sh suites/topology/cross_rack.robot

test-robot-reload: robot-prep build-bin ## Run Robot Reload Suite (a scenario reload loses no message on a guaranteed wire)
	@$(PORTS_FREE) 4222 8090
	@echo "Running Reload Test..."
	@cd test/robot && ./run.sh suites/reload/reload.robot

test-robot-operator-actions: robot-prep build-bin ## Run Robot Operator Actions Suite (pause, resume, restart, inject, tap viewers, retire, Rack log level and shutdown)
	@$(PORTS_FREE) 4222 8090
	@echo "Running Operator Actions Test..."
	@cd test/robot && ./run.sh suites/operator_actions/operator_actions.robot

test-robot-specs: robot-prep build-bin ## Run Robot Spec Suite (the contract a spec states, and the documents derived from it)
	@$(PORTS_FREE) 4222 4232 4233 8090 8095 8096
	@echo "Running Spec Suite..."
	@cd test/robot && ./run.sh suites/specs

# The HA testbed: three stock NATS servers, three Mixers in external mode and
# two Racks in Docker, at the cross-site latency profile, with TLS and the
# permissions of each Rack. It runs on its own, like the load and chaos
# suites: it is sized for a quiet machine. Needs Docker with NET_ADMIN.
.PHONY: test-ha
test-ha: ## Run the Mixer HA testbed (Docker): Mixer and NATS faults, cut-offs, events, permissions
	@PROFILE=$${PROFILE:-latam} test/ha/mixers/run.sh

# The soak test: a Mixer and two Racks under a steady load for 30 minutes, with
# a restart of the Mixer, then a check of what was stored and what it cost. The
# nightly runs it. SOAK_SECONDS=60 makes a quick run. It picks free ports.
.PHONY: test-soak
test-soak: build-bin ## Run the soak test: nothing lost, nothing twice, no growth (SOAK_SECONDS, SOAK_RATE)
	@python3 -m unittest discover -s test/soak -p 'test_*.py'
	@python3 test/soak/soak.py

# The NATS chaos testbed: stock JetStream nodes in Docker, faults between
# them, the failover tool measuring write unavailability and lost writes per
# scenario. Needs Docker with NET_ADMIN. Runs on its own like test-ha.
.PHONY: test-ha-failover
test-ha-failover: ## Run the NATS HA chaos testbed (Docker): partitions, loss, write unavailability
	@test/ha/testbed/run.sh

test-robot-telemetry: robot-prep build-bin ## Run Robot Telemetry Suite
	@$(PORTS_FREE) 4222 8090
	@echo "Running Telemetry Coverage Test..."
	@cd test/robot && ./run.sh suites/telemetry/force_log_coverage.robot

test-robot-billpay: robot-prep build-bin iso8583-tool ## Run Robot ISO 8583 to ISO 20022 bridge suite (the tutorial, run as written)
	@$(PORTS_FREE) 4222 7020 8090 8583
	@echo "Running the ISO 8583 to ISO 20022 bridge suite..."
	@cd test/robot && ./run.sh suites/billpay_rtp

test-robot-conn-events: robot-prep build-bin ## Run Robot Connection Events Suite
	@$(PORTS_FREE) 4222 8090 8888 18891
	@echo "Running Connection Events Suite..."
	@cd test/robot && ./run.sh suites/conn_events

test-robot-conductor: robot-prep build-bin iso8583-tool ## Run Robot Conductor Suite (payment switch: stress + chaos)
	@echo "Running Conductor Stress + Chaos Suite (chaos needs toxiproxy-server on PATH)..."
	@cd test/robot && ./run.sh suites/conductor

# Pins the most recent Robot run into the documentation site: the report and log
# verbatim under static/, plus a summary the page renders as text.
#
# What lands is a snapshot, not a live status, and an existing one is left alone
# unless REPLACE=1. Re-publishing on every local run would rewrite half a
# megabyte of HTML in the repository each time without telling a reader anything
# new, so replacing a pinned run is a decision rather than a habit.
#
# Failing runs are published too, deliberately. A report that only appears when
# it is green tells a reader nothing about whether the suite is green.
robot-publish: ## Pin the latest Robot run into the docs site (usage: make robot-publish SUITE=roaming [REPLACE=1])
	@if [ -z "$(SUITE)" ]; then echo "SUITE is required, e.g. make robot-publish SUITE=roaming"; exit 1; fi
	@if [ -z "$(ROBOT_REPORTS_STATIC)" ] || [ -z "$(ROBOT_REPORTS_GENERATED)" ] || [ -z "$(ROBOT_PUBLISH_PYTHON)" ] || [ -z "$(ROBOT_PUBLISH_SCRIPT)" ]; then \
		echo "Skipping (ROBOT_REPORTS_* / ROBOT_PUBLISH_* not set - configure .env.local)"; \
	else \
		latest=$$(ls -dt /tmp/fluxrig/robot_run_*/results 2>/dev/null | head -1); \
		if [ -z "$$latest" ]; then echo "No Robot run found under /tmp/fluxrig"; exit 1; fi; \
		echo "Publishing $$latest as '$(SUITE)'..."; \
		flag=""; [ -n "$(REPLACE)" ] && flag="--replace"; \
		$(ROBOT_PUBLISH_PYTHON) $(ROBOT_PUBLISH_SCRIPT) \
			$$flag "$(SUITE)" "$$latest" "$(ROBOT_REPORTS_STATIC)" "$(ROBOT_REPORTS_GENERATED)"; \
	fi

test-robot-roaming: robot-prep build-bin ## Run Robot Roaming Enrichment Suite (network signal, with a CAMARA simulator)
	@$(PORTS_FREE) 4222 8090 8586 18590 19500
	@echo "Running Roaming Enrichment Suite..."
	@cd test/robot && ./run.sh suites/roaming/roaming.robot

test-robot-roaming-stress: robot-prep build-bin ## Run Robot Roaming Stress Suite (correlation under load; runs on its own, not in test-robot)
	@$(PORTS_FREE) 4222 8090 8586 18590 19500
	@echo "Running Roaming Stress Suite..."
	@cd test/robot && ./run.sh suites/roaming/stress_load.robot

test-robot: test-robot-iso test-robot-tlv test-robot-coatcheck test-robot-topology test-robot-reload test-robot-operator-actions test-robot-telemetry test-robot-roaming test-robot-specs test-robot-validation-rules test-robot-billpay test-robot-conn-events ## Run the functional Robot suites (the performance and chaos suites run on their own)

# The hermetic subset: fast suites with hermetic dependencies only (pip
# packages, no zig, no toxiproxy, no duckdb CLI, no external simulator).
# The nightly workflow runs it next to the full shell regression; the full
# set above runs locally and gates a release. It does not gate a merge.
test-robot-ci: robot-prep build-bin test-robot-iso test-robot-telemetry test-robot-specs ## Run the CI-gated Robot subset (fast, hermetic)

test-robot-staged: robot-prep build-bin ## Run Robot Staged Load Suite (QoS Validation)
	@echo "Running Staged Load Test..."
	@cd test/robot && ./run.sh suites/iso8583/server_staged_load.robot

test-robot-validation: robot-prep build-bin ## Run Robot Server Validation
	@echo "Running Server Validation..."
	@cd test/robot && ./run.sh suites/iso8583/server_validation.robot
