SHELL := bash
.SHELLFLAGS := -euo pipefail -c

GO ?= go
BIN ?= bin/stutter
PKG ?= ./cmd/stutter
# The build's cgo switch, deliberately a plain assignment: a CGO=1 on make's command line overrides
# it (a dynamic artifact a test asks for by name), one in the environment does not, so no shell can
# silently make the release dynamic.
CGO = 0
# Coverage instrumentation, a plain assignment like CGO: only a COVER=1 on make's command line builds
# an instrumented binary, which only the compose-path coverage audit asks for.
COVER = 0
# Which packages make test runs: all, unit (every package but the acceptance tree) or acceptance. CI
# gives each of the last two a job of its own; locally both run. The acceptance packages drive whole
# checks through the binary, far past go test's default bound, one package at a time: each already
# runs as many checks at once as the engine can hold.
TEST_SET ?= all
ACCEPTANCE_TIMEOUT ?= 3h
# CI spreads the acceptance tree over runners: ACCEPTANCE_SHARD names one runner's share, and empty runs
# the whole tree. A package too long for one runner is cut into shares <package>-1 … <package>-N by
# top-level test name: each share but the last runs the names its SHARE_ lists, and the last skips every
# listed name, so a test runs in exactly one share — a new or renamed one in the last. Tests that share
# one cached check are never listed, so they stay together in the last. rest is every acceptance package
# not cut, so a new package runs there unlisted. The cut balances wall time measured at four CPUs.
ACCEPTANCE_SHARD ?=
ACCEPTANCE_SHARDS := deletion-1 deletion-2 toyflags-1 toyflags-2 variants-1 variants-2 variants-3 variants-4 rest
SHARE_deletion-1 := TestADSNDecoyIsNeverConnectedTo TestADotEnvProjectNameCreatesNoForeignTag \
	TestAKilledCheckIsSweptByTheNext TestASecondInterruptThroughTheBinaryLeavesTheRestToTheSweep \
	TestAnInterruptAfterTheFirstConsumerKeepsTheReport TestTwoConcurrentChecksKeepTheirSoloVerdicts
SHARE_toyflags-1 := TestAProfileRendersItsServices TestEveryRoleButAttachedIsClassified TestMaxRunsIsPerConsumer \
	TestProbeStartOwnershipThroughTheBinary TestStreamOwnershipThroughTheBinary
SHARE_variants-1 := TestALineageDatastoreBehindAMountedDSNIsObserved TestAnUntrustingClientStopsTheCheck \
	TestArgumentRefusalsNeverReachDocker TestEgressStopsThroughTheBinary TestOutcomeRowsThroughTheBinary \
	TestSiblingsAndUnusedServicesAreNeverStarted TestTheBuildRouteMovesNoTag TestTheKitchenSinkTargetIsAudited \
	TestTheLineCounterIsRestoredEveryStart TestXStutterInTwoFilesIsRefusedOnTheFloorBinary
SHARE_variants-2 := TestABindEditedDuringTheCheckWithholdsEveryVerdict \
	TestAHalfClosedRequestGetsItsReplyThroughTheRelay TestAResetDatabaseUpstreamIsNamedThroughTheBinary \
	TestASentinelInEveryInputNeverLeaks TestCommandsWithoutAReportExitByTheirRow TestEachRefusedClassExitsThree \
	TestEnginePreconditionsRefuseThroughTheBinary TestProvisioningFailuresExitThree TestSharedMountsRenderInTheHeader \
	TestStorageRefusalsMutateNothing TestStreamOwnershipFailuresExitThree TestTheOrdersHoldOnTheProductionPath
SHARE_variants-3 := TestAForeignContainerCannotReachTheBusProxy TestAJobCreatesTheStreamOverTheSeedBus \
	TestAKilledDependencyStopsTheRun TestALateListeningDependencyIsAwaited TestAPostgresKeepingDataInItsVolumeIsRefused \
	TestAnExternalDatastoreHostRefusesTheCheck TestAnSRVLookupStopsTheCheck TestAnUnusableStateDirectoryRefusesTheCheck \
	TestBindGuardsThroughTheBinary TestEveryListedRuntimeTrustsTheStub TestEveryReachableRowHasACase \
	TestTargetExitsThroughTheBinary
empty :=
space := $(empty) $(empty)
comma := ,
alternation = $(subst $(space),|,$(strip $(1)))
package_of = $(firstword $(subst -, ,$(1)))
ACCEPTANCE_CUT := $(sort $(foreach s,$(filter-out rest,$(ACCEPTANCE_SHARDS)),$(call package_of,$(s))))
ifeq ($(ACCEPTANCE_SHARD),)
ACCEPTANCE_PKGS := ./internal/acceptance/...
else ifeq ($(ACCEPTANCE_SHARD),rest)
ACCEPTANCE_PKGS = $$($(GO) list ./internal/acceptance/... | grep -v $(foreach p,$(ACCEPTANCE_CUT),-e '/$(p)$$'))
else ifneq ($(filter $(ACCEPTANCE_SHARD),$(ACCEPTANCE_SHARDS)),)
shard_package := $(call package_of,$(ACCEPTANCE_SHARD))
shard_listed := $(foreach s,$(filter $(shard_package)-%,$(ACCEPTANCE_SHARDS)),$(SHARE_$(s)))
ACCEPTANCE_PKGS := ./internal/acceptance/$(shard_package)
ACCEPTANCE_FLAGS := $(if $(SHARE_$(ACCEPTANCE_SHARD)),-run '^($(call alternation,$(SHARE_$(ACCEPTANCE_SHARD))))$$',\
	-skip '^($(call alternation,$(shard_listed)))$$')
else
$(error ACCEPTANCE_SHARD=$(ACCEPTANCE_SHARD) is none of: $(ACCEPTANCE_SHARDS))
endif
TESTGATE := $(GO) run ./tools/testgate
# The one pin of the unreachable-function check, shared by CI and the local gate; go run leaves go.mod
# untouched.
DEADCODE_VERSION := v0.50.0
# The oldest compose plugin Stutter supports, which the floor tests run against. The checksum is the
# one the release publishes for its docker-compose-linux-x86_64 asset.
COMPOSE_FLOOR_VERSION := 2.29.7
COMPOSE_FLOOR_SHA256 := 383ce6698cd5d5bbf958d2c8489ed75094e34a77d340404d9f32c4ae9e12baf0
COMPOSE_FLOOR_DIR ?= $(or $(XDG_CACHE_HOME),$(HOME)/.cache)/stutter/compose-floor-$(COMPOSE_FLOOR_VERSION)

.PHONY: all
all: fmt lint test build

.PHONY: fmt
fmt: ## Apply formatters (gci, gofumpt, golines)
	golangci-lint fmt

.PHONY: fmt-check
fmt-check: ## Fail if formatting is not clean
	golangci-lint fmt --diff

.PHONY: lint
lint: ## Run the full linter set
	golangci-lint run

.PHONY: test
test: ## Race-enabled, shuffled, uncached, with coverage; every outcome counted, any skip fails
	@if [ "$${STUTTER_TEST_DOCKER:-}" != skip ]; then \
		$(MAKE) --no-print-directory compose-floor DEST="$(COMPOSE_FLOOR_DIR)"; \
	fi
	@[ "$(TEST_SET)" = all ] || [ "$(TEST_SET)" = unit ] || [ "$(TEST_SET)" = acceptance ] || \
		{ echo "test: TEST_SET=$(TEST_SET) is not all, unit or acceptance" >&2; exit 2; }
	@# Both sets run whatever the first one's outcome; the counter judges every event of both.
	export STUTTER_TEST_COMPOSE_FLOOR="$(COMPOSE_FLOOR_DIR)/docker-compose"; { \
		if [ "$(TEST_SET)" != acceptance ]; then \
			$(GO) test -race -shuffle=on -count=1 -covermode=atomic -coverprofile=coverage.out -json \
				$$($(GO) list ./... | grep -v '/internal/acceptance/') || true; \
		fi; \
		if [ "$(TEST_SET)" != unit ]; then \
			$(GO) test -race -shuffle=on -count=1 -p 1 -timeout $(ACCEPTANCE_TIMEOUT) -json $(ACCEPTANCE_FLAGS) \
				$(ACCEPTANCE_PKGS) || true; \
		fi; \
	} | $(TESTGATE) count $(if $(filter unit,$(TEST_SET)),-audited=excluded)

.PHONY: acceptance-shards
acceptance-shards: ## Print ACCEPTANCE_SHARDS as a JSON array: CI's acceptance matrix
	@printf '[%s]\n' '$(subst $(space),$(comma),$(foreach s,$(ACCEPTANCE_SHARDS),"$(s)"))'

.PHONY: compose-floor
compose-floor: ## Install the oldest supported compose plugin as $(DEST)/docker-compose, checksum verified
	@[ -n "$(DEST)" ] || { echo "compose-floor: name the directory with DEST=<dir>" >&2; exit 2; }
	@arch="$$(uname -m)"; [ "$$arch" = x86_64 ] || \
		{ echo "compose-floor: only the x86_64 plugin is pinned; this host is $$arch" >&2; exit 1; }
	@mkdir -p "$(DEST)"; \
	if ! echo "$(COMPOSE_FLOOR_SHA256)  $(DEST)/docker-compose" | sha256sum --check --status 2>/dev/null; then \
		curl -sSfL -o "$(DEST)/docker-compose.part" \
			"https://github.com/docker/compose/releases/download/v$(COMPOSE_FLOOR_VERSION)/docker-compose-linux-x86_64"; \
		echo "$(COMPOSE_FLOOR_SHA256)  $(DEST)/docker-compose.part" | sha256sum --check --status || \
			{ echo "compose-floor: the download does not match the pinned checksum" >&2; \
			  rm -f "$(DEST)/docker-compose.part"; exit 1; }; \
		chmod 0755 "$(DEST)/docker-compose.part"; \
		mv "$(DEST)/docker-compose.part" "$(DEST)/docker-compose"; \
	fi; \
	echo "compose-floor $(COMPOSE_FLOOR_VERSION): $(DEST)/docker-compose"

.PHONY: nocontainers
nocontainers: ## Fail if a container-orchestration test library is in the module graph
	$(TESTGATE) nocontainers go.mod go.sum

.PHONY: tree-snapshot
tree-snapshot: ## Record the working tree before the suite (TREE=<file>)
	@[ -n "$(TREE)" ] || { echo "tree-snapshot: name the snapshot file with TREE=<file>" >&2; exit 2; }
	git status --porcelain=v1 -z --untracked-files=all | $(TESTGATE) tree -snapshot "$(TREE)"

.PHONY: tree-check
tree-check: ## Fail unless the suite left the tree as tree-snapshot found it (TREE=<file>)
	@[ -n "$(TREE)" ] || { echo "tree-check: name the snapshot file with TREE=<file>" >&2; exit 2; }
	git status --porcelain=v1 -z --untracked-files=all | $(TESTGATE) tree -compare "$(TREE)"

.PHONY: localproofs
localproofs: ## List the proofs CI never compiles, and fail on a production file hidden from it
	git ls-files -z '*.go' | $(TESTGATE) localproofs

.PHONY: build
build: ## Build the CLI: the one build of the product, static unless CGO=1 is passed to make
	CGO_ENABLED=$(CGO) $(GO) build -trimpath $(if $(filter 1,$(COVER)),-cover -coverpkg=./...) -o $(BIN) $(PKG)

.PHONY: static-check
static-check: ## Fail unless $(BIN) was built without cgo and has no ELF interpreter
	@hdrs="$$(readelf -l $(BIN))"; \
	interp="$$(printf '%s\n' "$$hdrs" | grep -c INTERP || true)"; \
	cgo="$$($(GO) version -m $(BIN) | awk '$$2 ~ /^CGO_ENABLED=/ { sub(/^CGO_ENABLED=/, "", $$2); print $$2 }')"; \
	echo "artifact $(BIN): CGO_ENABLED=$${cgo:-unset} INTERP=$$interp"; \
	[ "$$cgo" = 0 ] && [ "$$interp" = 0 ]

.PHONY: buildscan
buildscan: ## Fail unless the Makefile's build recipe is the only build of the product
	git ls-files -z | $(TESTGATE) builddef $(BUILDSCAN_EXTRA)

.PHONY: deadcode
deadcode: ## Fail unless the functions unreachable from the CLI equal the committed baseline
	$(GO) run golang.org/x/tools/cmd/deadcode@$(DEADCODE_VERSION) -json ./cmd/stutter | \
		$(TESTGATE) deadcode tools/testgate/deadcode-baseline.txt

.PHONY: vuln
vuln: ## Scan dependencies for known vulnerabilities
	govulncheck ./...

.PHONY: tidy
tidy: ## Fail if go.mod/go.sum are not tidy
	$(GO) mod tidy -diff

.PHONY: ci
ci: fmt-check lint buildscan deadcode localproofs nocontainers tidy test vuln build static-check ## Everything CI runs, locally

.PHONY: clean
clean:
	rm -rf bin dist coverage.out coverage.html
