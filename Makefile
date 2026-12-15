GO ?= go
ALL_BASES ?= 0
PYTHON ?= python3
VERSION ?= $(shell git describe --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X github.com/NotTennaPod/NotTennaPod-Server/internal/version.Version=$(VERSION)
ifndef CONTRACT_SEED
CONTRACT_SEED := $(shell $(PYTHON) -c 'import secrets; print(10000 + secrets.randbelow(2**31))')
endif

# Every test here runs at the size it declares: the size, seed and selection
# variables a shell may hold (NTP_*, apart from NTP_REQUIRE_FFMPEG, which only
# turns the media tests' skip into a failure) and GOFLAGS (-short, -run) are not
# passed on. A run that wants another size sets it on its own line.
LEFT_OUT := $(foreach v,$(filter-out NTP_REQUIRE_FFMPEG NTP_RUNNER,$(filter NTP_% GOFLAGS,$(.VARIABLES))),$(if $(value $(v)),$(v)))
unexport $(filter-out NTP_REQUIRE_FFMPEG,$(filter NTP_%,$(.VARIABLES)))
override GOFLAGS :=
export GOFLAGS

EXPORT_TIMING = TestExportBuildsDoNotSlowPushes
JOBS = $(if $(GOMAXPROCS),$(GOMAXPROCS),5)
RUN_TESTS = scripts/test-tmp.sh $(PYTHON) scripts/check_ops.py

# The server's core (docs/TESTING.md) covers the data-safety and
# fixed-rule rows of the keep list. A test file named here contributes every
# test it declares, so a test added to it joins the core; DIR:Name is one test
# and DIR:Prefix* every test of DIR with that prefix. check_ops.py core fails
# when a named file or test no longer exists, or when any of them does not
# report. CORE_PACKAGES run in full.
CORE_TESTS = \
	internal/storage/crash_test.go internal/storage/migration_history_test.go \
	'internal/storage:TestMigration*' 'internal/storage/backup*_test.go' 'internal/storage/restore*_test.go' \
	internal/storage/startup_test.go internal/storage/integrity_test.go internal/storage/keysfile_test.go \
	internal/storage/account_cascade_test.go internal/storage:TestAccountIsolation \
	internal/storage/credentials_test.go internal/storage/replace_test.go \
	internal/storage/history_test.go internal/storage/seals_test.go internal/ops/history_test.go \
	internal/ops:TestRuleVectors internal/ops/recovery_test.go internal/ops/recovery_accounts_test.go 'internal/ops/staged_*_test.go' \
	internal/ops/readiness_test.go internal/ops/replay_base_test.go internal/ops/derivation_test.go \
	internal/protocol/base_test.go internal/protocol/version2_test.go internal/protocol/version2_vectors_test.go \
	internal/auth/claims_vectors_test.go internal/storage/receipt_hash_vectors_test.go internal/storage/alive_vectors_test.go internal/api/version2_test.go \
	internal/storage/primitive_vectors_test.go internal/ops/recovery_wire_test.go internal/ops/cut_coverage_vectors_test.go internal/api/recovery2_test.go \
	internal/protocol:TestCrashDuringPushAppliesEveryOperationExactlyOnce \
	internal/importer:TestImportFlow internal/importer:TestImportResumesAfterACrash \
	internal/importer:TestResumedImportKeepsMergedChapters internal/importer:TestImportResumesAfterAStagingTimeout \
	internal/importer:TestInvalidFileReleasesTheAccount internal/importer:TestImportVectors internal/importer/replace_test.go \
	internal/export:TestExportVectors internal/export:TestServerLibrariesReimport \
	internal/api/restore_test.go internal/api/recovery_jobs_test.go internal/api/credentials_test.go internal/api/replace_test.go \
	internal/api:TestDeleteAccountCascadesAndSparesOthers

CORE_PACKAGES = ./internal/contract/... ./internal/queue ./internal/feed ./internal/backupsched

# The packages a change and medium run with -short (docs/TESTING.md,
# "Sizes"): their load tests skip, the queue's oracle runs a fifth of its
# nodes and the importer's queue budget imports its small library.
# The release runs them at full size.
SHORT_PACKAGES = internal/queue internal/ops internal/importer
SHORT_FLAGS = $(foreach p,$(SHORT_PACKAGES),--short $(p))

.PHONY: build check contract core change medium full long verify own-sizes cross-build media-acceptance acceptance-witness docker

# The tests' throwaway stores go on a RAM-backed temporary folder
# (scripts/test-tmp.sh says why and how): the same code and settings, without
# the wait for the drive at every commit. REAL_DRIVE puts a run back on the
# drive: the load and scale tests, whose times are about one.
REAL_DRIVE = env -u TMPDIR

build:
	mkdir -p .work/bin
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags '$(LDFLAGS)' -o .work/bin/nottennapod-server ./cmd/nottennapod-server

# The contract's independent definition: the Python reference against the
# vectors and the model checks.
CONTRACT_CHECKS = model selftest check_vectors selftest_protocol2 selftest_rules selftest_import selftest_export check_rules
.PHONY: contract-checks $(CONTRACT_CHECKS)
contract:
	+$(MAKE) -j$(JOBS) -k contract-checks
contract-checks: $(CONTRACT_CHECKS)
model:
	$(PYTHON) spec/conformance/model_checks.py
$(filter-out model,$(CONTRACT_CHECKS)):
	$(PYTHON) contract/reference/$@.py $(if $(filter check_%,$@),contract/vectors,$(if $(filter selftest_rules,$@),--quick))

CORE_FLAGS = $(foreach p,$(CORE_PACKAGES),--packages $(p)) $(foreach t,$(CORE_TESTS),--tests $(t))
core: own-sizes contract
	$(RUN_TESTS) core --go '$(GO)' --timeout 15m $(CORE_FLAGS) $(SHORT_FLAGS)

.PHONY: release race change-packages sequences runner-tests rerun loads recovery-timing scale-ram scale-disk
change-packages:
	NTP_REQUIRE_FFMPEG=1 NTP_REBUILD_ALL_BASES=$(ALL_BASES) $(RUN_TESTS) change-packages --go '$(GO)' --timeout 40m $(SHORT_FLAGS) \
		$(foreach p,$(SCOPE_PACKAGES),--packages $(p)) $(if $(filter 1,$(WITH_CORE)),$(CORE_FLAGS))

race:
	$(RUN_TESTS) race $(if $(filter change,$(CHECK_MODE)),--part change) --go '$(GO)' --timeout 45m $(SHORT_FLAGS) $(foreach p,$(filter-out ./...,$(SCOPE_PACKAGES)),--packages $(p))

runner-tests:
	$(PYTHON) -m unittest discover -s scripts -p test_check_ops.py

rerun: own-sizes
	$(RUN_TESTS) rerun --go '$(GO)' --previous "$$RUN" --test "$$TEST"

# On request, check every package at change sizes.
verify: own-sizes contract format vet

format:
	test -z "$$(gofmt -l cmd internal scripts/raceguard)"

vet:
	$(GO) vet ./...

medium: verify sequences
	$(RUN_TESTS) medium --go '$(GO)' --timeout 25m $(SHORT_FLAGS)
sequences:
	+$(MAKE) -j$(JOBS) -k short-api short-views
.PHONY: short-api short-views
short-api:
	NTP_READMODEL_STEPS=68 NTP_READMODEL_SEED=1 $(RUN_TESTS) select --go '$(GO)' -- $(if $(filter change,$(CHECK_MODE)),-short) -timeout 15m -run '^TestReadModelRandomCommits$$' ./internal/api
short-views:
	NTP_READMODEL_STEPS=100 NTP_READMODEL_SEED=1 $(RUN_TESTS) select --go '$(GO)' -- -timeout 10m -run '^TestIncrementalEqualsFullBuild$$' ./internal/views

# The release check. Run normal sizes once, then the drive measurements.
# Ops has its own inventory and generated cases in check.
VIEW_BUDGETS = TestApplyBudget|TestScreenBudget|TestBoundaryChangePagesAndBatches|TestTwoTabsAnchoredDeep|TestQueueSkipsHiddenPodcasts|TestContinueWitnesses
# One seed for all groups. Only the driver acquires shared-machine slots.
.PHONY: format vet other-race ops-race random-contract queue-replay ops-default packages budgets scale export-timing
change release full check: export CONTRACT_SEED := $(CONTRACT_SEED)
change release full check: own-sizes
	$(PYTHON) scripts/check_ops.py $@ --go '$(GO)' --make '$(MAKE)' --runner '$(NTP_RUNNER)' --since "$$SINCE"

packages:
	@echo "extra sequence seed: $(CONTRACT_SEED)"
	NTP_REQUIRE_FFMPEG=1 NTP_EXTRA_SEED=$(CONTRACT_SEED) $(RUN_TESTS) select --go '$(GO)' -- -timeout 45m \
		-skip '^($(VIEW_BUDGETS)|TestIncrementalEqualsFullBuildAtScale|$(EXPORT_TIMING))$$' \
		$(if $(filter-out ./...,$(SCOPE_PACKAGES)),$(filter-out ./internal/ops,$(SCOPE_PACKAGES)),$$($(GO) list ./... | grep -v '/internal/ops$$'))

budgets:
	NTP_READMODEL_BUDGETS=full $(REAL_DRIVE) $(PYTHON) scripts/check_ops.py select --go '$(GO)' -- \
		-timeout 10m -run '^($(VIEW_BUDGETS))$$' ./internal/views

scale: scale-disk scale-ram
scale-disk:
	NTP_READMODEL_SCALE=1 NTP_SCALE=1 $(REAL_DRIVE) $(PYTHON) scripts/check_ops.py select --go '$(GO)' -- -timeout 30m \
		-run '^(TestCacheElectionAtScale|TestCacheBroadChangesHeldState|TestLatestListeningBudget|TestRecoveryJobScale)$$' ./internal/views ./internal/api

.PHONY: scale-api scale-views
scale-ram:
	+$(MAKE) -j$(JOBS) -k scale-api scale-views
scale-api:
	NTP_READMODEL_SCALE=1 NTP_READMODEL_STEPS=68 $(RUN_TESTS) select --go '$(GO)' -- -timeout 45m -run '^TestReadModelRandomCommits$$' ./internal/api
scale-views:
	NTP_READMODEL_SEED=11 $(RUN_TESTS) select --go '$(GO)' -- -timeout 45m -run '^TestIncrementalEqualsFullBuildAtScale$$' ./internal/views

# Requested separately for deep history or concurrency investigations.
long: own-sizes
	$(RUN_TESTS) select --go '$(GO)' -- -race -timeout 8h -run '^TestReadModelRandomCommits$$' ./internal/api
	NTP_READMODEL_LONG=1 NTP_QUEUE_ADMISSION_LONG=1 $(REAL_DRIVE) $(PYTHON) scripts/check_ops.py select --go '$(GO)' -- -timeout 7h \
		-run '^(TestIncrementalEqualsFullBuild|TestIncrementalEqualsFullBuildAtScale|TestReadModelRandomCommits|TestCaptureIsExactThroughTheWriters|TestPtreeAgainstASortedSlice|TestQueueAdmissionMatchesTheRangeScan)$$' \
		./internal/views ./internal/views/ptree ./internal/api ./internal/storage

# Says which variables the tests do not get (LEFT_OUT, above).
own-sizes:
	$(if $(LEFT_OUT),@echo "make: not passed to the tests (they run at their own sizes): $(LEFT_OUT)",@true)

# Whole-package detector sweeps are available on request.
other-race:
	$(RUN_TESTS) other-race --timeout 4h --go '$(GO)' --race-separate internal/api:TestReadModelRandomCommits --race-separate internal/api:$(EXPORT_TIMING)

ops-race:
	$(RUN_TESTS) ops --race --timeout 5h --go '$(GO)'

random-contract:
	@echo "contract random seed: $(CONTRACT_SEED)"
	rm -rf .work/contract-random
	$(GO) run ./cmd/contract-vectors -random 10000 -seed $(CONTRACT_SEED) -out .work/contract-random
	$(PYTHON) contract/reference/check_vectors.py .work/contract-random

queue-replay:
	# The reference's queue replay against its properties, over its
	# hand-written cases (docs/CONTRACT.md, "Hand-written cases").
	$(PYTHON) contract/reference/check_queue_replay.py

RULE_DIR = $(CURDIR)/.work/rules-$(CONTRACT_SEED)
ops-default:
	mkdir -p "$(RULE_DIR)"
	$(PYTHON) contract/reference/gen_rule_cases.py "$(RULE_DIR)" --cases 40 --seed $(CONTRACT_SEED) --file rules_random_generated.json
	$(PYTHON) contract/reference/gen_rule_cases.py "$(RULE_DIR)" --recovery --cases 40 --seed 8001 --file rules_recovery_generated.json
	NTP_RULE_CASES="$(RULE_DIR)" NTP_REBUILD_ALL_BASES=$(ALL_BASES) $(RUN_TESTS) ops --part ordinary --timeout 45m --go '$(GO)'

loads recovery-timing:
	$(REAL_DRIVE) $(PYTHON) scripts/check_ops.py ops --part $@ --timeout 40m --go '$(GO)'

export-timing:
	$(REAL_DRIVE) $(PYTHON) scripts/check_ops.py select --go '$(GO)' -- -race -timeout 9m -run '^$(EXPORT_TIMING)$$' ./internal/api

# The platforms the container image runs.
cross-build:
	mkdir -p .work/bin
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 $(GO) build -trimpath -ldflags '$(LDFLAGS)' -o .work/bin/nottennapod-server-linux-arm64 ./cmd/nottennapod-server
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags '$(LDFLAGS)' -o .work/bin/nottennapod-server-linux-amd64 ./cmd/nottennapod-server

# The media acceptance needs ffmpeg and ffprobe (PROTOCOL §13): here the
# compatibility tests fail instead of skipping without them. Both scoped
# checks also require the media tools whenever they select this package.
media-acceptance:
	NTP_REQUIRE_FFMPEG=1 scripts/test-tmp.sh $(GO) test -race -count=1 -timeout 10m ./internal/media

# The server's acceptance witness (PROTOCOL §16): on a copy of a stopped
# server's data directory, the database's integrity, every account's log
# digest chain and the rebuild invariant. Only this target runs it: without
# NTP_WITNESS_DATA the test skips.
acceptance-witness:
	@test -n "$(DATA)" || { echo "usage: make acceptance-witness DATA=<a stopped server's data directory>" >&2; exit 2; }
	NTP_WITNESS_DATA="$(abspath $(DATA))" $(GO) test -count=1 -timeout 0 -run '^TestWitness$$' -v ./internal/acceptancecheck

# The container image (docs/OPERATIONS.md, "Running in Docker"), for this
# machine's platform by default; the build fails unless the image's ffmpeg
# passes the media self-check. The Web source is the Dockerfile's pinned
# WEB_COMMIT, fetched with an exported read-only GIT_AUTH_TOKEN while the
# repository is private (passed as a BuildKit secret, never written down), or a
# local checkout: WEB_SRC=../NotTennaPod-Web. RELEASE=1 refuses a dirty Server
# checkout and a WEB_SRC that is not exactly WEB_COMMIT without local changes.
# IMAGE, DOCKER_PLATFORM (e.g. linux/amd64,linux/arm64) and DOCKER_OUTPUT
# (default --load) adjust the result. The build runs in its own BuildKit
# container, DOCKER_BUILDER, created on first use with TZ=UTC and kept for its
# cache, so the image's timestamps (config, history, provenance) are UTC
# whatever the machine's time zone; Docker's own builders are not touched.
IMAGE ?= nottennapod-server
DOCKER_BUILDER ?= ntp-utc
DOCKER_PLATFORM ?=
DOCKER_OUTPUT ?= --load
WEB_SRC ?=
RELEASE ?=
WEB_COMMIT := $(shell sed -n 's/^ARG WEB_COMMIT=//p' Dockerfile)
DOCKER_VERSION := $(VERSION)$(if $(WEB_SRC),$(if $(RELEASE),,+web-local))
DOCKER_TAG := $(subst +,-,$(DOCKER_VERSION))

docker:
	@set -e; \
	if [ -n "$(RELEASE)" ]; then \
		case "$(VERSION)" in *-dirty) echo "make docker: a release needs a clean checkout, not $(VERSION)" >&2; exit 1;; esac; \
		if [ -n "$(WEB_SRC)" ]; then \
			head=$$(git -C "$(WEB_SRC)" rev-parse HEAD); \
			if [ "$$head" != "$(WEB_COMMIT)" ]; then echo "make docker: $(WEB_SRC) is at $$head, not the pinned WEB_COMMIT $(WEB_COMMIT)" >&2; exit 1; fi; \
			if [ -n "$$(git -C "$(WEB_SRC)" status --porcelain)" ] || \
			   [ -n "$$(git -C "$(WEB_SRC)" status --porcelain --ignored -- package.json package-lock.json tsconfig.json scripts src)" ]; then \
				echo "make docker: $(WEB_SRC) has local changes; a release builds only the pinned WEB_COMMIT" >&2; exit 1; fi; \
		fi; \
	fi; \
	src=""; secret=""; \
	if [ -n "$(WEB_SRC)" ]; then \
		src="--build-context web-src=$(abspath $(WEB_SRC))"; \
	elif [ -n "$${GIT_AUTH_TOKEN:-}" ]; then \
		secret="--secret id=GIT_AUTH_TOKEN.github.com,env=GIT_AUTH_TOKEN"; \
	else \
		echo "make docker: GIT_AUTH_TOKEN is not exported, so the private NotTennaPod-Web repository cannot be fetched;" \
			"export a read-only token (GIT_AUTH_TOKEN=\$$(gh auth token)) or build from a checkout with WEB_SRC=../NotTennaPod-Web" >&2; \
	fi; \
	if docker buildx inspect $(DOCKER_BUILDER) >/dev/null 2>&1; then \
		docker buildx inspect $(DOCKER_BUILDER) | grep -q 'env.TZ="UTC"' || { \
			echo "make docker: the builder $(DOCKER_BUILDER) does not run in UTC; remove it (docker buildx rm $(DOCKER_BUILDER)) or choose another DOCKER_BUILDER" >&2; exit 1; }; \
	else \
		docker buildx create --name $(DOCKER_BUILDER) --driver docker-container --driver-opt env.TZ=UTC --bootstrap >/dev/null; \
	fi; \
	set -x; \
	docker buildx build --builder $(DOCKER_BUILDER) $(if $(DOCKER_PLATFORM),--platform $(DOCKER_PLATFORM)) $(DOCKER_OUTPUT) \
		--build-arg SERVER_VERSION=$(DOCKER_VERSION) --build-arg SERVER_REVISION=$$(git rev-parse HEAD 2>/dev/null) --build-arg BUILD_DATE=$$(date -u +%Y-%m-%dT%H:%M:%SZ) \
		$$src $$secret \
		-t $(IMAGE):$(DOCKER_TAG) -t $(IMAGE):$(DOCKER_TAG)-$$(date -u +%Y%m%d) -t $(IMAGE):local .
