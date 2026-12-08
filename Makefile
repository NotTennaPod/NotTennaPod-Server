GO ?= go
PYTHON ?= python3
VERSION ?= $(shell git describe --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X github.com/NotTennaPod/NotTennaPod-Server/internal/version.Version=$(VERSION)
ifndef CONTRACT_SEED
CONTRACT_SEED := $(shell date +%s)
endif

# Every test here runs at the size it declares: the size, seed and selection
# variables a shell may hold (NTP_*, apart from NTP_REQUIRE_FFMPEG, which only
# turns the media tests' skip into a failure) and GOFLAGS (-short, -run) are not
# passed on. A run that wants another size sets it on its own line.
LEFT_OUT := $(foreach v,$(filter-out NTP_REQUIRE_FFMPEG,$(filter NTP_% GOFLAGS,$(.VARIABLES))),$(if $(value $(v)),$(v)))
unexport $(filter-out NTP_REQUIRE_FFMPEG,$(filter NTP_%,$(.VARIABLES)))
override GOFLAGS :=
export GOFLAGS

# The storage tests that run smaller under the race detector (raceEnabled):
# check's last step runs them at full size without it. The importer's queue
# budget, smaller under race and -short too, runs at full size in MEDIUM's and
# FULL's run of every package, once.
FULL_SIZE_TESTS = ^(TestQueueAdmissionMatchesTheRangeScan|TestImportQueueAdmissionIsLinear|TestOutOfRankQueueAdmissionIsLinear|TestQueueAdmissionIsFlatInUnrelatedHistory|TestSmallCommandsAfterAWideFact|TestConnectedHistoryCostsOneReadOfIt|TestOfflineBurstPlacementReadsAFewRows|TestNodesArePlacedInTheEarlierServersOrder|TestUsedUpGapsRespaceTheirNeighbourhood|TestPlacementIsTheEarlierLookups|TestNodeAfterManyDependencies)$$

# The long race run (docs/TESTING.md, FULL): make check LONG_RACE=1, which make
# full runs. Everything runs under the race detector then, RACE_FREE_TESTS and
# RACE_FULL_ONLY too; without it (MEDIUM) make check leaves them out of its race
# run, and MEDIUM runs them without the race detector.
LONG_RACE ?=

# Tests in which no race report about this server's code can arise: each
# runs in one goroutine, or its only other goroutines are another package's
# (storage's restore space watch, joined before Restore returns; database/sql's
# own). A test leaves this list when it starts a goroutine of its own; the
# runner refuses the list while one reaches a goroutine (scripts/check_ops.py).
# The feed parser's are its long inputs, corpora and cancellations, and
# androiddb's reads every older Android schema.
RACE_FREE_TESTS = \
	internal/ops:TestRuleVectors internal/ops:TestIncrementalPublicationEqualsFull \
	internal/ops:TestListeningArrivalOrderDoesNotChangeProjections internal/ops:TestRebuildAfterRecoverySeeds \
	internal/ops:TestArrivalOrderDoesNotChangeProjections internal/ops:TestQueueArrivalOrderDoesNotChangeProjections \
	internal/ops:TestQueueReplayExamples internal/ops:TestRefreshPartLayout \
	internal/queue:TestReplayPersistentStateEqualsReference internal/queue:TestLISIsTheQuadraticRun \
	internal/protocol:TestSequencingInOrder \
	internal/feed:TestResolveLongMatchesNetURL internal/feed:TestLongTagNameStopsAtCancellation \
	internal/feed:TestEntityDeclarationsMatchTheExpression internal/feed:TestDatesGoldenCorpus \
	internal/feed:TestDateWeekdayRetryIsLinear internal/feed:TestCorpus internal/feed:TestLongDateStopsAtCancellation \
	internal/feed:TestStructureBudgets internal/feed:TestLongEntityDeclarationStopsAtCancellation \
	internal/feed:TestDateWeekdayRetryAnswersAsRenormalizing internal/feed:TestManyAttributesStopAtCancellation \
	internal/importer/androiddb:TestOlderVersionsMatchAndroidUpgrades
# The API's read-model sequence under the race detector costs hours at any
# size that reaches every step kind (about 2.8 h at 68 steps, 5 h at its default
# 300): only the long race run takes it, at 300. MEDIUM runs it at 300 steps
# without the race detector; its race evidence is the import job beside the
# requests, which the 300 steps contain.
RACE_FULL_ONLY = internal/api:TestReadModelRandomCommits
RACE_SKIPS = $(if $(LONG_RACE),,$(foreach t,$(RACE_FREE_TESTS),--race-skip $(t)) $(foreach t,$(RACE_FULL_ONLY),--race-full-only $(t)))

# The server's core (docs/TESTING.md), part of SHORT: the data-safety and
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
	internal/storage/rewind_test.go \
	internal/ops:TestRuleVectors internal/ops/recovery_test.go internal/ops/recovery_accounts_test.go 'internal/ops/staged_*_test.go' \
	internal/protocol:TestCrashDuringPushAppliesEveryOperationExactlyOnce \
	internal/importer:TestImportFlow internal/importer:TestImportResumesAfterACrash \
	internal/importer:TestResumedImportKeepsMergedChapters internal/importer:TestImportResumesAfterAStagingTimeout \
	internal/importer:TestInvalidFileReleasesTheAccount internal/importer:TestImportVectors \
	internal/api/restore_test.go internal/api/recovery_jobs_test.go \
	internal/api:TestDeleteAccountCascadesAndSparesOthers

CORE_PACKAGES = ./internal/contract/... ./internal/queue ./internal/feed ./internal/backupsched

# The packages a change's run and SHORT run with -short (docs/TESTING.md,
# "Sizes"): their load tests skip, the queue's oracle runs a fifth of its
# nodes and the importer's queue budget imports its small library; MEDIUM and
# FULL run them at full size.
SHORT_PACKAGES = internal/queue internal/ops internal/importer
SHORT_FLAGS = $(foreach p,$(SHORT_PACKAGES),--short $(p))

.PHONY: build check contract core change short medium full own-sizes cross-build media-acceptance acceptance-witness docker

build:
	mkdir -p .work/bin
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags '$(LDFLAGS)' -o .work/bin/nottennapod-server ./cmd/nottennapod-server

# The contract's independent definition: the Python reference against the
# vectors and the model checks.
contract:
	$(PYTHON) spec/conformance/model_checks.py
	$(PYTHON) contract/reference/selftest.py
	$(PYTHON) contract/reference/check_vectors.py contract/vectors
	$(PYTHON) contract/reference/selftest_rules.py --quick
	$(PYTHON) contract/reference/selftest_import.py
	$(PYTHON) contract/reference/check_rules.py contract/vectors

core: contract
	$(PYTHON) scripts/check_ops.py core --go '$(GO)' --timeout 40m $(foreach p,$(CORE_PACKAGES),--packages $(p)) \
		$(foreach t,$(CORE_TESTS),--tests $(t)) $(SHORT_FLAGS)

# A change's packages (docs/TESTING.md, "What a change runs"): SELECT is go
# test's -timeout, -run and -skip and the packages, as written (make would take
# the $ of a pattern's '...$' for its own), with SHORT_PACKAGES at their short
# size.
change: export CHANGE_SELECT = $(value SELECT)
change: own-sizes
	@test -n "$$CHANGE_SELECT" || { echo "usage: make change SELECT='-timeout 40m -skip ... <packages>'" >&2; exit 2; }
	eval "set -- $$CHANGE_SELECT" && $(PYTHON) scripts/check_ops.py select --go '$(GO)' $(SHORT_FLAGS) -- "$$@"

# SHORT (docs/TESTING.md): the fundamentals, in at most 20 minutes. The core,
# gofmt and vet over every package, and the two read-model sequences at their
# shortest size that reaches every step kind, one seed each.
short: own-sizes core
	test -z "$$($(GO) fmt ./...)"
	$(GO) vet ./...
	NTP_READMODEL_STEPS=68 NTP_READMODEL_SEED=1 $(PYTHON) scripts/check_ops.py select --go '$(GO)' -- \
		-timeout 40m -run '^TestReadModelRandomCommits$$' ./internal/api
	NTP_READMODEL_STEPS=100 NTP_READMODEL_SEED=1 $(PYTHON) scripts/check_ops.py select --go '$(GO)' -- \
		-timeout 40m -run '^TestIncrementalEqualsFullBuild$$' ./internal/views

# MEDIUM (docs/TESTING.md), about 2 hours: make check (whose race run is the
# media acceptance too: it requires ffmpeg) and every package but ops (which
# make check ran so) without the race detector at its full default size. FULL: the same with the long race run,
# then the long and the power-user sizes.
full: override LONG_RACE = 1
medium full: own-sizes check
	NTP_READMODEL_BUDGETS=full $(PYTHON) scripts/check_ops.py select --go '$(GO)' -- -timeout 0 $$($(GO) list ./... | grep -v '/internal/ops$$')
	$(if $(filter full,$@),NTP_READMODEL_LONG=1 NTP_QUEUE_ADMISSION_LONG=1 $(PYTHON) scripts/check_ops.py select --go '$(GO)' -- -timeout 0 \
		-run '^(TestIncrementalEqualsFullBuild|TestIncrementalEqualsFullBuildAtScale|TestReadModelRandomCommits|TestCaptureIsExactThroughTheWriters|TestPtreeAgainstASortedSlice|TestQueueAdmissionMatchesTheRangeScan)$$' \
		./internal/views ./internal/views/ptree ./internal/api ./internal/storage)
	$(if $(filter full,$@),NTP_READMODEL_SCALE=1 NTP_SCALE=1 $(PYTHON) scripts/check_ops.py select --go '$(GO)' -- -timeout 0 \
		-run '^(TestCacheElectionAtScale|TestCacheBroadChangesHeldState|TestReadModelRandomCommits|TestRecoveryJobScale)$$' ./internal/views ./internal/api)

# Says which variables the tests do not get (LEFT_OUT, above).
own-sizes:
	$(if $(LEFT_OUT),@echo "make: not passed to the tests (they run at their own sizes): $(LEFT_OUT)",@true)

# The race and contract checks of MEDIUM and FULL (FULL with LONG_RACE=1).
check: contract
	GO='$(GO)' $(PYTHON) -m unittest discover -s scripts -p 'test_check_ops.py'
	test -z "$$($(GO) fmt ./...)"
	$(GO) vet ./...
	$(PYTHON) scripts/check_ops.py other-race --go '$(GO)' $(RACE_SKIPS)
	$(PYTHON) scripts/check_ops.py ops --race --go '$(GO)' $(RACE_SKIPS)
	@echo "contract random seed: $(CONTRACT_SEED)"
	rm -rf .work/contract-random
	$(GO) run ./cmd/contract-vectors -random 10000 -seed $(CONTRACT_SEED) -out .work/contract-random
	$(PYTHON) contract/reference/check_vectors.py .work/contract-random
	# The reference's queue replay against its properties, over its
	# hand-written cases (docs/CONTRACT.md, "Hand-written cases").
	$(PYTHON) contract/reference/check_queue_replay.py
	# ops without the race detector, once: the fixed rule vectors with the
	# generated random and recovery cases, and the loads at their defaults.
	rm -rf .work/rules-random-check
	$(PYTHON) contract/reference/gen_rule_cases.py .work/rules-random-check --cases 40 --seed $(CONTRACT_SEED) --file rules_random_generated.json
	$(PYTHON) contract/reference/gen_rule_cases.py .work/rules-random-check --recovery --cases 40 --seed 8001 --file rules_recovery_generated.json
	NTP_RULE_CASES=$(CURDIR)/.work/rules-random-check $(PYTHON) scripts/check_ops.py ops --go '$(GO)'
	$(GO) test -count=1 -timeout 0 -run '^TestCatalogRevisionsResultsUnchanged$$' ./internal/storage
	# Budgets and oracles the race detector runs smaller, at their full size.
	$(GO) test -count=1 -timeout 0 -run '$(FULL_SIZE_TESTS)' ./internal/storage

# The platforms the container image runs.
cross-build:
	mkdir -p .work/bin
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 $(GO) build -trimpath -ldflags '$(LDFLAGS)' -o .work/bin/nottennapod-server-linux-arm64 ./cmd/nottennapod-server
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags '$(LDFLAGS)' -o .work/bin/nottennapod-server-linux-amd64 ./cmd/nottennapod-server

# The media acceptance needs ffmpeg and ffprobe (PROTOCOL §13): here the
# compatibility tests fail instead of skipping without them. make check's race
# run requires them the same way (scripts/check_ops.py other-race), so MEDIUM
# and FULL do not run this; it runs the media package alone.
media-acceptance:
	NTP_REQUIRE_FFMPEG=1 $(GO) test -race -count=1 -timeout 0 ./internal/media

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
