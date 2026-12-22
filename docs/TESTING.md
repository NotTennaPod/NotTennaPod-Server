# Testing

Two commands, and nothing larger. Each has a hard limit, measured from start to end, builds included ([AGENTS](../AGENTS.md)):

| When | Command | Runs | Limit |
| --- | --- | --- | --- |
| A change | `make change`, or `make change SINCE=<base>` to include commits | Build, format and vet; every test of every package that can see the change | 5 minutes |
| A release | `make release` | Everything | 12 minutes with `JOBS=4` |

[scripts/check.py](../scripts/check.py) holds the limits and runs both. A run past its limit is stopped and fails. Every run names its ten slowest tests: when one grows, make it faster, merge it or delete it.

After a failure the command to repeat just that test is printed (`go test -run … ./internal/…`). Fix the cause and run the change check. Passing alone does not explain a failure beside other work.

## How a run works

- **What a change reaches.** Go's own import graph, test binaries included, gives the packages that can see a changed file; a test file reaches its own package only. A file outside Go's packages (a vector, the reference, a script, `go.mod`) reaches everything. Documentation reaches nothing. Files of the image (`Dockerfile`, `docker/`, the Compose file) are not built by these checks: the run says so, and [`make docker`](../README.md#development) builds and checks the image.
- **Side by side.** Each package's test binary is built once, and its tests run in batches of about six seconds, the longest first by the last run's times (`.work/check/seconds.json`), `JOBS` processes at a time (half the machine's cores by default). Every process has one processor, because more only spin beside the others. Each test asked for must report, or the run fails.
- **One size.** A test has one size and one seed. There is no `-short`, no larger setting and no environment variable that changes a test; the run clears inherited `NTP_*` variables and `GOFLAGS`. ffmpeg and ffprobe are required.
- **The race detector** costs about fifteen times as much, so it runs only the tests [scripts/race-tests.txt](../scripts/race-tests.txt) lists: the ones in which the server's goroutines hand shared memory to each other. A change races those of the packages it touches, a release all of them. Add a test there when it is the only one with its hand-over.
- **Temporary stores** go on a shared 16 GiB RAM volume on macOS ([scripts/test-tmp.sh](../scripts/test-tmp.sh)), or the usual temporary folder. The last user across the server, iOS and web checks ejects it.
- On a shared machine give the run its slots, for example `JOBS=4`. No test here needs a quiet machine.

## What earns a test its place

A test stays only while all four hold:

1. It guards something a person would notice, or their data.
2. Nothing else catches the same break.
3. It is at the fastest level that can catch it.
4. It is worth its seconds.

Work is bounded by counting it or by comparing a small library with one a few times its size, not by building a power user's library. A crash at every step is one library crashed and resumed again and again, not a library a step.

## What proves the data is safe

| Rule | Tests |
| --- | --- |
| A crash loses no acknowledged commit and leaves no part of an unacknowledged one | `TestCrashSafety`, `TestCrashDuringPushAppliesEveryOperationExactlyOnce` (SIGKILL at random moments and inside the transaction) |
| Every rule of the protocol gives the vectors' result; a rebuild, a replay base and a staged derivation give the same state | `TestRuleVectors*` (every rule vector, each ending with the rebuild invariant and one of the five replay-base plans), `internal/ops/replay_base_test.go`, `derivation_test.go` |
| Compaction changes nothing a person or a returning phone sees, also when stopped anywhere | `TestCompactionEquivalenceRandom`, `TestCompactionRuleVectorsEquivalent`, `TestCompactionRunCrashEveryTransaction`, `TestExtractionCrashResume`, `TestFirstCompactionStepsResumable`, `TestCompactionOverMonthsOfUse` |
| A backup restores whole, with a crash at any step, and phones bring back what it lacked | `TestRestoreBothFilesAtomic`, `TestRestoreResumesAfterACrashAtEveryPoint`, `TestBackupCrashAtEveryPoint`, `TestAcceptance*`, `TestRecoveryDrill`, `TestProtocol2RecoveryOverHTTP` |
| An upgrade from the releases people run keeps everything, and going back works as documented | `TestUpgradeFromTheReleasesPeopleRun`, `TestRollbackToPreviousReleaseRealBinary`, `TestMigration*`, `TestHistoricalMigrationBytes` |
| Imports and exports are Android's, and survive a crash | `TestImportVectors`, `TestExportVectors`, `TestAndroidFixturesRoundTrip`, `TestPowerUserLibraryRoundTrip`, `TestImportResumesAfterACrash`, `TestReplacePublicationAtomicEachPhase` |
| Accounts are isolated; a revoked credential stays revoked | `TestAccountIsolation`, `TestSyncIsolationBetweenAccounts`, `TestRevokedAfterBackupStaysRevokedOnEveryRestorePath` |
| What the browser reads is the library | `TestReadModelRandomCommits` and `TestIncrementalEqualsFullBuild` (every kind of change, each step compared with the independent oracle), and the observer that checks every commit of every suite against a full build |

`TestReadModelRandomCommits` and `TestIncrementalEqualsFullBuild` go through every kind of change once, then a few dozen random ones. The independent Python reference (`contract/reference/`) and the model (`spec/conformance/`) run with the contract packages and at a release: they check the vectors, themselves, and 10,000 random encodings the server makes.

The upgrade and rollback tests build older servers from this repository's history, and skip a release the history lacks. When a new release is deployed, name it in `cmd/nottennapod-server/rollback_test.go`.

The stopped-server witness (`make acceptance-witness DATA=<dir>`) is a tool for the integration acceptance, not a check of a change.

## Clients of a change

When something a client uses changes (the protocol, a route, a vector, an export, what the browser reads), check that client against the changed server. Both choose their own tests:

- **The web:** `NTP_SERVER=<this checkout> NTP_SERVER_SINCE=<base> npm run changed`.
- **iOS:** commit here, name that commit in iOS's `TestSupport/Server/server-version.txt`, and run its change check (`Tools/test-host.sh --changed`): the phone's exchange, account, recovery and export suites run against the pinned server. When `internal/feed` or `golang.org/x/text` changed, regenerate its parity tables first (`Tools/parity-tables.sh`).

### Vector and contract changes

A change to the contract vectors, the Python reference or the conformance model, here or in a copy, runs every vector suite on all three sides against the changed combination:

1. **Here:** `make change` runs everything: a vector reaches every package and the Python reference. Regenerated vectors are written with `go run ./cmd/contract-vectors` and committed with the code.
2. **The web:** copy the changed `queue_*.json` and `absence.json` into NotTennaPod-Web's `test/vectors/` and run `NTP_SERVER=<this checkout> npm run check`, which compares the copies byte for byte and reads this checkout's other vectors.
3. **iOS:** commit here first and name that commit in iOS's `TestSupport/Server/server-version.txt`, because the copy takes the rule vectors from the pinned commit and records it. Then copy with `Tools/sync-contract-vectors.sh <this checkout>` and run the change check.

**Protocol 2's other vectors.** `python3 contract/reference/gen_protocol2_vectors.py contract/vectors` writes the primitive suites (`sync_stamp`, `seal`, `receipt_hash`, `backup_manifest`, `credential`), `absence.json`, `state_snapshot.json` and `recovery_fork.json` from `contract/reference/protocol2.py`, the reference's statement of those rules, and `gen_cut_coverage.py` writes `cut_coverage.json` (a pruning phone against the rule reference's fold); `check_vectors.py` checks them, and `selftest_protocol2.py` checks that the files are what the generator writes and that each fails under every wrong version of a rule it lists. A change to one of those rules changes `protocol2.py` and the generator, and adds the wrong version it guards against to the self-test. The server runs the files it computes: `TestSyncStampVectors`, `TestAbsenceVectors` and `TestStateSnapshotVectors` (`internal/protocol`, the state snapshot over an account seeded row by row as each case describes it), `TestCredentialVectors` (`internal/auth`), `TestReceiptHashVectors`, `TestRunningRecordVectors` (the running-record cases, written by the server's own writer), `TestSealVectors` and `TestBackupManifestVectors` (`internal/storage`, against the seals and manifests the server writes and verifies), `TestRecoveryForkVectors` (`internal/protocol`: each chain answered by the recovery snapshot's own first answer, then caught up by the state snapshot it names) and `TestCutCoverageVectors` (`internal/ops`: the arrivals replayed, and after each phone event's arrival its pull or snapshot served with its floor and `pruned_through`).

`gen_compaction_cases.py` writes the `rules_compaction_*.json` files from the shared rule cases, and `gen_floor_cases.py` the `rules_recovery_floor_*.json` ones, checking each case against its twin; `selftest_rules.py` checks that the files are what it writes.
