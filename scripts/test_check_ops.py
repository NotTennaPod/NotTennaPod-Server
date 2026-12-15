"""Runner integration tests; the subprocess is a synthetic Go event producer."""

import contextlib
import io
import json
from pathlib import Path
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import check_ops


FAKE_GO = r'''
import json, os, pathlib, re, signal, sys

root = pathlib.Path.cwd()
config = json.loads((root / ".work/fake-config.json").read_text())
args = sys.argv[1:]
package = "github.com/NotTennaPod/NotTennaPod-Server/internal/ops"
failure = config.get("failure")

def emit(action, test=None, output=None):
    event = {"Action": action, "Package": package}
    if test is not None:
        event["Test"] = test
    if output is not None:
        event["Output"] = output
    print(json.dumps(event), flush=True)

def chosen(selected):
    """With go_filters, a package runs only when the arguments name it."""
    names = [a[2:] if a.startswith("./") else a for a in args if a.startswith(("./", "example.test/"))]
    return (not config.get("go_filters") or "..." in names
            or any(selected["package"] == n or selected["package"].endswith("/" + n) for n in names))

if args[0] == "list" and "select" in config:
    # go list: the packages the patterns name.
    config["go_filters"] = True
    for selected in config["select"]:
        if chosen(selected):
            print(selected["package"])
    sys.exit(0)

def levels(flag):
    return args[args.index(flag) + 1].split("/") if ("select" not in config or config.get("go_filters")) and flag in args else None

def runs(name):
    """go test's -run and -skip, level by level, as Go applies them."""
    parts, run, skip = name.split("/"), levels("-run"), levels("-skip")
    if run and not all(re.search(e, p) for e, p in zip(run, parts)):
        return False
    return not (skip and len(parts) >= len(skip) and all(re.search(e, p) for e, p in zip(skip, parts)))

def meet():
    # Wait up to five seconds for the other invocations to start.
    import time
    mine = root / f".work/meet-{os.getpid()}"
    mine.write_text("")
    deadline = time.monotonic() + 5
    while len(list((root / ".work").glob("meet-*"))) < config["meet"]:
        if time.monotonic() > deadline:
            print("ran alone", file=sys.stderr)
            sys.exit(4)
        time.sleep(0.01)

if "select" in config:
    (root / ".work/fake-args.json").write_text(json.dumps(args))
    with (root / ".work/fake-selects.jsonl").open("a") as log:
        log.write(json.dumps(args) + "\n")
    if config.get("meet"):
        meet()
    skip = args[args.index("-skip") + 1] if "-skip" in args and not config.get("go_filters") else None
    print(json.dumps({"ImportPath": "example", "Action": "build-output", "Output": "# example\n"}), flush=True)
    failed = False
    for selected in config["select"]:
        if not chosen(selected):
            continue
        package = selected["package"]
        tests = {name: result for name, result in selected.get("tests", {}).items()
                 if runs(name) and not (skip and re.search(skip, name.split("/")[0]))}
        for name in tests:  # a parent fails when a child that ran failed
            if "/" in name and tests[name] == "fail":
                tests[name.split("/")[0]] = "fail"
        for name, result in tests.items():
            emit("run", name)
            emit(result, name)
        if selected.get("tests") and not tests:
            emit("output", output="testing: warning: no tests to run\n")
        if "output" in selected:
            emit("output", output=selected["output"])
        bad = selected.get("action") == "fail" or "fail" in tests.values()
        failed = failed or bad
        emit("fail" if bad else selected.get("action", "pass"))
    sys.exit(1 if failed else 0)

skip_pattern = args[args.index("-skip") + 1] if "-skip" in args else None

def skipped(name):
    return (skip_pattern is not None and failure != "skip-ignored"
            and re.fullmatch(skip_pattern, name.split("/")[0]) is not None)

def body(name, skip=None):
    if skipped(name):
        return
    if failure == "omit" and "_generated_" in name:
        return
    emit("run", name)
    if failure == "missing-terminal":
        return
    if failure == "unexpected-skip":
        skip = "unclassified skip"
    if skip:
        emit("output", name, "    fake_test.go:1: " + skip + "\n")
    emit("skip" if skip else "pass", name)
    if failure == "duplicate":
        emit("pass", name)

if args[0] == "list":
    print(package)
    print(package.rsplit("/", 1)[0] + "/api")
    print(package.rsplit("/", 1)[0] + "/storage")
    print(package.rsplit("/", 1)[0] + "/version")
    if "-race" in args:
        print(package.rsplit("/", 1)[0] + "/raceonly")
    sys.exit(0)
if "-list" in args:
    for top in config["tops"]:
        emit("output", output=top + "\n")
    emit("pass")
    sys.exit(0)
if "./internal/ops" not in args:
    assert package not in args, "ops must be excluded from other-package race invocation"
    (root / ".work/fake-env.json").write_text(json.dumps({"NTP_REQUIRE_FFMPEG": os.environ.get("NTP_REQUIRE_FFMPEG")}))
    base = package.rsplit("/", 1)[0]
    if base + "/api" in args:
        package = base + "/api"
        body("TestReadModelRandomCommits")
        emit("pass")
    if base + "/storage" in args:
        package = base + "/storage"
        body("TestPlatform", "existing platform skip")
        body("TestStorageSingleGoroutine")
        if failure != "missing-package-receipt":
            emit("pass")
    if base + "/version" in args:
        package = base + "/version"
        emit("output", output="?\t" + package + "\t[no test files]\n")
        emit("skip")
    if base + "/raceonly" in args:
        package = base + "/raceonly"
        body("TestRaceOnly")
        emit("pass")
    sys.exit(0)
if config.get("meet"):
    meet()
if failure == "invalid-json":
    print("not JSON")
    sys.exit(0)
if failure != "no-tests":
    for top in config["tops"]:
        if failure == "omit-top" and top == "TestPlain":
            continue
        if failure == "skip-ignored" and top == "TestPlain":
            body(top)
            continue
        if skipped(top) or ("-run" in args and not runs(top)):
            continue
        if top in ("TestRuleVectors", "TestRefoldDirtyEqualsRefoldAll", "TestRebuildFromBaseEqualsFullRebuild", "TestCompactionRuleVectorsEquivalent"):
            emit("run", top)
            cases = list(config["cases"])
            if top == "TestRefoldDirtyEqualsRefoldAll":
                cases += ["random_restore", "a_dirty_set_that_misses_a_scope"]
            for case in cases:
                if runs(top + "/" + case):
                    body(top + "/" + case)
            if failure == "renamed":
                body(top + "/" + config["cases"][0] + "#01")
            emit("pass", top)
        else:
            skip = config["race_skips"].get(top) if "-race" in args else None
            if top == "TestQueueReplayMeasure":
                skip = "set NTP_QUEUE_MEASURE to the number of queue commands"
            body(top, skip)
    if failure == "extra":
        body("TestUninventoried")
emit("fail" if failure == "failure-receipt" else "pass")
sys.exit(3 if failure == "nonzero" else 0)
'''


class ReleaseTests(unittest.TestCase):
    def test_docs_and_docker_are_not_go_changes(self):
        for path in ("docs/PROTOCOL.md", "docs/CONTRACT.md", "Dockerfile", ".dockerignore", "docker/root/init"):
            with self.subTest(path=path):
                plan = check_ops.scope([path])
                self.assertFalse(plan.everything or plan.core or plan.sequences or plan.packages)
                self.assertEqual(plan.deep, set() if path.startswith("docs/") else {"docker"})
        plan = check_ops.scope(["Dockerfile", "internal/api/read.go"])
        self.assertEqual(plan.packages, {"internal/api"})
        self.assertIn("docker", plan.deep)
        self.assertIn("docker", check_ops.scope(["unknown", "Dockerfile"]).deep)

    def test_release_includes_production_and_test_importers(self):
        for path, expected in [
            ("internal/auth/password.go", {"internal/storage", "internal/api", "cmd/nottennapod-server"}),
            ("internal/keys/bundle.go", {"internal/storage", "internal/export", "internal/protocol"}),
            ("internal/storage/store.go", {"internal/feed", "internal/export/scale", "internal/ops", "internal/refresh"}),
            ("internal/version/version.go", {"internal/api", "cmd/nottennapod-server"}),
        ]:
            with self.subTest(path=path):
                plan = check_ops.scope([path], release=True)
                self.assertLessEqual(expected, plan.packages)
                self.assertNotIn("internal/keys", plan.packages - {path.rsplit("/", 1)[0]})
        plan = check_ops.scope(["internal/compactenc/encode.go"], release=True)
        self.assertLessEqual({"random-contract", "ops-default", "loads", "scale-disk", "scale-ram", "budgets"}, plan.deep)
        self.assertEqual(check_ops.scope(["internal/auth/password.go"]).packages, {"internal/auth"})

    def test_scopes_are_shared_and_unmapped_changes_widen(self):
        for path in ["internal/protocol/snapshot.go", "internal/ops/replay_base_test.go",
                     "internal/storage/migrations/new.sql", "internal/export/jobs.go", "internal/importer/job.go"]:
            with self.subTest(path=path):
                plan = check_ops.scope([path])
                self.assertTrue(plan.core)
                self.assertIn("/".join(path.split("/")[:2]), plan.packages)
        plan = check_ops.scope(["internal/views/cache.go", "internal/media/reader.go"])
        self.assertFalse(plan.core)
        self.assertTrue(plan.sequences)
        self.assertLessEqual({"budgets", "scale-disk", "scale-ram"}, plan.deep)
        self.assertNotIn("export-timing", plan.deep)
        self.assertFalse(plan.all_bases)
        for path in ["internal/storage/base.go", "internal/ops/compaction.go", "internal/ops/replay_base_test.go"]:
            self.assertTrue(check_ops.scope([path]).all_bases)
        for path in ["internal/api/export.go", "internal/protocol/push.go", "internal/storage/storage.go"]:
            self.assertIn("export-timing", check_ops.scope([path]).deep)
        self.assertNotIn("export-timing", check_ops.scope(["internal/storage/backupgz.go"]).deep)
        self.assertIn("export-timing", check_ops.scope(["internal/storage/tx.go"]).deep)
        self.assertIn("internal/ops", check_ops.scope(["internal/rebuildtest/rebuildtest.go"]).packages)
        self.assertFalse(check_ops.scope(["docs/TESTING.md"]).packages)
        self.assertTrue(check_ops.scope(["docs/TESTING.md", "unknown/input"]).everything)
        self.assertTrue(check_ops.scope(["internal/newpackage/x.go"]).everything)

    def test_changed_paths_include_deletion_and_new_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            def git(*args):
                subprocess.run(["git", *args], cwd=root, check=True, capture_output=True, env=dict(os.environ, TZ="UTC"))
            git("init")
            (root/"old").touch()
            git("add", "old")
            git("-c", "user.name=No", "-c", "user.email=No@ty.com", "commit", "-m", "base")
            (root/"old").rename(root/"new")
            git("add", "-A")
            (root/"also new").touch()
            self.assertCountEqual(check_ops.changed_paths("HEAD", root), ["old", "new", "also new"])
            with self.assertRaises(check_ops.CheckFailure):
                check_ops.changed_paths("no-such-ref", root)

    def test_release_finishes_independent_groups_once_and_runs_timing_last(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "scripts").symlink_to(Path(__file__).resolve().parent)
            (root / "Dockerfile").touch()
            runner = root / "run.py"
            runner.write_text("""
import json, os, pathlib, sys, time
group = sys.argv[1].removeprefix('server-')
with open('calls', 'a') as f:
    print(json.dumps([group, '--quiet' in sys.argv, os.environ['CONTRACT_SEED'], os.environ['GOMAXPROCS']]), file=f)
if group in ('build', 'format'):
    pathlib.Path(group).touch()
    until = time.monotonic()+5
    while not all(pathlib.Path(n).exists() for n in ('build', 'format')):
        if time.monotonic() > until:
            sys.exit(3)
        time.sleep(.01)
if group in ('race', 'budgets'):
    sys.exit(1)
""")
            makefile = Path(__file__).resolve().parents[1] / "Makefile"
            result = subprocess.run(["make", "-f", str(makefile), "full"], cwd=root, text=True,
                                    env=dict(os.environ, NTP_RUNNER=str(runner), GOMAXPROCS="5"),
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            calls = [json.loads(line) for line in (root / "calls").read_text().splitlines()]
            names = [g for g, *_ in calls]
            self.assertEqual(len(names), len(set(names)), result.stdout)
            self.assertLessEqual({"build", "format", "race", "scale-ram", "scale-disk", "budgets"}, set(names))
            self.assertTrue({"ops-race", "other-race"}.isdisjoint(names))
            self.assertEqual([g for g, quiet, *_ in calls if quiet], ["recovery-timing", "export-timing"])
            self.assertEqual(names[-1], "export-timing")
            self.assertEqual(calls[-1][3], "5", "the two builds and pushes need the configured parallelism")
            self.assertEqual(len({seed for _, _, seed, _ in calls}), 1)
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertNotIn("exit 3", result.stdout)
            self.assertIn("race", result.stdout)
            self.assertIn("budgets", result.stdout)


class RunnerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / ".work").mkdir()
        (self.root / "internal/ops").mkdir(parents=True)
        (self.root / "go.mod").write_text("module example\n\ngo 1.26\n")
        fake = self.root / ".work/fake-go.py"
        fake.write_text(FAKE_GO)
        self.go = shlex.quote(sys.executable) + " " + shlex.quote(str(fake))
        self.config = {
            "tops": ["TestRuleVectors", "TestPlain", "TestQueueReplayMeasure",
                     "TestUnsubscribeManyEpisodeScopes", "TestHistoryClearAndResetLoad",
                     "TestLongOfflineSessionUpload", "TestRebuildLoad", "TestRotationPerformance",
                     "TestSortedAddWithLongQueueHistory", "TestConcentratedHistoryIsStaged", "TestQueueEditWorkBudget",
                     "TestPushCostFollowsWhatItCarries", "TestRecoveryHoldsTheWriterWithinItsBudget",
                     "TestObservingAMergedAwayPodcastCostsWhatItCarries", "TestPullCostFollowsWhatItCarries", "TestBaseAdvanceCost",
                     "TestRestoreDerivationBudget100k", "TestBackupPairRestore100k", "TestStateSnapshotAtScale",
                     "TestRecoveryDrill", "TestReplaceFence100k"],
            "cases": [],
            "race_skips": {
                "TestBackupPairRestore100k": "load test (make check runs it without the race detector)",
                "TestStateSnapshotAtScale": "load test (make check runs it without the race detector)",
                "TestRecoveryDrill": "load test (make check runs it without the race detector)",
                "TestReplaceFence100k": "load test (make check runs it without the race detector)",
                "TestUnsubscribeManyEpisodeScopes": "load test (make check runs it without the race detector)",
                "TestHistoryClearAndResetLoad": "load test (make check runs it without the race detector)",
                "TestLongOfflineSessionUpload": "load test (make check runs it without the race detector)",
                "TestRebuildLoad": "load test (make check runs it without the race detector)",
                "TestRotationPerformance": "load test",
                "TestSortedAddWithLongQueueHistory": "load test (make check runs it without the race detector)",
                "TestConcentratedHistoryIsStaged": "load test",
                "TestQueueEditWorkBudget": "load test (make check runs it without the race detector)",
                "TestPushCostFollowsWhatItCarries": "load test (make check runs it without the race detector)",
                "TestRecoveryHoldsTheWriterWithinItsBudget": "load test (make check runs it without the race detector)",
                "TestObservingAMergedAwayPodcastCostsWhatItCarries": "load test (make check runs it without the race detector)",
                "TestPullCostFollowsWhatItCarries": "load test (make check runs it without the race detector)",
                "TestBaseAdvanceCost": "load test (make check runs it without the race detector)",
                "TestRestoreDerivationBudget100k": "load test (make check runs it without the race detector)",
            },
        }
        # The fixed cases TestRuleVectors finds itself; generated ones are added below.
        self.config["cases"] = [f"rules_shared_{i}" for i in range(12)] + ["rules_server_0"]

    def add_input(self, relative, count):
        """A generated rule file, whose cases TestRuleVectors runs."""
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"suite": "rules", "cases": [{"arrivals": []} for _ in range(count)]}))
        self.config["cases"].extend(f"{path.stem}_{i}" for i in range(count))

    def runner(self, mode="ops", env=None, go_args=(), tests=(), packages=(), timeout=None,
               race=False, race_separate=(), short=()):
        (self.root / ".work/fake-config.json").write_text(json.dumps(self.config))
        return check_ops.Runner(self.root, mode, self.go, env={} if env is None else env,
                                go_args=go_args, tests=tests, packages=packages, timeout=timeout,
                                race=race, race_separate=race_separate, short=short)

    def declare(self, relative, *names):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("package x\n\n" + "".join(f"func {n}(t *testing.T) {{}}\n" for n in names))

    def ran(self, manifest, label):
        [invocation] = [r for r in manifest["invocations"] if r["label"] == label]
        events = check_ops.json_events(Path(manifest["output"], invocation["stdout"]).read_text())
        return sorted((e["Package"], e["Test"]) for e in events if e["Action"] == "run" and "/" not in e["Test"])

    def named_tests_tree(self):
        (self.root / "go.mod").write_text("module example.test/server\n\ngo 1.26\n")
        files = {"internal/a/one_test.go": ["TestOne", "TestTwo"],
                 "internal/a/other_test.go": ["TestMigrationX", "TestMigrationY", "TestOther"],
                 "internal/b/b_test.go": ["TestB"]}
        for relative, names in files.items():
            path = self.root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("package a\n\n" + "".join(f"func {n}(t *testing.T) {{}}\n" for n in names))
        return ["internal/a/one_test.go", "internal/a:TestMigration*", "internal/b:TestB"]

    def run_quietly(self, runner):
        with contextlib.redirect_stdout(io.StringIO()):
            runner.run()
        return dict(json.loads((runner.output / "coverage.json").read_text()), output=str(runner.output))

    def test_ops_runs_every_compiled_test_and_each_rule_case_once(self):
        slow = {"TestDerivationPublishesUnderSteadyPushes", "TestAcceptanceDataFolderMovedIsNoRestore",
                "TestFirstCompactionScale", "TestAcceptanceRestoreOfTheOldestDaily", "TestAcceptanceRestoreAfterARestore"}
        self.config["tops"].extend([*slow, "TestFreshMethod", "ExampleFresh", "FuzzFresh"])
        self.config["meet"] = 5
        manifest = self.run_quietly(self.runner(race=True))
        self.assertEqual(manifest["status"], "pass")
        runs = [r for r in manifest["invocations"] if "coverage" in r]
        self.assertEqual(len(runs), 5)
        for run in runs:
            self.assertEqual(run["command"][-1], "./internal/ops")
            self.assertIn("-race", run["command"])
            self.assertEqual(len(slow.intersection(run["coverage"]["tops"])), 1)
        self.assertCountEqual([n for r in runs for n in r["coverage"]["tops"]], self.config["tops"])
        self.assertCountEqual([n.split("/")[1] for r in runs for n in r["coverage"]["terminal_tests"]
                               if n.startswith("TestRuleVectors/")], self.config["cases"])
        # Under race the loads skip with their reason, and the opt-in measurement.
        self.assertEqual(sum(len(r["coverage"]["skips"]) for r in runs), 19)
        del self.config["meet"]
        manifest = self.run_quietly(self.runner())
        [run] = [r for r in manifest["invocations"] if r["label"] == "ops"]
        cases = [n.split("/")[1] for r in manifest["invocations"] if "coverage" in r
                 for n in r["coverage"]["terminal_tests"] if n.startswith("TestRuleVectors/")]
        self.assertCountEqual(cases, self.config["cases"])
        self.assertNotIn("-race", run["command"])
        self.assertEqual([s["test"] for s in run["coverage"]["skips"]], ["TestQueueReplayMeasure"])

    def test_a_missing_or_extra_result_in_a_race_shard_fails_the_run(self):
        for failure in ("omit-top", "extra", "duplicate", "unexpected-skip", "nonzero"):
            with self.subTest(failure=failure):
                self.config["failure"] = failure
                with self.assertRaises(check_ops.CheckFailure):
                    self.run_quietly(self.runner(race=True))

    def test_receipt_and_invocation_failures_fail_command_and_retain_manifest(self):
        # Independent synthetic event corruption verifies the checks, not a second
        # implementation of the reconciler.
        self.add_input(".work/generated/rules_random_generated.json", 2)
        for failure in ("omit", "duplicate", "extra", "missing-terminal", "unexpected-skip",
                        "no-tests", "nonzero", "failure-receipt", "invalid-json", "renamed"):
            with self.subTest(failure=failure):
                self.config["failure"] = failure
                runner = self.runner(env={"NTP_RULE_CASES": str(self.root / ".work/generated")})
                with self.assertRaises(check_ops.CheckFailure), contextlib.redirect_stdout(io.StringIO()):
                    runner.run()
                manifest = json.loads((runner.output / "coverage.json").read_text())
                self.assertEqual(manifest["status"], "fail")
                self.assertTrue(manifest["error"])
                for invocation in manifest["invocations"]:
                    self.assertTrue((runner.output / invocation["stdout"]).is_file())
                    self.assertTrue((runner.output / invocation["stderr"]).is_file())

    def test_each_test_binary_gets_the_time_limit(self):
        for mode, race in (("ops", True), ("ops", False), ("other-race", False)):
            with self.subTest(mode=mode, race=race):
                manifest = self.run_quietly(self.runner(mode, race=race, timeout="15m"))
                tests = [r["command"] for r in manifest["invocations"] if "test" in r["command"]]
                self.assertTrue(tests)
                for command in tests:
                    self.assertEqual(command[command.index("-timeout") + 1], "15m")
                    self.assertIn("-count=1", command)

    def test_refold_descriptions_and_each_rule_case_report_once(self):
        self.config['tops'].extend([check_ops.REBUILD, "TestRefoldDirtyEqualsRefoldAll"])
        env = {"NTP_REBUILD_ALL_BASES": "0"}
        manifest = self.run_quietly(self.runner(env=env))
        rules = [r for r in manifest["invocations"] if r["label"].startswith("rules-")]
        for name in [check_ops.REBUILD, "TestRuleVectors", "TestRefoldDirtyEqualsRefoldAll"]:
            cases = [n.split("/")[1] for r in rules for n in r["coverage"]["terminal_tests"] if n.startswith(name + "/")]
            expected = list(self.config["cases"])
            if name == "TestRefoldDirtyEqualsRefoldAll":
                expected.extend(["random_restore", "a_dirty_set_that_misses_a_scope"])
            self.assertCountEqual(cases, expected)
            for row in rules:
                if name in row["coverage"]["tops"]:
                    self.assertEqual("-short" in row["command"], name == check_ops.REBUILD)
        manifest = self.run_quietly(self.runner(env={"NTP_REBUILD_ALL_BASES": "1"}))
        self.assertFalse(any("-short" in r["command"] for r in manifest["invocations"]))

    def test_compaction_change_runs_every_base_without_enlarging_other_checks(self):
        self.config["tops"].append(check_ops.REBUILD)
        runner = self.runner("change-packages", env={"NTP_REBUILD_ALL_BASES": "1"}, short=["internal/ops"])
        with contextlib.redirect_stdout(io.StringIO()):
            runner.rule_shards({check_ops.REBUILD, check_ops.RULE_PARENT})
        for row in runner.manifest["invocations"]:
            self.assertEqual("-short" in row["command"], check_ops.REBUILD not in row["coverage"]["tops"])

    def test_change_deduplicates_core_and_touched_tests(self):
        specs, a, b, c = self.core_tree()
        self.config["go_filters"] = True
        manifest = self.run_quietly(self.runner("change-packages", packages=["./internal/a", "./internal/c"],
                                                tests=specs, timeout="10m"))
        ran = self.ran(manifest, "changed") + self.ran(manifest, "core-tests")
        self.assertEqual(len(set(ran)), len(ran))
        self.assertIn((b, "TestB"), ran)
        self.assertIn((a, "TestOther"), ran)
        self.assertIn((a, "TestOne"), ran)

    def test_nonrace_ops_runs_the_loads_at_their_defaults(self):
        manifest = self.run_quietly(self.runner())
        loads = [r for r in manifest["invocations"] if r["label"].startswith("loads-")]
        self.assertEqual(len(loads), 2)
        self.assertCountEqual([n for r in loads for n in r["coverage"]["tops"]], self.config["race_skips"].keys())
        for run in loads:
            self.assertEqual(run["env"]["TMPDIR"], "")
            self.assertNotIn("-short", run["command"])
        for variable in ("NTP_LISTEN_LOAD", "NTP_REBUILD_LOAD", "NTP_REBUILD_EPISODES", "NTP_REBUILD_STAGING", "NTP_IDENTITY_PERF",
                         "NTP_QUEUE_BUDGET_MAX"):
            with self.subTest(variable=variable):
                with self.assertRaisesRegex(check_ops.CheckFailure, "reject environment overrides"):
                    self.run_quietly(self.runner(env={variable: "1"}))

    def test_release_measures_recovery_alone_and_runs_every_load_once(self):
        seen = []
        for part in ("loads", "recovery-timing"):
            runner = self.runner()
            runner.part = part
            manifest = self.run_quietly(runner)
            tests = [name for r in manifest["invocations"] if "coverage" in r for name in r["coverage"]["tops"]]
            if part == "recovery-timing":
                self.assertEqual(tests, ["TestRecoveryHoldsTheWriterWithinItsBudget"])
            seen.extend(tests)
        self.assertCountEqual(seen, self.config["race_skips"])

    def test_every_generated_rule_case_must_report(self):
        self.add_input(".work/generated/rules_random_generated.json", 2)
        self.add_input(".work/generated/rules_recovery_generated.json", 3)
        env = {"NTP_RULE_CASES": "../../.work/generated"}  # relative to the package directory, as go test reads it
        manifest = self.run_quietly(self.runner(env=env))
        self.assertEqual(manifest["generated_rule_cases"], 5)
        self.config["cases"].remove("rules_recovery_generated_2")
        with self.assertRaisesRegex(check_ops.CheckFailure, "did not report: \\['rules_recovery_generated_2'\\]"):
            self.run_quietly(self.runner(env=env))
        with self.assertRaisesRegex(check_ops.CheckFailure, "run without the race detector"):
            self.run_quietly(self.runner(env=env, race=True))
        (self.root / ".work/empty").mkdir()
        with self.assertRaisesRegex(check_ops.CheckFailure, "holds no JSON rule files"):
            self.run_quietly(self.runner(env={"NTP_RULE_CASES": str(self.root / ".work/empty")}))

    def test_opt_in_measurement_needs_explicit_classification(self):
        with self.assertRaisesRegex(check_ops.CheckFailure, "opt-in"):
            self.run_quietly(self.runner(env={"NTP_QUEUE_MEASURE": "10"}, race=True))
        self.config["tops"].remove("TestQueueReplayMeasure")
        with self.assertRaisesRegex(check_ops.CheckFailure, "lacks a classified test"):
            self.run_quietly(self.runner(race=True))

    def test_change_keeps_the_queue_history_and_release_also_races_it(self):
        history = "TestIncrementalPublicationEqualsFull"
        self.config["tops"] += [history, "TestNewWriter", "TestCompactionRuleVectorsEquivalent",
                                "TestRefoldDirtyEqualsRefoldAll", "TestRebuildFromBaseEqualsFullRebuild"]
        (self.root/"scripts").mkdir()
        (self.root/"scripts/race-tests.txt").write_text(f"internal/ops:\n{history}\nTestNewWriter\n")
        for part, expected in [("change", ["TestNewWriter"]), (None, ["TestNewWriter", history])]:
            runner = self.runner("race", packages=["./internal/ops"])
            runner.part = part
            receipt = self.run_quietly(runner)
            self.assertCountEqual([test for r in receipt["invocations"] for _, test in self.ran(receipt, r["label"])],
                                  expected)

        ordinary = self.run_quietly(self.runner("change-packages", packages=["./internal/ops"],
                                               timeout="10m", short=["internal/ops"]))
        names = [test for r in ordinary["invocations"] if r["stdout"].endswith(".jsonl")
                 for _, test in self.ran(ordinary, r["label"])]
        for name in (history, "TestNewWriter", "TestPlain"):
            self.assertEqual(names.count(name), 1)

    def test_race_list_is_scoped_and_every_selected_test_must_pass(self):
        (self.root/"scripts").mkdir()
        (self.root/"scripts/race-tests.txt").write_text("internal/a:\nTestConcurrent\ninternal/b:\nTestConcurrent\n")
        self.config.update(go_filters=True, select=[
            {"package": "example/internal/a", "tests": {"TestConcurrent": "pass", "TestSerial": "pass"}},
            {"package": "example/internal/b", "tests": {"TestConcurrent": "fail"}}])
        manifest = self.run_quietly(self.runner("race", packages=["./internal/a"]))
        self.assertEqual(self.ran(manifest, "internal-a-0"), [("example/internal/a", "TestConcurrent")])
        self.assertIn("-race", manifest["invocations"][0]["command"])
        for outcome in ["fail", "skip", None]:
            if outcome:
                self.config["select"][0]["tests"]["TestConcurrent"] = outcome
            else:
                self.config["select"][0]["tests"].pop("TestConcurrent")
            with self.assertRaises(check_ops.CheckFailure):
                self.run_quietly(self.runner("race", packages=["./internal/a"]))

    def test_failure_names_the_leaf_and_replays_only_its_seed(self):
        cases = {"TestSequence": "pass", "TestSequence/seed_123": "fail", "TestSequence/seed_1234": "pass"}
        self.config.update(go_filters=True, select=[{"package": "example/internal/a", "tests": cases}])
        failed = self.runner("select", env={"NTP_EXTRA_SEED": "123"},
                             go_args=["-timeout", "1m", "-race", "-short", "./internal/a"])
        with self.assertRaises(check_ops.CheckFailure):
            self.run_quietly(failed)
        test = "internal/a:TestSequence/seed_123"
        saved = json.loads((failed.output / "coverage.json").read_text())
        self.assertEqual(saved["invocations"][-1]["failed"], [test])
        cases["TestSequence/seed_123"] = "pass"
        cases["TestSequence/seed_1234"] = "fail"
        retry = self.runner("rerun")
        with contextlib.redirect_stdout(io.StringIO()):
            retry.run(failed.output, test)
        self.assertEqual(retry.env["NTP_EXTRA_SEED"], "123")
        command = retry.manifest["invocations"][-1]["command"]
        self.assertIn("-short", command)
        self.assertIn("-race", command)

    def test_other_packages_exclude_ops_and_preserve_platform_skips(self):
        manifest = self.run_quietly(self.runner("other-race"))
        self.assertNotIn(check_ops.OPS, manifest["packages"])
        self.assertIn(check_ops.OPS.rsplit("/", 1)[0] + "/raceonly", manifest["packages"])
        self.assertEqual(manifest["status"], "pass")
        command = manifest["invocations"][-1]["command"]
        self.assertEqual(command[command.index("-run") + 1], ".")
        self.config["failure"] = "missing-package-receipt"
        with self.assertRaisesRegex(check_ops.CheckFailure, "terminal package coverage mismatch"):
            self.run_quietly(self.runner("other-race"))

    def test_the_race_run_requires_ffmpeg_so_the_media_tests_fail_without_it(self):
        # The shell sets nothing: the race run itself requires ffmpeg and ffprobe.
        manifest = self.run_quietly(self.runner("other-race", env={}))
        [run] = [r for r in manifest["invocations"] if r["label"] == "other-race"]
        self.assertEqual(run["env"], {"NTP_REQUIRE_FFMPEG": "1"})
        self.assertEqual(json.loads((self.root / ".work/fake-env.json").read_text()), {"NTP_REQUIRE_FFMPEG": "1"})

    def test_a_selection_records_what_ran_in_each_package(self):
        self.config["select"] = [
            {"package": "example/a", "tests": {"TestA": "pass", "TestA/sub": "pass", "TestB": "skip"}},
            {"package": "example/b", "output": "?   \texample/b\t[no test files]\n", "action": "skip"},
        ]
        args = ["-race", "-timeout", "40m", "-run", "^TestA$", "./a", "./b"]
        manifest = self.run_quietly(self.runner("select", go_args=args))
        self.assertEqual(manifest["status"], "pass")
        self.assertEqual([r["command"][-2:] for r in manifest["invocations"] if "list" in r["command"]],
                         [["list", "./a"], ["list", "./b"]])
        [invocation] = [r for r in manifest["invocations"] if r["label"] == "select"]
        self.assertEqual(invocation["command"][-len(args) - 3:], ["test", "-count=1", "-json"] + args)
        self.assertEqual(json.loads((self.root / ".work/fake-args.json").read_text()), ["test", "-count=1", "-json"] + args)
        self.assertEqual(invocation["coverage"]["packages"], {"example/a": {"passed": 2, "skipped": 1}})
        self.assertEqual(invocation["coverage"]["no_test_files"], ["example/b"])

    def test_a_selection_that_proves_nothing_fails(self):
        cases = {
            "matches no test": [{"package": "example/a", "output": "testing: warning: no tests to run\n"},
                                {"package": "example/b", "tests": {"TestB": "pass"}}],
            "no selected test passed": [{"package": "example/a", "tests": {"TestA": "skip"}},
                                        {"package": "example/b", "tests": {"TestB": "pass"}}],
            "ran no test": [{"package": "example/a", "output": "?   \texample/a\t[no test files]\n", "action": "skip"},
                            {"package": "example/b", "output": "?   \texample/b\t[no test files]\n", "action": "skip"}],
            "Go invocation failed": [{"package": "example/a", "tests": {"TestA": "fail"}, "action": "fail"},
                                     {"package": "example/b", "tests": {"TestB": "pass"}}],
        }
        for message, packages in cases.items():
            with self.subTest(message=message):
                self.config["select"] = packages
                with self.assertRaisesRegex(check_ops.CheckFailure, message):
                    self.run_quietly(self.runner("select", go_args=["-timeout", "40m", "./a", "./b"]))
        # A package pattern that names no package fails, alone or beside one that does, with or without
        # packages run short: go list matches nothing and warns, with exit 0.
        self.config["select"] = [{"package": "example/a", "tests": {"TestA": "pass"}}]
        for go_args, short in ((["-timeout", "40m", "./b/..."], ["b"]), (["-timeout", "40m", "./b/..."], []),
                               (["-timeout", "40m", "./a", "./b/..."], ["a"]), (["-timeout", "40m", "./a", "./b/..."], [])):
            with self.subTest(go_args=go_args, short=short):
                (self.root / ".work/fake-selects.jsonl").unlink(missing_ok=True)
                with self.assertRaisesRegex(check_ops.CheckFailure, "the package pattern ./b/... matches no package"):
                    self.run_quietly(self.runner("select", go_args=go_args, short=short))
                self.assertFalse((self.root / ".work/fake-selects.jsonl").exists())  # no go test ran
        with self.assertRaisesRegex(check_ops.CheckFailure, "explicit -timeout"):
            self.run_quietly(self.runner("select", go_args=["./a"]))
        with self.assertRaisesRegex(check_ops.CheckFailure, "only valid for select"):
            self.run_quietly(self.runner("ops", go_args=["-timeout", "1m", "./a"]))

    def test_named_tests_come_from_files_names_and_prefixes_and_each_must_report(self):
        specs = self.named_tests_tree()
        self.config["select"] = [
            {"package": "example.test/server/internal/a",
             "tests": {"TestOne": "pass", "TestTwo": "skip", "TestMigrationX": "pass", "TestMigrationY": "pass"}},
            {"package": "example.test/server/internal/b", "tests": {"TestB": "pass"}},
        ]
        manifest = self.run_quietly(self.runner("select", go_args=["-timeout", "40m"], tests=specs))
        self.assertEqual(manifest["status"], "pass")
        self.assertEqual(manifest["intended_tests"], {
            "internal/a": ["TestMigrationX", "TestMigrationY", "TestOne", "TestTwo"], "internal/b": ["TestB"]})
        args = json.loads((self.root / ".work/fake-args.json").read_text())
        self.assertEqual(args[-4:], ["-run", "^(?:TestB|TestMigrationX|TestMigrationY|TestOne|TestTwo)$",
                                     "./internal/a", "./internal/b"])

    def test_named_tests_that_are_gone_or_silent_fail(self):
        specs = self.named_tests_tree()
        self.config["select"] = [
            {"package": "example.test/server/internal/a", "tests": {"TestOne": "pass", "TestMigrationX": "pass"}},
            {"package": "example.test/server/internal/b", "tests": {"TestB": "pass"}},
        ]
        cases = {
            "did not report: \\['internal/a:TestMigrationY', 'internal/a:TestTwo'\\]": specs,
            "declares no test TestGone": specs + ["internal/b:TestGone"],
            "no test of internal/b starts with TestNone": specs + ["internal/b:TestNone*"],
            "no test file matches internal/c/\\*_test.go": specs + ["internal/c/*_test.go"],
        }
        for message, tests in cases.items():
            with self.subTest(message=message):
                with self.assertRaisesRegex(check_ops.CheckFailure, message):
                    self.run_quietly(self.runner("select", go_args=["-timeout", "40m"], tests=tests))
        with self.assertRaisesRegex(check_ops.CheckFailure, "builds the -run selector itself"):
            self.run_quietly(self.runner("select", go_args=["-timeout", "40m", "-run", "x"], tests=specs))

    def test_every_test_a_file_declares_is_found_whatever_its_parameter(self):
        path = self.root / "internal/m/mixed_test.go"
        path.parent.mkdir(parents=True)
        source = (
            "package m\n\n"
            "// func TestInComment(t *testing.T) {}\n"
            "/* func TestInBlock(t *testing.T) {} */\n"
            "var raw = `\nfunc TestInRaw(t *testing.T) {}\n`\n"
            "var str = \"func TestInString(t *testing.T) {} \\\" func TestAfterEscape(t *testing.T)\"\n"
            "func TestMain(m *testing.M) {}\n"
            "func TestKept(t *testing.T) {}\n"
            "func TestBlank(_ *testing.T) {}\n"
            "func TestNamed(ctx *testing.T) {}\n"
            "func TestUnnamed(*testing.T) {}\n"
            "func TestSplit(\n\tt *testing.T,\n) {}\n"
            "func Testlower(t *testing.T) {}\n"
            "func helper(t *testing.T) {}\n"
            "func (s suite) TestMethod(t *testing.T) {}\n")
        path.write_text(source)
        found = {"TestKept", "TestBlank", "TestNamed", "TestUnnamed", "TestSplit"}
        self.assertEqual(check_ops.declared_tests(self.root, ["internal/m/mixed_test.go"]), {"internal/m": found})
        self.assertEqual(check_ops.declared_tests(self.root, ["internal/m:TestBlank*"]), {"internal/m": {"TestBlank"}})
        path.write_text(source + "func TestAliased(t *tt.T) {}\n")
        with self.assertRaisesRegex(check_ops.CheckFailure, "cannot read the declaration of \\['TestAliased'\\]"):
            check_ops.declared_tests(self.root, ["internal/m/mixed_test.go"])

    def core_tree(self):
        """Packages a (named core tests and others), b and c (a core package)."""
        specs = self.named_tests_tree()
        a, b, c = (f"example.test/server/internal/{x}" for x in "abc")
        self.config["select"] = [
            {"package": a, "tests": {"TestOne": "pass", "TestTwo": "skip", "TestMigrationX": "pass", "TestMigrationY": "pass", "TestOther": "pass"}},
            {"package": b, "tests": {"TestB": "pass"}},
            {"package": c, "tests": {"TestC": "pass", "TestC/sub": "pass"}}]
        return specs, a, b, c

    def test_the_core_runs_its_packages_then_its_named_tests(self):
        _, a, b, c = self.core_tree()
        self.config["go_filters"] = True
        manifest = self.run_quietly(self.runner("core", packages=["./internal/c"], tests=["internal/a:TestOne", "internal/a:TestTwo"],
                                                timeout="40m"))
        self.assertEqual(manifest["status"], "pass")
        self.assertEqual([r["label"] for r in manifest["invocations"]],
                         ["core-packages-packages-1", "core-packages", "core-tests-packages-1", "core-tests"])
        self.assertEqual(self.ran(manifest, "core-packages"), [(c, "TestC")])
        self.assertEqual(self.ran(manifest, "core-tests"), [(a, "TestOne"), (a, "TestTwo")])
        with self.assertRaisesRegex(check_ops.CheckFailure, "core needs --timeout"):
            self.run_quietly(self.runner("core", packages=["./internal/c"]))
        with self.assertRaisesRegex(check_ops.CheckFailure, "only valid for select mode"):
            self.run_quietly(self.runner("core", go_args=["-timeout", "1m", "./internal/c"], packages=["./internal/c"],
                                         timeout="40m"))

    def test_the_core_runs_whole_tests_so_a_failing_child_fails_the_run(self):
        _, a, b, c = self.core_tree()
        self.config["go_filters"] = True
        self.config["select"][2]["tests"] = {"TestC": "pass", "TestC/a": "pass", "TestC/b": "fail"}
        with self.assertRaisesRegex(check_ops.CheckFailure, "Go invocation failed: core-packages"):
            self.run_quietly(self.runner("core", packages=["./internal/c"], tests=["internal/a:TestOne"], timeout="40m"))
        ran = [json.loads(line) for line in (self.root / ".work/fake-selects.jsonl").read_text().splitlines()]
        self.assertEqual(len(ran), 1)  # the named tests do not run after a failed package run
        # A flag among its packages or named tests would run part of a test: refused before anything runs.
        (self.root / ".work/fake-selects.jsonl").unlink()
        for packages in (["-run=^TestC$/^a$", "./internal/c"], ["-short", "./internal/c"]):
            with self.subTest(packages=packages):
                with self.assertRaisesRegex(check_ops.CheckFailure, "not go test flags"):
                    self.run_quietly(self.runner("core", packages=packages, timeout="40m"))
                self.assertFalse((self.root / ".work/fake-selects.jsonl").exists())

    def test_packages_named_short_run_with_short_in_a_selection_and_the_core(self):
        _, a, b, c = self.core_tree()
        self.config["go_filters"] = True
        manifest = self.run_quietly(self.runner("select", go_args=["-timeout", "40m", "-skip", "^TestLong$", "./..."],
                                                short=["internal/b", "./internal/a"]))
        self.assertEqual(manifest["status"], "pass")
        runs = {r["label"]: r["command"] for r in manifest["invocations"]}
        self.assertEqual(sorted(runs), ["select", "select-packages-1", "select-short"])
        tail = lambda label: runs[label][runs[label].index("-json") + 1:]
        # A pattern is the packages it names, split by whether they are short.
        self.assertEqual(tail("select"), ["-timeout", "40m", "-skip", "^TestLong$", "./internal/c"])
        self.assertEqual(tail("select-short"), ["-short", "-timeout", "40m", "-skip", "^TestLong$", "./internal/a", "./internal/b"])
        self.assertIn((a, "TestOther"), self.ran(manifest, "select-short"))
        self.assertIn((c, "TestC"), self.ran(manifest, "select"))
        manifest = self.run_quietly(self.runner("core", packages=["./internal/b", "./internal/c"], tests=["internal/a:TestOne"],
                                                timeout="40m", short=["internal/b", "./internal/a"]))
        runs = {r["label"]: r["command"] for r in manifest["invocations"]}
        self.assertEqual(tail("core-packages"), ["-timeout", "40m", "./internal/c"])
        self.assertEqual(tail("core-packages-short"), ["-short", "-timeout", "40m", "./internal/b"])
        self.assertEqual(tail("core-tests-short"), ["-short", "-timeout", "40m", "-run", "^(?:TestOne)$", "./internal/a"])
        # With packages run short, a selection takes only flags with a value, so its packages are known.
        for go_args, message in ((["-timeout", "40m", "-run"], "-run needs a value"),
                                 (["-timeout", "40m"], "names no package")):
            with self.subTest(go_args=go_args):
                with self.assertRaisesRegex(check_ops.CheckFailure, message):
                    self.run_quietly(self.runner("select", go_args=go_args, short=["internal/b"]))
        with self.assertRaisesRegex(check_ops.CheckFailure, "only valid for select, core and medium"):
            self.run_quietly(self.runner("ops", short=["internal/a"]))
        # A selection's short and full parts run side by side: each waits for the other to start.
        self.config["meet"] = 2
        manifest = self.run_quietly(self.runner("select", go_args=["-timeout", "40m", "./internal/b", "./internal/c"],
                                                short=["internal/b"]))
        self.assertEqual(manifest["status"], "pass")

    def test_cli_select_takes_go_test_arguments_after_a_separator(self):
        self.config["select"] = [{"package": "example/a", "output": "testing: warning: no tests to run\n"}]
        self.runner("select")  # Write the synthetic Go configuration.
        scripts = self.root / "scripts"
        scripts.mkdir()
        entry = scripts / "check_ops.py"
        entry.write_text(Path(check_ops.__file__).read_text())
        result = subprocess.run([sys.executable, str(entry), "select", "--go", self.go, "--",
                                 "-timeout", "1m", "-run", "^TestNothing$", "./a"],
                                cwd=self.root, capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 1)
        self.assertIn("matches no test in ['example/a']", result.stderr)
        self.assertEqual(json.loads((self.root / ".work/fake-args.json").read_text())[-5:],
                         ["-timeout", "1m", "-run", "^TestNothing$", "./a"])

    def test_whole_package_race_leaves_the_api_soak_to_long(self):
        self.declare("internal/api/seq_test.go", "TestReadModelRandomCommits")
        runner = self.runner("other-race", race_separate=["internal/api:TestReadModelRandomCommits"])
        command = self.run_quietly(runner)["invocations"][-1]["command"]
        self.assertEqual(command[command.index("-skip") + 1], "^(?:TestReadModelRandomCommits)$")
        self.config["failure"] = "skip-ignored"
        with self.assertRaisesRegex(check_ops.CheckFailure, "ran under it"):
            self.run_quietly(self.runner("other-race", race_separate=["internal/api:TestReadModelRandomCommits"]))

    def test_cli_returns_nonzero_for_missing_case_receipt(self):
        self.add_input(".work/generated/rules_random_generated.json", 2)
        self.config["failure"] = "omit"
        self.runner()  # Write the synthetic Go configuration.
        scripts = self.root / "scripts"
        scripts.mkdir()
        entry = scripts / "check_ops.py"
        entry.write_text(Path(check_ops.__file__).read_text())
        result = subprocess.run([sys.executable, str(entry), "ops", "--go", self.go], cwd=self.root,
                                env={"NTP_RULE_CASES": str(self.root / ".work/generated"), "PATH": "/usr/bin:/bin"},
                                capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 1)
        self.assertIn("generated rule cases that did not report", result.stderr)
        manifests = list((self.root / ".work/check-ops").glob("*/coverage.json"))
        self.assertEqual(len(manifests), 1)
        self.assertEqual(json.loads(manifests[0].read_text())["status"], "fail")


REAL_GO_ENV = {"GOTOOLCHAIN": "local", "GOENV": "off", "GOFLAGS": "", "GOWORK": "off", "GOPROXY": "off", "GOSUMDB": "off"}


class RealGoCoreTests(unittest.TestCase):
    """Exercise the runner on small modules with real Go test binaries."""

    def test_runtime_guard_finds_a_finished_worker_through_an_import_and_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            module = check_ops.OPS.removesuffix("/internal/ops")
            (root/"go.mod").write_text(f"module {module}\n\ngo 1.26\n")
            (root/"cmd").mkdir()
            (root/"internal/helper").mkdir(parents=True)
            shutil.copytree(Path(check_ops.__file__).parent/"raceguard", root/"scripts/raceguard")
            (root/"internal/helper/work.go").write_text("""package helper
func Start() {
    done := make(chan bool)
    go func(){ done <- true }()
    <-done
}
""")
            (root/"internal/sample_test.go").write_text(f"""package sample
import ("testing"; "{module}/internal/helper"; "sync")
func TestCleanup(t *testing.T) {{ t.Cleanup(helper.Start) }}
func TestJoined(t *testing.T) {{ var wg sync.WaitGroup; wg.Go(func(){{}}); wg.Wait() }}
func TestParallel(t *testing.T) {{ t.Parallel() }}
func TestSerial(t *testing.T) {{ if false {{ helper.Start() }} }}
func Testlower() {{}}
""")
            listing = root/"scripts/race-tests.txt"
            listing.write_text("internal:\nTestJoined\n")
            run = check_ops.Runner(root, "select", go_args=["-timeout", "30s", "./internal"])
            with self.assertRaises(check_ops.CheckFailure), contextlib.redirect_stdout(io.StringIO()):
                run.run()
            self.assertCountEqual(run.manifest["invocations"][-1]["failed"],
                                  ["internal:TestCleanup", "internal:TestParallel"])
            listing.write_text("internal:\nTestCleanup\nTestParallel\nTestJoined\n")
            with contextlib.redirect_stdout(io.StringIO()):
                check_ops.Runner(root, "select", go_args=["-timeout", "30s", "./internal"]).run()

    def setUp(self):
        self.go = os.environ.get("GO") or shutil.which("go")
        self.assertTrue(self.go, "these tests need Go: set GO or put go on PATH")
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "probe"

    def module(self, files):
        for relative, text in dict(files, **{"go.mod": "module example.test/probe\n\ngo 1.26\n",
                                             ".gitignore": ".work/\n"}).items():
            path = self.root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        (self.root / "scripts").mkdir()
        (self.root / "scripts/check_ops.py").write_text(Path(check_ops.__file__).read_text())
        subprocess.run(["git", "init", "-q"], cwd=self.root, check=True)

    def core(self, *options):
        result = subprocess.run([sys.executable, "scripts/check_ops.py", "core", "--go", self.go, "--timeout", "60s",
                                 *options], cwd=self.root, capture_output=True, text=True,
                                env=dict(os.environ, **REAL_GO_ENV), timeout=300)
        logs = "".join(p.read_text() for p in (self.root / ".work/check-ops").glob("*/*.jsonl"))
        return result, logs

    def test_the_core_takes_no_go_test_flags(self):
        # A flag in the core's packages would run part of a test, or a test
        # in another mode: refused before anything runs.
        self.module({"core_test.go": """package probe

import "testing"

func TestCore(t *testing.T) {
	t.Run("a", func(t *testing.T) {})
	t.Run("b", func(t *testing.T) { t.Fatal("unselected sibling must fail") })
}

func TestMode(t *testing.T) {
	if !testing.Short() {
		t.Fatal("full mode must fail")
	}
}

func TestOther(t *testing.T) {}
"""})
        for flag in ("--packages=-run=^TestCore$/^a$", "--packages=-short"):
            with self.subTest(flag=flag):
                result, logs = self.core(flag, "--packages=.")
                self.assertEqual(result.returncode, 1)
                self.assertIn("not go test flags", result.stderr)
                self.assertNotIn('"Action":"run"', logs)
        # Without them the core runs the whole tests, whose bodies fail it.
        result, logs = self.core("--packages=.")
        self.assertEqual(result.returncode, 1)
        self.assertIn("Go invocation failed: core-packages", result.stderr)
        self.assertIn("unselected sibling must fail", logs)
        self.assertIn("full mode must fail", logs)


if __name__ == "__main__":
    unittest.main()
