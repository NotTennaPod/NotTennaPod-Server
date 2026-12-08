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
    return args[args.index(flag) + 1].split("/") if config.get("go_filters") and flag in args else None

def runs(name):
    """go test's -run and -skip, level by level, as Go applies them."""
    parts, run, skip = name.split("/"), levels("-run"), levels("-skip")
    if run and not all(re.search(e, p) for e, p in zip(run, parts)):
        return False
    return not (skip and len(parts) >= len(skip) and all(re.search(e, p) for e, p in zip(skip, parts)))

if "select" in config:
    (root / ".work/fake-args.json").write_text(json.dumps(args))
    with (root / ".work/fake-selects.jsonl").open("a") as log:
        log.write(json.dumps(args) + "\n")
    if config.get("meet"):
        # Invocations of one selection meet: each waits (5 s at most) for another to start.
        import time
        mine = root / f".work/meet-{os.getpid()}"
        mine.write_text("")
        deadline = time.monotonic() + 5
        while len(list((root / ".work").glob("meet-*"))) < 2:
            if time.monotonic() > deadline:
                print("ran alone", file=sys.stderr)
                sys.exit(4)
            time.sleep(0.01)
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
    if failure == "omit" and "/" in name:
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
if failure == "invalid-json":
    print("not JSON")
    sys.exit(0)
if failure != "no-tests":
    for top in config["tops"]:
        if skipped(top):
            continue
        if top == "TestRuleVectors":
            emit("run", top)
            for case in config["cases"]:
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
                     "TestPushCostFollowsWhatItCarries", "TestRecoveryCostFollowsWhatWasLost",
                     "TestObservingAMergedAwayPodcastCostsWhatItCarries"],
            "cases": [],
            "race_skips": {
                "TestUnsubscribeManyEpisodeScopes": "load test (make check runs it without the race detector)",
                "TestHistoryClearAndResetLoad": "load test (make check runs it without the race detector)",
                "TestLongOfflineSessionUpload": "load test (make check runs it without the race detector)",
                "TestRebuildLoad": "load test (make check runs it without the race detector)",
                "TestRotationPerformance": "load test",
                "TestSortedAddWithLongQueueHistory": "load test (make check runs it without the race detector)",
                "TestConcentratedHistoryIsStaged": "load test",
                "TestQueueEditWorkBudget": "load test (make check runs it without the race detector)",
                "TestPushCostFollowsWhatItCarries": "load test (make check runs it without the race detector)",
                "TestRecoveryCostFollowsWhatWasLost": "load test (make check runs it without the race detector)",
                "TestObservingAMergedAwayPodcastCostsWhatItCarries": "load test (make check runs it without the race detector)",
            },
        }
        # The fixed cases TestRuleVectors finds itself; generated ones are added below.
        self.config["cases"] = ["rules_shared_0", "rules_server_0"]

    def add_input(self, relative, count):
        """A generated rule file, whose cases TestRuleVectors runs."""
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"suite": "rules", "cases": [{"arrivals": []} for _ in range(count)]}))
        self.config["cases"].extend(f"{path.stem}_{i}" for i in range(count))

    def runner(self, mode="ops", env=None, go_args=(), tests=(), packages=(), timeout=None,
               race=False, race_skips=(), race_full_only=(), short=()):
        (self.root / ".work/fake-config.json").write_text(json.dumps(self.config))
        return check_ops.Runner(self.root, mode, self.go, env={} if env is None else env,
                                go_args=go_args, tests=tests, packages=packages, timeout=timeout,
                                race=race, race_skips=race_skips, race_full_only=race_full_only, short=short)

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

    def test_ops_runs_every_compiled_test_once_in_one_invocation(self):
        self.config["tops"].extend(["TestFreshMethod", "ExampleFresh", "FuzzFresh"])
        manifest = self.run_quietly(self.runner(race=True))
        self.assertEqual(manifest["status"], "pass")
        [run] = [r for r in manifest["invocations"] if r["label"] == "ops"]
        self.assertEqual(run["command"][-1], "./internal/ops")
        self.assertIn("-race", run["command"])
        self.assertNotIn("-run", run["command"])
        self.assertEqual(run["coverage"]["tops"], sorted(self.config["tops"]))
        # Under race the eleven loads skip with their reason, and the opt-in measurement.
        self.assertEqual(len(run["coverage"]["skips"]), 12)
        manifest = self.run_quietly(self.runner())
        [run] = [r for r in manifest["invocations"] if r["label"] == "ops"]
        self.assertNotIn("-race", run["command"])
        self.assertEqual([s["test"] for s in run["coverage"]["skips"]], ["TestQueueReplayMeasure"])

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

    def test_no_mode_limits_its_run_time(self):
        # Every go test runs with -timeout 0, and no invocation has a deadline.
        for mode, race in (("ops", True), ("ops", False), ("other-race", False)):
            with self.subTest(mode=mode, race=race):
                manifest = self.run_quietly(self.runner(mode, race=race))
                self.assertNotIn("deadline_seconds", manifest)
                tests = [r["command"] for r in manifest["invocations"] if "test" in r["command"]]
                self.assertTrue(tests)
                for command in tests:
                    self.assertEqual(command[command.index("-timeout") + 1], "0")
                    self.assertIn("-count=1", command)
                for invocation in manifest["invocations"]:
                    self.assertNotIn("timed_out", invocation)

    def test_nonrace_ops_runs_the_loads_at_their_defaults(self):
        manifest = self.run_quietly(self.runner())
        [run] = [r for r in manifest["invocations"] if r["label"] == "ops"]
        passed = {n for n, a in run["coverage"]["terminal_tests"].items() if a == "pass"}
        self.assertLessEqual(set(self.config["race_skips"]), passed)
        self.assertNotIn("-short", run["command"])
        for variable in ("NTP_LISTEN_LOAD", "NTP_REBUILD_LOAD", "NTP_REBUILD_EPISODES", "NTP_REBUILD_STAGING", "NTP_IDENTITY_PERF",
                         "NTP_QUEUE_BUDGET_MAX"):
            with self.subTest(variable=variable):
                with self.assertRaisesRegex(check_ops.CheckFailure, "reject environment overrides"):
                    self.run_quietly(self.runner(env={variable: "1"}))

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

    def test_tests_named_to_run_without_race_are_left_out_of_the_race_runs_only(self):
        self.declare("internal/ops/plain_test.go", "TestPlain", "TestRuleVectors")
        self.declare("internal/storage/single_test.go", "TestStorageSingleGoroutine")
        skips = ["internal/ops:TestPlain", "internal/ops:TestRuleVectors", "internal/storage:TestStorageSingleGoroutine"]
        manifest = self.run_quietly(self.runner(race=True, race_skips=skips))
        [run] = [r for r in manifest["invocations"] if r["label"] == "ops"]
        self.assertEqual(run["command"][run["command"].index("-skip") + 1], "^(?:TestPlain|TestRuleVectors)$")
        self.assertNotIn("TestPlain", run["coverage"]["tops"])
        self.assertNotIn("TestRuleVectors", run["coverage"]["tops"])
        self.assertEqual(manifest["race_skipped"], {"internal/ops": ["TestPlain", "TestRuleVectors"],
                                                    "internal/storage": ["TestStorageSingleGoroutine"]})
        manifest = self.run_quietly(self.runner("other-race", race_skips=skips))
        command = manifest["invocations"][-1]["command"]
        self.assertEqual(command[command.index("-skip") + 1], "^(?:TestStorageSingleGoroutine)$")
        # A run that does not leave them out fails.
        self.config["failure"] = "skip-ignored"
        for mode, race in (("other-race", False), ("ops", True)):
            with self.subTest(mode=mode):
                with self.assertRaisesRegex(check_ops.CheckFailure, "ran under it|coverage mismatch"):
                    self.run_quietly(self.runner(mode, race=race, race_skips=skips))
        del self.config["failure"]
        # Only a race run takes them; a name must be declared, and only in its directory.
        with self.assertRaisesRegex(check_ops.CheckFailure, "only valid for other-race and ops --race"):
            self.run_quietly(self.runner(race_skips=skips))
        with self.assertRaisesRegex(check_ops.CheckFailure, "declares no test TestGone"):
            self.run_quietly(self.runner(race=True, race_skips=["internal/ops:TestGone"]))
        self.declare("internal/views/twin_test.go", "TestPlain")
        with self.assertRaisesRegex(check_ops.CheckFailure, "TestPlain is declared outside internal/ops too"):
            self.run_quietly(self.runner(race=True, race_skips=skips))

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

    def test_a_test_named_to_run_without_race_must_not_reach_a_goroutine(self):
        def write(source, other=None):
            for name in ("plain_test.go", "ops.go"):
                (self.root / "internal/ops" / name).unlink(missing_ok=True)
            (self.root / "internal/ops/plain_test.go").write_text("package ops\n\n" + source)
            if other:
                (self.root / "internal/ops/ops.go").write_text("package ops\n\n" + other)
        refused = {
            # A helper the test calls starts a goroutine.
            "helper": ("func TestPlain(t *testing.T) { helper() }\nfunc helper() { go func() {}() }\n", None),
            "in the test": ("func TestPlain(t *testing.T) {\n\tdone := make(chan bool)\n\tgo work(done)\n\t<-done\n}\n", None),
            "through helpers, in the package's own code": (
                "func TestPlain(t *testing.T) { e := env(); e.push() }\nfunc env() *E { return &E{} }\n",
                "type E struct{}\n\nfunc (e *E) push() (struct{}, error) {\n\tgo e.apply()\n\treturn struct{}{}, nil\n}\n"),
            "an entry point": ("func TestPlain(t *testing.T) { svc.SubmitRecoveryUpload(ctx, req) }\n", None),
            "a parallel test": ("func TestPlain(t *testing.T) {\n\tt.Parallel()\n}\n", None),
            # A helper reached as a function value.
            "a helper run as a subtest": (
                "func TestPlain(t *testing.T) { t.Run(\"helper\", helper) }\nfunc helper(t *testing.T) { go func() {}() }\n", None),
            "a helper run as a cleanup": (
                "func TestPlain(t *testing.T) { t.Cleanup(helper) }\nfunc helper() { go func() {}() }\n", None),
            "a helper called through a variable": (
                "func TestPlain(t *testing.T) { h := helper; h() }\nfunc helper() { go func() {}() }\n", None),
            "a helper a package variable holds": (
                "var hooks = []func(){helper}\n\nfunc TestPlain(t *testing.T) { hooks[0]() }\nfunc helper() { go func() {}() }\n", None),
            "a hook another test sets": (
                "var hook func()\n\nfunc TestSetter(t *testing.T) { hook = helper }\nfunc TestPlain(t *testing.T) { hook() }\n",
                "func helper() { go func() {}() }\n"),
            "a goroutine started before every test": (
                "func init() { go func() {}() }\nfunc TestPlain(t *testing.T) {}\n", None),
            "a call the scan cannot resolve": (
                "import . \"example.test/other\"\n\nfunc TestPlain(t *testing.T) { Work() }\n", None),
        }
        for case, (source, other) in refused.items():
            with self.subTest(case=case):
                write(source, other)
                with self.assertRaisesRegex(check_ops.CheckFailure, "internal/ops:TestPlain may run goroutines of its own"):
                    check_ops.race_skipped(self.root, ["internal/ops:TestPlain"])
                with self.assertRaisesRegex(check_ops.CheckFailure, "may run goroutines of its own"):
                    self.run_quietly(self.runner(race=True, race_skips=["internal/ops:TestPlain"]))
        # A goroutine the test does not reach leaves it on the list, however
        # the test reaches its helpers.
        write("func TestPlain(t *testing.T) { helper() }\nfunc helper() {}\nfunc TestOther(t *testing.T) { go helper() }\n")
        self.assertEqual(check_ops.race_skipped(self.root, ["internal/ops:TestPlain"]), {"internal/ops": {"TestPlain"}})
        write("var hooks = []func(*testing.T){helper}\n\n"
              "func TestPlain(t *testing.T) {\n\tt.Run(\"x\", helper)\n\th := helper\n\th(t)\n"
              "\tfor _, f := range hooks {\n\t\tf(t)\n\t}\n\tdo(func(s string) { _ = len(s) })\n}\n"
              "func helper(t *testing.T) {}\nfunc do(f func(string)) { f(\"x\") }\nfunc TestOther(t *testing.T) { go helper(t) }\n")
        self.assertEqual(check_ops.race_skipped(self.root, ["internal/ops:TestPlain"]), {"internal/ops": {"TestPlain"}})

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
        with self.assertRaisesRegex(check_ops.CheckFailure, "only valid for select and core"):
            self.run_quietly(self.runner("ops", short=["internal/a"]))
        # A selection's short and full parts run side by side: each waits for the other to start.
        self.config["meet"] = True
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

    def test_a_test_whose_race_run_is_the_long_runs_alone_is_left_out_of_the_race_run(self):
        # The API's read-model sequence starts goroutines (parallel seeds), so
        # it cannot be a race skip; as full-only it is left out all the same.
        self.declare("internal/api/seq_test.go", "TestReadModelRandomCommits")
        (self.root / "internal/api/seq_test.go").write_text(
            "package api\n\nfunc TestReadModelRandomCommits(t *testing.T) {\n\tt.Parallel()\n}\n")
        with self.assertRaisesRegex(check_ops.CheckFailure, "may run goroutines of its own"):
            self.run_quietly(self.runner("other-race", race_skips=["internal/api:TestReadModelRandomCommits"]))
        self.declare("internal/storage/single_test.go", "TestStorageSingleGoroutine")
        manifest = self.run_quietly(self.runner("other-race", race_skips=["internal/storage:TestStorageSingleGoroutine"],
                                                race_full_only=["internal/api:TestReadModelRandomCommits"]))
        self.assertEqual(manifest["status"], "pass")
        self.assertEqual([r["label"] for r in manifest["invocations"]], ["package-inventory", "other-race"])
        command = manifest["invocations"][-1]["command"]
        self.assertEqual(command[command.index("-skip") + 1], "^(?:TestReadModelRandomCommits|TestStorageSingleGoroutine)$")
        self.assertEqual(manifest["race_skipped"], {"internal/api": ["TestReadModelRandomCommits"],
                                                    "internal/storage": ["TestStorageSingleGoroutine"]})
        # One that runs all the same fails; one must be declared, only in its directory.
        self.config["failure"] = "skip-ignored"
        with self.assertRaisesRegex(check_ops.CheckFailure, "ran under it"):
            self.run_quietly(self.runner("other-race", race_full_only=["internal/api:TestReadModelRandomCommits"]))
        del self.config["failure"]
        with self.assertRaisesRegex(check_ops.CheckFailure, "declares no test TestGone"):
            self.run_quietly(self.runner("other-race", race_full_only=["internal/api:TestGone"]))
        self.declare("internal/views/twin_test.go", "TestReadModelRandomCommits")
        with self.assertRaisesRegex(check_ops.CheckFailure, "declared outside internal/api too"):
            self.run_quietly(self.runner("other-race", race_full_only=["internal/api:TestReadModelRandomCommits"]))
        with self.assertRaisesRegex(check_ops.CheckFailure, "only valid for other-race and ops --race"):
            self.run_quietly(self.runner("select", go_args=["-timeout", "1m", "./a"], race_full_only=["internal/api:TestGone"]))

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
    """make core's runner on a small module with the real Go command (GO, or
    go on PATH): what the test bodies did decides."""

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
