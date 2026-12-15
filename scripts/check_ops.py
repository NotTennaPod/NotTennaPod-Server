#!/usr/bin/env python3
"""The race and ops runs of make check, the core, and receipt-checked test
selections (docs/TESTING.md). Python stdlib only."""

import argparse
from collections import Counter
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import time
import uuid


OPS = "github.com/NotTennaPod/NotTennaPod-Server/internal/ops"
OPS_SHARDS = 5
# Approximate seconds under -race for the long cases. The rest average
# about six seconds. These are scheduling hints only: the compiled inventory
# determines membership, including any new tests.
RACE_SECONDS = {
    "TestDerivationPublishesUnderSteadyPushes": 1090,
    "TestAcceptanceDataFolderMovedIsNoRestore": 810,
    "TestFirstCompactionScale": 720,
    "TestAcceptanceRestoreOfTheOldestDaily": 660,
    "TestAcceptanceRestoreAfterARestore": 440,
    "TestExtractionCrashResume": 300,
    "TestFirstCompactionStepsResumable": 280,
    "TestLargeNodeKeptCrashResume": 230,
    "TestCompactionRunCrashEveryTransaction": 220,
}
# Short households have different costs from a whole-package detector run.
# Use relative weights here, with a typical test costing one unit.
CHANGE_COST = {
    "TestAcceptanceDataFolderMovedIsNoRestore": 40,
    "TestAcceptanceRestoreOfTheOldestDaily": 30,
    "TestAcceptanceRestoreAfterARestore": 20,
    "TestFirstCompactionScale": 25,
    "TestIncrementalPublicationEqualsFull": 25,
    "TestCompactionDayBudget": 15,
    "TestCompactionEquivalenceRandom": 15,
    "TestFirstCompactionStepsResumable": 15,
}
CONCURRENT_COST = {
    "TestIncrementalEqualsFullBuild": 40,
    "TestCrashSafety": 200,
    "TestIncrementalPublicationEqualsFull": 200,
    "TestAcceptanceRestoreOfTheOldestDaily": 13,
    "TestRebuildAfterRecoverySeeds": 10,
    "TestListedEvidenceAndSeenAreChunked": 5,
    "TestLargestSingleBody": 5,
    "TestRecoveryAmidAnotherAccountsWritesLeavesThemAsTheyAre": 5,
    "TestAcceptanceRestoreAfterARestore": 7,
    "TestFirstCompactionScale": 8,
    "TestCompactionRowCheckInjectedFailure": 8,
    "TestRecoveryAcrossTwoRestoresIsTheFullReplay": 10,
    "TestRebuildAfterRecoveredSessions": 18,
    "TestCrashDuringPushAppliesEveryOperationExactlyOnce": 20,
    "TestAFailedAttemptAtAnyStage": 16,
    "TestAWriteDuringAFailedAttempt": 14,
    "TestReplacePublicationAtomicEachPhase": 10,
}
RULE_PARENT = "TestRuleVectors"
REBUILD = "TestRebuildFromBaseEqualsFullRebuild"
RULE_TESTS = {RULE_PARENT, "TestRefoldDirtyEqualsRefoldAll", REBUILD, "TestCompactionRuleVectorsEquivalent"}
LOAD_SKIPS = {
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
}
MEASURE = "TestQueueReplayMeasure"
MEASURE_SKIP = "set NTP_QUEUE_MEASURE to the number of queue commands"
LOAD_OVERRIDES = (
    "NTP_LISTEN_LOAD", "NTP_REBUILD_LOAD", "NTP_REBUILD_EPISODES",
    "NTP_REBUILD_STAGING", "NTP_IDENTITY_PERF", "NTP_QUEUE_BUDGET_MAX", "NTP_DERIVATION_BUDGET_PODS",
    "NTP_PAIR_BUDGET_PODS", "NTP_STATE_SCALE_PODS", "NTP_RECOVERY_DRILL_PODS", "NTP_REPLACE_PODS",
)
# The go test flags that take a value as the next argument, so that a
# selection's packages can be told apart from flag values; any other flag
# stands alone (-race, -v, -short) or carries its value after "=".
VALUE_FLAGS = {"-run", "-skip", "-timeout", "-count", "-p", "-parallel", "-tags", "-list", "-cpu", "-bench",
               "-benchtime", "-coverprofile", "-covermode", "-coverpkg", "-exec", "-o", "-shuffle", "-vet",
               "-ldflags", "-gcflags", "-mod", "-fuzz", "-fuzztime"}


class CheckFailure(Exception):
    pass


def require(condition, message):
    if not condition:
        raise CheckFailure(message)


def go_escape(name):
    """regexp.QuoteMeta, not Python's broader re.escape (Go uses RE2)."""
    return "".join("\\" + c if c in r"\.+*?()|[]{}^$" else c for c in name)


def selector(names):
    require(bool(names), "refusing an empty test selector")
    return "^(?:" + "|".join(go_escape(n) for n in sorted(names)) + ")$"


def test_shards(names, costs, default=1, count=OPS_SHARDS):
    """Place the longest remaining test on the lightest shard."""
    shards = [[] for _ in range(count)]
    seconds = [0] * count
    weights = {name: costs.get(name, default) for name in names}
    for name in sorted(names, key=lambda n: (-weights[n], n)):
        i = seconds.index(min(seconds))
        shards[i].append(name)
        seconds[i] += weights[name]
    return [shard for shard in shards if shard]


def json_events(raw):
    events = []
    for line in raw.splitlines():
        if line.strip():
            try:
                event = json.loads(line)
            except ValueError as error:
                raise CheckFailure(f"invalid Go JSON receipt: {line[:160]}") from error
            require(isinstance(event, dict) and "Action" in event, "invalid Go JSON event")
            events.append(event)
    require(events, "Go command emitted no JSON receipts")
    return events


def ops_inventory(events):
    """The top-level tests of the compiled ops test binary (go test -list)."""
    require(not any(e["Action"] == "fail" for e in events), "the ops test inventory failed")
    require(not any(e.get("Test") for e in events), "test bodies ran during the ops inventory")
    require(sum(e.get("Action") == "pass" and e.get("Package") == OPS for e in events) == 1,
            "the ops test inventory did not pass exactly once")
    names = [line for e in events for line in e.get("Output", "").splitlines()
             if re.fullmatch(r"(?:Test|Example|Fuzz)\S*", line)]
    require(names and len(names) == len(set(names)), "the ops test inventory is empty or has duplicates")
    return sorted(names)


def reconcile(events, tops, allowed_skips):
    """An ops run's receipts: every listed top-level test reported once, and
    every test and subtest passed, apart from the classified skips."""
    runs, terminals, outputs = Counter(), {}, {}
    for event in events:
        require(event.get("Action") != "fail", f"Go failure receipt: {event.get('Test', OPS)}")
        require(event.get("Package") == OPS, "unexpected package in ops receipts")
        test, action = event.get("Test"), event["Action"]
        if not test:
            continue
        if action == "output":
            outputs[test] = outputs.get(test, "") + event.get("Output", "")
        if action == "run":
            runs[test] += 1
        if action in ("pass", "skip"):
            require(test not in terminals, f"duplicate terminal receipt: {test}")
            terminals[test] = action
    require(terminals, "no tests selected (no terminal test receipts)")
    require(set(runs) == set(terminals) and all(n == 1 for n in runs.values()),
            "missing/duplicate run or terminal receipts")
    actual_tops = {name for name in terminals if "/" not in name}
    require(actual_tops == set(tops),
            f"top-level coverage mismatch; missing={sorted(set(tops)-actual_tops)}, extra={sorted(actual_tops-set(tops))}")
    skips = []
    for name, action in sorted(terminals.items()):
        expected = allowed_skips.get(name)
        require(action == ("skip" if expected else "pass"), f"unexpected {action} receipt: {name}")
        if expected:
            require(any(line.endswith(": " + expected) for line in outputs.get(name, "").splitlines()),
                    f"unexpected skip reason: {name}")
            skips.append({"test": name, "reason": expected,
                          "classification": "opt-in measurement" if name == MEASURE else "race load; nonrace required"})
    require(sum(e["Action"] == "pass" and not e.get("Test") for e in events) == 1,
            "ops invocation lacks a unique package PASS")
    return {"tops": sorted(actual_tops), "skips": skips, "terminal_tests": terminals}


def generated_rule_cases(root, env):
    """The cases of the rule files in NTP_RULE_CASES, by the subtest names
    TestRuleVectors gives them (file stem, then the case's index)."""
    if not env.get("NTP_RULE_CASES"):
        return []
    directory = Path(env["NTP_RULE_CASES"])
    if not directory.is_absolute():
        directory = root / "internal/ops" / directory  # go test runs in the package directory
    files = sorted(directory.glob("*.json"))
    require(files, f"NTP_RULE_CASES holds no JSON rule files: {directory}")
    names = []
    for path in files:
        suite = json.loads(path.read_bytes())
        require(isinstance(suite, dict) and isinstance(suite.get("cases"), list) and suite["cases"],
                f"missing/empty rule cases: {path}")
        names += [f"{path.stem}_{i}" for i in range(len(suite["cases"]))]
    return names


def race_tests(root):
    tests, directory = {}, None
    for line in (root / "scripts/race-tests.txt").read_text().splitlines():
        if not line or line.startswith("#"):
            continue
        if line.endswith(":"):
            directory = line[:-1]
            require(directory not in tests, f"duplicate race section: {directory}")
            tests[directory] = []
        else:
            require(directory and line.startswith("Test") and line not in tests[directory], f"invalid race entry: {line}")
            tests[directory].append(line)
    require(tests and all(tests.values()), "empty race selection")
    return tests


def selection(events):
    """A selection's receipts: each package with tests ran and passed one of
    them."""
    require(not any(e["Action"] == "fail" for e in events), "Go failure receipt")
    packages, outputs, passed, skipped = [], {}, Counter(), Counter()
    for event in events:
        package, test, action = event.get("Package"), event.get("Test"), event["Action"]
        if not package:
            continue  # build events
        if not test:
            outputs[package] = outputs.get(package, "") + event.get("Output", "")
            if action in ("pass", "skip"):
                packages.append(package)
        elif action == "pass":
            passed[package] += 1
        elif action == "skip":
            skipped[package] += 1
    require(packages and len(packages) == len(set(packages)), "missing or duplicate package receipts")
    without = sorted(p for p in packages if "[no test files]" in outputs.get(p, ""))
    empty = sorted(p for p in packages if "no tests to run" in outputs.get(p, ""))
    require(not empty, f"the selection matches no test in {empty}")
    unproven = sorted(p for p in packages if p not in without and not passed[p])
    require(not unproven, f"no selected test passed in {unproven} (all skipped)")
    require(sum(passed.values()), "the selection ran no test")
    return {"packages": {p: {"passed": passed[p], "skipped": skipped[p]} for p in sorted(packages) if p not in without},
            "no_test_files": without}


def go_code(source):
    """Go source with its comments, strings and runes blanked (newlines kept),
    so that nothing written inside them is taken for a declaration."""
    out, i, n = [], 0, len(source)
    while i < n:
        c, two = source[i], source[i:i + 2]
        if two == "//":
            end = source.find("\n", i)
            i = n if end < 0 else end
        elif two == "/*":
            end = source.find("*/", i + 2)
            require(end >= 0, "unterminated comment")
            out.append(re.sub(r"[^\n]", " ", source[i:end + 2]))
            i = end + 2
        elif c in "\"'`":
            j = i + 1
            while j < n and source[j] != c:
                require(c == "`" or source[j] != "\n", "unterminated literal")
                j += 2 if c != "`" and source[j] == "\\" else 1
            require(j < n, "unterminated literal")
            out.append(c + re.sub(r"[^\n]", " ", source[i + 1:j]) + c)
            i = j + 1
        else:
            out.append(c)
            i += 1
    return "".join(out)


# A test as go test finds one: a top-level func named Test... taking one
# *testing.T, whatever its parameter is called (or unnamed).
TEST_DECL = re.compile(r"\bfunc\s+(Test\w*)\s*\(\s*(?:\w+\s+)?\*\s*testing\s*\.\s*T\s*,?\s*\)")
ANY_TEST = re.compile(r"\bfunc\s+(Test\w*)\s*[\[(]")
MAIN_DECL = re.compile(r"\bfunc\s+TestMain\s*\(\s*(?:\w+\s+)?\*\s*testing\s*\.\s*M\s*,?\s*\)")


def file_tests(path):
    """The tests a _test.go file declares; any func Test... that is not
    recognizably a test (another signature, an aliased testing import) fails
    rather than be left out."""
    code = go_code(path.read_text())
    named = lambda names: [n for n in names if not re.match(r"Test[a-z]", n)]  # go test's rule for a name
    tests = named(TEST_DECL.findall(code))
    unread = sorted(set(named(ANY_TEST.findall(code))) - set(tests) - ({"TestMain"} if MAIN_DECL.search(code) else set()))
    require(not unread, f"{path}: cannot read the declaration of {unread}")
    return tests


def declared_tests(root, specs):
    """The tests a list of specs names, by package directory: DIR/FILE (a glob
    of test files: every test they declare), DIR:Name (one test, which must be
    declared in DIR) or DIR:Prefix* (every test of DIR with that prefix)."""
    tests = {}
    for spec in specs:
        if ":" in spec:
            directory, name = spec.split(":", 1)
            files = sorted((root / directory).glob("*_test.go"))
            require(files, f"no test files in {directory} ({spec})")
            names = {n for f in files for n in file_tests(f)}
            if name.endswith("*"):
                found = sorted(n for n in names if n.startswith(name[:-1]))
                require(found, f"no test of {directory} starts with {name[:-1]} ({spec})")
            else:
                require(name in names, f"{directory} declares no test {name} ({spec}): renamed or removed?")
                found = [name]
        else:
            files = sorted(root.glob(spec))
            require(files, f"no test file matches {spec}")
            directory = str(files[0].parent.relative_to(root))
            require(all(str(f.parent.relative_to(root)) == directory for f in files), f"{spec} spans directories")
            found = []
            for f in files:
                declared = file_tests(f)
                require(declared, f"{f.relative_to(root)} declares no test")
                found += declared
        tests.setdefault(directory, set()).update(found)
    return tests


def module_path(root):
    for line in (root / "go.mod").read_text().splitlines():
        if line.startswith("module "):
            return line.split()[1]
    raise CheckFailure("go.mod names no module")


class Runner:
    def __init__(self, root, mode, go="go", env=None, go_args=(), tests=(), packages=(), timeout=None,
                 race=False, race_separate=(), short=(), part=None):
        self.root, self.mode = Path(root).resolve(), mode
        self.go = shlex.split(go)
        require(bool(self.go), "empty Go command")
        self.env = dict(os.environ if env is None else env)
        self.go_args = list(go_args)
        self.tests = list(tests)
        self.packages, self.timeout = list(packages), timeout
        self.race, self.race_separate = race, list(race_separate)
        self.part = part
        self.overlay = None
        self.short = {d.removeprefix("./").rstrip("/") for d in short}
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        self.output = self.root / ".work/check-ops" / f"{stamp}-{mode}{'-race' if race else ''}-{uuid.uuid4().hex[:8]}"
        self.output.mkdir(parents=True)
        self.manifest = {"mode": mode, "race": race, "status": "running", "invocations": [],
                         "NTP_RULE_CASES": self.env.get("NTP_RULE_CASES"), "GOFLAGS": self.env.get("GOFLAGS", "")}

    def guarded(self):
        """Link the launch counter only into ordinary test binaries."""
        self.listed = race_tests(self.root)
        overlay = self.output / "overlay.json"
        with overlay.open("w") as out:
            subprocess.run(self.go + ["run", "./scripts/raceguard", str(self.output / "overlay")],
                           cwd=self.root, check=True, env=self.env, text=True, stdout=out,
                           input=json.dumps(self.listed))
        self.overlay = str(overlay)

    def concurrent(self):
        """Run exact per-package lists. The API soak and export clock
        have dedicated runs. Disk-only loads explicitly skip under race."""
        listed = race_tests(self.root)
        targets = set(p.removeprefix("./") for p in self.packages) or set(listed)
        calls, expected = [], []
        for directory in sorted(targets.intersection(listed)):
            tests = set(listed[directory])
            if directory == "internal/api":
                tests -= {"TestReadModelRandomCommits", "TestExportBuildsDoNotSlowPushes", "TestRecoveryJobScale"}
            if directory == "internal/views":
                tests.discard("TestCacheElectionAtScale")
            if directory == "internal/ops":
                tests -= LOAD_SKIPS.keys()
                # Histories that only start a worker through restore keep
                # their ordinary check, with detector replay at release.
                if self.part == "change":
                    tests -= RULE_TESTS | {"TestIncrementalPublicationEqualsFull"}
            if not tests:
                continue
            flags = self.test_args(True)
            if (directory in self.short or directory == "internal/views"
                    or self.part == "change" and directory == "internal/storage"):
                flags.append("-short")
            # Only the floor vectors restore a database (and run its disk
            # watcher). Replaying every other rule under race buys no
            # concurrent work. All vectors still run in the ordinary pass.
            if directory == "internal/ops":
                for name in sorted(tests & {RULE_PARENT, REBUILD}):
                    args = flags + ["-run", selector([name]) + "/^rules_recovery_floor_", "./" + directory]
                    calls.append((name, args, None))
                    expected.append((directory, {name}))
                    tests.remove(name)
            workers = int(self.env.get("GOMAXPROCS", "5"))
            # Leave room for parallel subtests in smaller suites, especially
            # the three views histories. A new process also has startup cost.
            count = min(workers, max(1, len(tests) // 10))
            shards = test_shards(tests, CONCURRENT_COST, count=count)
            for i, shard in enumerate(shards):
                label = directory.replace("/", "-") + "-" + str(i)
                calls.append((label, flags + ["-run", selector(shard), "./" + directory], {"NTP_REQUIRE_FFMPEG": "1"}))
                expected.append((directory, set(shard)))
        if not calls:
            print("race: no concurrent tests in the selection")
            return
        for (directory, tests), (raw, record) in zip(expected, self.commands(calls)):
            events = json_events(raw)
            record["coverage"] = selection(events)
            passed = Counter(e["Test"] for e in events if e.get("Test") and e["Action"] == "pass" and "/" not in e["Test"])
            require(passed == Counter(tests), f"{directory}: concurrent tests missing or skipped: {sorted(tests-set(passed))}")
            if directory == "internal/ops" and tests & {RULE_PARENT, REBUILD}:
                require(any(e.get("Test", "").count("/") and e["Action"] == "pass" for e in events),
                        f"no restore cases ran for {sorted(tests)}")

    def change(self):
        """Union touched packages with core. Run rule cases and the two
        short sequences separately, never twice in a package and the core."""
        full = set(self.packages)
        if "./..." in full:
            full = {"./..."}
        tests = declared_tests(self.root, self.tests)
        for directory in full:
            tests.pop(directory.removeprefix("./"), None)
        if "./..." in full:
            tests.clear()
        if "./internal/ops" in full:
            full.remove("./internal/ops")
            self.ops(set())
        elif "./..." in full:
            self.rule_shards(RULE_TESTS)
        skip = RULE_TESTS | {"TestReadModelRandomCommits", "TestIncrementalEqualsFullBuild",
                             "TestIncrementalEqualsFullBuildAtScale", "TestExportBuildsDoNotSlowPushes"}
        if full:
            self.select_once("changed", ["-timeout", self.timeout, "-skip", selector(skip), *sorted(full)])
        if tests:
            self.select_once("core-tests", ["-timeout", self.timeout], tests)

    def command(self, label, args, env=None):
        return self.commands([(label, args, env)])[0]

    def commands(self, calls):
        """Go invocations side by side (label, arguments, environment), each
        retaining its output; any failure fails the run once all have ended.
        Go enforces the timeout of each test binary."""
        def invoke(call):
            label, args, env = call
            if self.overlay and args[0] == "test" and "-race" not in args:
                args = ["test", "-overlay", self.overlay, *args[1:]]
            command = self.go + args
            extension = "jsonl" if "-json" in args else "stdout"
            record = {"label": label, "command": command, "stdout": f"{label}.{extension}",
                      "stderr": f"{label}.stderr", "exit_code": None, "env": env or {}}
            print(f"check-ops: {label} ({self.output})", flush=True)
            began = time.monotonic()
            with (self.output / record["stdout"]).open("w") as out, (self.output / record["stderr"]).open("w") as err:
                child = dict(self.env, **(env or {}))
                child["GOMAXPROCS"] = str(max(1, workers // len(calls)))
                record["exit_code"] = subprocess.run(command, cwd=self.root, env=child,
                                                     stdout=out, stderr=err).returncode
            record["elapsed_seconds"] = round(time.monotonic() - began, 3)
            return (self.output / record["stdout"]).read_text(), record

        workers = int(self.env.get("GOMAXPROCS", "5"))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(invoke, calls))
        failed = []
        for raw, record in results:
            self.manifest["invocations"].append(record)
            if record["exit_code"]:
                failed.append(f"{record['label']} (exit {record['exit_code']})")
                if record["stdout"].endswith(".jsonl"):
                    self.failures(raw, record)
        require(not failed, "Go invocation failed: " + ", ".join(failed) + "; see raw logs")
        return results

    def failures(self, raw, record):
        events = json_events(raw)
        failed = {(e["Package"], e["Test"]) for e in events if e.get("Test") and e["Action"] == "fail"}
        parents = {(p, n.rsplit("/", 1)[0]) for p, n in failed if "/" in n}
        record["failed"] = []
        for package, name in sorted(failed - parents):
            test = package.removeprefix(module_path(self.root) + "/") + ":" + name
            record["failed"].append(test)
            print(f"FAILED {test} — make rerun RUN={self.output.relative_to(self.root)} TEST={shlex.quote(test)}",
                  flush=True)

    def rerun(self, previous, test):
        saved = json.loads((Path(previous) / "coverage.json").read_text())
        matching = [r for r in saved["invocations"] if test in r.get("failed", [])]
        require(len(matching) == 1, f"expected one failed test matching {test} in {previous}")
        record = matching[0]
        self.env.update(saved["settings"])
        self.env.update(record["env"])
        self.manifest["settings"] = dict(saved["settings"], **record["env"])
        args = record["command"]
        timeout = next((a.split("=", 1)[1] for a in args if a.startswith("-timeout=")), None)
        flags = ["-timeout", timeout or args[args.index("-timeout")+1]]
        flags.extend(f for f in ("-short", "-race") if f in args)
        directory, name = test.split(":", 1)
        pattern = "/".join(selector([part]) for part in name.split("/"))
        print(f"rerun: {test}, settings: {self.manifest['settings']}", flush=True)
        reported = self.select_once("rerun", flags + ["-run", pattern, "./" + directory])
        require(any(e.get("Test") == name and e["Action"] == "pass" for e in reported),
                f"rerun did not pass {test}")

    def test_args(self, race):
        return ["test"] + (["-race"] if race else []) + ["-count=1", "-timeout", self.timeout or "90m", "-json"]

    def ops_shards(self, label, shards, allowed):
        """Run disjoint selections of whole tests or rule cases side by side."""
        flags = self.test_args(self.race)
        calls = []
        for i, (tops, suffix) in enumerate(shards):
            short = self.short_rules(REBUILD if set(tops) == {REBUILD} else None)
            args = flags + (["-short"] if short else []) + ["-run", selector(tops) + suffix, "./internal/ops"]
            calls.append((f"{label}-{i}", args, None))
        for (tops, _), (raw, record) in zip(shards, self.commands(calls)):
            record["coverage"] = reconcile(json_events(raw), tops, allowed)
            yield record["coverage"]

    def short_rules(self, name):
        if name == REBUILD and "NTP_REBUILD_ALL_BASES" in self.env:
            return self.env["NTP_REBUILD_ALL_BASES"] == "0"
        return "internal/ops" in self.short

    def rule_shards(self, parents):
        """Each case is named stem_index. Five disjoint last-digit pairs
        cover every index, including the reference's generated cases."""
        # The two non-vector refold checks have descriptive names. They
        # join the last shard, which also has the fewest short cases.
        suffixes = [f"/[{i}{i+OPS_SHARDS}]$" for i in range(OPS_SHARDS)]
        suffixes[-1] = "/([49]|[^0-9])$"
        groups = [set(parents)]
        if REBUILD in parents and self.short_rules(REBUILD) != self.short_rules(None):
            groups = [{REBUILD}, set(parents) - {REBUILD}]
        shards = [(group, suffix) for group in groups if group for suffix in suffixes]
        cases = set()
        for coverage in self.ops_shards("rules", shards, {}):
            names = {n for n in coverage["terminal_tests"] if "/" in n}
            require({n.split("/")[0] for n in names} == set(coverage["tops"]), "a rule shard ran no cases")
            require(not cases.intersection(names), "rule case reported by multiple shards")
            require(not any("#" in n for n in names), "rule cases share a name (go test renamed them)")
            cases.update(names)
        return cases

    def select_once(self, label, args, tests=()):
        """One go test selection of docs/TESTING.md: -count=1, an explicit
        -timeout, and a selection that runs nothing fails. Named tests must
        each exist and report."""
        args, intended = list(args), {}
        if tests:
            require(not any(a == "-run" or a.startswith("-run=") for a in args), "--tests builds the -run selector itself")
            intended = tests if isinstance(tests, dict) else declared_tests(self.root, tests)
            self.manifest.setdefault("intended_tests", {}).update({d: sorted(n) for d, n in sorted(intended.items())})
            rules = RULE_TESTS.intersection(intended.get("internal/ops", set()))
            if self.mode in ("core", "change-packages") and rules:
                self.rule_shards(rules)
                intended["internal/ops"] -= rules
                if not intended["internal/ops"]:
                    del intended["internal/ops"]
                if not intended:
                    return []
            args += ["-run", selector({n for names in intended.values() for n in names})]
            args += ["./" + d for d in sorted(intended)]
        require(args, "select needs go test flags and packages")
        require(any(a == "-timeout" or a.startswith("-timeout=") for a in args), "select needs an explicit -timeout")
        events, counts = [], {}
        calls = [(name, ["test", "-count=1", "-json"] + part, None) for name, part in self.invocations(label, args)]
        require(calls, "the selection runs no go test")
        # The short and full parts run side by side, as one go test runs its
        # packages.
        for raw, record in self.commands(calls):
            got = json_events(raw)
            record["coverage"] = selection(got)
            events += got
            counts.update(record["coverage"]["packages"])
        require(sum(c["passed"] for c in counts.values()), "the selection ran no test")
        if intended:
            module = module_path(self.root)
            reported = {(e.get("Package"), e["Test"]) for e in events if e.get("Test") and e["Action"] in ("pass", "skip")}
            missing = sorted(f"{d}:{n}" for d, names in intended.items() for n in names
                             if (module + "/" + d, n) not in reported)
            require(not missing, f"named tests that did not report: {missing}")
        for package, c in sorted(counts.items()):
            print(f"check-ops: {package}: {c['passed']} passed, {c['skipped']} skipped", flush=True)
        return events

    def invocations(self, label, args):
        """A selection's go test invocations. Its arguments are flags, then
        packages; each package pattern must name a package of this module
        (go list), and the packages named short (--short) run with -short in
        an invocation of their own beside the others."""
        flags, patterns, i = [], [], 0
        while i < len(args):
            if args[i].startswith("-"):
                name, has_value, _ = args[i].partition("=")
                step = 2 if name in VALUE_FLAGS and not has_value else 1
                require(i + step <= len(args), f"{args[i]} needs a value")
                flags, i = flags + args[i:i + step], i + step
                continue
            patterns.append(args[i])
            i += 1
        require(patterns, "the selection names no package")
        module, packages = module_path(self.root), []
        listed = self.commands([(f"{label}-packages-{n}", ["list", pattern], None) for n, pattern in enumerate(patterns, 1)])
        for pattern, (raw, _) in zip(patterns, listed):
            found = raw.split()
            require(found, f"the package pattern {pattern} matches no package")
            for package in found:
                require(package == module or package.startswith(module + "/"), f"a package outside this module: {package}")
                directory = package.removeprefix(module).removeprefix("/") or "."
                path = "./" + directory if directory != "." else "."
                if path not in packages:
                    packages.append(path)
        full = [p for p in packages if p.removeprefix("./") not in self.short]
        short = [p for p in packages if p.removeprefix("./") in self.short]
        return ([(label, flags + full)] if full else []) + ([(label + "-short", ["-short"] + flags + short)] if short else [])

    def core(self):
        """make core: its packages in full, then its named tests. It runs
        whole tests: its packages and named tests take no go test flags."""
        require(self.timeout, "core needs --timeout")
        require(self.packages or self.tests, "core needs --packages or --tests")
        options = [a for a in self.packages + self.tests if a.startswith("-")]
        require(not options, f"the core takes packages and named tests, not go test flags ({options}): it runs whole tests")
        for label, args, tests in (("core-packages", self.packages, ()), ("core-tests", [], self.tests)):
            if args or tests:
                self.select_once(label, ["-timeout", self.timeout] + list(args), tests)

    def run(self, previous=None, test=None):
        self.manifest["settings"] = {k: v for k, v in self.env.items() if k.startswith("NTP_")
                                     and k not in ("NTP_RUNNER", "NTP_LOCKS")}
        if not self.env.get("TMPDIR"):
            self.manifest["settings"]["TMPDIR"] = ""
        try:
            if not self.race and self.mode not in ("other-race", "race") and (self.root/"scripts/raceguard").is_dir():
                self.guarded()
            if self.mode == "rerun":
                require(previous and test, "usage: make rerun RUN=.work/check-ops/... TEST=internal/pkg:TestName")
                self.rerun(previous, test)
            else:
                self.execute()
            self.manifest["status"] = "pass"
        except (CheckFailure, OSError, ValueError, KeyboardInterrupt, subprocess.CalledProcessError) as error:
            self.manifest["status"] = "fail"
            self.manifest["error"] = str(error) or type(error).__name__
            raise
        finally:
            (self.output / "coverage.json").write_text(json.dumps(self.manifest, indent=2) + "\n")
            print(f"check-ops: {self.manifest['status']}; manifest {self.output / 'coverage.json'}", flush=True)

    def execute(self):
        if self.mode == "race":
            self.concurrent()
            return
        if self.mode == "change-packages":
            self.change()
            return
        require(not self.go_args or self.mode == "select", "go test arguments are only valid for select mode")
        require(not self.tests or self.mode in ("select", "core"), "tests are only valid for select and core modes")
        require(not self.race or self.mode == "ops", "--race is only valid for ops mode")
        require(not self.short or self.mode in ("select", "core", "medium"), "--short is only valid for select, core and medium")
        require(not self.race_separate or self.mode == "other-race" or (self.mode == "ops" and self.race),
                "race skips are only valid for other-race and ops --race")
        if self.mode == "core":
            self.core()
            return
        require(not self.packages, "packages are only valid for core mode")
        if self.mode == "medium":
            require(self.timeout, "medium needs --timeout")
            self.rule_shards(RULE_TESTS)
            # The two medium sequences have different step counts. The
            # power-user sequence runs only at release.
            separate = {"TestReadModelRandomCommits", "TestIncrementalEqualsFullBuild",
                        "TestIncrementalEqualsFullBuildAtScale", "TestExportBuildsDoNotSlowPushes"}
            self.select_once("medium", ["-timeout", self.timeout, "-skip", selector(RULE_TESTS | separate), "./..."])
            return
        if self.mode == "select":
            self.select_once("select", self.go_args, self.tests)
            return
        skipped = declared_tests(self.root, self.race_separate)
        self.manifest["race_skipped"] = {d: sorted(n) for d, n in sorted(skipped.items())}
        if self.mode == "other-race":
            self.other_race({n for d, names in skipped.items() if d != "internal/ops" for n in names})
        else:
            self.ops(skipped.get("internal/ops", set()))

    def other_race(self, skipped):
        """Every package but ops under the race detector, in one invocation,
        apart from the tests make check leaves out of its race run. The media
        package's conversion tests run with ffmpeg and ffprobe required
        (NTP_REQUIRE_FFMPEG=1): without them they fail rather than skip, so
        this is the media acceptance's race run too."""
        raw, _ = self.command("package-inventory", ["list", "-race", "./..."])
        packages = raw.splitlines()
        require(packages.count(OPS) == 1 and len(packages) == len(set(packages)), "invalid package inventory")
        other = [p for p in packages if p != OPS]
        require(other, "no other packages found")
        self.manifest["packages"] = other
        runs = [("other-race", other, {"NTP_REQUIRE_FFMPEG": "1"})]
        skip = ["-skip", selector(skipped)] if skipped else []
        terminals = Counter()
        for label, selected, env in runs:
            raw, _ = self.command(label, self.test_args(True) + ["-run", "."] + skip + selected, env)
            events = json_events(raw)
            require(not any(e["Action"] == "fail" for e in events), "non-ops race failure")
            ran = sorted(e["Test"] for e in events if e["Action"] == "run" and e.get("Test", "").split("/")[0] in skipped)
            require(not ran, f"tests named to run without the race detector ran under it: {ran}")
            terminals.update(e.get("Package") for e in events
                             if not e.get("Test") and e["Action"] in ("pass", "skip"))
            for package in selected:
                if any(e.get("Package") == package and not e.get("Test") and e["Action"] == "skip" for e in events):
                    require(any(e.get("Package") == package and "[no test files]" in e.get("Output", "") for e in events),
                            f"unclassified non-ops package skip: {package}")
        require(terminals == Counter(other), "non-ops terminal package coverage mismatch")
        self.manifest["terminal_package_receipts"] = dict(terminals)
        self.manifest["skip_policy"] = "existing non-ops platform and witness semantics; media requires ffmpeg (NTP_REQUIRE_FFMPEG=1)"

    def loads(self):
        # The recovery clock measures the drive. At release it gets a
        # quiet window, separate from both processes running other loads.
        clock = "TestRecoveryHoldsTheWriterWithinItsBudget"
        if self.part == "recovery-timing":
            shards = [[clock]]
        else:
            names = [clock, "TestQueueEditWorkBudget"]
            names.extend(sorted(set(LOAD_SKIPS) - set(names)))
            shards = [names[::2], names[1::2]]
            if self.part == "loads":
                shards[0].remove(clock)
        calls = [(f"loads-{i}", self.test_args(False) + ["-run", selector(tests), "./internal/ops"],
                  {"TMPDIR": ""}) for i, tests in enumerate(shards)]
        for tests, (raw, record) in zip(shards, self.commands(calls)):
            record["coverage"] = reconcile(json_events(raw), tests, {})

    def ops(self, skipped):
        """ops with or without the race detector:
        every top-level test reports once (apart from those named to run
        without the race detector), every test passes apart from the
        classified skips (the loads under race, the opt-in measurement), and
        every case of the generated rule files passes."""
        require(not self.env.get("NTP_QUEUE_MEASURE"),
                "NTP_QUEUE_MEASURE is opt-in; run TestQueueReplayMeasure separately from make check")
        if not self.race:
            overrides = [n for n in LOAD_OVERRIDES if self.env.get(n)]
            require(not overrides, f"the loads run at their defaults; reject environment overrides: {overrides}")
        generated = generated_rule_cases(self.root, self.env)
        require(not (self.race and generated), "the generated rule cases run without the race detector")
        raw, _ = self.command("inventory", self.test_args(self.race) + ["-list", ".", "./internal/ops"])
        names = ops_inventory(json_events(raw))
        require(set(LOAD_SKIPS) | {MEASURE, RULE_PARENT} <= set(names), "the ops inventory lacks a classified test")
        self.manifest["inventory"] = names
        if self.part in ("loads", "recovery-timing"):
            self.loads()
            return
        rules = RULE_TESTS.intersection(names) if not self.race else set()
        cases = set()
        if rules:
            cases = {name.split("/", 1)[1] for name in self.rule_shards(rules) if name.startswith(RULE_PARENT + "/")}
        if not self.race:
            if not self.part and self.mode != "change-packages":
                self.loads()
            skipped = skipped | set(LOAD_SKIPS)
        remaining = set(names) - skipped - rules
        allowed = {MEASURE: MEASURE_SKIP}
        if self.race or self.mode == "change-packages":
            if self.race:
                allowed.update(LOAD_SKIPS)
            groups = test_shards(remaining, RACE_SECONDS, 6) if self.race else test_shards(remaining, CHANGE_COST)
            shards = [(tops, "") for tops in groups]
            reported = Counter()
            for coverage in self.ops_shards("ops", shards, allowed):
                reported.update(coverage["tops"])
            require(reported == Counter(remaining), "ops shards do not cover the inventory exactly once")
        else:
            skip = ["-skip", selector(skipped | rules)]
            raw, record = self.command("ops", self.test_args(False) + skip + ["./internal/ops"])
            record["coverage"] = reconcile(json_events(raw), remaining, allowed)
        missing = sorted(set(generated) - cases)
        require(not missing, f"generated rule cases that did not report: {missing}")
        self.manifest["generated_rule_cases"] = len(generated)


# A path contributes its package, fast prerequisites and deeper release
# checks. Unknown paths widen both commands. Go supplies the package tree.
DEEP = {"contract", "random-contract", "queue-replay", "ops-default", "loads", "budgets",
        "scale-disk", "scale-ram", "export-timing", "runner-tests"}


@dataclass
class Scope:
    packages: set = field(default_factory=set)
    deep: set = field(default_factory=set)
    core: bool = False
    sequences: bool = False
    all_bases: bool = False
    everything: bool = False


def go_dependencies(go):
    """Go's transitive dependencies, including imports of each test binary.
    Do not propagate a package's test-only dependencies into its clients."""
    template = '{{if not .ForTest}}{{.ImportPath}} {{join .Deps " "}}{{end}}'
    result = subprocess.run([*shlex.split(go), "list", "-test", "-f", template, "./..."],
                            text=True, capture_output=True)
    require(result.returncode == 0, result.stderr.strip())
    prefix = module_path(Path(".")) + "/"
    graph = {}
    for line in result.stdout.splitlines():
        package, *deps = line.split()
        name = package.removeprefix(prefix).removesuffix(".test")
        graph.setdefault(name, set()).update(d.removeprefix(prefix) for d in deps if d.startswith(prefix))
    require(graph, "go list found no server packages")
    return graph


def scope(paths, *, release=False, go="go"):
    plan = Scope()
    graph = None
    for path in paths:
        if path in {"Dockerfile", ".dockerignore", "docker-compose.yml"} or path.startswith("docker/"):
            plan.deep.add("docker")
            continue
        if path.startswith("docs/") or path in {"README.md", "AGENTS.md", "LICENSE", "NOTICE", ".gitignore"}:
            continue
        if path in {"Makefile", "scripts/check_ops.py", "scripts/test_check_ops.py",
                    "scripts/test-tmp.sh", "scripts/race-tests.txt"} or path.startswith("scripts/raceguard/"):
            plan.deep.add("runner-tests")
            continue
        if path.startswith(("contract/", "spec/", "cmd/contract-vectors/")):
            area = "contract"
            plan.packages.update("internal/" + d for d in
                                 ("contract", "contract/vectorgen", "ops", "queue", "feed", "importer", "export"))
        elif path.startswith(("internal/", "cmd/")):
            if graph is None:
                graph = go_dependencies(go)
            package = next((str(p) for p in Path(path).parents if str(p) in graph), None)
            if not package:
                plan.everything = True
                continue
            area = package.split("/")[1]
            # These helpers have no tests of their own.
            if not release and area == "rebuildtest":
                plan.packages.add("internal/ops")
            elif not release and area in {"version", "testseed"}:
                plan.packages.update(p for p, deps in graph.items() if package in deps)
            else:
                plan.packages.add(package)
                plan.packages.add("/".join(package.split("/")[:2]))
        else:
            plan.everything = True
            continue

        name = Path(path).name
        if area in {"storage", "ops", "protocol", "contract", "queue", "importer", "export",
                    "projection", "compactenc", "rebuildtest"}:
            plan.core = True
            plan.deep.add("contract")
        # Wire compatibility and the read API also have independent
        # reference checks outside the Go import graph.
        if area == "protocol":
            plan.deep.add("random-contract")
        if area == "api":
            plan.deep.add("budgets")
        if area in {"storage", "views", "stats", "api", "ops", "protocol", "contract", "queue", "projection", "importer", "testseed"}:
            if area != "api" or name.startswith(("read", "preview", "sync", "recovery", "events", "import", "refresh", "helpers")):
                plan.sequences = True
        if (area == "export" or area == "storage" and name.startswith(("storage.", "tx.", "export", "flush.", "checkpoint.", "held."))
                or area == "api" and name.startswith(("export", "sync", "handlers", "service", "api.", "helpers"))
                or area == "protocol" and name.startswith(("push", "engine.", "staging."))
                or area == "ops" and name.startswith(("push", "queue", "projection", "publication", "ops.", "admit."))):
            plan.deep.add("export-timing")
        if (name.startswith(("base", "replay_base", "compact", "first_compact", "gen_floor", "rules_recovery_floor",
                             "rules_compaction")) or area in {"compactenc", "rebuildtest"}
                or area in {"ops", "protocol"} and name.startswith("daily.") or "/migrations/" in path):
            plan.all_bases = True
            plan.deep.add("ops-default")
    if plan.everything:
        return Scope(deep=DEEP | plan.deep, core=True, sequences=True, all_bases=True, everything=True)
    if release and plan.packages:
        graph = graph or go_dependencies(go)
        affected = {p for p, deps in graph.items() if deps & plan.packages}
        plan.packages.update(affected)
        if plan.sequences:
            plan.packages.update(("internal/api", "internal/views"))

    # Deep checks belong to the package that runs them. The vector generator
    # is a command with no tests. Its executable check is random-contract.
    if "cmd/contract-vectors" in plan.packages:
        plan.deep.add("random-contract")
        plan.packages.remove("cmd/contract-vectors")
    if "internal/ops" in plan.packages:
        plan.deep.update({"ops-default", "loads"})
    if "internal/queue" in plan.packages:
        plan.deep.add("queue-replay")
    if "internal/views" in plan.packages:
        plan.deep.add("budgets")
    if plan.packages & {"internal/api", "internal/views"}:
        plan.deep.update({"scale-disk", "scale-ram"})
    return plan


def changed_paths(since, root="."):
    def git(*args):
        run = subprocess.run(["git", *args], cwd=root, capture_output=True)
        require(run.returncode == 0, run.stderr.decode(errors="replace").strip())
        return os.fsdecode(run.stdout)
    commit = git("rev-parse", "--verify", "--end-of-options", since + "^{commit}").strip()
    return sorted(set(filter(None, (git("diff", "--name-only", "-z", "--no-renames", commit, "--") +
                                    git("ls-files", "--others", "--exclude-standard", "-z")).split("\0"))))


def release(mode, make, runner, since=None, go="go"):
    """Schedule independent groups once, then measure recovery and export alone."""
    require(mode != "release" or since, "usage: make release SINCE=<last shipped ref>")
    change = mode == "change"
    if change or mode == "release":
        paths = changed_paths(since or "HEAD")
        require(paths or since, "no working tree changes; give SINCE=<base> for committed changes")
        plan = scope(paths, release=not change, go=go)
    else:
        plan = Scope(deep=DEEP.copy(), everything=True, all_bases=True)
    packages = sorted("./" + p for p in plan.packages)
    if plan.everything:
        packages = ["./..."]
    groups = {"build": (300, 1), "format": (120, 1), "vet": (300, 1)}
    if "docker" in plan.deep:
        groups["docker"] = (1200, 4)
    if "runner-tests" in plan.deep:
        groups["runner-tests"] = (300, 2)
    if packages:
        groups["race"] = (3600, 7 if change and "internal/ops" in plan.packages else 5)
    if change:
        if plan.core:
            groups["contract"] = (480, 4)
        if packages:
            groups["change-packages"] = (2700, 5)
        if plan.sequences:
            groups["sequences"] = (1200, 2)
    else:
        limits = {"contract": (480, 4), "random-contract": (600, 1), "queue-replay": (300, 1),
                  "ops-default": (4200, 5), "loads": (2700, 2), "budgets": (900, 1),
                  "scale-disk": (2400, 2), "scale-ram": (3000, 2)}
        groups.update({n: spec for n, spec in limits.items() if n in plan.deep})
        if packages and packages != ["./internal/ops"]:
            groups["packages"] = (3600, 5)
    # A shared runner already arbitrates machine-wide slots. Without it,
    # reserve slots here before launching a group.
    slots = max(1, int(os.environ.get("GOMAXPROCS", os.cpu_count() or 5)))
    print(f"{mode}: {', '.join(groups)}; packages: {' '.join(packages) or 'none'}; "
          f"seed: {os.environ.get('CONTRACT_SEED')}", flush=True)

    def run(name, limit, cpu, quiet=False):
        command = [make, name]
        if runner:
            resources = ["--quiet"] if quiet else ["--cpu", str(cpu)]
            command = [sys.executable, runner, "server-" + name, "--limit", str(limit), *resources, "--", *command]
        print(f"{mode}: {name}{' (alone)' if quiet else ''}", flush=True)
        env = dict(os.environ, GOMAXPROCS=str(cpu), CHECK_MODE=mode, SCOPE_PACKAGES=" ".join(packages),
                   WITH_CORE=str(int(plan.core)), ALL_BASES=str(int(plan.all_bases)))
        code = subprocess.run(command, env=env).returncode
        if code:
            print(f"{mode}: {name} failed (exit {code})", flush=True)
        return code

    failed = []
    with ThreadPoolExecutor(max_workers=len(groups)) as pool:
        active = {}
        while groups or active:
            for name, (limit, cpu) in list(groups.items()):
                cpu = min(cpu, slots)
                if runner or cpu + sum(n for _, n in active.values()) <= slots:
                    active[pool.submit(run, name, limit, cpu)] = (name, cpu)
                    del groups[name]
            for job in wait(active, return_when=FIRST_COMPLETED).done:
                name, _ = active.pop(job)
                if job.result():
                    failed.append(name)
    if not change:
        if "loads" in plan.deep and run("recovery-timing", 900, 1, quiet=True):
            failed.append("recovery-timing")
        if "export-timing" in plan.deep and run("export-timing", 600, slots, quiet=True):
            failed.append("export-timing")
    require(not failed, "groups failed: " + ", ".join(failed))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("other-race", "ops", "select", "core", "medium", "check", "full", "change", "release",
                                         "change-packages", "race", "rerun"))
    parser.add_argument("--make", default="make")
    parser.add_argument("--runner", help="change/release: resource runner for a shared machine")
    parser.add_argument("--go", default="go", help="Go executable/command, as selected by Makefile GO")
    parser.add_argument("--race", action="store_true", help="ops: under the race detector")
    parser.add_argument("--part", choices=("ordinary", "loads", "recovery-timing", "change"))
    parser.add_argument("--since")
    parser.add_argument("--previous")
    parser.add_argument("--test")
    parser.add_argument("--race-separate", action="append", default=[],
                        help="other-race and ops --race: DIR:TestName, a test whose race run is scheduled separately; repeatable")
    parser.add_argument("--tests", action="append", default=[],
                        help="select: DIR/FILE_test.go (a glob), DIR:TestName or DIR:TestPrefix*; repeatable")
    parser.add_argument("--packages", action="append", default=[],
                        help="core: a package pattern the core runs in full; repeatable")
    parser.add_argument("--timeout", help="go test timeout for core, medium, ops or other-race")
    parser.add_argument("--short", action="append", default=[],
                        help="select, core and medium: a package directory (internal/queue) run with -short; repeatable")
    parser.add_argument("go_args", nargs="*", help="select: go test flags and packages, after --")
    args = parser.parse_args()
    try:
        if args.mode in ("check", "full", "release", "change"):
            release(args.mode, args.make, args.runner, args.since, args.go)
            return 0
        Runner(Path(__file__).resolve().parents[1], args.mode, args.go,
               go_args=args.go_args, tests=args.tests, packages=args.packages, timeout=args.timeout,
               race=args.race, race_separate=args.race_separate, short=args.short,
               part=args.part).run(args.previous, args.test)
    except (CheckFailure, OSError, ValueError, KeyboardInterrupt, subprocess.CalledProcessError) as error:
        print(f"check-ops: FAILED: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
