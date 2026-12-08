#!/usr/bin/env python3
"""The race and ops runs of make check, the core, and receipt-checked test
selections (docs/TESTING.md). Python stdlib only."""

import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import sys
import time
import uuid


OPS = "github.com/NotTennaPod/NotTennaPod-Server/internal/ops"
RULE_PARENT = "TestRuleVectors"
LOAD_SKIPS = {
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
}
MEASURE = "TestQueueReplayMeasure"
MEASURE_SKIP = "set NTP_QUEUE_MEASURE to the number of queue commands"
LOAD_OVERRIDES = (
    "NTP_LISTEN_LOAD", "NTP_REBUILD_LOAD", "NTP_REBUILD_EPISODES",
    "NTP_REBUILD_STAGING", "NTP_IDENTITY_PERF", "NTP_QUEUE_BUDGET_MAX",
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


def race_skipped(root, specs, full_only=()):
    """The tests make check leaves out of its race run (DIR:Name), by package
    directory: specs, which run no goroutine of their own, so no race report
    can arise; and full_only, whose race run is the long race run's alone
    because of its cost (FULL runs it under the race detector, MEDIUM
    without). Each must be declared in its directory and nowhere else: go
    test's -skip is one pattern for every package of a run."""
    named = declared_tests(root, list(specs) + list(full_only)) if specs or full_only else {}
    guarded = declared_tests(root, specs) if specs else {}
    if named:
        others = {}
        for path in sorted(root.rglob("*_test.go")):
            if ".work" not in path.relative_to(root).parts:
                directory = str(path.parent.relative_to(root))
                for name in file_tests(path):
                    others.setdefault(name, set()).add(directory)
        for directory, names in named.items():
            for name in sorted(names):
                require(others.get(name) == {directory}, f"{name} is declared outside {directory} too: {sorted(others.get(name, ()))}")
                if name not in guarded.get(directory, ()):
                    continue
                concurrent = goroutine_reach(root / directory, name)
                require(not concurrent, f"{directory}:{name} may run goroutines of its own ({concurrent}): "
                                        "it runs under the race detector; take it off the list")
    return named


# Names of calls that start goroutines running beside their caller, in other
# packages than the test's (its own package is read for go statements):
# recovery jobs, the HTTP server, the warmers, and parallel tests.
# storage.Restore is not one: its space watch is started and joined before it
# returns, and TestRestoreMigrationSpace forces its race in storage's race core.
GOROUTINE_ENTRIES = {"SubmitRecoveryUpload", "StartRecoveryJobs", "Serve", "StartWarmers", "WarmLibraries", "WarmQueues", "Parallel"}
GO_STATEMENT = re.compile(r"(?<![\w.])go\s+(?:func\b|[\w.]+\s*[(\[])")
FUNC_DECL = re.compile(r"^func\s+(?:\([^)]*\)\s*)?([A-Za-z_]\w*)\s*(?:\[[^\]]*\]\s*)?\(", re.M)
NAME = re.compile(r"[A-Za-z_]\w*")
CALL = re.compile(r"(?<!\w)([A-Za-z_]\w*)\s*(?:\[[^\]()]*\]\s*)?\(")
NAME_LIST = re.compile(r"\s*([A-Za-z_]\w*(?:\s*,\s*[A-Za-z_]\w*)*)")
SHORT_DECL = re.compile(r"([A-Za-z_]\w*(?:\s*,\s*[A-Za-z_]\w*)*)\s*:=")
LOCAL_DECL = re.compile(r"(?<![\w.])(?:var|const|type)\b")
INTERFACE = re.compile(r"(?<![\w.])interface\s*\{")
# What a name before "(" can be besides a declaration: Go's predeclared
# functions and types, and keywords.
PREDECLARED = set(
    "append cap clear close complex copy delete imag len make max min new panic print println real recover "
    "any bool byte comparable complex64 complex128 error float32 float64 int int8 int16 int32 int64 rune string "
    "uint uint8 uint16 uint32 uint64 uintptr "
    "case chan const defer else for func go if import interface map range return select struct switch type var".split())


def closing(code, i):
    """The index past the bracket that closes the one at code[i]."""
    depth = 0
    for j in range(i, len(code)):
        depth += 1 if code[j] in "([{" else -1 if code[j] in ")]}" else 0
        if depth == 0:
            return j + 1
    return len(code)


def spec_names(code, i):
    """The names a var, const or type declaration starting at code[i] (past
    its keyword) declares, one spec or a parenthesized block of them."""
    while i < len(code) and code[i] in " \t":
        i += 1
    if code[i:i + 1] != "(":
        match = NAME_LIST.match(code, i)
        return re.split(r"\s*,\s*", match.group(1)) if match else []
    names, end, j, depth = [], closing(code, i) - 1, i + 1, 0
    while j < end:  # a spec starts on a line of its own at the block's depth
        if depth == 0 and code[j - 1] == "\n" and (match := NAME_LIST.match(code, j)):
            names += re.split(r"\s*,\s*", match.group(1))
        depth += 1 if code[j] in "([{" else -1 if code[j] in ")]}" else 0
        j += 1
    return names


def local_names(text):
    """The names a function's text binds itself: receivers, parameters, type
    parameters and results of its signature and its function literals, and
    its :=, var, const and type declarations."""
    names = set()
    for match in re.finditer(r"(?<![\w.])func\b", text):
        i = match.end()
        for _ in range(5):  # receiver, name, type parameters, parameters, results
            while i < len(text) and text[i] in " \t":
                i += 1
            if text[i:i + 1] in ("(", "["):
                end = closing(text, i)
                part, depth = "", 0
                for c in text[i + 1:end - 1] + ",":
                    depth += 1 if c in "([{" else -1 if c in ")]}" else 0
                    if c == "," and depth == 0:
                        names.update(NAME.findall(part)[:1])
                        part = ""
                    else:
                        part += c
                i = end
            elif (word := NAME.match(text, i)) and word.group() != "func":
                i = word.end()  # the function's name, or a result type
            else:
                break
    names.update(n for group in SHORT_DECL.findall(text) for n in re.split(r"\s*,\s*", group))
    for match in LOCAL_DECL.finditer(text):
        names.update(spec_names(text, match.end()))
    return names


def unresolved_calls(text, declared):
    """The names called in a function's text that are neither the package's
    declarations, the function's own names, a selector's (x.name: a method,
    reached by its name, or another package's) nor predeclared."""
    for match in INTERFACE.finditer(text):  # method specs are not calls
        end = closing(text, match.end() - 1)
        text = text[:match.end()] + re.sub(r"[^\n]", " ", text[match.end():end - 1]) + text[end - 1:]
    local, out = local_names(text), set()
    for match in CALL.finditer(text):
        name, i = match.group(1), match.start() - 1
        while i >= 0 and text[i] in " \t\n":
            i -= 1
        if (i < 0 or text[i] != ".") and name not in declared and name not in local and name not in PREDECLARED:
            out.add(name)
    return out


def package_functions(directory):
    """Every function and method of a package directory's Go files (tests
    included), by name: their text from "func" to the body's closing brace,
    with comments and literals blanked. A text that cannot be read is None."""
    functions = {}
    for path in sorted(directory.glob("*.go")):
        code = go_code(path.read_text())
        for match in FUNC_DECL.finditer(code):
            i = closing(code, match.end() - 1)  # past the parameters
            # The body's brace: the first one after the parameters that does
            # not open an empty type literal (struct{}, interface{}).
            text, start = None, code.find("{", i)
            while start >= 0 and code[start + 1:start + 2] == "}" and code[start - 1].isalnum():
                start = code.find("{", start + 2)
            if start >= 0:
                end = closing(code, start)
                if code[end - 1:end] == "}":
                    text = code[match.start():end]
            functions.setdefault(match.group(1), []).append((f"{path.name}:{match.group(1)}", text))
    return functions


def package_declarations(directory):
    """Every name a package directory declares at its top level (functions,
    methods, variables, constants and types), and its variables by name with
    their declarations' text."""
    names, variables = set(), {}
    for path in sorted(directory.glob("*.go")):
        code = go_code(path.read_text())
        for match in re.finditer(r"^(func|var|const|type)\b", code, re.M):
            if match.group(1) == "func":
                names.update(FUNC_DECL.findall(code[match.start():code.find("\n", match.start()) + 1]))
                continue
            declared = spec_names(code, match.end())
            names.update(declared)
            if match.group(1) == "var":
                i, depth = match.end(), 0  # to the end of the line that closes the declaration
                while i < len(code) and (code[i] != "\n" or depth):
                    depth += 1 if code[i] in "([{" else -1 if code[i] in ")]}" else 0
                    i += 1
                for name in declared:
                    variables.setdefault(name, []).append((f"{path.name}:var {name}", code[match.start():i]))
    return names, variables


def goroutine_reach(directory, test):
    """What could make a test concurrent: in the code it reaches, a go
    statement, a GOROUTINE_ENTRIES name, a text the scan cannot read, or a
    call it cannot resolve (unknown keeps race coverage). The test reaches,
    with the package's init functions and TestMain, every function or method
    of its package a reached text names (called, passed as a callback,
    assigned or stored), and the declaration of every package variable one
    names; a variable that may hold a function (its declaration says func)
    also reaches every function that names it, where it can be set."""
    functions = package_functions(directory)
    if test not in functions:
        return [f"{test}: declaration not found"]
    declared, variables = package_declarations(directory)
    found, seen, todo = [], set(), []

    def reach(kind, name):
        if (kind, name) not in seen:
            seen.add((kind, name))
            todo.extend((functions if kind == "func" else variables).get(name, ()))

    for name in (test, "init", "TestMain"):
        reach("func", name)
    while todo:
        where, text = todo.pop()
        if text is None:
            found.append(f"{where}: not read")
            continue
        if GO_STATEMENT.search(text):
            found.append(f"{where}: go statement")
        for name in set(NAME.findall(text)):
            if name in GOROUTINE_ENTRIES:
                found.append(f"{where}: names {name}")
            if name in functions:
                reach("func", name)
            if name in variables:
                reach("var", name)
                if ("setters", name) not in seen and any("func" in NAME.findall(t) for _, t in variables[name]):
                    seen.add(("setters", name))
                    for other, texts in functions.items():
                        if any(t is None or name in NAME.findall(t) for _, t in texts):
                            reach("func", other)
        found += [f"{where}: calls {name}, which the scan cannot resolve" for name in unresolved_calls(text, declared)]
    return sorted(set(found))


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
                 race=False, race_skips=(), race_full_only=(), short=()):
        self.root, self.mode = Path(root).resolve(), mode
        self.go = shlex.split(go)
        require(bool(self.go), "empty Go command")
        self.env = dict(os.environ if env is None else env)
        self.go_args = list(go_args)
        self.tests = list(tests)
        self.packages, self.timeout = list(packages), timeout
        self.race, self.race_skips, self.race_full_only = race, list(race_skips), list(race_full_only)
        self.short = {d.removeprefix("./").rstrip("/") for d in short}
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        self.output = self.root / ".work/check-ops" / f"{stamp}-{mode}{'-race' if race else ''}-{uuid.uuid4().hex[:8]}"
        self.output.mkdir(parents=True)
        self.manifest = {"mode": mode, "race": race, "status": "running", "invocations": [],
                         "NTP_RULE_CASES": self.env.get("NTP_RULE_CASES"), "GOFLAGS": self.env.get("GOFLAGS", "")}

    def command(self, label, args, env=None):
        return self.commands([(label, args, env)])[0]

    def commands(self, calls):
        """Go invocations side by side (label, arguments, environment), each
        retaining its output; any failure fails the run once all have ended.
        No run time limit: an invocation runs until it ends."""
        running = []
        try:
            for label, args, env in calls:
                command = self.go + args
                extension = "jsonl" if "-json" in args else "stdout"
                record = {"label": label, "command": command, "stdout": f"{label}.{extension}",
                          "stderr": f"{label}.stderr", "exit_code": None, "env": env or {}}
                self.manifest["invocations"].append(record)
                print(f"check-ops: {label} ({self.output})", flush=True)
                with (self.output / record["stdout"]).open("w") as out, (self.output / record["stderr"]).open("w") as err:
                    proc = subprocess.Popen(command, cwd=self.root, env=dict(self.env, **(env or {})), stdout=out,
                                            stderr=err, start_new_session=True)
                running.append((record, proc, time.monotonic()))
            waiting = list(running)
            while waiting:
                for item in list(waiting):
                    record, proc, began = item
                    if proc.poll() is not None:
                        record["exit_code"] = proc.returncode
                        record["elapsed_seconds"] = round(time.monotonic() - began, 3)
                        waiting.remove(item)
                if waiting:
                    time.sleep(0.05)
        except BaseException:
            # Go may have a test child; stop each complete invocation, then retain logs.
            for record, proc, began in running:
                if proc.poll() is None:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()
                record["exit_code"] = proc.returncode
                record["elapsed_seconds"] = round(time.monotonic() - began, 3)
            raise
        for record, _, _ in running:
            require(record["exit_code"] == 0, f"Go invocation failed: {record['label']} (exit {record['exit_code']}); see raw logs")
        return [((self.output / record["stdout"]).read_text(), record) for record, _, _ in running]

    def test_args(self, race):
        return ["test"] + (["-race"] if race else []) + ["-count=1", "-timeout", "0", "-json"]

    def select_once(self, label, args, tests=()):
        """One go test selection of docs/TESTING.md: -count=1, an explicit
        -timeout, and a selection that runs nothing fails. Named tests must
        each exist and report."""
        args, intended = list(args), {}
        if tests:
            require(not any(a == "-run" or a.startswith("-run=") for a in args), "--tests builds the -run selector itself")
            intended = declared_tests(self.root, tests)
            self.manifest.setdefault("intended_tests", {}).update({d: sorted(n) for d, n in sorted(intended.items())})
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

    def run(self):
        try:
            self.execute()
            self.manifest["status"] = "pass"
        except (CheckFailure, OSError, ValueError, KeyboardInterrupt) as error:
            self.manifest["status"] = "fail"
            self.manifest["error"] = str(error) or type(error).__name__
            raise
        finally:
            (self.output / "coverage.json").write_text(json.dumps(self.manifest, indent=2) + "\n")
            print(f"check-ops: {self.manifest['status']}; manifest {self.output / 'coverage.json'}", flush=True)

    def execute(self):
        require(not self.go_args or self.mode == "select", "go test arguments are only valid for select mode")
        require(not self.tests or self.mode in ("select", "core"), "tests are only valid for select and core modes")
        require(not self.race or self.mode == "ops", "--race is only valid for ops mode")
        require(not self.short or self.mode in ("select", "core"), "--short is only valid for select and core modes")
        require(not (self.race_skips or self.race_full_only) or self.mode == "other-race" or (self.mode == "ops" and self.race),
                "race skips are only valid for other-race and ops --race")
        if self.mode == "core":
            self.core()
            return
        require(not self.packages and self.timeout is None, "packages and timeout are only valid for core mode")
        if self.mode == "select":
            self.select_once("select", self.go_args, self.tests)
            return
        skipped = race_skipped(self.root, self.race_skips, self.race_full_only)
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

    def ops(self, skipped):
        """ops in one go test invocation, with or without the race detector:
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
        skip = ["-skip", selector(skipped)] if skipped else []
        raw, record = self.command("ops", self.test_args(self.race) + skip + ["./internal/ops"])
        events = json_events(raw)
        allowed = {MEASURE: MEASURE_SKIP}
        if self.race:
            allowed.update(LOAD_SKIPS)
        record["coverage"] = coverage = reconcile(events, [n for n in names if n not in skipped], allowed)
        cases = {name.split("/", 1)[1] for name in coverage["terminal_tests"]
                 if name.startswith(RULE_PARENT + "/") and name.count("/") == 1}
        renamed = sorted(c for c in cases if "#" in c)
        require(not renamed, f"rule cases share a name (go test renamed them): {renamed}")
        missing = sorted(set(generated) - cases)
        require(not missing, f"generated rule cases that did not report: {missing}")
        self.manifest["generated_rule_cases"] = len(generated)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("other-race", "ops", "select", "core"))
    parser.add_argument("--go", default="go", help="Go executable/command, as selected by Makefile GO")
    parser.add_argument("--race", action="store_true", help="ops: under the race detector")
    parser.add_argument("--race-skip", action="append", default=[],
                        help="other-race and ops --race: DIR:TestName, a test that runs no goroutine of its own, left out of the race run; repeatable")
    parser.add_argument("--race-full-only", action="append", default=[],
                        help="other-race and ops --race: DIR:TestName, a test whose race run is the long race run's alone; repeatable")
    parser.add_argument("--tests", action="append", default=[],
                        help="select: DIR/FILE_test.go (a glob), DIR:TestName or DIR:TestPrefix*; repeatable")
    parser.add_argument("--packages", action="append", default=[],
                        help="core: a package pattern the core runs in full; repeatable")
    parser.add_argument("--timeout", help="core: the core's go test -timeout")
    parser.add_argument("--short", action="append", default=[],
                        help="select and core: a package directory (internal/queue) run with -short; repeatable")
    parser.add_argument("go_args", nargs="*", help="select: go test flags and packages, after --")
    args = parser.parse_args()
    try:
        Runner(Path(__file__).resolve().parents[1], args.mode, args.go,
               go_args=args.go_args, tests=args.tests, packages=args.packages, timeout=args.timeout,
               race=args.race, race_skips=args.race_skip, race_full_only=args.race_full_only, short=args.short).run()
    except (CheckFailure, OSError, ValueError, KeyboardInterrupt) as error:
        print(f"check-ops: FAILED: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
