#!/usr/bin/env python3
"""make change and make release (docs/TESTING.md): build, format, vet and the
tests, several at once, inside a time limit. Python stdlib only.

A change runs the tests of every package that can see it; a release runs them
all. Each test has one size. scripts/race-tests.txt names the ones that also
run under the race detector, for the packages a change touches."""

from collections import Counter
import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import re
import shutil
import subprocess
import sys
import threading
import time

# The hard limits (AGENTS.md), in seconds from start to end.
LIMITS = {"change": 5 * 60, "release": 12 * 60}
BATCH = 6.0  # seconds of tests one process runs, by the last run's times
NEW = 0.5  # a test with no recorded time
LONG = re.compile(r"RuleVectors")  # ones that need a process of their own before a run has recorded theirs

ROOT = Path(__file__).resolve().parents[1]
WORK = ROOT / ".work/check"
GO = os.environ.get("GO", "go")
JOBS = int(os.environ.get("JOBS") or max(2, (os.cpu_count() or 4) // 2))
# Nothing a shell happens to hold changes a test's size or selection.
ENV = {k: v for k, v in os.environ.items() if not k.startswith("NTP_") and k != "GOFLAGS"}
# One processor a process: more only spins beside the other processes.
ENV |= {"NTP_REQUIRE_FFMPEG": "1", "GOMAXPROCS": "1"}

# The contract's independent definition: the Python reference and the model
# against the vectors, and random cases of the server's own encoding.
REFERENCE = [
    "spec/conformance/model_checks.py",
    *("contract/reference/" + s for s in (
        "selftest.py", "selftest_protocol2.py", "selftest_rules.py", "selftest_import.py", "selftest_export.py",
        "check_vectors.py contract/vectors", "check_rules.py contract/vectors", "check_queue_replay.py")),
]
RANDOM = "go run ./cmd/contract-vectors -random 10000 -out .work/check/random && " \
         "python3 contract/reference/check_vectors.py .work/check/random"

RESULT = re.compile(r"^--- (PASS|FAIL|SKIP): (Test\w+) \((\d+\.\d+)s\)", re.M)
CASE = re.compile(r"^    --- \w+: (Test\w+)/.* \((\d+\.\d+)s\)", re.M)
FAILED = re.compile(r"^\s*--- FAIL: (Test\S+)", re.M)


def output(*command):
    done = subprocess.run(command, cwd=ROOT, text=True, capture_output=True, env=ENV)
    if done.returncode:
        sys.exit(f"{' '.join(command)} failed:\n{done.stdout}{done.stderr}")
    return done.stdout


def changed(since):
    """The paths changed since a commit: committed, edited, deleted and new."""
    base = output("git", "rev-parse", "--verify", "--end-of-options", since + "^{commit}").strip()
    listed = output("git", "diff", "--name-only", "--no-renames", "-z", base, "--")
    listed += output("git", "ls-files", "--others", "--exclude-standard", "-z")
    return sorted(set(filter(None, listed.split("\0"))))


def packages():
    """Each package with tests, and the directories its test binary is built from."""
    module = output(GO, "list", "-m").strip() + "/"
    found = {}
    for line in output(GO, "list", "-test", "-f", "{{.ImportPath}} {{join .Deps \" \"}}", "./...").splitlines():
        name, *deps = line.split()
        if name.endswith(".test"):
            name = name.removesuffix(".test").removeprefix(module)
            found[name] = {d.split(" ")[0].removeprefix(module) for d in deps if d.startswith(module)} | {name}
    return found


def affected(paths, tests):
    """The packages whose tests can see a change, the ones it touches, and
    whether the reference can see it. A file outside Go's packages (a vector,
    a script) reaches and touches them all."""
    chosen, touched, reference = set(), set(), False
    for path in paths:
        if path.endswith(".md") or path in {"LICENSE", "NOTICE", ".gitignore"}:
            continue
        if path in {"Dockerfile", ".dockerignore", "docker-compose.yml"} or path.startswith("docker/"):
            print(f"{path} changed: also run make docker (docs/OPERATIONS.md); no check here builds the image")
            continue
        home = next((str(p) for p in Path(path).parents if any(str(p) in deps for deps in tests.values())), None)
        if home is None or path.startswith(("contract/", "spec/")):
            return set(tests), set(tests), True
        chosen |= {home} if path.endswith("_test.go") else {name for name, deps in tests.items() if home in deps}
        touched.add(home)
        reference |= home.startswith(("internal/contract", "cmd/contract"))
    return chosen, touched, reference


def race_list():
    listed, package = {}, None
    for line in (ROOT / "scripts/race-tests.txt").read_text().splitlines():
        if line.endswith(":"):
            package = line[:-1]
        elif line and not line.startswith("#"):
            listed.setdefault(package, []).append(line)
    return listed


class Check:
    def __init__(self, mode):
        self.mode, self.began = mode, time.monotonic()
        self.failures, self.times, self.lock = [], {}, threading.Lock()
        self.saved = WORK / "seconds.json"
        self.last = json.loads(self.saved.read_text()) if self.saved.exists() else {}

    def fail(self, what, text, again):
        with self.lock:
            self.failures.append(what)
            print(f"\nFAILED {what}\n{text[-6000:]}\nagain: {again}\n", flush=True)

    def step(self, name, command):
        began = time.monotonic()
        done = subprocess.run(command, shell=True, cwd=ROOT, env=ENV, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        with self.lock:
            self.times[name] = time.monotonic() - began
        if done.returncode:
            self.fail(name, done.stdout, command)

    def compile(self, names, race):
        """The packages' test binaries, and the tests each declares."""
        folder = WORK / ("race" if race else "tests")
        shutil.rmtree(folder, ignore_errors=True)
        folder.mkdir(parents=True)
        flags = ["-race"] if race else []
        built = subprocess.run([GO, "test", "-c", *flags, "-o", str(folder) + "/", *("./" + n for n in names)],
                               cwd=ROOT, env={**ENV, "GOMAXPROCS": str(JOBS)}, text=True, capture_output=True)
        if built.returncode:
            sys.exit(built.stdout + built.stderr)
        return {n: folder / (n.rsplit("/", 1)[1] + ".test") for n in names}

    def batches(self, binaries, race):
        """Tests that share a process, the longest first."""
        listed, made = race_list(), []
        for package, binary in binaries.items():
            names = re.findall(r"^Test\w*$", subprocess.run([binary, "-test.list", "."], cwd=ROOT / package, env=ENV, text=True,
                                                            capture_output=True, check=True).stdout, re.M)
            if race:
                missing = set(listed[package]) - set(names)
                if missing:
                    sys.exit(f"scripts/race-tests.txt names tests {package} does not have: {sorted(missing)}")
                names = listed[package]
            cost = {n: self.last.get(self.key(package, n, race), 60 if LONG.search(n) else NEW) for n in names}
            batch, total = [], 0.0
            for name in sorted(names, key=lambda n: -cost[n]):
                batch.append(name)
                total += cost[name]
                if total >= BATCH:
                    made.append((total, package, binary, batch, race))
                    batch, total = [], 0.0
            if batch:
                made.append((total, package, binary, batch, race))
        return made

    @staticmethod
    def key(package, test, race):
        return f"{package}:{test}" + (" (race)" if race else "")

    def run(self, package, binary, names, race):
        """One process. Every test asked for reports, or the run fails."""
        left = LIMITS[self.mode] - (time.monotonic() - self.began)
        flag = "-race " if race else ""
        again = f"go test {flag}-run '^({'|'.join(names)})$' ./{package}"
        try:
            done = subprocess.run([binary, "-test.v", "-test.run", f"^({'|'.join(names)})$"], cwd=ROOT / package, env=ENV,
                                  text=True, errors="replace", stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=max(1, left))
        except subprocess.TimeoutExpired as late:
            text = (late.stdout or b"").decode(errors="replace")
            running = sorted(set(names) - {m[1] for m in RESULT.findall(text)})
            return self.fail(f"{package}: stopped at the time limit in {' '.join(running)}", text[-2000:], again)
        reported = RESULT.findall(done.stdout)
        cases = Counter()  # Go's time for a test leaves out its parallel cases
        for test, seconds in CASE.findall(done.stdout):
            cases[test] += float(seconds)
        with self.lock:
            for _, test, seconds in reported:
                self.times[self.key(package, test, race)] = max(float(seconds), cases[test])
        failed = FAILED.findall(done.stdout)
        if done.returncode or {t for _, t, _ in reported} != set(names):
            leaves = [f for f in failed if not any(o.startswith(f + "/") for o in failed)]
            for leaf in leaves:
                again = f"go test {flag}-run '{'/'.join('^' + re.escape(p) + '$' for p in leaf.split('/'))}' ./{package}"
                shown = done.stdout[max(0, done.stdout.find(f"=== RUN   {leaf}\n")):]
                self.fail(f"{package}:{leaf}", shown[:shown.find("\n--- PASS", 1)][:6000], again)
            if not leaves:
                self.fail(f"{package}: {' '.join(names)}", done.stdout, again)

    def go(self, chosen, touched, reference):
        self.step("format", 'test -z "$(gofmt -l cmd internal | tee /dev/stderr)"')
        self.step("build", f"{GO} build ./... && {GO} vet ./...")
        if self.failures:
            return
        listed = race_list()
        work = self.batches(self.compile(sorted(chosen), False), False) if chosen else []
        racing = sorted(touched & set(listed))
        work += self.batches(self.compile(racing, True), True) if racing else []
        tasks = [(total, self.run, rest) for total, *rest in work]
        if reference:
            tasks += [(self.last.get(s, 5), self.step, (s, "python3 " + s)) for s in REFERENCE]
            tasks.append((self.last.get("random", 5), self.step, ("random", RANDOM.replace("go ", GO + " ", 1))))
        print(f"{self.mode}: {len(chosen)} packages, {len(racing)} with race tests, {len(tasks)} processes, {JOBS} at a time "
              f"(built in {time.monotonic() - self.began:.0f} s)", flush=True)
        with ThreadPoolExecutor(JOBS) as pool:
            for job in [pool.submit(run, *args) for _, run, args in sorted(tasks, key=lambda t: -t[0])]:
                job.result()

    def report(self):
        took, limit = time.monotonic() - self.began, LIMITS[self.mode]
        self.saved.write_text(json.dumps(self.last | self.times, indent=0, sort_keys=True))
        tests = sum(":" in name for name in self.times)
        print(f"{self.mode}: {tests} tests, {len(self.failures)} failures, {took:.0f} s of {limit} s; "
              f"{sum(self.times.values()):.0f} s of work")
        slowest = sorted(self.times.items(), key=lambda t: -t[1])[:10]
        if took > limit:
            print(f"FAILED: over its limit of {limit} s. Make the slowest faster, merge them or delete them:")
        print("slowest: " + ", ".join(f"{name} {seconds:.1f} s" for name, seconds in slowest))
        for what in self.failures:
            print("failed: " + what)
        return 1 if self.failures or took > limit else 0


def main(mode, since=""):
    WORK.mkdir(parents=True, exist_ok=True)
    tests = packages()
    if mode == "release":
        chosen, touched, reference = set(tests), set(tests), True
    else:
        paths = changed(since or "HEAD")
        if not paths:
            sys.exit("nothing changed; give SINCE=<base> to include commits")
        chosen, touched, reference = affected(paths, tests)
    check = Check(mode)
    check.go(chosen, touched, reference)
    return check.report()


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
