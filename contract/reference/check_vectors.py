#!/usr/bin/env python3
"""Check contract-v1 vector files against the independent Python reference.

Usage: python3 contract/reference/check_vectors.py FILE_OR_DIR...

Directories are searched recursively for *.json; files of suite "rules" are left to
check_rules.py, suite "feed_values" to the Go feed tests, suite "import_android" to
selftest_import.py; suite "queue_sort" (PROTOCOL §7.6 canonical comparators) is checked
against queue_sort.py and suite "export_android" (PROTOCOL §11.7) against export_android.py. Prints one summary line per file and
the first few mismatches in detail; exits 1 on any mismatch, unknown suite or unreadable
file, 2 on usage errors.
"""

import json
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import ntp_contract as c  # noqa: E402

MAX_DETAILS = 5
_HEX_RE = re.compile(r"(?:[0-9a-f]{2})*")


class CaseError(Exception):
    """The vector case itself is malformed."""


class Mismatch(Exception):
    pass


def _no_dupes(pairs):
    d = {}
    for k, v in pairs:
        if k in d:
            raise ValueError("duplicate member %r in vector file" % k)
        d[k] = v
    return d


def _no_float(text):
    raise ValueError("non-integer number %s in vector file" % text)


def load_vector_file(path):
    with open(path, "rb") as f:
        data = f.read()
    return json.loads(
        data.decode("utf-8"),
        object_pairs_hook=_no_dupes,
        parse_float=_no_float,
        parse_constant=_no_float,
    )


def same(a, b):
    """Deep equality that distinguishes bool from int."""
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(same(a[k], b[k]) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(same(x, y) for x, y in zip(a, b))
    return type(a) is type(b) and a == b


def hexbytes(s, what):
    if not isinstance(s, str) or _HEX_RE.fullmatch(s) is None:
        raise CaseError("%s is not lowercase hex" % what)
    return bytes.fromhex(s)


def need(case, *fields):
    for f in fields:
        if f not in case:
            raise CaseError("missing field %r" % f)


def expects_error(case):
    e = case.get("error")
    if e is None or e is False:
        return False
    return True


def run(case, compute, expected):
    """compute() -> actual. If the case expects an error, compute must raise ContractError."""
    if expects_error(case):
        try:
            actual = compute()
        except c.ContractError:
            return
        raise Mismatch("expected rejection, got %s" % short(actual))
    try:
        actual = compute()
    except c.ContractError as e:
        raise Mismatch("expected %s, got error %s" % (short(expected), e))
    if not same(actual, expected):
        raise Mismatch("expected %s, got %s" % (short(expected), short(actual)))


def short(v, limit=300):
    try:
        s = json.dumps(v, ensure_ascii=True)
    except (TypeError, ValueError):
        s = repr(v)
    return s if len(s) <= limit else s[:limit] + "...(%d chars)" % len(s)


# --- suites -----------------------------------------------------------------


def s_canonical_json(case):
    if "input_hex" in case:
        raw = hexbytes(case["input_hex"], "input_hex")
    else:
        need(case, "input")
        raw = case["input"]
        if not isinstance(raw, str):
            raise CaseError("input is not a string")
    if not expects_error(case):
        need(case, "output")
    run(case, lambda: c.canonical(c.strict_decode(raw)).decode("utf-8"), case.get("output"))


def s_url(case):
    need(case, "input", "output")
    run(case, lambda: c.normalize_url(case["input"]), case["output"])


def s_guid(case):
    need(case, "input", "output")
    run(case, lambda: c.guid_trim(case["input"]), case["output"])


def s_length_prefixed(case):
    need(case, "fields", "output")
    run(case, lambda: c.length_prefixed(case["fields"]).hex(), case["output"])


def s_ids(case):
    need(case, "kind")
    kind = case["kind"]
    if not expects_error(case):
        need(case, "output")
    if kind == "podcast":
        need(case, "namespace", "op_id")
        f = lambda: c.podcast_id(case["namespace"], case["op_id"])  # noqa: E731
    elif kind == "generation":
        need(case, "namespace", "podcast_id", "op_id")
        f = lambda: c.generation_id(case["namespace"], case["podcast_id"], case["op_id"])  # noqa: E731
    elif kind == "episode":
        need(case, "namespace", "podcast_id", "k", "v")
        f = lambda: c.episode_id(case["namespace"], case["podcast_id"], case["k"], case["v"])  # noqa: E731
    else:
        raise CaseError("unknown kind %r" % (kind,))
    run(case, f, case.get("output"))


def s_queue_parse(case):
    need(case, "input", "valid")
    if not isinstance(case["valid"], bool):
        raise CaseError("valid is not a boolean")
    ok = c.is_valid_queue_key(case["input"])
    if ok != case["valid"]:
        raise Mismatch("expected valid=%s, got valid=%s" % (case["valid"], ok))
    if ok:
        n, m = c.parse_queue_key(case["input"])
        if c.format_queue_key(n, m) != case["input"]:
            raise Mismatch("format(parse(x)) != x")


def s_queue_compare(case):
    need(case, "a", "b")
    if not expects_error(case):
        need(case, "output")
    run(case, lambda: c.compare_queue_keys(case["a"], case["b"]), case.get("output"))
    if not expects_error(case):
        back = c.compare_queue_keys(case["b"], case["a"])
        if back != -case["output"]:
            raise Mismatch("compare(b, a) = %d is not the negation" % back)


def s_queue_between(case):
    need(case, "low", "high", "u")
    u = hexbytes(case["u"], "u")
    if len(u) != 16:
        raise CaseError("u is not 16 bytes")
    if not expects_error(case):
        need(case, "output")
    run(case, lambda: c.queue_between(case["low"], case["high"], u), case.get("output"))
    if not expects_error(case):
        out = case["output"]
        if case["low"] is not None and c.compare_queue_keys(case["low"], out) >= 0:
            raise Mismatch("output is not above low")
        if case["high"] is not None and c.compare_queue_keys(out, case["high"]) >= 0:
            raise Mismatch("output is not below high")


def s_causal_order(case):
    need(case, "nodes")
    err = case.get("error")
    if err is not None:
        if not isinstance(err, str):
            raise CaseError("error must be a code string")
        try:
            got = c.causal_order(case["nodes"])
        except c.ContractError as e:
            if e.code != err:
                raise Mismatch("expected error %s, got error %s (%s)" % (err, e.code, e))
            return
        raise Mismatch("expected error %s, got %s" % (err, short(got)))
    need(case, "output")
    run(case, lambda: c.causal_order(case["nodes"]), case["output"])


def s_time_normalization(case):
    need(case, "client_time", "receive_time", "dependency_times", "output")
    run(
        case,
        lambda: c.normalize_time(case["client_time"], case["receive_time"], case["dependency_times"]),
        case["output"],
    )


def s_content_hash(case):
    need(case, "fact")
    if not expects_error(case):
        need(case, "output")
    run(case, lambda: c.content_hash(case["fact"]), case.get("output"))


def s_mac(case):
    need(case, "key", "account_id", "object")
    key = hexbytes(case["key"], "key")
    if not expects_error(case):
        need(case, "output")
    run(case, lambda: c.mac(key, case["account_id"], case["object"]), case.get("output"))


def s_digest_chain(case):
    need(case, "previous", "object")
    prev = hexbytes(case["previous"], "previous")
    if not expects_error(case):
        need(case, "output")
    run(case, lambda: c.next_digest(prev, case["object"]).hex(), case.get("output"))


def s_cursor(case):
    need(case, "encoded")
    if expects_error(case):
        run(case, lambda: c.decode_cursor(case["encoded"]), None)
        return
    need(case, "cursor")
    run(case, lambda: c.encode_cursor(case["cursor"]), case["encoded"])
    run(case, lambda: c.decode_cursor(case["encoded"]), case["cursor"])


def s_parts(case):
    need(case, "parts", "content_hash")
    if not expects_error(case):
        need(case, "fact")
    run(case, lambda: c.reassemble_parts(case["parts"], case["content_hash"]), case.get("fact"))


def s_queue_sort(case):
    """PROTOCOL §7.6 canonical comparators: `items` (sort values in current queue order,
    missing members = missing values) and `output` {order: [item indices in sorted order]}
    for every keep-sorted order."""
    import queue_sort as qs  # the canonical sort lives beside the rule reference

    need(case, "items", "output")
    items, output = case["items"], case["output"]
    if not isinstance(items, list) or not isinstance(output, dict):
        raise CaseError("items must be an array and output an object")
    for i, it in enumerate(items):
        if not isinstance(it, dict) or set(it) - set(qs.VALUE_FIELDS) or not isinstance(it.get("podcast_id"), str):
            raise CaseError("item %d must be an object of %s with a podcast_id" % (i, ", ".join(qs.VALUE_FIELDS)))
        for f in ("title", "podcast_title"):
            if f in it and not isinstance(it[f], str):
                raise CaseError("item %d %s is not a string" % (i, f))
        for f in ("publication_time", "duration"):
            if f in it and (not isinstance(it[f], int) or isinstance(it[f], bool)):
                raise CaseError("item %d %s is not an integer" % (i, f))
    if set(output) != set(qs.KEEP_SORTED_ORDERS):
        raise CaseError("output must cover exactly the keep-sorted orders %s" % ", ".join(qs.KEEP_SORTED_ORDERS))
    for order in qs.KEEP_SORTED_ORDERS:
        got = qs.canonical_order(items, order)
        if not same(got, output[order]):
            raise Mismatch("%s: expected %s, got %s" % (order, short(output[order]), short(got)))


def s_strip_userinfo(case):
    """The embedded-URL userinfo rule (rules.strip_userinfo; docs/CONTRACT.md)."""
    import rules
    need(case, "input", "output")
    run(case, lambda: rules.strip_userinfo(case["input"]), case["output"])


def compact_decode(encoded, dictionary, values):
    """PROTOCOL §17.3's compact encoding, decoded: outside JSON strings,
    '#' and a decimal key stand for the UUID string the dictionary maps to
    it, and '$' and 32 hex digits for the stored canonical value."""
    import zlib
    ids = {}
    for uuid, key in dictionary.items():
        ids[key] = uuid
    out = bytearray()
    i = 0
    while i < len(encoded):
        ch = encoded[i:i + 1]
        if ch == b'"':
            j = i + 1
            while encoded[j:j + 1] != b'"':
                j += 2 if encoded[j:j + 1] == b"\\" else 1
            out += encoded[i:j + 1]
            i = j + 1
        elif ch == b"#":
            j = i + 1
            while encoded[j:j + 1].isdigit():
                j += 1
            out += b'"' + ids[int(encoded[i + 1:j])].encode("ascii") + b'"'
            i = j
        elif ch == b"$":
            h = encoded[i + 1:i + 33].decode("ascii")
            out += zlib.decompress(bytes.fromhex(values[h]), -15)
            i += 33
        else:
            out += ch
            i += 1
    return bytes(out)


def s_compact_encoding(case):
    """The compact encoding of contributions (PROTOCOL §17.3, contract-v2)."""
    need(case, "effect", "dictionary", "encoded", "values")
    got = compact_decode(hexbytes(case["encoded"], "encoded"), case["dictionary"], case["values"])
    want = c.canonical(case["effect"])
    if got != want:
        raise Mismatch("decoded %r, effect %r" % (got[:200], want[:200]))


# --- protocol 2 (contract-v2; protocol2.py) ----------------------------------


def s_sync_stamp(case):
    """The sync stamp's MAC, and whether a presented stamp counts (PROTOCOL §17.8)."""
    import protocol2 as p2
    if "keys" in case:
        need(case, "stamp", "account_id", "log_id", "counts")
        keys = {k: hexbytes(v, "key") for k, v in case["keys"].items()}
        run(case, lambda: p2.stamp_counts(keys, case["stamp"], case["account_id"], case["log_id"]), case["counts"])
        return
    need(case, "key", "stamp")
    run(case, lambda: p2.stamp_mac(hexbytes(case["key"], "key"), case["stamp"]), case.get("output"))


def s_seal(case):
    """A commit seal's members digest and MAC (PROTOCOL §17.12)."""
    import protocol2 as p2
    need(case, "key", "members", "seal")

    def compute():
        digest, mac = p2.seal(hexbytes(case["key"], "key"), case["seal"], case["members"])
        return {"members_digest": digest, "output": mac}
    run(case, compute, {"members_digest": case.get("members_digest"), "output": case.get("output")})


def s_receipt_hash(case):
    """A receipt's hash, which is also a seal member's version, as is a decision's (PROTOCOL §17.3, §17.12)."""
    import protocol2 as p2
    obj = case["receipt"] if "receipt" in case else case.get("decision")
    if obj is None:
        raise CaseError("missing field 'receipt' or 'decision'")
    run(case, lambda: p2.receipt_hash(obj), case.get("output"))


def s_backup_manifest(case):
    """A backup manifest's form and MAC (PROTOCOL §17.15)."""
    import protocol2 as p2
    need(case, "key", "manifest")
    run(case, lambda: p2.manifest_mac(hexbytes(case["key"], "key"), case["manifest"]), case.get("output"))


def s_credential(case):
    """Issuing and verifying an ntp2_ credential (PROTOCOL §17.15)."""
    import protocol2 as p2
    need(case, "key", "credential_file")
    key, cred = hexbytes(case["key"], "key"), hexbytes(case["credential_file"], "credential_file")
    if "token" in case:
        run(case, lambda: p2.verify_credential(key, cred, case["token"]), case.get("output"))
    else:
        need(case, "claims")
        run(case, lambda: p2.issue_credential(key, cred, case["claims"]), case.get("output"))


def s_absence(case):
    """The running record, the absence check and the client's reconnection (PROTOCOL §17.8, §17.9)."""
    import protocol2 as p2
    need(case, "expected")
    if "running_record" in case:
        rr = case["running_record"]
        run(case, lambda: p2.server_alive(rr["heartbeats"], rr["restores"]), case["expected"])
        return
    run(case, lambda: p2.absence(case), case["expected"])


def s_state_snapshot(case):
    """A `state` snapshot: a device's checks of its items, the server's items for a request, and the
    device's records once applied, which equal the full snapshot's (PROTOCOL §17.11)."""
    import protocol2 as p2
    if "server" not in case:
        need(case, "items", "manifest")
        run(case, lambda: p2.check_snapshot(case["items"], case["manifest"]), None)
        return
    need(case, "server", "request", "device", "expected")
    server, req, exp = case["server"], case["request"], case["expected"]

    def compute():
        delta, items = p2.snapshot(server, req["since"], req["keys"])
        p2.check_snapshot(items, p2.manifest(items))
        _, full = p2.snapshot(server)
        if p2.apply_snapshot({"records": []}, False, full) != exp["after"]:
            raise Mismatch("the full snapshot applied from nothing is not expected.after")
        return {"delta": delta, "items": items, "manifest": p2.manifest(items),
                "after": p2.apply_snapshot(case["device"], delta, items)}
    run(case, compute, exp)


def s_recovery_fork(case):
    """A recovering device's chain, the server's fork answer, the keys and the caught-up records, which
    equal the server's (PROTOCOL §17.11, §17.14, §17.18)."""
    import protocol2 as p2
    need(case, "device", "server", "expected")
    server_records = [p2.wire_record(r) for r in case["server"]["records"]]
    if case["expected"].get("records_after") != server_records:
        raise Mismatch("expected.records_after is not the server's records")
    run(case, lambda: p2.recover(case), case["expected"])


def s_cut_coverage(case):
    """A pruning phone's displayed history and accepted reset cuts, which equal the server's fold once
    its pending facts are accepted (PROTOCOL §17.12, §17.18)."""
    import protocol2 as p2
    need(case, "phone", "episodes", "expected")
    run(case, lambda: p2.phone_displayed(case), case["expected"]["displayed"])


def s_export_android(case):
    """The library export (PROTOCOL §11.7; docs/CONTRACT.md, "Export vectors"): the reference's
    rows, roles, file names and OPML document for the case's input."""
    import export_android
    need(case, "format", "input", "expected")
    if case["format"] != "nottennapod-export-android-v1":
        raise CaseError("unknown format %r" % (case["format"],))
    actual = json.loads(json.dumps(export_android.expected(case["input"])))
    for kind in ("android_db", "opml"):
        if kind not in case["expected"]:
            raise CaseError("expected has no %s" % kind)
        if not same(actual[kind], case["expected"][kind]):
            raise Mismatch("%s: expected %s, got %s" % (kind, short(case["expected"][kind]), short(actual[kind])))


SUITES = {
    "canonical_json": s_canonical_json,
    "url": s_url,
    "guid": s_guid,
    "length_prefixed": s_length_prefixed,
    "ids": s_ids,
    "queue_parse": s_queue_parse,
    "queue_compare": s_queue_compare,
    "queue_between": s_queue_between,
    "causal_order": s_causal_order,
    "time_normalization": s_time_normalization,
    "content_hash": s_content_hash,
    "mac": s_mac,
    "digest_chain": s_digest_chain,
    "cursor": s_cursor,
    "parts": s_parts,
    "queue_sort": s_queue_sort,
    "strip_userinfo": s_strip_userinfo,
    "compact_encoding": s_compact_encoding,
    "sync_stamp": s_sync_stamp,
    "seal": s_seal,
    "receipt_hash": s_receipt_hash,
    "backup_manifest": s_backup_manifest,
    "credential": s_credential,
    "absence": s_absence,
    "state_snapshot": s_state_snapshot,
    "recovery_fork": s_recovery_fork,
    "cut_coverage": s_cut_coverage,
    "export_android": s_export_android,
}


# Suites checked elsewhere, and reference data that is no vector file.
CHECKED_ELSEWHERE = {
    "latest_listening": "the Go read API test TestLatestListeningSummary",
    "rules": "check_rules.py",
    "feed_values": "the Go feed tests (Android's own output on the emulator)",
    "import_android": "selftest_import.py",
}
REFERENCE_DATA = {
    "feed_date_symbols.json": "Android's Locale.US DateFormatSymbols, data for the feed date parser",
}


def check_file(path):
    """Returns (ok, summary_line, detail_lines)."""
    if os.path.basename(path) in REFERENCE_DATA:
        return True, "%s: reference data (%s)" % (path, REFERENCE_DATA[os.path.basename(path)]), []
    try:
        doc = load_vector_file(path)
    except (OSError, UnicodeDecodeError, ValueError) as e:
        return False, "%s: unreadable vector file: %s" % (path, e), []
    if not isinstance(doc, dict) or not isinstance(doc.get("cases"), list) or "suite" not in doc:
        return False, "%s: not a vector file ({suite, cases})" % path, []
    suite = doc["suite"]
    if suite in CHECKED_ELSEWHERE:
        return True, "%s: suite=%s skipped (checked by %s)" % (path, suite, CHECKED_ELSEWHERE[suite]), []
    fn = SUITES.get(suite)
    cases = doc["cases"]
    if fn is None:
        return False, "%s: suite=%s cases=%d UNKNOWN SUITE" % (path, suite, len(cases)), []
    failures = 0
    details = []
    for idx, case in enumerate(cases):
        problem = None
        try:
            if not isinstance(case, dict):
                raise CaseError("case is not an object")
            fn(case)
        except Mismatch as e:
            problem = "mismatch: %s" % e
        except CaseError as e:
            problem = "malformed case: %s" % e
        except Exception as e:  # an implementation crash is also a failure
            problem = "crash: %s: %s" % (type(e).__name__, e)
        if problem is not None:
            failures += 1
            if len(details) < MAX_DETAILS:
                details.append("  case %d: %s\n    case: %s" % (idx, problem, short(case, 600)))
    line = "%s: suite=%s cases=%d failures=%d" % (path, suite, len(cases), failures)
    return failures == 0, line, details


def collect(args):
    files = []
    for a in args:
        if os.path.isdir(a):
            for root, dirs, names in os.walk(a):
                dirs.sort()
                for name in sorted(names):
                    if name.endswith(".json"):
                        files.append(os.path.join(root, name))
        else:
            files.append(a)
    return files


def main(argv):
    if not argv:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    files = collect(argv)
    if not files:
        print("no vector files found", file=sys.stderr)
        return 1
    start = time.monotonic()
    all_ok = True
    total = 0
    for path in files:
        ok, line, details = check_file(path)
        print(line)
        for d in details:
            print(d)
        all_ok = all_ok and ok
        m = re.search(r"cases=(\d+)", line)
        total += int(m.group(1)) if m else 0
    print(
        "%s: %d files, %d cases, %.1fs"
        % ("OK" if all_ok else "FAILED", len(files), total, time.monotonic() - start)
    )
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
