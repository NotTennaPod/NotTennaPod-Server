#!/usr/bin/env python3
"""Self-test of the contract-v2 vectors that protocol2.py states.

Usage: python3 contract/reference/selftest_protocol2.py [DIR]   (default: contract/vectors)

1. The committed files are what gen_protocol2_vectors.py and gen_cut_coverage.py write.
2. Every file passes check_vectors.py.
3. Every file fails under each wrong version of a rule it tests: each mutation below rewrites one
   rule in protocol2.py's source, loads the result in its place and runs the file again; at least one
   case must then fail. A mutation whose text is no longer in protocol2.py is a failure too, so the
   list cannot rot silently.

Exits non-zero on any failure.
"""

import os
import subprocess
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import check_vectors  # noqa: E402
import protocol2  # noqa: E402

# (file, the wrong rule, the text in protocol2.py, its replacement)
MUTATIONS = [
    ("sync_stamp.json", "the stamp key's label", 'b"nottennapod sync stamp"', 'b"nottennapod stamp"'),
    ("sync_stamp.json", "a stamp of another log counts",
     'and body["account_id"] == account_id\n            and body["log_id"] == log_id)',
     'and body["account_id"] == account_id)'),
    ("seal.json", "the seal key's label", 'b"nottennapod commit seal"', 'b"nottennapod seal"'),
    ("seal.json", "members in any order", "if not _member_key(a) < _member_key(b):", "if False:"),
    ("seal.json", "member_count unchecked", 'if header.get("member_count") != len(members):', "if False:"),
    ("receipt_hash.json", "the whole SHA-256", ".digest()[:16].hex()", ".digest().hex()"),
    ("backup_manifest.json", "the label without its NUL", 'b"nottennapod-backup-manifest\\x00"',
     'b"nottennapod-backup-manifest"'),
    ("backup_manifest.json", "unpadded base64", '+ c.canonical(manifest))).decode("ascii")',
     '+ c.canonical(manifest))).decode("ascii").rstrip("=")'),
    ("backup_manifest.json", "libraries in any order", "if ids != sorted(ids) or len(set(ids)) != len(ids):",
     "if False:"),
    ("credential.json", "credential.key not mixed into the key",
     "return _hmac(receipt_key, CREDENTIAL_LABEL + bytes(credential_file))", "return bytes(receipt_key)"),
    ("credential.json", "the MAC over the claims' JSON instead of their base64url text",
     'mac = _hmac(credential_key(receipt_key, credential_file), CREDENTIAL_LABEL + text.encode("ascii"))',
     "mac = _hmac(credential_key(receipt_key, credential_file), CREDENTIAL_LABEL + c.canonical(claims))"),
    ("absence.json", "downtime counted as away", "away = (now - stamp) - down", "away = now - stamp"),
    ("absence.json", "a stamp exactly 30 days old refused", "if now - stamp > HISTORY_WINDOW:",
     "if now - stamp >= HISTORY_WINDOW:"),
    ("absence.json", "an away time of exactly 30 days counted as away",
     'out["reason"] = "away" if away > HISTORY_WINDOW else "outage"',
     'out["reason"] = "away" if away >= HISTORY_WINDOW else "outage"'),
    ("absence.json", "a gap of exactly 15 minutes starts an interval",
     "if record and t - record[-1][1] <= HEARTBEAT_GAP:", "if record and t - record[-1][1] < HEARTBEAT_GAP:"),
    ("absence.json", "a restore's lost span counted as down", "            record.append((b, t))\n", ""),
    ("absence.json", "the commit before the log floor not served", 'below_floor = case["cursor_seq"] < floor_seq - 1',
     'below_floor = case["cursor_seq"] < floor_seq'),
    ("absence.json", "a device with nothing to send pushes anyway",
     'out["client"] = "merge" if case["unsent"] > 0 else "silent"', 'out["client"] = "merge"'),
    ("absence.json", "a stamp that fails verification counts",
     'stamp = case["stamp_time"] if case.get("stamp_valid", True) else None', 'stamp = case["stamp_time"]'),
    ("absence.json", "a snapshot even while the cursor is served", "    if not below_floor:\n", "    if False:\n"),
    ("absence.json", "a delta from before the change-position start", 'if since["seq"] < server["changes_from"]:',
     "if False:"),
    ("absence.json", "no lineage check before the absence check", 'if digest_kept and not case["cursor_on_chain"]:',
     "if False:"),
    ("absence.json", "the digest compared before F, where none is kept",
     'digest_kept = not below_floor or case["cursor_seq"] >= min(case["f_seq"], floor_seq)', "digest_kept = True"),
    ("state_snapshot.json", "listed keys ignored",
     "        for k in keys:\n            touched[record_key(k)] = _key_of(k)\n", ""),
    ("state_snapshot.json", "removals ignored", 'if r["seq"] > since["seq"]:', "if False:"),
    ("state_snapshot.json", "a delta from before the change-position start",
     'if since["seq"] < server["changes_from"]:', "if False:"),
    ("state_snapshot.json", "a device keeps its own frontier beside the delta's",
     "frontier, queue_keys = [], []", 'frontier, queue_keys = (list(device.get("frontier", [])) if delta else []), []'),
    ("state_snapshot.json", "a delta carries the evidence after F, not after since",
     'after = max(after, (since["epoch"], since["seq"]))', "pass"),
    ("state_snapshot.json", "a frontier page of 4,097 IDs accepted",
     'if kind == "frontier" and (not body or len(body) > MAX_FRONTIER_PAGE):',
     'if kind == "frontier" and (not body or len(body) > MAX_FRONTIER_PAGE + 1):'),
    ("state_snapshot.json", "records changed at since sent again", 'if r["changed_seq"] > since["seq"]:',
     'if r["changed_seq"] >= since["seq"]:'),
    ("state_snapshot.json", "a since at the change-position start served full",
     'if since["seq"] < server["changes_from"]:', 'if since["seq"] <= server["changes_from"]:'),
    ("state_snapshot.json", "a delta from the change-position start carries every record",
     'if r["changed_seq"] > since["seq"]:', 'if r["changed_seq"] > since["seq"] or since["seq"] == server["changes_from"]:'),
    ("state_snapshot.json", "a record without its provenance",
     '("entity", "id", "field_group", "value", "provenance")', '("entity", "id", "field_group", "value")'),
    ("state_snapshot.json", "the floor's stamp signed with the receipt key itself",
     'signed = dict(st, mac=stamp_mac(bytes.fromhex(server["keys"][st["key_id"]]), st))',
     'signed = dict(st, mac=_hmac(bytes.fromhex(server["keys"][st["key_id"]]), c.canonical(st)).hex())'),
    ("state_snapshot.json", "the commit index verifies before F",
     'or (h["epoch"], h["seq"]) >= tuple(server["f"]):', "or True:"),
    ("cut_coverage.json", "a pruned node counts as covered by every clear and reset",
     "return x not in self.uncovered.get(cut, ())", "return True"),
    ("cut_coverage.json", "a removal hides what its retained causal past holds",
     "        if not self.walk:\n            return self.lists.get(removal, {})\n", ""),
    ("cut_coverage.json", "pruning without extending the clears' and resets' answers",
     'for cut in self._retained_cuts(("clear", "reset")):\n            domain', "for cut in []:\n            domain"),
    ("cut_coverage.json", "a pruning at a floor the cut's through already reached extends nothing",
     "            for n in going:\n                if n.get(domain)",
     '            for n in (going if self.through.get(cut["id"], 0) < floor else []):\n                if n.get(domain)'),
    ("cut_coverage.json", "pruning a removal a pending restore names", "and n[\"id\"] not in named]", "]"),
    ("cut_coverage.json", "a merged-away episode's removal not applied to the survivor",
     "        while e in self.merged:\n            e = self.merged[e]\n", ""),
    ("cut_coverage.json", "a pending clear covers what the phone learned after it",
     "visible = [v for v in visible if v[1] >= p[\"clock\"]]", "visible = []"),
    ("cut_coverage.json", "the answers the server served ignored",
     "                if \"covered\" in a:", "                if False:"),
    ("recovery_fork.json", "the chain ignores the fork floor",
     'held = sorted(q for q in state["held"] if q >= state["fork_floor"])', 'held = sorted(state["held"])'),
    ("recovery_fork.json", "the chain stops before the earliest commit held",
     "target = max(cursor - 2 ** k, held[0])", "target = cursor - 2 ** k"),
    ("recovery_fork.json", "a delta's keys recorded at its since",
     'keys[s["head"]] = keys.get(s["head"], []) + list(s["keys"])',
     'keys[s["since"]] = keys.get(s["since"], []) + list(s["keys"])'),
    ("recovery_fork.json", "the cursor on the chain taken as a fork",
     '    h = verifiable(chain[0], server)\n    if h is not None:\n        return "cursor", h\n', ""),
    ("recovery_fork.json", "a fork before F", 'if h is not None and (h["epoch"], h["seq"]) >= tuple(server["f"]):',
     "if h is not None:"),
    ("recovery_fork.json", "the earliest listed commit as the fork", "for entry in chain[1:]:  # latest first",
     "for entry in reversed(chain[1:]):"),
]


def mutant(old, new):
    with open(protocol2.__file__, encoding="utf-8") as f:
        source = f.read()
    if source.count(old) != 1:
        return None
    module = types.ModuleType("protocol2")
    module.__file__ = protocol2.__file__
    exec(compile(source.replace(old, new), protocol2.__file__, "exec"), module.__dict__)
    return module


def main(argv):
    directory = argv[0] if argv else os.path.join(HERE, "..", "vectors")
    failures = []
    for gen in ("gen_protocol2_vectors.py", "gen_cut_coverage.py"):
        r = subprocess.run([sys.executable, os.path.join(HERE, gen), "--check", directory])
        if r.returncode != 0:
            failures.append("%s --check: the committed files are not what it writes" % gen)
    files = sorted({m[0] for m in MUTATIONS})
    for name in files:
        ok, line, details = check_vectors.check_file(os.path.join(directory, name))
        if not ok:
            failures.append(line + "\n" + "\n".join(details))
    caught = 0
    for name, what, old, new in MUTATIONS:
        module = mutant(old, new)
        if module is None:
            failures.append("%s: the mutation %r no longer matches protocol2.py once" % (name, what))
            continue
        sys.modules["protocol2"] = module
        try:
            ok, line, _ = check_vectors.check_file(os.path.join(directory, name))
        finally:
            sys.modules["protocol2"] = protocol2
        if ok:
            failures.append("%s passes with %s" % (name, what))
        else:
            caught += 1
            print("%-22s fails with %s (%s)" % (name, what, line.split("failures=")[-1] + " cases"))
    for f in failures:
        print("FAIL " + f)
    print("%s: %d files, %d of %d mutations caught" % ("FAILED" if failures else "OK", len(files), caught,
                                                       len(MUTATIONS)))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
