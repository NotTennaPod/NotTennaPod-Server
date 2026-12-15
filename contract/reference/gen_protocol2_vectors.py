#!/usr/bin/env python3
"""Writes the contract-v2 vector files of PROTOCOL §17 that the Python reference computes.

Usage: python3 contract/reference/gen_protocol2_vectors.py [--check] DIR

The primitive suites (sync_stamp, seal, receipt_hash, backup_manifest, credential), the absence
check (absence.json), the `state` snapshot (state_snapshot.json) and the recovery fork
(recovery_fork.json) are built here from protocol2.py; cut_coverage.json comes from
gen_cut_coverage.py. Every input is fixed, so the files are the same on every run. With --check the
files are compared with DIR instead of written (selftest_protocol2.py runs it).

The snapshot and fork cases are drawn from commit timelines: a server's commits, each writing or
removing records; a restore that keeps a prefix and continues in a new epoch; a device that followed
another timeline. Each case's expectations are computed twice where the rule is an equivalence: a
delta applied over the device's records must equal the full snapshot applied from nothing, and a
recovering device's records must equal the server's.
"""

import copy
import hashlib
import hmac
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import ntp_contract as c  # noqa: E402
import protocol2 as p2  # noqa: E402

KEY = bytes.fromhex("0b" * 32)
KEY2 = bytes.fromhex("5a" * 16 + "a5" * 16)
CRED_FILE = bytes.fromhex("c3" * 32)
CRED_FILE2 = bytes.fromhex("3c" * 32)
ACCOUNT = "11111111-2222-4333-8444-555555555555"
ACCOUNT2 = "0a0b0c0d-0e0f-4011-8213-141516171819"
LOG = "6c000000-0000-4000-8000-000000000001"
LOG2 = "6c000000-0000-4000-8000-000000000002"
INSTALL = "1e000000-0000-4000-8000-000000000001"
T0 = 1_760_000_100_000
DAY = p2.DAY


def uuid(n, prefix="5c"):
    return "%s%06x-0000-4000-8000-%012x" % (prefix, n >> 48, n & 0xFFFFFFFFFFFF)


def hex32(label):
    return hashlib.sha256(label.encode("utf-8")).hexdigest()


def b64(label, n=32):
    return c.b64url_encode(hashlib.sha256(label.encode("utf-8")).digest()[:n])


def must_fail(fn):
    try:
        fn()
    except c.ContractError:
        return
    raise AssertionError("expected a rejection")


# ---------------------------------------------------------------------------
# Primitives
# ---------------------------------------------------------------------------


def stamp(account=ACCOUNT, log=LOG, head=42, time=T0, key_id="k1"):
    return {"account_id": account, "log_id": log, "head_seq": head, "time": time, "key_id": key_id}


def sync_stamp_cases():
    cases = []
    for key, st in ((KEY, stamp()), (KEY, stamp(head=0, time=0)),
                    (KEY2, stamp(ACCOUNT2, LOG2, head=2**53 - 1, time=T0 + 123, key_id="k2")),
                    (KEY, stamp(key_id="key-é"))):
        cases.append({"key": key.hex(), "stamp": st, "output": p2.stamp_mac(key, st)})
    keys = {"k1": KEY.hex(), "k2": KEY2.hex()}
    good = dict(stamp(), mac=p2.stamp_mac(KEY, stamp()))
    other_key = dict(stamp(), mac=p2.stamp_mac(KEY2, stamp()))
    raw_key = dict(stamp(), mac=hmac.new(KEY, c.canonical(stamp()), hashlib.sha256).hexdigest())
    flipped = dict(good, mac=good["mac"][:-1] + ("0" if good["mac"][-1] != "0" else "1"))
    unknown = dict(stamp(key_id="k9"), mac=p2.stamp_mac(KEY, stamp(key_id="k9")))
    for name, st, account, log, counts in (
            ("valid", good, ACCOUNT, LOG, True),
            ("a changed MAC", flipped, ACCOUNT, LOG, False),
            ("another account", good, ACCOUNT2, LOG, False),
            ("another log (a replaced library)", good, ACCOUNT, LOG2, False),
            ("signed with the receipt key itself, not the stamp key", raw_key, ACCOUNT, LOG, False),
            ("signed with another key than key_id names", other_key, ACCOUNT, LOG, False),
            ("an unknown key_id", unknown, ACCOUNT, LOG, False)):
        got = p2.stamp_counts({k: bytes.fromhex(v) for k, v in keys.items()}, st, account, log)
        assert got == counts, name
        cases.append({"description": name, "keys": keys, "stamp": st, "account_id": account, "log_id": log,
                      "counts": counts})
    return cases


def example_receipt(n, outcome="applied", **extra):
    r = {"op_id": uuid(n, "aa"), "content_hash": hex32("fact %d" % n), "epoch": 1, "seq": 40 + n,
         "normalized_time": T0 + n * 1000, "outcome": outcome, "key_id": "k1"}
    r.update(extra)
    r["mac"] = c.mac(KEY, ACCOUNT, r)
    return r


def example_decision(n, dtype="podcast.resolution"):
    d = {"decision_id": uuid(n, "de"), "decision_type": dtype, "subject": uuid(n, "aa"), "epoch": 1,
         "seq": 40 + n, "normalized_time": T0 + n * 1000, "dependencies": [uuid(n, "aa")],
         "inputs": {}, "result": {"podcast_id": "p1:" + hex32("podcast %d" % n), "mode": "created",
                                  "generation_id": "g1:" + hex32("generation %d" % n)},
         "key_id": "k1"}
    d["mac"] = c.mac(KEY, ACCOUNT, d)
    return d


RECEIPTS = [
    example_receipt(1),
    example_receipt(2, "rejected", reason="invalid_payload", frontier=[uuid(1, "aa")]),
    example_receipt(3, "not_applied", reason="generation_closed"),
    example_receipt(4, sort_values=[{"episode_id": "e1:" + hex32("e4"), "generation_id": "g1:" + hex32("g4"),
                                     "values": {"title": "Épisode \"4\"\n\U0001f600", "podcast_id": "p1:" + hex32("p4"),
                                                "podcast_title": "Café", "publication_time": T0, "duration": 3600}}]),
]
DECISIONS = [example_decision(5), example_decision(6, "podcast.alias")]


def receipt_hash_cases():
    cases = [{"receipt": r, "output": p2.receipt_hash(r)} for r in RECEIPTS]
    cases += [{"decision": d, "output": p2.receipt_hash(d)} for d in DECISIONS]
    return cases


def members_of(receipts, decisions):
    ms = [{"kind": "fact", "id": r["op_id"], "version": p2.receipt_hash(r)} for r in receipts]
    ms += [{"kind": "decision", "id": d["decision_id"], "version": p2.receipt_hash(d)} for d in decisions]
    return sorted(ms, key=lambda m: (m["kind"].encode(), m["id"].encode()))


def seal_header(seq, members, epoch=1, account=ACCOUNT, log=LOG, key_id="k1"):
    return {"account_id": account, "log_id": log, "epoch": epoch, "seq": seq, "time": T0 + seq * 60_000,
            "digest": hex32("commit %d %d" % (epoch, seq)), "prev_digest": hex32("commit %d %d" % (epoch, seq - 1)),
            "member_count": len(members), "key_id": key_id}


def seal_cases():
    cases = []
    for key, members, header in (
            (KEY, [], seal_header(7, [])),
            (KEY, members_of(RECEIPTS[:1], []), seal_header(41, members_of(RECEIPTS[:1], []))),
            (KEY, members_of(RECEIPTS, DECISIONS), seal_header(44, members_of(RECEIPTS, DECISIONS))),
            (KEY2, members_of(RECEIPTS[1:3], DECISIONS[:1]),
             seal_header(301, members_of(RECEIPTS[1:3], DECISIONS[:1]), epoch=2, account=ACCOUNT2, log=LOG2,
                         key_id="k2"))):
        digest, mac = p2.seal(key, header, members)
        cases.append({"key": key.hex(), "members": members, "seal": header, "members_digest": digest,
                      "output": mac})
    full = members_of(RECEIPTS, DECISIONS)
    for name, members in (
            ("members out of order", [full[1], full[0]] + full[2:]),
            ("a fact listed before a decision", sorted(full, key=lambda m: (m["kind"] != "fact", m["id"]))),
            ("a repeated member", full[:1] + full),
            ("an unknown kind", [dict(full[0], kind="record")])):
        header = seal_header(44, members)
        must_fail(lambda: p2.seal(KEY, header, members))
        cases.append({"description": name, "key": KEY.hex(), "members": members, "seal": header, "error": True})
    header = dict(seal_header(44, full), member_count=len(full) - 1)
    must_fail(lambda: p2.seal(KEY, header, full))
    cases.append({"description": "member_count is not the members' number", "key": KEY.hex(), "members": full,
                  "seal": header, "error": True})
    return cases


def library(account, log, head, base=None, settled=False, epoch=1):
    return {"account_id": account, "log_id": log, "epoch": epoch, "head_seq": head,
            "head_digest": hex32("head %s %d" % (log, head)),
            "base_position": None if base is None else [epoch, base],
            "base": None if base is None else {"file": "base-%s-%s.db.gz" % (account, log), "size": 81920 + base,
                                               "sha256": hex32("base %s" % log)},
            "settled": settled}


def manifest(kind="daily", libraries=None, created=T0, key_id="k1"):
    return {"format": "nottennapod-backup-manifest", "version": 1, "server_id": uuid(9, "5e"), "key_id": key_id,
            "kind": kind, "created_at": created,
            "main": {"file": "main.db.gz", "size": 1_048_576, "sha256": hex32("main %d" % created)},
            "libraries": libraries if libraries is not None else [
                library(ACCOUNT2, LOG2, 120), library(ACCOUNT, LOG, 980, base=700, settled=True)]}


def backup_manifest_cases():
    cases = []
    for key, m in ((KEY, manifest()),
                   (KEY, manifest("anchor", [library(ACCOUNT, LOG, 981, base=700, settled=False)], T0 + 5000)),
                   (KEY, manifest("first_compaction", [library(ACCOUNT, LOG, 500)], T0 + 9000)),
                   (KEY2, manifest("pre_replace", [], T0 + 1, key_id="k2")),
                   (KEY, manifest("on_demand", [library(ACCOUNT2, LOG2, 120, base=100, settled=True, epoch=3)]))):
        cases.append({"key": key.hex(), "manifest": m, "output": p2.manifest_mac(key, m)})
    good = manifest()
    for name, m in (
            ("libraries not sorted by account_id", dict(good, libraries=list(reversed(good["libraries"])))),
            ("an account listed twice", dict(good, libraries=good["libraries"] + good["libraries"][1:])),
            ("a base position without a base file", dict(good, libraries=[good["libraries"][0], dict(
                good["libraries"][1], base=None)])),
            ("a library without a base marked settled", dict(good, libraries=[dict(good["libraries"][0], settled=True),
                                                                               good["libraries"][1]])),
            ("an unknown kind", dict(good, kind="weekly"))):
        must_fail(lambda: p2.manifest_mac(KEY, m))
        cases.append({"description": name, "key": KEY.hex(), "manifest": m, "error": True})
    return cases


def claims(kind="device", bound=True, issued=T0, n=1, revision=4, version=2):
    return {"v": 1, "kind": kind, "account_id": ACCOUNT,
            "install_id": INSTALL if bound else None,
            "nonce_sha256": hex32("nonce %d" % n) if bound else None,
            "credentials_version": version, "auth_revision": revision, "issued_at": issued,
            "expires_at": issued + p2.WEB_SESSION if kind == "web" else None, "key_id": "k1",
            "random": b64("random %d %s" % (n, kind))}


def credential_cases():
    cases = []
    for cl in (claims(), claims("web"), claims("web", bound=False, n=2), claims(n=3, revision=0, version=0)):
        cases.append({"key": KEY.hex(), "credential_file": CRED_FILE.hex(), "claims": cl,
                      "output": p2.issue_credential(KEY, CRED_FILE, cl)})
    token = p2.issue_credential(KEY, CRED_FILE, claims("web"))
    text, mac = token[len("ntp2_"):].split(".")

    def flip(s, i):
        ch = "A" if s[i] != "A" else "B"
        return s[:i] + ch + s[i + 1:]
    cases.append({"description": "verifies", "key": KEY.hex(), "credential_file": CRED_FILE.hex(), "token": token,
                  "output": claims("web")})
    for name, t, f in (("a changed byte in the claims", "ntp2_" + flip(text, 10) + "." + mac, CRED_FILE),
                       ("a changed byte in the MAC", "ntp2_" + text + "." + flip(mac, 5), CRED_FILE),
                       ("another credential.key with the same receipt key", token, CRED_FILE2)):
        must_fail(lambda: p2.verify_credential(KEY, f, t))
        cases.append({"description": name, "key": KEY.hex(), "credential_file": f.hex(), "token": t, "error": True})
    return cases


# ---------------------------------------------------------------------------
# The absence check
# ---------------------------------------------------------------------------

NOW = T0 + 200 * DAY


def runs(*spans):
    """Heartbeat runs every 5 minutes over [from, to] spans given in days before NOW."""
    out = []
    for a, b in spans:
        start = NOW - a * DAY
        end = NOW - b * DAY
        out.append([start, end - (end - start) % p2.HEARTBEAT])
    return out


def absence_case(name, stamp_days, alive, unsent=0, cursor="served", restores=(), stamp_valid=True, now=NOW,
                 stamp_ms=None):
    """`cursor`: served (at or above the log floor; edge: the commit just before it), delta (below it,
    on the chain, at or after F and the change-position start), before_f, before_changes, or off the
    chain where the commit index keeps its digest (off_chain) or before F, where it keeps none
    (off_chain_before_f)."""
    seq = {"served": 900, "edge": 799, "delta": 500, "off_chain": 500, "before_f": 150, "off_chain_before_f": 150,
           "before_changes": 250}[cursor]
    case = {"description": name, "now": now, "heartbeats": alive, "restores": list(restores),
            "stamp_time": None if stamp_days is None else now - stamp_days * DAY - (stamp_ms or 0),
            "cursor_seq": seq, "cursor_on_chain": not cursor.startswith("off_chain"), "floor_seq": 800, "f_seq": 200,
            "changes_from": 190 if cursor != "before_changes" else 300, "unsent": unsent}
    if not stamp_valid:
        case["stamp_valid"] = False
    case["expected"] = p2.absence(case)
    return case


def absence_cases():
    up = runs((80, 0))
    cases = []
    # Each reason with each way of taking what changed.
    for reason, alive in (("away", up), ("outage", runs((80, 30), (5, 0)))):
        for catch_up, cursor in (("pull", "served"), ("delta", "delta"), ("state", "before_f")):
            cases.append(absence_case("%s, catch up by %s" % (reason, catch_up), 40, alive, 3, cursor))
    cases.append(absence_case("floor (no stamp: a library from before the upgrade), catch up by delta", None, up, 3,
                              "delta"))
    cases.append(absence_case("a cursor off the chain where the commit index keeps its digest: lineage_mismatch "
                              "before any absence answer", 40, up, 3, "off_chain"))
    cases.append(absence_case("floor, a cursor before the change-position start: state", None, up, 0,
                              "before_changes"))
    # A push-only device: its pushes never brought a stamp, so it presents the one from its last pull.
    cases.append(absence_case("a device that only pushed for 40 days presents its old stamp: away", 40, up, 5))
    # A copy carries its library's stamp; the original pulled since; a successor presents it unchanged.
    cases.append(absence_case("the original library, which pulled 2 days ago, proceeds", 2, up, 5))
    cases.append(absence_case("its copy (and the copy's successor) presents the copied 35-day-old stamp: away", 35,
                              up, 5))
    cases.append(absence_case("away 45 days with nothing to send reconnects silently", 45, up, 0))
    cases.append(absence_case("the server stopped 38 of the 41 days: outage, merged", 41,
                              runs((80, 41), (3, 0)), 23))
    cases.append(absence_case("absent 70 days, the server down 30 of them: 40 days away", 70,
                              runs((80, 60), (30, 0)), 4))
    cases.append(absence_case("a quiet account: the server up 45 days, the phone last synchronized on day 2, a "
                              "browser edit on day 20: away, merged", 43, runs((60, 0)), 1))
    cases.append(absence_case("refused requests write nothing to the running record: away", 33, up, 2))
    cases.append(absence_case("Tailscale down 40 days, the server running: away", 40, up, 6))
    cases.append(absence_case("the host suspended 20 of 45 days: outage", 45, runs((80, 30), (10, 0)), 6))
    cases.append(absence_case("an outage with nothing to send reconnects silently", 41, runs((80, 41), (3, 0)), 0))
    cases.append(absence_case("a restore's lost span counts as running: away", 40, runs((80, 20), (12, 0)), 1,
                              restores=[{"backup_time": NOW - 20 * DAY, "restore_time": NOW - 12 * DAY}]))
    cases.append(absence_case("no stamp, the cursor served: proceeds (its pull issues the first stamp)", None, up))
    cases.append(absence_case("no stamp, the cursor at the commit before the log floor: still served", None, up, 1,
                              "edge"))
    cases.append(absence_case("away, the cursor at the commit before the log floor: a reconnect pull", 40, up, 1,
                              "edge"))
    cases.append(absence_case("a stamp exactly 30 days old proceeds", 30, up, 1))
    cases.append(absence_case("a stamp 30 days and 1 ms old: away", 30, up, 1, stamp_ms=1))
    cases.append(absence_case("away time exactly 30 days of a 31-day absence: outage", 31,
                              [[NOW - 80 * DAY, NOW - 31 * DAY], [NOW - 30 * DAY, NOW]], 1))
    cases.append(absence_case("a 40-day-old stamp that fails verification counts as absent: the served cursor "
                              "proceeds", 40, up, 3, stamp_valid=False))
    cases.append(absence_case("a cursor off the chain before F, where no digest is kept: floor, a full snapshot",
                              None, up, 3, "off_chain_before_f"))
    rr = []
    h = p2.HEARTBEAT
    for name, beats, restores in (
            ("a gap of exactly 15 minutes extends the interval", [[T0, T0 + 2 * h], [T0 + 2 * h + 3 * h, T0 + 8 * h]], []),
            ("a gap of 15 minutes and 1 ms starts a new one", [[T0, T0 + 2 * h], [T0 + 5 * h + 1, T0 + 5 * h + 1]], []),
            ("a clock that jumps 2 hours forward makes a gap", [[T0, T0 + 6 * h], [T0 + 30 * h, T0 + 36 * h]], []),
            ("a restore drops the lost server's later heartbeats and adds [backup, restore]",
             [[T0, T0 + 100 * h], [T0 + 200 * h, T0 + 220 * h]],
             [{"backup_time": T0 + 40 * h + 7, "restore_time": T0 + 200 * h}]),
            ("a restore of a backup older than a gap", [[T0, T0 + 10 * h], [T0 + 50 * h, T0 + 60 * h],
                                                        [T0 + 90 * h, T0 + 95 * h]],
             [{"backup_time": T0 + 5 * h, "restore_time": T0 + 90 * h}])):
        rr.append({"description": name, "running_record": {"heartbeats": beats, "restores": restores},
                   "expected": p2.server_alive(beats, restores)})
    return cases + rr


# ---------------------------------------------------------------------------
# Timelines: commits that write and remove records
# ---------------------------------------------------------------------------


def episode(n):
    return "e1:" + hex32("episode %d" % n)


def gen(n):
    return "g1:" + hex32("generation %d" % (n % 3))


def rkey(n, group):
    return ("episode", episode(n), group)


def value(group, n, v):
    g = gen(n)
    if group == "play_state":
        return {"generation_id": g, "play_state": v}
    if group == "position":
        return {"generation_id": g, "position": v, "claim_id": uuid(v % 997, "c1")}
    if group == "favorite":
        return {"generation_id": g, "on": v}
    if group == "history":
        return {"generation_id": g, "time": v}
    raise ValueError(group)


class Timeline(object):
    """A server's chain: commits (epoch, seq, writes), each write (key, value) or (key, None) for a
    removal. `migrated` is the change-position start: the migration sets every record's changed_seq to
    it, and removals before it have no row."""

    def __init__(self, migrated=0):
        self.commits = []
        self.migrated = migrated

    def copy(self):
        t = Timeline(self.migrated)
        t.commits = list(self.commits)
        return t

    def head(self):
        return self.commits[-1][1] if self.commits else 0

    def commit(self, epoch, writes):
        self.commits.append((epoch, self.head() + 1, list(writes)))

    def fill(self, epoch, through, writer):
        while self.head() < through:
            self.commit(epoch, writer(self.head() + 1))

    def restore(self, at):
        t = self.copy()
        t.commits = [x for x in t.commits if x[1] <= at]
        return t

    def _obj(self, cm):
        return {"epoch": cm[0], "seq": cm[1], "writes": [
            {"entity": k[0], "id": k[1], "field_group": k[2], "value": v} for k, v in cm[2]]}

    def headers(self):
        d, out = c.ZERO_DIGEST, []
        for cm in self.commits:
            d = c.next_digest(d, self._obj(cm))
            out.append({"epoch": cm[0], "seq": cm[1], "digest": d.hex()})
        return out

    def header(self, seq):
        return self.headers()[seq - 1]

    def state(self, through=None):
        """The records (key -> (value, changed_seq, provenance)) and removals (key -> seq) at
        `through`. A record's provenance is the node of the commit that wrote it."""
        recs, removed = {}, {}
        for epoch, seq, writes in self.commits:
            if through is not None and seq > through:
                break
            for k, v in writes:
                if v is None:
                    recs.pop(k, None)
                    removed[k] = seq
                else:
                    recs[k] = (v, seq, [uuid(epoch << 32 | seq, "40")])
        cut = self.migrated
        recs = {k: (v, max(s, cut), prov) for k, (v, s, prov) in recs.items()}
        removed = {k: s for k, s in removed.items() if s > cut}
        return recs, removed

    def keys_of(self, seq):
        return [{"entity": k[0], "id": k[1], "field_group": k[2]} for k, _ in self.commits[seq - 1][2]]


def records_list(recs, changed=False):
    out = []
    for k in sorted(recs, key=lambda k: tuple(x.encode() for x in k)):
        v, s, prov = recs[k]
        r = {"entity": k[0], "id": k[1], "field_group": k[2], "value": v, "provenance": prov}
        if changed:
            r["changed_seq"] = s
        out.append(r)
    return out


def frontier_ids(label, n):
    return sorted((uuid(int(hex32("%s %d" % (label, i))[:12], 16), "f0") for i in range(n)), key=str.encode)


def queue_keys(n, label="q"):
    out = []
    for i in range(n):
        out.append({"episode_id": episode(100 + i), "generation_id": gen(100 + i),
                    "key": c.format_queue_key(8, 2 * i + 65),
                    "position_id": uuid(int(hex32("%s pos %d" % (label, i))[:12], 16), "b0"),
                    "layout": uuid(int(hex32("%s layout %d" % (label, i))[:12], 16), "1a"),
                    "rank": [1, 300 + i, 0]})
    return out


def evidence(timeline, through):
    """Evidence items: the seal of every tenth commit (members empty, as for commits of slots only). The
    snapshot rule only filters evidence by publication position, so a sparse set tests it."""
    out = []
    hs = timeline.headers()
    for h in hs:
        if h["seq"] % 10 == 0 and h["seq"] <= through:
            prev = hs[h["seq"] - 2]["digest"] if h["seq"] > 1 else "00" * 32
            header = {"account_id": ACCOUNT, "log_id": LOG, "epoch": h["epoch"], "seq": h["seq"],
                      "time": T0 + h["seq"] * 60_000, "digest": h["digest"], "prev_digest": prev, "member_count": 0,
                      "key_id": "k1"}
            digest, mac = p2.seal(KEY, header, [])
            out.append({"pub": [h["epoch"], h["seq"], 0],
                        "item": {"seal": dict(header, members_digest=digest, mac=mac, members=[])}})
    return out


def server_state(tl, f_seq, log_floor_seq, frontier, qkeys, index_from=1):
    assert f_seq <= log_floor_seq, "F is never later than the log floor (PROTOCOL §17.6)"
    recs, removed = tl.state()
    head = tl.headers()[-1]
    chain = [h for h in tl.headers() if h["seq"] >= index_from]
    st = stamp(head=head["seq"], time=T0 + head["seq"] * 60_000)
    return {"keys": {"k1": KEY.hex()}, "head": head, "chain": chain, "log_floor_seq": log_floor_seq,
            "f": [tl.header(f_seq)["epoch"], f_seq], "changes_from": tl.migrated,
            "records": records_list(recs, True),
            "removals": [{"entity": k[0], "id": k[1], "field_group": k[2], "seq": s}
                         for k, s in sorted(removed.items(), key=lambda kv: tuple(x.encode() for x in kv[0]))],
            "frontier": frontier, "queue_keys": qkeys,
            "evidence": evidence(tl, head["seq"]),
            "floor": {"recovery_floor": [tl.header(f_seq)["epoch"], f_seq], "horizon": T0 + head["seq"] * 60_000 - 30 * DAY,
                      "sync_stamp": st}}


GROUPS = ("play_state", "position", "favorite", "history")


def ordinary(seq):
    """An ordinary commit: one episode's records, cycling over 12 episodes and four groups."""
    n = seq % 12
    g = GROUPS[seq % 4]
    v = {"play_state": ("played", "unplayed")[seq % 2], "position": seq * 1000, "favorite": seq % 3 == 0,
         "history": T0 + seq * 60_000}[g]
    return [(rkey(n, g), value(g, n, v))]


def lost(seq):
    """A lost timeline's commit: other values for other episodes."""
    n = 40 + seq % 7
    return [(rkey(n, "position"), value("position", n, seq * 7)), (rkey(seq % 40, "favorite"), value("favorite", 0, True))]


def restored(seq):
    n = 60 + seq % 5
    return [(rkey(n, "play_state"), value("play_state", n, "played"))]


# ---------------------------------------------------------------------------
# The state snapshot
# ---------------------------------------------------------------------------


def snapshot_case(name, server, since, keys, device):
    delta, items = p2.snapshot(server, since, keys)
    full_delta, full_items = p2.snapshot(server)
    full = p2.apply_snapshot({"records": []}, False, full_items)
    after = p2.apply_snapshot(device, delta, items)
    assert after == full, name  # a delta applied over the device's records equals the full snapshot
    return {"description": name, "server": server, "request": {"since": since, "keys": keys},
            "device": device,
            "expected": {"delta": delta, "items": items, "manifest": p2.manifest(items), "after": after}}


def device_of(tl, through, frontier, qkeys):
    recs, _ = tl.state(through)
    return {"records": records_list(recs), "frontier": frontier, "queue_keys": qkeys}


def state_snapshot_cases():
    cases = []
    base = Timeline(migrated=20)
    base.fill(1, 60, ordinary)
    base.commit(1, [(rkey(3, "favorite"), None)])  # 61: a removal
    base.fill(1, 80, ordinary)
    base.commit(1, [(rkey(5, "history"), None), (rkey(6, "favorite"), value("favorite", 6, True))])  # 81
    base.fill(1, 100, ordinary)
    frontier = frontier_ids("server", 3)
    qk = queue_keys(3)
    srv = server_state(base, 30, 70, frontier, qk)

    # The full snapshot: records, the frontier in pages, queue keys, evidence after F, the floor.
    big = server_state(base, 90, 95, frontier_ids("big", p2.MAX_FRONTIER_PAGE + 5), queue_keys(2))
    delta, items = p2.snapshot(big)
    cases.append({"description": "a full snapshot: the frontier in two pages, evidence after F, the floor", "server": big, "request": {"since": None, "keys": []},
                  "device": {"records": [], "frontier": [], "queue_keys": []},
                  "expected": {"delta": False, "items": items, "manifest": p2.manifest(items),
                               "after": p2.apply_snapshot({"records": []}, False, items)}})
    small_delta, small = p2.snapshot(srv)
    for name, bad in (
            ("records out of order", [small[1], small[0]] + small[2:]),
            ("a frontier page of 4,097 IDs", items[:len(items)]),
            ("the frontier before a record", [x for x in small if "frontier" in x] + [x for x in small if "frontier" not in x]),
            ("an item after the floor", small[:-1] + [small[-1], small[0]]),
            ("no floor", small[:-1])):
        if name.startswith("a frontier page"):
            pages = [i for i, x in enumerate(bad) if "frontier" in x]
            merged = {"frontier": bad[pages[0]]["frontier"] + bad[pages[1]]["frontier"][:1]}
            bad = bad[:pages[0]] + [merged] + bad[pages[1] + 1:]
        must_fail(lambda: p2.check_snapshot(bad, p2.manifest(bad)))
        cases.append({"description": name, "items": bad, "manifest": p2.manifest(bad), "error": True})
    for name, m in (("a manifest whose count is off by one", dict(p2.manifest(small), item_count=len(small) + 1)),
                    ("a manifest whose digest misses the last item", p2.manifest(small[:-1]))):
        must_fail(lambda: p2.check_snapshot(small, m))
        cases.append({"description": name, "items": small, "manifest": m, "error": True})

    at = lambda tl, q: {k: tl.header(q)[k] for k in ("epoch", "seq", "digest")}
    lost_frontier = frontier_ids("lost", 2)
    # A device at `since`, on the chain: no keys.
    for since in (50, 75, 99):
        cases.append(snapshot_case("a device at since %d (removals and changes after it)" % since, srv,
                                   at(base, since), [], device_of(base, since, frontier_ids("old %d" % since, 2),
                                                                  queue_keys(1, "old"))))
    # A delta from the change-position start: a record last written before it (its changed_seq is the
    # start) is not sent; what changed after it is.
    start = Timeline(migrated=20)
    start.fill(1, 15, ordinary)
    start.commit(1, [(rkey(70, "favorite"), value("favorite", 70, True))])  # 16, never written again
    start.fill(1, 40, ordinary)
    case = snapshot_case("a delta from the change-position start carries what changed after it, not what the "
                         "migration stamped with the start", server_state(start, 10, 30, frontier, qk), at(start, 20),
                         [], device_of(start, 20, [], []))
    assert case["expected"]["delta"] and not any(
        it.get("record", {}).get("id") == episode(70) for it in case["expected"]["items"])
    cases.append(case)
    # A device ahead of `since` on a lost timeline: the server was restored at 80 and went on in epoch 2;
    # the device followed the lost timeline to 95 and lists the keys its commits after 80 carried.
    lost_tl = base.restore(80)
    lost_tl.fill(1, 95, lost)
    srv_tl = base.restore(80)
    srv_tl.fill(2, 90, restored)
    srv2 = server_state(srv_tl, 30, 70, frontier, qk)
    keys = {}
    for q in range(81, 96):
        for k in lost_tl.keys_of(q):
            keys[tuple(x.encode() for x in (k["entity"], k["id"], k["field_group"]))] = k
    listed = [keys[k] for k in sorted(keys)]
    dev = device_of(lost_tl, 95, lost_frontier + frontier[:1], queue_keys(2, "lost"))
    cases.append(snapshot_case("a device ahead of since on a lost timeline, its keys listed; its frontier names "
                               "lost nodes and is replaced", srv2, at(srv_tl, 80), listed, dev))
    never = {"entity": "episode", "id": episode(999), "field_group": "favorite"}
    dev2 = copy.deepcopy(dev)
    dev2["records"].append({"entity": "episode", "id": episode(999), "field_group": "favorite",
                            "value": value("favorite", 999, True), "provenance": [uuid(999, "40")]})
    dev2["records"].sort(key=p2.record_key)
    cases.append(snapshot_case("a key listed that the server never had is removed", srv2, at(srv_tl, 80),
                               sorted(listed + [never], key=p2.record_key), dev2))
    # A `since` before the change-position start, with a record removed between them: full.
    early = Timeline(migrated=0)
    early.fill(1, 30, ordinary)
    early.commit(1, [(rkey(31, "history"), value("history", 31, T0))])  # 31
    early.fill(1, 40, ordinary)
    early.commit(1, [(rkey(31, "history"), None)])  # 41: removed before the migration
    early.fill(1, 50, ordinary)
    early.migrated = 50
    early.fill(1, 70, ordinary)
    srv3 = server_state(early, 10, 10, frontier, qk)
    dev3 = device_of(early, 35, [], [])
    case = snapshot_case("since before the change-position start, a record removed between them: full", srv3,
                         at(early, 35), [], dev3)
    assert not case["expected"]["delta"]
    cases.append(case)
    # Not a commit the server can verify: full.
    cases.append(snapshot_case("since below the log floor and before F (only the index holds it): full",
                               server_state(base, 60, 70, frontier, qk), at(base, 40), [],
                               device_of(base, 40, [], [])))
    cases.append(snapshot_case("since below the log floor, at or after F: delta",
                               server_state(base, 30, 70, frontier, qk), at(base, 40), [],
                               device_of(base, 40, [], [])))
    cases.append(snapshot_case("since off the chain (another digest at its seq): full", srv2, at(lost_tl, 85), [],
                               device_of(lost_tl, 85, [], [])))
    return cases


# ---------------------------------------------------------------------------
# The recovery fork
# ---------------------------------------------------------------------------


def seals_of(tl, lo, hi):
    return [{"seq": h["seq"], "digest": h["digest"]} for h in tl.headers() if lo < h["seq"] <= hi]


def fork_case(name, device_tl, steps, recovery_floor, server_tl, f_seq, log_floor_seq):
    cursor = p2.device_state(steps, recovery_floor)["cursor"]
    recs, _ = device_tl.state(cursor)
    server = server_state(server_tl, f_seq, log_floor_seq, frontier_ids("fork server", 2), queue_keys(1, "fork"))
    case = {"description": name,
            "device": {"steps": steps, "recovery_floor": recovery_floor, "records": records_list(recs)},
            "server": server}
    case["expected"] = p2.recover(case)
    srecs, _ = server_tl.state()
    assert case["expected"]["records_after"] == records_list(srecs), name
    return case


def pull_steps(tl, lo, hi):
    return [{"pull": {"seq": q, "digest": tl.header(q)["digest"], "keys": tl.keys_of(q)}} for q in range(lo + 1, hi + 1)]


def recovery_fork_cases():
    cases = []
    # The original timeline: commit 40 changes episode 50's play state, which commit 5 last wrote.
    a = Timeline(migrated=2)

    def orig(seq):
        if seq in (5, 40):
            return [(rkey(50, "play_state"), value("play_state", 50, "played" if seq == 40 else "unplayed"))]
        return ordinary(seq)
    a.fill(1, 52, orig)
    # The server restores a backup at 30, which lacks commit 40, and goes on in epoch 2.
    srv = a.restore(30)
    srv.fill(2, 31, restored)
    rf = [1, 10]
    p2_from = [{"protocol2_from": {"seq": 4, "digest": a.header(4)["digest"]}}]
    full = [{"full": {"head": 50, "digest": a.header(50)["digest"], "seals": seals_of(a, 10, 50)}}]
    cases.append(fork_case("attached by a full snapshot at 50 (F 10), then a restore of a backup at 30 that lacks "
                           "commit 40: no listed commit below 50, so a full snapshot", a,
                           p2_from + pull_steps(a, 4, 12) + full, rf, srv, 10, 25))
    cases.append(fork_case("the same, with pulls to 52 after the snapshot and seals back to 10 it never lists", a,
                           p2_from + pull_steps(a, 4, 12) + full + pull_steps(a, 50, 52), rf, srv, 10, 25))
    # Reconnected by a delta (10, 50], then a restore at 30.
    delta = [{"delta": {"since": 10, "head": 50, "digest": a.header(50)["digest"],
                        "keys": sorted({p2.record_key(k): k for q in range(11, 51) for k in a.keys_of(q)}.values(),
                                       key=p2.record_key),
                        "seals": seals_of(a, 10, 50)}}]
    cases.append(fork_case("reconnected by a delta (10, 50], then a restore at 30: the fork lies inside the "
                           "delta's span and the keys it recorded at 50 cover it", a,
                           p2_from + pull_steps(a, 4, 10) + delta, rf, srv, 10, 25))
    cases.append(fork_case("the same with pulls to 52 after the delta", a,
                           p2_from + pull_steps(a, 4, 10) + delta + pull_steps(a, 50, 52), rf, srv, 10, 25))
    # A fork at the delta's since: the restored backup's head is the delta's since.
    b = Timeline(migrated=2)
    b.fill(1, 26, orig)
    srv_b = b.restore(10)
    srv_b.fill(2, 11, restored)
    delta_b = [{"delta": {"since": 10, "head": 26, "digest": b.header(26)["digest"],
                          "keys": sorted({p2.record_key(k): k for q in range(11, 27) for k in b.keys_of(q)}.values(),
                                         key=p2.record_key),
                          "seals": seals_of(b, 10, 26)}}]
    cases.append(fork_case("a fork at a delta's since", b, p2_from + pull_steps(b, 4, 10) + delta_b, [1, 6],
                           srv_b, 6, 9))
    # The library first ran protocol 2 after the backup's head: nothing it lists is on the chain.
    late = [{"protocol2_from": {"seq": 35, "digest": a.header(35)["digest"]}}]
    cases.append(fork_case("a library whose protocol-2 history starts after the backup's head: full", a,
                           late + pull_steps(a, 35, 42), rf, srv, 10, 25))
    # A device that never saw the lost commits: its cursor is on the chain.
    cases.append(fork_case("a cursor on the restored chain: caught up by pulls", a,
                           p2_from + pull_steps(a, 4, 29), rf, srv, 10, 25))
    # A listed commit on the chain but before F is no fork.
    srv_c = a.restore(12)
    srv_c.fill(2, 13, restored)
    cases.append(fork_case("a listed commit still in the log (the commit before the log floor) but before F is no "
                           "fork: full", a, p2_from + pull_steps(a, 4, 46), [1, 3], srv_c, 5, 5))
    # Several listed commits on the chain: the latest is the fork.
    srv_d = a.restore(40)
    srv_d.fill(2, 41, restored)
    cases.append(fork_case("several listed commits on the chain: the latest is the fork", a,
                           p2_from + pull_steps(a, 4, 46), [1, 3], srv_d, 10, 30))
    # A recovery floor above the fork floor bounds the chain and prunes keys below it.
    cases.append(fork_case("a recovery floor of 20 above a fork floor of 4", a,
                           p2_from + pull_steps(a, 4, 46), [1, 20], srv, 20, 25))
    # A backup's head between the recovery floor and the chain's last power-of-two step: the earliest
    # commit the device holds is the fork.
    srv_e = a.restore(25)
    srv_e.fill(2, 26, restored)
    case = fork_case("a restore at 25 with a recovery floor of 20: the earliest commit held, 21, listed last, is "
                     "the fork", a, p2_from + pull_steps(a, 4, 46), [1, 20], srv_e, 20, 22)
    assert case["expected"]["answer"] == "fork" and case["expected"]["fork"]["seq"] == 21
    cases.append(case)
    return cases


SUITES = (
    ("sync_stamp", sync_stamp_cases),
    ("seal", seal_cases),
    ("receipt_hash", receipt_hash_cases),
    ("backup_manifest", backup_manifest_cases),
    ("credential", credential_cases),
    ("absence", absence_cases),
    ("state_snapshot", state_snapshot_cases),
    ("recovery_fork", recovery_fork_cases),
)


def encode(suite, cases):
    return json.dumps({"suite": suite, "cases": cases}, indent=1, sort_keys=True, ensure_ascii=False) + "\n"


def main(argv):
    check = "--check" in argv
    args = [a for a in argv if a != "--check"]
    if len(args) != 1:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    stale = []
    for suite, build in SUITES:
        path = os.path.join(args[0], suite + ".json")
        text = encode(suite, build())
        if check:
            try:
                with open(path, encoding="utf-8") as f:
                    if f.read() != text:
                        stale.append(path)
            except OSError:
                stale.append(path)
        else:
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
    for path in stale:
        print("%s is not what gen_protocol2_vectors.py writes" % path, file=sys.stderr)
    return 1 if stale else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
