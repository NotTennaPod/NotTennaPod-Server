#!/usr/bin/env python3
"""Writes the `recovery_rules` vectors (docs/CONTRACT.md, contract-v2): recovery cases with a
replay base at F (PROTOCOL §17.13), backups and restores, the base's advances and the bodies
pruned at or before it, in contract/vectors/rules_recovery_floor_*.json.

Usage: python3 contract/reference/gen_floor_cases.py OUT_DIR
       python3 contract/reference/gen_floor_cases.py --check DIR   (the files equal what this writes)

Every case is checked here, and again by selftest_rules.py, against its twin: the same arrivals
without the advances and prunes (no base, every body kept) and without the upload entries the
floor guard refused. The two runs must agree on the records, resolutions, outcomes, decisions,
the archive (every fact's receipt position, outcome and superseded receipts; the decisions) and
the causal graph (order, edges and times, which decide every cut's coverage); the twin's records
must also equal its full replay from empty. `expected` holds the twin's results, with the
answers each upload entry got and the base after the last advance or restore.
"""

import copy
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import ntp_contract as c  # noqa: E402
import rules  # noqa: E402
import selftest_rules as st  # noqa: E402

ACC, NS, T0 = st.ACC, st.NS, st.T0
ALL = list(st.ALL)
NOFAV = ["history", "inbox", "queue", "statistics"]  # a device without the favorites capability
MIN = 60000


def _j(x):
    return json.loads(json.dumps(x))


class Srv(object):
    """One case: a server's life (its builder's engine) with the vector's control arrivals."""

    def __init__(self, label, prefix):
        self.b = st.B(label, prefix)
        self.b.vector_ok = False
        self.b.server_label = label
        self.prefix = prefix
        self.k = 0

    def op(self):
        self.k += 1
        return st.fixed_op(self.prefix, self.k)

    @property
    def eng(self):
        return self.b.engine

    def ctl(self, arrival):
        self.eng.accept(_j(arrival))
        self.b.arrivals.append(_j(arrival))

    def backup(self, name):
        self.ctl({"backup": name})

    def restore(self, name):
        self.ctl({"restore": name})

    def advance(self, rev, prune=False):
        self.ctl({"advance": {"floor": list(rev)}})
        if prune:
            self.prune()

    def prune(self):
        at = self.eng.base["at"]
        if at != (0, 0):
            self.ctl({"prune_bodies": {"through": list(at)}})

    def head(self):
        return (self.eng.epoch, self.eng.narrivals)

    def last(self):
        """The last commit (epoch, seq)."""
        return self.eng.commits[-1]

    def held(self, op, edges=False):
        """A device's copy of an archived fact with its receipt, as a recovery upload entry
        (`edges=None`: its edges resolved by the replay)."""
        e = self.eng.ar_facts[op]
        a = _j(e["arrival"])
        a["recovery"] = True
        a["receipt"] = dict(zip(("epoch", "seq", "index"), e["pos"]))
        o = e["outcome"] if e["outcome"] is not None else self.eng.outcomes.get(op)
        a["receipt"].update(o)
        if e.get("values"):
            a["receipt"]["values"] = _j(e["values"])
        if edges is None and o["outcome"] != "rejected":
            a["edges"] = None
        return a

    def held_decision(self, did):
        return {"decision": _j(self.eng.ar_dec[did]["obj"])}

    def upload(self, *entries):
        for a in entries:
            self.b.accept(_j(a))

    def end(self):
        self.b.wait(1000)
        self.b.accept({"recovery_end": True, "receive_time": self.b.now})

    def repush(self, op, caps, rt=None, discard=False):
        """The same fact pushed again live (after a restore that lost it), from a device with
        the given capabilities; with `discard`, under discard consent (PROTOCOL §17.7)."""
        src = [x for x in self.b.arrivals if isinstance(x.get("fact"), dict) and x["fact"]["op_id"] == op][0]
        a = {"fact": _j(src["fact"]), "capabilities": list(caps)}
        rt = self.b.now + 1000 if rt is None else rt
        frontier = set()
        for d in a["fact"]["dependencies"]:
            info = self.eng.facts.get(d)
            if info is not None and not info["admitted"]:
                frontier.update(info["frontier"])
            else:
                frontier.add(d)
        a["edges"] = sorted(frontier)
        a["receive_time"] = rt
        rejected = discard or ("favorites" not in caps and a["fact"]["type"] == "favorite.set")
        if discard:
            a["stale"] = "discard"
        a["normalized_time"] = rt if rejected else c.normalize_time(a["fact"]["client_time"], rt,
                                                                    [self.eng.node_time[x] for x in a["edges"]])
        self.b.accept(a)
        self.b.now = rt
        return op

    def case(self, name):
        return make_case(name, self.b.arrivals)


def _graph(eng):
    return {"order": list(eng.order), "edges": dict((k, sorted(v)) for k, v in eng.node_edges.items()),
            "time": dict(eng.node_time)}


def make_case(name, arrivals):
    """The case and its expected results: the twin's, with the main run's answers and base;
    the two runs must agree (see the module docstring)."""
    arrivals = _j(arrivals)
    main = rules.Engine(ACC, NS)
    refused = set()
    for i, a in enumerate(arrivals):
        n = len(main.answers)
        main.accept(_j(a))
        if any(x["answer"] == "before_floor" for x in main.answers[n:]):
            refused.add(i)
    m = main.result()
    m.update(main.floor_result())
    twin = rules.Engine(ACC, NS)
    twin.floor_off = True
    for i, a in enumerate(arrivals):
        if i not in refused:
            twin.accept(_j(a))
    t = twin.result()
    t.update(twin.floor_result())
    for part in ("records", "resolutions", "outcomes", "decisions", "sort_values", "archive"):
        if json.dumps(m.get(part), sort_keys=True) != json.dumps(t.get(part), sort_keys=True):
            raise AssertionError("%s: the run with its base and the twin differ in %s:\n  base: %s\n  twin: %s"
                                 % (name, part, json.dumps(m.get(part), sort_keys=True)[:2000],
                                    json.dumps(t.get(part), sort_keys=True)[:2000]))
    if _graph(main) != _graph(twin):
        raise AssertionError("%s: the run with its base and the twin differ in the causal graph" % name)
    full = copy.deepcopy(twin)
    full.dirty = True
    full._ensure()
    if full.records() != twin.records():
        raise AssertionError("%s: the twin differs from its full replay from empty" % name)
    exp = dict((k, t[k]) for k in ("resolutions", "outcomes", "records", "decisions", "sort_values", "archive") if k in t)
    exp["answers"] = m["answers"]
    if "base" in m:
        exp["base"] = m["base"]
    return {"name": name, "account_id": ACC, "namespace": NS, "arrivals": arrivals, "expected": exp}


# ---------------------------------------------------------------------------
# Shared setup
# ---------------------------------------------------------------------------


def podcast(s):
    """A subscribes to a feed; returns its episode references e1..e6."""
    sub = s.b.subscribe("A", st.U1, op=s.op())
    P, G = st.pg(sub)
    return [st.ref(P, G, "ep-%d" % i, "Episode %d" % i) for i in range(1, 7)]


# ---------------------------------------------------------------------------
# The vectors
# ---------------------------------------------------------------------------


def floor_guard_cases_abc():
    """FloorGuardCasesABC (PROTOCOL §17.13): guards (a), (b) and (c) each refuse with
    before_floor and their reason, and the account equals the twin without the refused entry;
    a rejected dependency of a waiting entry joined after F is joined, equal to the twin with it."""
    out = []
    for pruned in (False, True):
        tag = " (prefix bodies pruned)" if pruned else ""
        # (a) a lost receipt at or before F: the lost timeline's positions sort before the
        # restored timeline's commits.
        s = Srv("floor guard a", 0x5c2a0001)
        e = podcast(s)
        s.b.fav("A", e[0], True)
        s.backup("B0")
        s.b.wait(MIN)
        lost = s.b.mark_played("A", e[1])
        held = s.held(lost)
        s.restore("B0")
        s.b.wait(MIN)
        s.b.fav("B", e[2], True)
        s.advance(s.last(), pruned)
        s.upload(held)
        s.end()
        out.append(s.case("guard (a): a lost receipt at or before F is refused" + tag))
        # (b) a replacement of a receipt at or before F: the fact pushed again on the restored
        # timeline (a provisional receipt), then its original.
        s = Srv("floor guard b", 0x5c2b0001)
        e = podcast(s)
        s.backup("B0")
        s.b.wait(MIN)
        lost = s.b.mark_played("A", e[1])
        held = s.held(lost)
        s.restore("B0")
        s.b.wait(MIN)
        s.repush(lost, ALL)
        s.advance(s.last(), pruned)
        s.upload(held)
        s.end()
        out.append(s.case("guard (b): an original replacing a provisional receipt at or before F is refused" + tag))
        # (b) an admitted superseded receipt for a fact whose rejection is at or before F.
        s = Srv("floor guard b2", 0x5c2b0101)
        e = podcast(s)
        s.backup("B0")
        s.b.wait(MIN)
        x = s.b.fav("N", e[1], True, caps=NOFAV, reject=True)
        s.backup("B1")
        s.restore("B0")
        s.b.wait(MIN)
        s.repush(x, ALL)
        admitted = s.held(x)
        s.restore("B1")
        s.advance(s.last(), pruned)
        s.upload(admitted)
        s.end()
        out.append(s.case("guard (b): an admitted later receipt of a rejection at or before F is refused" + tag))
        # (c) a resolution ranking before a recorded subject read: a registration recovered at its
        # place before F whose provisional resolution lies after F, then a competitor between.
        out.append(prefix_read_case(pruned, tag))
        # A rejected dependency of a waiting entry, joined after F: the entry runs at its receipt.
        s, e, x = rs4_waiting("floor guard waiting dependency", 0x5c2d0001, pruned)
        s.backup("B3")
        s.b.wait(MIN)
        s.repush(x, NOFAV)
        rejection = s.held(x)
        s.restore("B3")
        s.upload(rejection)
        s.end()
        out.append(s.case("a waiting entry's rejected dependency joined after F runs it at its receipt" + tag))
        s, e, x = rs4_waiting("floor guard waiting held", 0x5c2d0101, pruned)
        derive_after(s, e[5])
        out.append(s.case("a waiting entry whose dependency is absent takes no effect through a derivation" + tag))
    return out


def rs4_waiting(label, prefix, pruned, advance=True, early=False):
    """A base whose waiting list holds Y, held back for its absent dependency X, and everything
    after it (PROTOCOL §6.11, §17.13). On a lost timeline N unfavourites an episode (X)
    and C, after it, favourites it (Y), then plays another episode in a session; C's library is
    copied to a new installation, which forks it and marks a third episode played. On a second
    lost timeline X and Y were pushed again from devices without the favorites capability and
    rejected. On the restored timeline Y's rejecting receipt is recovered and its earlier,
    original admitting receipt replaces it, the dependents join, and the archive lacks X: until
    X arrives Y takes no effect (the favourite) and is no node; the session, the fork and the
    played mark depend on it and are joined anyway at the end of the archive (position, played
    time, history, the fork's derived author). When X arrives they all run after it. Returns the case with F at the restored
    head (`advance`; with `early`, F before the lost timelines), its episodes and X."""
    s = Srv(label, prefix)
    e = podcast(s)
    if early:
        s.advance(s.last(), pruned)
    s.backup("B0")
    s.b.wait(MIN)
    x = s.b.fav("N", e[0], False, op=s.op())
    s.b.wait(MIN)
    y = s.b.fav("C", e[0], True, after=[x], op=s.op())
    sid = st.det_uuid(label + " session")
    s.b.wait(MIN)
    z1 = s.b.start("C", e[1], sid, 0, duration=st.D, op=s.op())
    s.b.wait(10 * MIN)
    z2 = s.b.end("C", e[1], sid, 1, 10 * MIN, 10 * MIN, op=s.op())
    s.b.wait(MIN)
    k = s.b.fork("F", "C", z2, op=s.op())
    s.b.wait(MIN)
    w = s.b.mark_played("F", e[2], op=s.op())
    originals = [s.held(o, edges=None) for o in (y, z1, z2, k, w)]
    s.restore("B0")
    s.b.wait(MIN)
    s.repush(x, NOFAV)
    s.repush(y, NOFAV)
    rejected = s.held(y)
    s.restore("B0")
    s.b.wait(MIN)
    s.b.fav("B", e[3], True)
    f = s.last()
    s.upload(rejected, *originals)
    s.end()
    if advance:
        s.advance(f, pruned)
    return s, e, x


def prefix_read_case(pruned, tag, competitor=True):
    s = Srv("prefix read", 0x5c2c0001)
    e = podcast(s)
    s.backup("B0")
    s.b.wait(MIN)
    reg = s.b.subscribe("D", st.U2, op=s.op())
    held_reg = s.held(reg)
    s.restore("B0")
    for i in range(3):
        s.b.wait(MIN)
        s.b.fav("B", e[i], True)
    f = s.last()
    s.upload(held_reg)
    s.end()  # the registration's provisional resolution, after F
    s.advance(f, pruned)
    if competitor:
        P2 = c.podcast_id(NS, reg)
        dec = {"decision_id": st.det_uuid("prefix read competitor"), "decision_type": "podcast.resolution",
               "decision_version": 1, "dependencies": [reg], "normalized_time": s.eng.node_time[reg],
               "epoch": f[0], "seq": f[1] + 1, "index": 0, "subject": reg, "inputs": {},
               "result": {"podcast_id": P2, "generation_id": c.generation_id(NS, P2, s.op()), "mode": "created"}}
        s.upload({"decision": dec})
        s.end()
    return s.case("guard (c): a resolution ranking before the one a registration before F read is refused" + tag)


PRUNE = ((False, ""), (True, " (prefix bodies pruned)"))


def b0_b1(label, prefix, pruned, second=False):
    """PROTOCOL §17.14's B0/B1 schedule: F at (1, 2); B0 before X; X rejected at (1, 3) (its
    device lacked the favorites capability); B1 with that rejection. B0 restored: X pushed again
    and admitted, Y depending on X admitted, both on a surviving phone. B1 restored. With
    `second`, B0 restored once more and X admitted there too, with an earlier normalized time
    (X's client time is ahead of every receive time, so each acceptance clamps it)."""
    s = Srv(label, prefix)
    e = podcast(s)
    s.b.wait(MIN)
    s.b.fav("A", e[0], True)
    s.advance(s.last(), pruned)
    s.backup("B0")
    s.b.wait(MIN)
    x = s.b.fav("N", e[1], True, caps=NOFAV, reject=True, op=s.op(), t=s.b.now + 100 * MIN)
    s.backup("B1")
    s.restore("B0")
    s.b.wait(10 * MIN)
    s.repush(x, ALL)
    s.b.wait(MIN)
    y = s.b.fav("B", e[2], True, after=[x], op=s.op())
    held_x, held_y = s.held(x), s.held(y, edges=None)
    extra = None
    if second:
        s.restore("B0")
        s.repush(x, ALL, rt=held_x["receive_time"] - 5 * MIN)
        extra = s.held(x)
    s.restore("B1")
    return s, e, x, y, held_x, held_y, extra


def recovery_b0_b1_both_orders():
    """RecoveryB0B1BothOrders: X's admitted receipt from the B0 timeline and its dependent Y, in
    both upload orders (Y first in its own request too), and another, earlier admitting receipt
    arriving later; X's rejection is after F, so its receipt joins and X becomes a node without
    effects exactly as in the twin. With F advanced to X's rejection, guard (b) refuses the
    receipt and Y runs after the rejection, as in the twin without it."""
    out = []
    for pruned, tag in PRUNE:
        s, e, x, y, hx, hy, _ = b0_b1("b0b1 xy", 0x5c010001, pruned)
        s.upload(hx, hy)
        s.end()
        out.append(s.case("X's admitted receipt, then its dependent Y" + tag))
        s, e, x, y, hx, hy, _ = b0_b1("b0b1 yx", 0x5c010101, pruned)
        s.upload(hy)
        s.end()
        s.upload(hx)
        s.end()
        out.append(s.case("Y first (it waits for X), X's receipt in a later request" + tag))
        s, e, x, y, hx, hy, _ = b0_b1("b0b1 yx one", 0x5c010201, pruned)
        s.upload(hy, hx)
        s.end()
        out.append(s.case("Y, then X's receipt, in one request" + tag))
        for later in (True, False):
            s, e, x, y, hx, hy, extra = b0_b1("b0b1 second %s" % later, 0x5c010301 + later, pruned, second=True)
            if later:
                s.upload(hx, hy)
                s.end()
                s.upload(extra)
            else:
                s.upload(extra, hy)
                s.end()
                s.upload(hx)
            s.end()
            out.append(s.case("another admitting receipt with an earlier normalized time, uploaded %s" %
                              ("later" if later else "first") + tag))
        for order in (("a", "b", "r"), ("a", "r", "b")):
            out.append(rejection_last(pruned, tag, order))
        s, e, x, y, hx, hy, _ = b0_b1("b0b1 guard", 0x5c010401, pruned)
        s.advance(s.eng.commits[-1], pruned)
        s.upload(hx, hy)
        s.end()
        out.append(s.case("F advanced past X's rejection: X's receipt is refused, Y runs after the rejection" + tag))
    return out


def rejection_last(pruned, tag, order):
    """X's original rejection on the B1 timeline and two admitting receipts from two later lost
    timelines restored from B0, the later-epoch one with the earlier normalized time: X is a
    node without effects at the earliest normalized time of its admitting receipts in each
    upload order (PROTOCOL §6.11), which a later session depending on X, with a slow clock,
    takes (its history and last-played times)."""
    s = Srv("b0b1 rejection last %s" % "".join(order), 0x5c010501 + 2 * ("".join(order) == "arb"))
    e = podcast(s)
    s.b.wait(MIN)
    s.b.fav("A", e[0], True)
    s.advance(s.last(), pruned)
    s.backup("B0")
    s.b.wait(MIN)
    x = s.b.fav("N", e[1], True, caps=NOFAV, reject=True, op=s.op(), t=s.b.now + 100 * MIN)
    held = {"r": s.held(x)}
    s.restore("B0")
    s.b.wait(10 * MIN)
    s.repush(x, ALL)
    held["b"] = s.held(x)
    s.restore("B0")
    s.repush(x, ALL, rt=held["b"]["receive_time"] - 5 * MIN)
    held["a"] = s.held(x)
    s.restore("B0")
    s.b.wait(MIN)
    s.b.fav("B", e[3], True)
    s.upload(*[held[k] for k in order])
    s.end()
    s.b.wait(20 * MIN)
    sid = st.det_uuid("rejection last %s session" % "".join(order))
    s.b.start("S", e[2], sid, 0, duration=st.D, after=[x], t=T0, op=s.op())
    s.b.end("S", e[2], sid, 1, 10 * MIN, 10 * MIN, t=T0 + 1000, op=s.op())
    return s.case("X's two admitting receipts uploaded %s its original rejection, a session after X" % (
        "before" if order[-1] == "r" else "around") + tag)


def recovery_b0_b1_competing_decisions():
    """RecoveryB0B1CompetingDecisions: the B0/B1 schedule with competing decisions from the two
    lost timelines: server fetches of one podcast admitting the same new episode on each
    (competing catalog.refresh parts and discovery.admission, the earlier rank effective), and
    a redirect on each landing on the same other podcast's feed, merging it into a different
    podcast on each (competing podcast.merge of one source): the recovery unifies the targets
    with a podcast.merge of cause "recovered". B1 restored with the B0 timeline uploaded, and
    the B0 timeline's last state restored with the B1 timeline uploaded. With both redirects
    landing on the same podcast, the later timeline's fetch of the merged-away podcast is
    replayed after the earlier-ranked merge: its item's record is the surviving episode's, and
    the merged-away episode keeps only its identity (PROTOCOL §6.11, §7.7). Without a replay
    base too."""
    out = []
    for base, pruned, tag in ((False, False, " (no replay base)"),) + tuple((True,) + x for x in PRUNE):
        for final, other in (("B1", st.U2), ("B2", st.U2), ("B1", st.U1), ("B2", st.U1)):
            s = Srv("b0b1 competing %s %s" % (final, other), 0x5c020001 + (final == "B2") + 2 * (other == st.U1))
            e = podcast(s)
            P1 = e[0]["podcast_id"]
            s.b.wait(MIN)
            s.b.subscribe("B", st.U2, op=s.op())
            s.b.wait(MIN)
            P3 = st.pg(s.b.subscribe("C", st.U3, op=s.op()))[0]
            s.b.wait(MIN)
            s.b.fetch(P1, [(st.gocc("x"), st.ofields("X", T0, "https://cdn.example.org/x.mp3"))])
            if base:
                s.advance(s.last(), pruned)
            b0 = s.last()
            s.backup("B0")
            items = [(st.gocc("x"), st.ofields("X", T0, "https://cdn.example.org/x.mp3")),
                     (st.gocc("y"), st.ofields("Y", T0 + 1000, "https://cdn.example.org/y.mp3"))]
            s.b.wait(MIN)
            x = s.b.fav("N", e[1], True, caps=NOFAV, reject=True, op=s.op())
            s.b.wait(MIN)
            s.b.fetch(P1, items)
            s.b.wait(MIN)
            s.b.fetch(P3, [(st.gocc("z"), st.ofields("Z", T0, "https://cdn.example.org/z.mp3"))], redirects=[(301, st.U1)])
            lost1 = commits_after(s, b0)
            s.backup("B1")
            s.restore("B0")
            s.b.wait(10 * MIN)
            s.repush(x, ALL)
            s.b.wait(MIN)
            s.b.fav("B", e[2], True, after=[x], op=s.op())
            s.b.wait(MIN)
            s.b.fetch(P1, items)
            s.b.wait(MIN)
            s.b.fetch(P3, [(st.gocc("z"), st.ofields("Z", T0, "https://cdn.example.org/z.mp3"))], redirects=[(301, other)])
            lost2 = commits_after(s, b0)
            s.backup("B2")
            s.restore(final)
            s.upload(*(lost2 if final == "B1" else lost1))
            s.end()
            out.append(s.case("competing refreshes, admissions and podcast merges%s: %s restored, the other timeline "
                              "uploaded" % ("" if other == st.U2 else " of one target",
                                            "B1" if final == "B1" else "the B0 timeline's last state") + tag))
    return out


def commits_after(s, rev):
    """What a device that pulled every commit after rev holds: the archive's facts with their
    receipts and its decisions, in position order, as upload entries."""
    out = []
    eng = s.eng
    items = []
    for op, e in eng.ar_facts.items():
        if tuple(e["pos"][:2]) > tuple(rev):
            items.append((e["pos"] + (op.encode(),), s.held(op, edges=None)))
    for k, e in eng.ar_dec.items():
        if e["id"] is not None and tuple(e["pos"][:2]) > tuple(rev):
            items.append((e["pos"] + (k.encode(),), s.held_decision(k)))
    for _, a in sorted(items, key=lambda x: x[0]):
        out.append(a)
    return out


def upload_commits(s, entries, skip=()):
    ids = set(_eid(x) for x in skip)
    for a in entries:
        if _eid(a) not in ids:
            s.upload(a)


def _eid(a):
    return a["fact"]["op_id"] if "fact" in a else a["decision"]["decision_id"]


def recovery_two_restores_no_push():
    """RecoveryTwoRestoresNoPush: two restores in a row, nothing pushed between them (B1, then
    B0; and B0 twice); the lost entries then rejoin after F, equal to the twin."""
    out = []
    for pruned, tag in PRUNE:
        for first in ("B1", "B0"):
            s = Srv("two restores", 0x5c030001 + (first == "B0"))
            e = podcast(s)
            s.b.wait(MIN)
            s.b.fav("A", e[0], True)
            s.advance(s.last(), pruned)
            s.backup("B0")
            s.b.wait(MIN)
            m = s.b.mark_played("A", e[1])
            s.backup("B1")
            s.b.wait(MIN)
            f = s.b.fav("B", e[2], True)
            held = [s.held(m), s.held(f)]
            s.restore(first)
            s.restore("B0")
            s.upload(*held)
            s.end()
            out.append(s.case("%s restored, then B0, with no push between" % first + tag))
    return out


def recovery_backup_during_open_recovery():
    """RecoveryBackupDuringOpenRecovery: a backup taken while a recovery is open (some lost
    entries joined, others not yet), restored after that recovery finished and F moved on; the
    devices upload what they hold again, equal to the twin."""
    out = []
    for pruned, tag in PRUNE:
        s = Srv("backup during open recovery", 0x5c040001)
        e = podcast(s)
        s.b.wait(MIN)
        s.b.fav("A", e[0], True)
        s.advance(s.last(), pruned)
        s.backup("B0")
        s.b.wait(MIN)
        l1 = s.b.mark_played("A", e[1])
        s.b.wait(MIN)
        l2 = s.b.fav("B", e[2], True)
        held1 = [s.held(l1), s.held(l2)]
        s.restore("B0")
        s.b.wait(MIN)
        s.b.fav("C", e[3], True)
        s.upload(held1[0])
        s.end()
        s.backup("B2")
        s.upload(held1[1])
        s.end()
        s.advance(s.last(), pruned)
        s.b.wait(MIN)
        l3 = s.b.fav("C", e[4], True)
        held2 = commits_after(s, s.eng.base["at"])
        s.restore("B2")
        s.upload(*held1)
        s.upload(*[a for a in held2 if _eid(a) == l3])
        s.end()
        out.append(s.case("a backup taken during an open recovery, restored after it finished" + tag))
    return out


def base_waiting_carried_across_advance():
    """BaseWaitingCarriedAcrossAdvance: a waiting entry (Y, waiting for its absent dependency X)
    stays in the base across an advance that does not release it, and across a backup and its
    restore; X's push then runs it at X's receipt, equal to the twin."""
    out = []
    for pruned, tag in PRUNE:
        for restore in (False, True):
            for push in (True, False):
                s, e, x = rs4_waiting("waiting carried %s %s" % (restore, push), 0x5c050001 + restore + 2 * push, pruned)
                s.b.wait(MIN)
                s.b.fav("B", e[4], True)
                s.advance(s.last(), pruned)
                if restore:
                    s.backup("B3")
                    s.b.wait(MIN)
                    s.b.fav("B", e[5], True)
                    s.restore("B3")
                if push:
                    s.b.wait(MIN)
                    s.repush(x, NOFAV)
                else:
                    derive_after(s, e[5], "BW")
                out.append(s.case("a waiting entry carried across an advance%s, then %s" % (
                    " and a restore" if restore else "",
                    "its dependency's push" if push else "a derivation without its dependency") + tag))
    return out


def advance_then_recovery():
    """AdvanceThenRecovery: the base advanced, then a recovery of entries after F: after an
    advance on the restored server, and after a restore of a backup that carries its base."""
    out = []
    for pruned, tag in PRUNE:
        for where in ("restored server", "backup"):
            s = Srv("advance then recovery", 0x5c060001 + (where == "backup"))
            e = podcast(s)
            s.b.wait(MIN)
            s.b.fav("A", e[0], True)
            if where == "backup":
                s.advance(s.last(), pruned)
            s.backup("B0")
            s.b.wait(MIN)
            m = s.b.mark_played("A", e[1])
            s.b.wait(MIN)
            reg = s.b.subscribe("D", st.U2, op=s.op())
            held = [s.held(m), s.held(reg)]
            s.restore("B0")
            s.b.wait(MIN)
            s.b.fav("B", e[2], True)
            if where == "restored server":
                s.advance(s.eng.commits[1], pruned)
            s.upload(*held)
            s.end()
            out.append(s.case("an advance, then a recovery, on the %s" % where + tag))
    return out


def prefix_uses_suffix(label, prefix, pruned, prev_only=False, r_caps=NOFAV, frontier=False):
    """W (C's favorite after A's R) is lost from the first timeline and recovered at (1, 4);
    the server holds R only as a later receipt: B0 at (1, 2), B2 at (2, 3) on B0's restore, R
    admitted on B2's first restore (lost: its receipt is held), R pushed again on B2's second
    restore and rejected (or with `r_caps`, admitted). F = (2, 3): W waits for R, which lies
    after F. With `prev_only`, W is A's next fact naming R only as its previous_op_id. With
    `frontier`, R depends on Q, admitted on the lost timeline and rejected on the restored one,
    so R's two rejections carry different frontiers."""
    s = Srv(label, prefix)
    e = podcast(s)
    s.b.wait(MIN)
    s.b.fav("B", e[5], True)
    s.backup("B0")
    s.b.wait(MIN)
    q = s.b.fav("Q", e[3], True, op=s.op()) if frontier else None
    s.b.wait(MIN)
    r = s.b.fav("A", e[0], True, op=s.op(), after=[q] if q else ())
    s.b.wait(MIN)
    if prev_only:
        w = s.b.fav("A", e[0], False, op=s.op(), chain=False)
    else:
        w = s.b.fav("C", e[0], False, after=[r], op=s.op())
    held_w = s.held(w, edges=None)
    s.restore("B0")
    s.b.wait(MIN)
    s.b.fav("D", e[2], True)
    s.backup("B2")
    s.restore("B2")
    if frontier:
        s.repush(q, ALL)
        s.repush(r, NOFAV)
        held_q = s.held(q)
    else:
        s.repush(r, ALL)
        held_q = None
    held_r = s.held(r)
    s.restore("B2")
    if frontier:
        s.repush(q, NOFAV)
    s.repush(r, r_caps)
    s.b.wait(MIN)
    s.b.fav("D", e[3], True)
    s.upload(held_w)
    s.end()
    s.advance((2, 3), pruned)
    return s, e, r, held_r, held_q


def prefix_uses_suffix_rejection_then_admission():
    """PrefixUsesSuffixRejectionThenAdmission: W, before F, waits for R's rejection after F; R's
    admitted receipt from a lost timeline (earlier than the rejection, after F) replaces it and
    W runs after it, equal to the twin. The same receipt with F advanced past R's rejection is
    refused by the guard."""
    out = []
    for pruned, tag in PRUNE:
        s, e, r, held_r, _ = prefix_uses_suffix("suffix admission", 0x5c070001, pruned)
        s.upload(held_r)
        s.end()
        out.append(s.case("a waiting prefix entry's dependency: its rejection replaced by an earlier admission" + tag))
        s, e, r, held_r, _ = prefix_uses_suffix("suffix admission guard", 0x5c070101, pruned)
        s.advance(s.eng.commits[3], pruned)
        s.upload(held_r)
        s.end()
        out.append(s.case("the same with R's rejection at or before F: refused" + tag))
    return out


def prefix_uses_suffix_rejection_frontier_replacement():
    """PrefixUsesSuffixRejectionFrontierReplacement: W, before F, waits for R's rejection after
    F, whose frontier is empty (R's dependency Q was rejected too); R's earlier rejection from a
    lost timeline, with frontier [Q] (Q admitted there), replaces it once Q's admitted receipt
    has replaced Q's rejection: W runs after R with R's new frontier, equal to the twin. With F
    past R's rejection the same receipts are refused."""
    out = []
    for pruned, tag in PRUNE:
        s, e, r, held_r, held_q = prefix_uses_suffix("suffix frontier", 0x5c080001, pruned, frontier=True)
        s.upload(held_q, held_r)
        s.end()
        out.append(s.case("a waiting prefix entry's dependency: its rejection replaced by one with another frontier" + tag))
        s, e, r, held_r, held_q = prefix_uses_suffix("suffix frontier guard", 0x5c080101, pruned, frontier=True)
        s.advance(s.eng.commits[4], pruned)
        s.upload(held_q, held_r)
        s.end()
        out.append(s.case("the same with R's rejection at or before F: refused" + tag))
    return out


def prefix_uses_suffix_provisional_promotion():
    """PrefixUsesSuffixProvisionalPromotion: W, before F, waits for R's rejection after F; an
    admitted receipt of R later than the rejection (from a lost timeline restored from B2 after
    it) is kept as superseded and R becomes a node without effects: W runs after it, equal to
    the twin. With F past R's rejection the receipt is refused."""
    out = []
    for pruned, tag in PRUNE:
        for guard in (False, True):
            s, e, r, _, _ = prefix_uses_suffix("suffix promotion %s" % guard, 0x5c090001 + guard, pruned)
            if guard:
                s.advance(s.eng.commits[3], pruned)
            s.backup("B4")
            s.restore("B2")
            s.repush(r, ALL)
            held = s.held(r)
            s.restore("B4")
            s.upload(held)
            s.end()
            out.append(s.case(("the same with R's rejection at or before F: refused" if guard else
                               "a waiting prefix entry's dependency: a later admitting receipt kept") + tag))
    return out


def derive_after(s, ref, name="BD"):
    """A lost change after F rejoins (a backup, the change, its restore, the upload): the
    account derives from its base."""
    s.backup(name)
    s.b.wait(MIN)
    lost = s.b.fav("Z", ref, True)
    held = s.held(lost)
    s.restore(name)
    s.upload(held)
    s.end()


def registration_lost(label, prefix, pruned, live=3):
    """A registration lost after B0 and recovered without its resolution: its provisional
    resolution and alias are made at the request's end, after `live` commits of the restored
    timeline. Returns the case (base not advanced), the registration and the commits."""
    s = Srv(label, prefix)
    e = podcast(s)
    s.backup("B0")
    s.b.wait(MIN)
    reg = s.b.subscribe("D", st.U2, op=s.op())
    held = s.held(reg)
    s.restore("B0")
    for i in range(live):
        s.b.wait(MIN)
        s.b.fav("B", e[i], True)
    s.upload(held)
    return s, e, reg


def competitor(s, reg, rev, label):
    P2 = c.podcast_id(NS, reg)
    return {"decision": {"decision_id": st.det_uuid(label), "decision_type": "podcast.resolution",
                         "decision_version": 1, "dependencies": [reg], "normalized_time": s.eng.node_time[reg],
                         "epoch": rev[0], "seq": rev[1], "index": 0, "subject": reg, "inputs": {},
                         "result": {"podcast_id": P2, "generation_id": c.generation_id(NS, P2, s.op()), "mode": "created"}}}


def prefix_consumes_future_resolution():
    """PrefixConsumesFutureResolution: a registration before F whose provisional resolution and
    alias lie after F reads them (recorded subject reads) and makes them effective (consumed
    marks, carried through a later advance that stays before them); a competing resolution of
    an earlier rank, still after F, is refused by guard (c). A registration that ran without a
    resolution (`none`) holds F before its commit, so its first resolution, made at the
    request's end, is joined after F, equal to the twin."""
    out = []
    for pruned, tag in PRUNE:
        s, e, reg = registration_lost("consumes", 0x5c0a0001, pruned)
        s.end()
        s.advance(s.eng.commits[2], pruned)
        s.upload(competitor(s, reg, (s.eng.epoch, s.eng.commits[3][1]), "consumes competitor"))
        s.end()
        out.append(s.case("an earlier-ranked competitor of a provisional resolution after F is refused" + tag))
        s, e, reg = registration_lost("consumes carried", 0x5c0a0101, pruned)
        s.end()
        s.advance(s.eng.commits[1], pruned)
        s.advance(s.eng.commits[2], pruned)
        s.backup("B2")
        s.b.wait(MIN)
        lost = s.b.fav("B", e[4], True)
        held = s.held(lost)
        s.restore("B2")
        s.upload(held)
        s.end()
        out.append(s.case("the consumed marks carried through an advance before them" + tag))
        s, e, reg = registration_lost("none", 0x5c0a0201, pruned)
        s.advance(s.last(), pruned)
        s.end()
        out.append(s.case("a registration that ran without a resolution holds F before it" + tag))
    return out


def read_set_carried_across_advance():
    """ReadSetCarriedAcrossAdvance: a subject read is kept while its target is after F_new (the
    same competitor refused with prefix_read), and dropped once F_new passes it, after which
    guard (a) refuses a competitor ranked at or before F."""
    out = []
    for pruned, tag in PRUNE:
        for step in range(3):
            s, e, reg = registration_lost("read set %d" % step, 0x5c0b0001 + step, pruned, live=4)
            s.end()  # the provisional resolution at (2, 7)
            s.advance(s.eng.commits[2], pruned)
            if step >= 1:
                s.advance(s.eng.commits[4], pruned)
            if step >= 2:
                s.advance(s.eng.commits[6], pruned)
            s.upload(competitor(s, reg, s.eng.commits[4], "read set competitor"))
            s.end()
            derive_after(s, e[5])
            out.append(s.case(("the read kept while its target is after F: refused (prefix_read)",
                               "F moved before the target: the read kept, the competitor at F refused (floor)",
                               "F moved past the target: the read dropped, the competitor refused (floor)")[step] + tag))
    return out


def guard_silent_inside_guarantee():
    """GuardSilentInsideGuarantee: a restore of a backup whose head is at or after F refuses
    nothing: every lost entry (facts of several devices, a registration recovered without its
    resolution, an applied commit's decisions) rejoins at its place, equal to the twin."""
    out = []
    for pruned, tag in PRUNE:
        for order in ("in order", "reversed"):
            s = Srv("guard silent", 0x5c0c0001 + (order == "reversed"))
            e = podcast(s)
            s.b.wait(MIN)
            s.b.fav("A", e[0], True)
            s.advance(s.last(), pruned)
            s.b.wait(MIN)
            s.b.mark_played("B", e[1])
            s.backup("B0")
            lost = []
            s.b.wait(MIN)
            lost.append(s.b.fav("A", e[2], True))
            s.b.wait(MIN)
            lost.append(s.b.subscribe("D", st.U2, op=s.op()))
            s.b.wait(MIN)
            lost.append(s.b.fav("C", e[0], False))
            held = [s.held(x) for x in lost]
            s.restore("B0")
            s.b.wait(MIN)
            s.b.fav("B", e[3], True)
            for h in (held if order == "in order" else list(reversed(held))):
                s.upload(h)
                s.end()
            out.append(s.case("a restore inside the guarantee: nothing refused, uploads %s" % order + tag))
    return out


def base_waiting_absent_dependency_admitted():
    """BaseWaitingAbsentDependencyAdmitted: a waiting entry's absent dependency arriving after F,
    admitted and rejected, live and uploaded from a later lost timeline: each joined, and the
    entry runs at its receipt, equal to the twin."""
    out = []
    for pruned, tag in PRUNE:
        s, e, x = rs4_waiting("absent dependency held", 0x5c0d0201, pruned)
        derive_after(s, e[5])
        out.append(s.case("the dependency still absent: a derivation leaves the entry held back" + tag))
        for caps, how in ((ALL, "admitted"), (NOFAV, "rejected")):
            s, e, x = rs4_waiting("absent dependency %s live" % how, 0x5c0d0001 + (caps is ALL), pruned)
            s.b.wait(MIN)
            s.repush(x, caps)
            out.append(s.case("the absent dependency pushed live, %s" % how + tag))
            s, e, x = rs4_waiting("absent dependency %s upload" % how, 0x5c0d0101 + (caps is ALL), pruned)
            s.backup("B3")
            s.b.wait(MIN)
            s.repush(x, caps)
            held = s.held(x)
            s.restore("B3")
            s.upload(held)
            s.end()
            out.append(s.case("the absent dependency uploaded from a later lost timeline, %s" % how + tag))
    return out


def base_waiting_dependency_rejected_live():
    """BaseWaitingDependencyRejectedLive: a live push archives a fact a waiting entry depends on,
    rejected (no capability) and discarded (Use the server's library), before and after the
    advance that carries the waiting entry: the entry and what depends on it (a session, a
    forked library's derived author and its played mark) take effect at the rejection's
    receipt in the continued base and in the twin; before the push the entry is held back."""
    out = []
    for pruned, tag in PRUNE:
        s, e, x = rs4_waiting("rejected live held", 0x5c0e0101, pruned)
        s.b.wait(MIN)
        s.b.fav("B", e[4], True)
        out.append(s.case("before the dependency's push: the entry held back" + tag))
        for discard in (False, True):
            for first in ("advance", "push"):
                s, e, x = rs4_waiting("rejected live %s %s" % (discard, first),
                                      0x5c0e0001 + 2 * discard + (first == "push"), pruned, advance=first == "advance")
                s.b.wait(MIN)
                if discard:
                    a = s.repush(x, ALL, discard=True)
                else:
                    s.repush(x, NOFAV)
                if first == "push":
                    s.advance(s.last(), pruned)
                    s.b.wait(MIN)
                    s.b.fav("B", e[4], True)
                out.append(s.case("the dependency %s live, %s" % ("discarded" if discard else "rejected",
                                                                  "after the advance" if first == "advance"
                                                                  else "before an advance past it") + tag))
    return out


def derivation_forced_compacted_body_read():
    """DerivationForcedCompactedBodyRead: every vector here prunes the prefix bodies, so a
    derivation that read one would fail it. This file holds the cases whose derivations come
    closest: a waiting entry from before F (its body kept) and a registration before F (kept
    for life) run after F, over pruned neighbours."""
    out = []
    s, e, x = rs4_waiting("forced read", 0x5c0f0001, True)
    s.b.wait(MIN)
    s.repush(x, ALL)
    out.append(s.case("a waiting entry before F runs after F over pruned bodies"))
    s, e, x = rs4_waiting("forced read held", 0x5c0f0201, True)
    derive_after(s, e[5])
    out.append(s.case("a waiting entry before F stays held back through a derivation over pruned bodies"))
    s, e, reg = registration_lost("forced read registration", 0x5c0f0101, True)
    s.end()
    s.advance(s.eng.commits[2], True)
    s.b.wait(MIN)
    s.b.fav("B", e[4], True)
    s.upload(competitor(s, reg, s.eng.commits[3], "forced read competitor"))
    s.end()
    out.append(s.case("a registration before F reads its resolution after F over pruned bodies"))
    return out


def readiness_previous_op_id_not_in_dependencies():
    """ReadinessPreviousOpIdNotInDependencies: W, before F, names R only as its previous_op_id
    (its dependencies omit it); R's receipt is after F, admitted and rejected: W waits for it in
    the continued base and in the twin."""
    out = []
    for pruned, tag in PRUNE:
        for caps, how in ((ALL, "admitted"), (NOFAV, "rejected")):
            s, e, r, held_r, _ = prefix_uses_suffix("previous only %s" % how, 0x5c100001 + (caps is ALL), pruned,
                                                     prev_only=True, r_caps=caps)
            s.b.wait(MIN)
            s.b.fav("D", e[4], True)
            derive_after(s, e[1])
            out.append(s.case("a fact naming its predecessor only as previous_op_id waits for it, %s" % how + tag))
    return out


def suffix_fetch_evidence():
    """A server fetch after F whose catalog.refresh part carries `evidence` (a repeated item with
    another enclosure: an occurrence no written record carries, PROTOCOL §9.7), replayed by a
    derivation from the base: live on the restored server, and recovered from a lost timeline.
    A later fetch lists that enclosure under another GUID, so the podcast's identity_rules
    record disputes it only if the derivation recorded the evidence."""
    out = []
    for pruned, tag in PRUNE:
        for lost in (False, True):
            s = Srv("suffix evidence %s" % lost, 0x5c110001 + lost)
            e = podcast(s)
            P = e[0]["podcast_id"]
            s.b.wait(MIN)
            s.b.fetch(P, [(st.gocc("one"), st.ofields("One", T0, "https://cdn.example.org/1.mp3"))])
            s.advance(s.last(), pruned)
            s.backup("B0")
            s.b.wait(MIN)
            s.b.fetch(P, [(st.gocc("one"), st.ofields("One", T0, "https://cdn.example.org/1.mp3")),
                          (st.gocc("one"), st.ofields("One", T0, "https://cdn.example.org/1b.mp3"))])
            if not lost:
                s.backup("B1")
            s.b.wait(MIN)
            m = s.b.mark_played("A", e[1])
            held = commits_after(s, s.eng.base["at"]) if lost else [s.held(m)]
            s.restore("B0" if lost else "B1")
            s.upload(*held)
            s.end()
            s.b.wait(MIN)
            s.b.fetch(P, [(st.gocc("one"), st.ofields("One", T0, "https://cdn.example.org/1.mp3")),
                          (st.gocc("two"), st.ofields("Two", T0 + MIN, "https://cdn.example.org/1b.mp3"))])
            out.append(s.case("a fetch after F with listed evidence, %s" % ("recovered" if lost else "live") + tag))
    return out


def promoted_fact_dependency_later():
    """PROTOCOL §6.11: an earlier original receipt admitting a fact Y whose archived receipt
    rejects it replaces that receipt while Y's dependency X is missing; Y is held back (no
    effect, no node; what depends on it is joined anyway) until X arrives by a live push, whose
    commit derives the account again, and Y then takes effect with its records; with Y before F (a waiting entry of the base)
    and with Y after F."""
    out = []
    for pruned, tag in PRUNE:
        for where in ("before F", "after F"):
            for push in (False, True):
                s, e, x = rs4_waiting("promoted %s %s" % (where, push), 0x5c120001 + (where == "after F") + 2 * push,
                                      pruned, advance=where == "before F", early=where == "after F")
                if push:
                    s.b.wait(MIN)
                    s.repush(x, ALL)
                out.append(s.case("an original admitting receipt replacing a rejection %s, %s" % (
                    where, "then its dependency pushed live" if push else "held back without its dependency") + tag))
    return out


def admission_of_pruned_proposal():
    """A recovered discovery.admission ranked after F that names a device proposal at or before
    F: its join checks the proposal's type and author from the archive, never its body, which
    the pruned prefix lacks. The proposal was admitted on the timeline B1 holds, and pushed
    again on a lost timeline restored from B0, before it, where the server admitted it again
    (a competing admission of a later rank, not effective)."""
    out = []
    for pruned, tag in PRUNE:
        s = Srv("pruned proposal", 0x5c130001)
        e = podcast(s)
        sub = [op for op, f in s.eng.ar_facts.items() if f["type"] == "podcast.subscribe"][0]
        s.backup("B0")
        s.b.wait(MIN)
        n = len(s.b.arrivals)
        prop = s.b.discover("D", e[0], after=[sub])
        obs = [a["fact"]["op_id"] for a in s.b.arrivals[n:] if "fact" in a and a["fact"]["op_id"] != prop]
        s.backup("B1")
        s.restore("B0")
        s.b.wait(MIN)
        s.b.fav("B", e[1], True)
        for op in obs + [prop]:
            s.repush(op, ALL)
        again = [k for k, d in s.eng.ar_dec.items()
                 if d["id"] is not None and d["type"] == rules.ADMISSION and d["pos"][0] == s.eng.epoch]
        held = s.held_decision(again[0])
        s.restore("B1")
        s.advance(s.last(), pruned)
        s.upload(held)
        s.end()
        out.append(s.case("a competing admission after F of a proposal at or before F" + tag))
    return out


VECTORS = [
    ("b0_b1_both_orders", recovery_b0_b1_both_orders),
    ("two_restores_no_push", recovery_two_restores_no_push),
    ("backup_during_open_recovery", recovery_backup_during_open_recovery),
    ("floor_guard_cases_abc", floor_guard_cases_abc),
    ("base_waiting_carried_across_advance", base_waiting_carried_across_advance),
    ("advance_then_recovery", advance_then_recovery),
    ("prefix_uses_suffix_rejection_then_admission", prefix_uses_suffix_rejection_then_admission),
    ("prefix_uses_suffix_rejection_frontier_replacement", prefix_uses_suffix_rejection_frontier_replacement),
    ("prefix_uses_suffix_provisional_promotion", prefix_uses_suffix_provisional_promotion),
    ("prefix_consumes_future_resolution", prefix_consumes_future_resolution),
    ("read_set_carried_across_advance", read_set_carried_across_advance),
    ("guard_silent_inside_guarantee", guard_silent_inside_guarantee),
    ("base_waiting_absent_dependency_admitted", base_waiting_absent_dependency_admitted),
    ("base_waiting_dependency_rejected_live", base_waiting_dependency_rejected_live),
    ("derivation_forced_compacted_body_read", derivation_forced_compacted_body_read),
    ("readiness_previous_op_id_not_in_dependencies", readiness_previous_op_id_not_in_dependencies),
    ("suffix_fetch_evidence", suffix_fetch_evidence),
    ("promoted_fact_dependency_later", promoted_fact_dependency_later),
    ("b0_b1_competing_decisions", recovery_b0_b1_competing_decisions),
    ("admission_of_pruned_proposal", admission_of_pruned_proposal),
]


def all_files():
    return [("rules_recovery_floor_%s.json" % name, fn()) for name, fn in VECTORS]


def main(argv):
    if len(argv) == 2 and argv[0] == "--check":
        bad = 0
        for fname, cases in all_files():
            with open(os.path.join(argv[1], fname), encoding="utf-8") as f:
                if json.load(f) != _j({"suite": "rules", "cases": cases}):
                    print("%s differs from what gen_floor_cases.py writes" % fname)
                    bad += 1
        return 1 if bad else 0
    if len(argv) != 1:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    for fname, cases in all_files():
        with open(os.path.join(argv[0], fname), "w", encoding="utf-8") as f:
            f.write(json.dumps({"suite": "rules", "cases": cases}, indent=1, sort_keys=True, ensure_ascii=False) + "\n")
        print("wrote %d cases to %s" % (len(cases), fname))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
