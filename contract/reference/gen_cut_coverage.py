#!/usr/bin/env python3
"""Writes cut_coverage.json: cut coverage on a phone that prunes (PROTOCOL §17.12, §17.18).

Usage: python3 contract/reference/gen_cut_coverage.py [--check] DIR

Each case is a rule case (the server's arrivals, the phone's pending facts last) and the phone's
events: pulls of the server's commits up to an arrival, with the cut_coverage answers the server
serves and a recovery floor the phone then prunes at, a snapshot it attaches by, and pending facts.
The server's side (the commits' nodes, the identity merges and history records, the answers) is
read from rules.Engine replaying the arrivals; the phone's side is protocol2.Phone. Every case is
checked here three ways: the phone's displayed history and accepted reset cuts equal the server's
fold once the pending facts are accepted, and (except a case marked `server_list`) the unpruned
graph oracle's.
"""

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import protocol2 as p2  # noqa: E402
import rules  # noqa: E402
import selftest_rules as st  # noqa: E402

MIN, DAY = st.MIN, st.DAY
COPY = "1e000000-0000-4000-8000-00000000c0b1"


class Scenario(object):
    """A rule case built with selftest_rules.B and the phone's events, as arrival counts."""

    def __init__(self, name, prefix):
        self.name = name
        self.b = st.B(name, prefix)
        self.b.check_every = False
        self.events = []  # ("pull", count, floor) | ("snapshot", count, f) | ("pending", spec)
        self.pending = []  # (op, spec, build): pushed after every phone event
        for d in ("A", "B", "C"):
            self.b.dev(d)
        self.phone = self.b.dev("A")["id"]
        self.episodes = []
        self.server_list = False

    def count(self):
        return len(self.b.arrivals)

    def pull(self, floor=None):
        """The phone pulls everything committed so far; `floor` (an arrival count) is the recovery
        floor the pull carries."""
        self.events.append(("pull", self.count(), floor))

    def snapshot(self, f):
        self.events.append(("snapshot", self.count(), f))

    def author(self, spec, build):
        """A fact the phone authors now and keeps in its outbox: `build(op)` pushes it once every
        phone event has run."""
        op = self.b.uuid()
        spec = dict(spec, id=op)
        self.events.append(("pending", spec))
        self.pending.append((op, build))
        return op

    def send(self, op):
        """The phone pushes a pending fact now; its next pull brings it back and empties that outbox entry."""
        for i, (x, build) in enumerate(self.pending):
            if x == op:
                del self.pending[i]
                build(op)
                return
        raise KeyError(op)

    def case(self):
        for op, build in self.pending:
            build(op)
        arrivals = json.loads(json.dumps(self.b.arrivals))
        server, phone = replay(arrivals, self.events, self.phone)
        case = {"description": self.name, "account_id": st.ACC, "namespace": st.NS, "arrivals": arrivals,
                "phone": phone, "episodes": sorted(self.episodes)}
        case["expected"] = {"displayed": server_displayed(server, case)}
        if self.server_list:
            case["server_list"] = True
        got = p2.phone_displayed(case)
        assert got == case["expected"]["displayed"], (self.name, got, case["expected"])
        # The unpruned graph oracle pulls everything (a snapshot is a pull of every commit) and never prunes.
        events = [("pull", ev[1], None) if ev[0] == "snapshot" else ev for ev in self.events]
        oracle = p2.phone_displayed(dict(case, phone=replay(arrivals, events, self.phone)[1]), walk=True)
        assert (oracle == case["expected"]["displayed"]) != self.server_list, (self.name, oracle)
        return case


def node_info(eng, nid, pub, phone):
    n = {"id": nid, "time": eng.node_time[nid], "edges": sorted(eng.node_edges[nid]), "pub": pub}
    for key, cts in eng.scopes.items():
        if key[0] != "episode":
            continue
        for ct in cts:
            if ct.node != nid:
                continue
            if rules._is_history_entry(ct):
                n["entry"], n["episode"] = True, key[1]
            if ct.kind in ("checkpoint", "end"):
                n["export"], n["episode"] = {"session": ct.data["session_id"], "ordinal": ct.data["ordinal"]}, key[1]
            if ct.kind == "history_remove":
                n["cut"], n["episode"] = "removal", key[1]
            if ct.kind == "history_restore":
                n["restore"], n["episode"] = ct.data["removal"], key[1]
    f = eng.facts.get(nid)
    if f is not None and f["admitted"]:
        if f["fact"]["type"] == "history.clear":
            n["cut"] = "clear"
        elif f["fact"]["type"] == "statistics.reset":
            n["cut"] = "reset"
        if n.get("export") and f["fact"]["author_id"] == phone:
            n["own"] = True
    return n


def identity(eng):
    merged, history = {}, {}
    for r in eng.records():
        if r["entity"] != "episode":
            continue
        if r["field_group"] == "identity" and r["value"].get("merged_into"):
            merged[r["id"]] = r["value"]["merged_into"]
        if r["field_group"] == "history":
            history[r["id"]] = r["value"]["time"]
    return merged, history


def replay(arrivals, events, phone):
    """Replays the arrivals and records, for each phone event, what the server serves then."""
    eng = rules.Engine(st.ACC, st.NS)
    pub, info, uncovered = {}, {}, {}
    done = 0
    pruned_through = 0
    out = []

    def advance(to):
        nonlocal done
        while done < to:
            before = {x for x, n in info.items() if n.get("entry") or n.get("export")}
            eng.accept(arrivals[done])
            done += 1
            for nid in eng.node_time:
                if nid not in pub:
                    pub[nid] = done
            for nid in pub:
                info[nid] = node_info(eng, nid, pub[nid], phone)
            for nid, n in info.items():
                if pub[nid] == done and n.get("cut") in ("clear", "reset"):
                    dom = "entry" if n["cut"] == "clear" else "export"
                    past = eng._ancestors(nid)
                    uncovered[nid] = {x for x in before if info[x].get(dom) and x not in past}

    def answers(lo, hi, through):
        items = []
        for nid in sorted(info, key=lambda x: (pub[x], x)):
            n = info[nid]
            if not lo < pub[nid] <= hi or n.get("cut") is None:
                continue
            if n["cut"] == "removal":
                covered = [ct.data["covered"] for cts in eng.scopes.values() for ct in cts
                           if ct.node == nid and ct.kind == "history_remove"][0]
                items.append({"cut": nid, "covered": [{"node": x, "time": eng.node_time[x]} for x in sorted(covered)]})
            else:
                dom = "entry" if n["cut"] == "clear" else "export"
                later = {x for x, m in info.items() if m.get(dom) and pub[nid] < pub[x] <= through}
                un = {x for x in uncovered[nid] if pub[x] <= through} | later
                items.append({"cut": nid, "through": [1, through], "uncovered": sorted(un)})
        return items

    last = 0
    for ev in events:
        if ev[0] == "pending":
            out.append({"pending": ev[1]})
            continue
        kind, to, floor = ev
        advance(to)
        merged, history = identity(eng)
        if kind == "pull":
            through = max(pruned_through, floor or 0)
            nodes = [info[x] for x in sorted(info, key=lambda x: (pub[x], x)) if last < pub[x] <= to]
            body = {"seq": to, "nodes": nodes, "merged": merged, "history": history,
                    "cut_coverage": answers(last, to, through)}
            if floor is not None:
                body["floor"] = floor
                pruned_through = max(pruned_through, floor)
            out.append({"pull": body})
        else:
            nodes = [info[x] for x in sorted(info, key=lambda x: (pub[x], x)) if floor < pub[x] <= to]
            out.append({"snapshot": {"seq": to, "f": floor, "nodes": nodes, "merged": merged, "history": history,
                                     "cut_coverage": answers(floor, to, floor)}})
            pruned_through = floor
        last = to
    advance(len(arrivals))
    return eng, out


def server_displayed(eng, case):
    """The server's fold once every arrival (the pending facts too) is accepted: each episode's
    history record, and each accepted reset's cut of the phone's own sessions."""
    merged, history = identity(eng)
    phone = p2.Phone()
    for event in case["phone"]:
        phone.apply(event)
    resets = []
    for r in phone.displayed([])["resets"]:
        ords = [eng.facts[x]["fact"]["payload"]["ordinal"]
                for cts in eng.scopes.values() for ct in cts
                if ct.node == r["reset"] and ct.kind == "statistics_reset"
                for x in ct.data["covered"].get(r["session"], ())]
        resets.append(dict(r, ordinal=max(ords) if ords else None))
    return {"history": {e: history.get(e) for e in sorted(case["episodes"])}, "resets": resets}


# ---------------------------------------------------------------------------
# The scenarios
# ---------------------------------------------------------------------------


def listening(s, dev, e, sid, n, start_ord=1, minutes=5):
    """A session's exports on `e`: checkpoints, then an end (each an entry and an export)."""
    b = s.b
    ops = []
    for i in range(n):
        o = start_ord + i
        pos = (o + 1) * minutes * MIN
        if i == n - 1:
            ops.append(b.end(dev, e, sid, o, pos, pos))
        else:
            ops.append(b.cp(dev, e, sid, o, pos, pos))
        b.wait(DAY)
    return ops


def offline_cut(variant):
    """B pulls on day 0; A listens and removes the episode from History on days 1-2 and undoes it,
    but its outbox is held; B authors a cut offline on day 11 from its day-0 frontier, pulls on days
    20 and 30 (fresh stamps) and pushes the cut on day 40, which is not late; A has applied a floor
    around day 10 and pruned its listening. The cut does not cover what B never saw. Pushed by a
    copy, each cut is sent again in its own consumed slot at once (a duplicate, committing nothing)."""
    s = Scenario("a cut authored offline from an old frontier and pushed later with a fresh stamp, %s; A's "
                 "listening pruned; A's pending restore and its reset cut follow the server" % variant,
                 0x5c0c0001 + len(variant))
    b = s.b
    P, G = st.pg(b.subscribe("A", st.U1))
    e = st.ref(P, G, "ep-1", "One")
    s.episodes.append(e["episode_id"])
    sid = b.uuid()
    a1 = b.start("A", e, sid, 0)
    x0 = b.cp("A", e, sid, 1, 5 * MIN, 5 * MIN)  # B's day-0 frontier
    b.wait(DAY)
    x1, x2 = listening(s, "A", e, sid, 2, start_ord=2)
    r = b.hremove("A", e, after=[x2])
    s.pull()
    s.author({"episode": e["episode_id"], "restore": r},
             lambda op: b.hrestore("A", e, r, b.nt(x2), op=op, t=b.nt(r) + 1000, rt=b.now + 1000))
    b.wait(8 * DAY)
    b.mark_played("C", st.ref(P, G, "ep-2", "Two"))
    s.pull(floor=s.count() - 1)  # day 10: a floor above A's listening and its removal's neighbours
    b.wait(30 * DAY)
    if "removal" in variant:
        pushes = [lambda: b.hremove("B", e, after=[x2], chain=False, t=b.nt(x2) + 9 * DAY)]
    else:
        pushes = [lambda: b.hclear("B", after=[x0], chain=False, t=b.nt(x0) + 11 * DAY),
                  lambda: b.sreset("B", after=[x0], chain=False, t=b.nt(x0) + 11 * DAY)]
    for push in pushes:
        push()
        if "copy" in variant:
            b.arrivals[-1]["via"] = COPY
            again = json.loads(json.dumps(b.arrivals[-1]))
            again.pop("decisions", None)
            again["repeat"] = True
            b.accept(again)
    s.pull()
    return s.case()


def snapshot_attached():
    """The phone attaches by a state snapshot after F: it holds nothing published before F, and a
    clear after F answers what it does not cover up to F. A pending restore of a removal after F
    brings back an entry before F that the clear never saw."""
    s = Scenario("attached by a snapshot: a pending restore brings back an entry before F the clear never saw",
                 0x5c0c0101)
    b = s.b
    P, G = st.pg(b.subscribe("C", st.U1))
    e = st.ref(P, G, "ep-1", "One")
    s.episodes.append(e["episode_id"])
    sb, sc = b.uuid(), b.uuid()
    y1 = b.start("C", e, sc, 0)
    b.wait(DAY)
    y0 = b.start("B", e, sb, 0, after=[y1])  # unseen by the clear
    b.wait(DAY)
    clear = b.hclear("C", after=[y1])
    f = s.count()
    b.wait(DAY)
    r = b.hremove("A", e, after=[y0, clear])
    s.snapshot(f)
    s.author({"episode": e["episode_id"], "restore": r},
             lambda op: b.hrestore("A", e, r, b.nt(y0), op=op))
    return s.case()


def reset_after_first_application():
    """The phone applies a reset while it holds its exports (by the walk); a later floor prunes them,
    first adding what the reset does not cover to its answer: the accepted cut stays the same."""
    s = Scenario("a reset applied while its exports are held, then those exports pruned: the cut is recomputed "
                 "from the answer the phone extended", 0x5c0c0201)
    b = s.b
    P, G = st.pg(b.subscribe("A", st.U1))
    e = st.ref(P, G, "ep-1", "One")
    s.episodes.append(e["episode_id"])
    sid = b.uuid()
    b.start("A", e, sid, 0)
    x0 = b.cp("A", e, sid, 1, 5 * MIN, 5 * MIN)
    x1, x2 = listening(s, "A", e, sid, 2, start_ord=2)
    b.sreset("B", after=[x0], chain=False)
    s.pull()
    floor = s.count() - 1
    b.wait(DAY)
    b.mark_played("C", st.ref(P, G, "ep-2", "Two"))
    s.pull(floor=floor)
    return s.case()


def pending_restore_from_list():
    """A removal's covered list, with times, supplies a pending restore's candidates after they were
    pruned; another accepted removal of the same episode still hides what its own list holds."""
    s = Scenario("a pending restore takes its candidates from the removal's stored list; another removal's list "
                 "still hides its own", 0x5c0c0301)
    b = s.b
    P, G = st.pg(b.subscribe("A", st.U1))
    e = st.ref(P, G, "ep-1", "One")
    s.episodes.append(e["episode_id"])
    sid = b.uuid()
    b.start("A", e, sid, 0)
    first = listening(s, "A", e, sid, 2, start_ord=1)
    r2 = b.hremove("B", e, after=[first[-1]], chain=False)
    b.wait(DAY)
    sid2 = b.uuid()
    b.start("A", e, sid2, 0)
    later = listening(s, "A", e, sid2, 1, start_ord=1)
    r = b.hremove("A", e, after=[later[-1], r2])
    s.pull()
    s.author({"episode": e["episode_id"], "restore": r},
             lambda op: b.hrestore("A", e, r, b.nt(later[-1]), op=op, t=b.nt(r) + 1000))
    b.wait(DAY)
    b.mark_played("C", st.ref(P, G, "ep-2", "Two"))
    s.pull(floor=s.count() - 1)
    return s.case()


def merge_case(when, observed=False):
    """Episodes EA and EB, later merged by a GUID change (EB into EA). B listens on EB (entry E) and
    removes it from History (RB). C removes EA from History without observing E, or (`observed`)
    observing E while it was still EB's, before the merge, so E is in C's causal past but not among
    its candidates: a walk of C's causal past would hide it, C's list does not. The phone holds a
    pending restore of RB and has pruned E; the merge comes before C's answer reaches it, or after it
    and the pruning."""
    tag = {"before": "the merge before the phone's first answer", "after": "the merge after the answer and pruning"}[when]
    s = Scenario("%s%s: a pending restore of the merged-away episode's removal" % (
        tag, ", the entry in the other removal's causal past but not its candidate" if observed else ""),
        0x5c0c0401 + (when == "after") + 2 * observed)
    s.server_list = observed
    b = s.b
    P, G = st.pg(b.subscribe("A", st.U1))
    b.fetch(P, [(st.gocc("old"), st.ofields("Same", st.T0, "https://h1.example.org/x.mp3"))])
    ea = st.oref(P, G, "old")
    eb = st.oref(P, G, "new", "https://h2.example.org/x.mp3", st.T0, "Same")
    b.observe("B", P, [(eb, None, st.ofields("Same", st.T0, "https://h2.example.org/x.mp3"))])
    s.episodes.append(ea["episode_id"])
    a0 = b.start("C", ea, b.uuid(), 0)
    b.wait(DAY)
    sb = b.uuid()
    ent = b.start("B", eb, sb, 0)
    entry = b.cp("B", eb, sb, 1, 5 * MIN, 5 * MIN)
    rb = b.hremove("B", eb, after=[entry])
    b.wait(DAY)

    def removal_on_ea():
        return b.hremove("C", ea, after=[a0] + ([entry] if observed else []))

    def merge():
        b.fetch(P, [(st.gocc("new"), st.ofields("Same", st.T0, "https://h2.example.org/x.mp3"))])
        assert b.made(rules.EPISODE_MERGE), "merged"

    s.pull()
    s.author({"episode": eb["episode_id"], "restore": rb},
             lambda op: b.hrestore("A", eb, rb, b.nt(entry), op=op))
    if when == "before":
        merge()
        removal_on_ea()
        b.wait(DAY)
        b.mark_played("C", st.ref(P, G, "ep-9", "Nine"))
        s.pull(floor=s.count() - 1)
    else:
        removal_on_ea()
        b.wait(DAY)
        b.mark_played("C", st.ref(P, G, "ep-9", "Nine"))
        s.pull(floor=s.count() - 1)
        merge()
        s.pull()
    del ent
    return s.case()


def pending_clear_clock_rule():
    """Pending facts follow the clock rule: a pending clear covers what the phone knew when it was
    authored (its record, its earlier pending listening), never listening it authored after."""
    s = Scenario("a pending clear covers what the phone knew when it authored it, not its later pending listening",
                 0x5c0c0501)
    b = s.b
    P, G = st.pg(b.subscribe("A", st.U1))
    e = st.ref(P, G, "ep-1", "One")
    s.episodes.append(e["episode_id"])
    sid = b.uuid()
    b.start("A", e, sid, 0)
    b.cp("A", e, sid, 1, 5 * MIN, 5 * MIN)
    b.wait(DAY)
    s.pull()
    known = sorted(a["fact"]["op_id"] for a in b.arrivals if "fact" in a)
    t1, t2, t3 = b.now + MIN, b.now + 2 * MIN, b.now + 3 * MIN
    s.author({"episode": e["episode_id"], "entry": True, "time": t1},
             lambda op: b.cp("A", e, sid, 2, 10 * MIN, 10 * MIN, op=op, t=t1, rt=t3 + MIN))
    s.author({"clear": True}, lambda op: b.hclear("A", op=op, after=known, t=t2, rt=t3 + 2 * MIN))
    s.author({"episode": e["episode_id"], "entry": True, "time": t3},
             lambda op: b.end("A", e, sid, 3, 15 * MIN, 15 * MIN, op=op, t=t3, rt=t3 + 3 * MIN))
    return s.case()


def held_back_then_pruned():
    """An outbox entry authored before the phone learned anything holds every node back at a floor;
    the phone still raises the reset's `through` to it. Once the entry is sent, a pull with the same
    floor prunes the phone's own saves, and the reset adds the one it does not cover to its uncovered
    list then, though its `through` is already the floor."""
    s = Scenario("a save held back by an outbox entry at a floor, pruned at the same floor once the entry is sent: "
                 "the reset that does not cover it still does not", 0x5c0c0601)
    b = s.b
    P, G = st.pg(b.subscribe("A", st.U1))
    e = st.ref(P, G, "ep-1", "One")
    other = st.ref(P, G, "ep-2", "Two")
    s.episodes.append(e["episode_id"])
    sid = b.uuid()
    b.start("A", e, sid, 0)
    x1 = b.cp("A", e, sid, 1, 5 * MIN, 5 * MIN)
    b.cp("A", e, sid, 2, 10 * MIN, 10 * MIN)  # not in the reset's causal past
    floor = s.count()
    b.wait(DAY)
    b.sreset("B", after=[x1], chain=False)
    pending = s.author({"episode": other["episode_id"]}, lambda op: b.mark_played("A", other, op=op))
    s.pull()
    b.wait(DAY)
    b.mark_played("C", st.ref(P, G, "ep-3", "Three"))
    s.pull(floor=floor)
    s.send(pending)
    s.pull(floor=floor)
    return s.case()


def cases():
    out = [offline_cut(v) for v in ("a clear and a reset", "a removal",
                                         "a clear and a reset pushed by a copy, then repeated",
                                         "a removal pushed by a copy, then repeated")]
    out += [snapshot_attached(), reset_after_first_application(), pending_restore_from_list()]
    out += [merge_case("before"), merge_case("after"), merge_case("after", observed=True), pending_clear_clock_rule()]
    out += [held_back_then_pruned()]
    return out


def main(argv):
    check = "--check" in argv
    args = [a for a in argv if a != "--check"]
    if len(args) != 1:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    path = os.path.join(args[0], "cut_coverage.json")
    text = json.dumps({"suite": "cut_coverage", "cases": cases()}, indent=1, sort_keys=True, ensure_ascii=False) + "\n"
    if check:
        try:
            with open(path, encoding="utf-8") as f:
                if f.read() == text:
                    return 0
        except OSError:
            pass
        print("%s is not what gen_cut_coverage.py writes" % path, file=sys.stderr)
        return 1
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
