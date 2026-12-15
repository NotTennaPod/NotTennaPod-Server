#!/usr/bin/env python3
"""Writes the `compaction_rules` vectors (docs/CONTRACT.md, contract-v2):
rule cases with `compact` arrivals (PROTOCOL §17.4) and late facts merged
under consent (§17.7), each equal to the uncompacted fold of the same arrivals.

Usage: python3 contract/reference/gen_compaction_cases.py contract/vectors

Each vector takes the scenario cases of a shared rules file that exercise
what it is about (selected by their facts' types and shapes) and compacts
them where it says: after every arrival, at each position in turn, or
between the observations. A `late` vector also publishes a horizon at a
compaction point, and every later fact whose normalized time is below it
arrives with `"stale": "merge"`. The expected results are the reference's
run of the new case (rules.run_case); the generator checks they are the
source case's own, which a compaction may never change.
"""

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import rules  # noqa: E402
from check_vectors import load_vector_file  # noqa: E402

MAX_CASES = 8
OUT_DIR = None


def types(case):
    out = []
    for a in case["arrivals"]:
        f = a.get("fact")
        if isinstance(f, dict):
            out.append(f.get("type"))
    return out


def has_recovery(case):
    return any(a.get("recovery") or "recovery_end" in a or "decision" in a or "receipt" in a for a in case["arrivals"])


def compact_at(case, positions, late=False):
    """The case with a compaction after each arrival index in positions."""
    out = []
    seq = 0
    horizon = 0
    for i, a in enumerate(case["arrivals"]):
        a = dict(a)
        if late and "fact" in a and isinstance(a.get("normalized_time"), int) and a["normalized_time"] < horizon:
            a["stale"] = "merge"
        out.append(a)
        seq += 1
        if i in positions:
            if late:
                horizon = max(horizon, a.get("receive_time", horizon))
            out.append({"compact": {"horizon": horizon, "floor": [1, seq]}})
    c = dict(case)
    c["arrivals"] = out
    return c


def every(case, late=False):
    return [compact_at(case, set(range(len(case["arrivals"]))), late)]


def each_position(case, late=False):
    return [compact_at(case, {i}, late) for i in range(len(case["arrivals"]))]


def observations(case):
    """The positions of a case's observations: devices' catalog.observe facts and
    the server's fetches (catalog.refresh parts)."""
    return [i for i, a in enumerate(case["arrivals"])
            if "fetch" in a or isinstance(a.get("fact"), dict) and a["fact"].get("type") == "catalog.observe"]


def between_observations(case, late=False):
    pos = observations(case)
    return [compact_at(case, {p}, late) for p in pos] + [compact_at(case, set(pos), late)]


def observed_at_least(n):
    return lambda c: len(observations(c)) >= n


def with_type(*ts):
    return lambda c: any(t in types(c) for t in ts)


def with_all(*ts):
    return lambda c: all(t in types(c) for t in ts)


def repeated(c):
    ops = [a["fact"].get("op_id") for a in c["arrivals"] if isinstance(a.get("fact"), dict)]
    return len(ops) != len(set(ops))


def gained_media(c):
    return any(isinstance(a.get("fact"), dict) and "gained_media" in (a["fact"].get("payload") or {}) for a in c["arrivals"])


def rejected(c):
    return any(isinstance(o, dict) and o.get("outcome") == "rejected" for o in c["expected"]["outcomes"].values())


# name: (source files, selection, insertion, late, what it covers)
VECTORS = [
    ("CompactionEveryRegister", ["rules_subscriptions.json", "rules_selftest.json"], with_type("podcast.subscribe", "podcast.register_preview"),
     every, False, "every register-fact kind, compacted after every arrival"),
    ("CompactionBarrierAfterCompaction", ["rules_catalog_routing.json", "rules_admission_merge.json", "rules_selftest.json"],
     with_all("discovery.propose"), each_position, False, "admission barriers with the barrier and the admission on either side of F"),
    ("CompactionCutSnapshotBeforePush", ["rules_listening.json", "rules_selftest.json"], with_type("history.clear", "statistics.reset"),
     each_position, False, "clears and resets cut over kept edges, compacted at each position"),
    ("CompactionCutPullBetweenAuthoringAndPush", ["rules_listening.json", "rules_offline_merges.json"],
     with_type("history.clear", "statistics.reset", "history.remove"), each_position, True,
     "cuts authored offline and pushed late, merged under consent"),
    ("CompactionCutEnvelopeRejectedInChain", ["rules_listening.json", "rules_selftest.json"], rejected, every, False,
     "a cut whose chain holds a rejected envelope"),
    ("CompactionResetImportedBaselinesViaWebProvenance", ["rules_listening.json", "rules_random.json"], with_type("statistics.reset"), every,
     False, "statistics resets over imported and web baselines"),
    ("CompactionCopyBranchFromCompactedSave", ["rules_forks.json"], with_type("session.checkpoint", "session.start"), each_position, False,
     "copy branches whose save is compacted"),
    ("CompactionCopiedExportMakesFinalizationIneligible", ["rules_forks.json"], with_type("session.finalize"), every, False,
     "finalizations of copied exports, compacted after every arrival"),
    ("CompactionQueueFiveCommandsMerge", ["rules_queue.json", "rules_queue_replay.json"], with_type("queue.add", "queue.move", "queue.reorder"),
     each_position, False, "the queue commands compacted at each position, then their merge"),
    ("CompactionQueueAnchorStraddlingHorizon", ["rules_queue.json", "rules_queue_replay.json"], with_type("queue.remove"), each_position, True,
     "a removal before the horizon and a placement after it, merged late"),
    ("CompactionLateFactsEveryKind", ["rules_random.json", "rules_selftest.json"], lambda c: len(set(types(c))) >= 4, each_position, True,
     "late facts of every kind merged under consent, catalog included"),
    ("CompactionRetries", ["rules_selftest.json", "rules_random.json", "rules_forks.json"], repeated, every, False,
     "the same fact again through the same or another transport after compaction"),
    ("CompactionNoMediaGainedMedia", ["rules_catalog_routing.json", "rules_selftest.json", "rules_admission_merge.json"], gained_media,
     each_position, False, "gained-media proposals naming compacted observations without media"),
    ("CompactionCatalogThreeObservationMerge", ["rules_catalog_routing.json", "rules_identity.json", "rules_identity_family.json",
     "rules_releases.json", "rules_selftest.json", "rules_random.json"],
     observed_at_least(2), between_observations, False, "compacted between each pair of observations"),
    ("CompactionRejectedFrontierRankGap", ["rules_selftest.json", "rules_random.json"], rejected, each_position, False,
     "rejected facts' frontiers and their dependents across F"),
    ("CompactionImportedRowsIdentitySplit", ["rules_identity_family.json", "rules_identity.json", "rules_releases.json",
     "rules_release_metadata.json"], observed_at_least(1), every, False, "identity splits and releases over compacted rows"),
    ("CompactionAdmissionRankedFold", ["rules_admission_merge.json", "rules_catalog_routing.json"], observed_at_least(1), every, False,
     "admissions folded by rank after compaction"),
]


# ---- discard (PROTOCOL §17.7): Use the server's library

COPY_INSTALL = "c0c0c0c0-c0c0-4c0c-8c0c-c0c0c0c0c0c0"


def discard_template():
    """The smallest shared case with a subscription and a favourite, both applied (rules_selftest.json):
    the prefix the discard cases continue, and the favourite they continue from."""
    cases = load_vector_file(os.path.join(OUT_DIR, "rules_selftest.json"))["cases"]
    for c in sorted(cases, key=lambda x: len(json.dumps(x))):
        if has_recovery(c) or types(c) != ["podcast.subscribe", "favorite.set"]:
            continue
        if all(c["expected"]["outcomes"].get(a["fact"]["op_id"], {}).get("outcome") == "applied" for a in c["arrivals"]):
            return c
    raise SystemExit("discard: no subscription-and-favourite case in rules_selftest.json")


def follow(prev_arrival, typ, payload, deps, edges, op_id, dt, stale=None):
    """A fact by prev_arrival's author after it: the next author_seq, previous_op_id
    the previous fact, the same targets and capabilities, dt ms after its receipt."""
    pf = prev_arrival["fact"]
    t = prev_arrival["receive_time"] + dt
    f = dict(pf)
    f.update({"op_id": op_id, "author_seq": pf["author_seq"] + 1, "previous_op_id": pf["op_id"], "dependencies": deps, "type": typ,
              "payload": payload, "client_time": t})
    a = {"fact": f, "receive_time": t + 1000, "normalized_time": t, "edges": edges, "capabilities": prev_arrival["capabilities"]}
    if stale is not None:
        a["stale"] = stale
        a["normalized_time"] = a["receive_time"]  # a rejected fact's
    return a


def discard_case(kind):
    """A subscription and a favourite, then a change discarded under consent (unfavourite),
    then one depending on it pushed normally (mark played), whose frontier is the discarded
    change's. kind adds the discarded change's repeat: through a copy transport (another
    installation of the same author), or in the same consumed slot; and for a copy, the
    reverse: a change admitted normally, repeated through the copy under discard consent."""
    src = discard_template()
    sub, fav = src["arrivals"]
    ep = fav["fact"]["payload"]["episode"]
    x = follow(fav, "favorite.set", {"episode": ep, "on": False}, [fav["fact"]["op_id"]], [fav["fact"]["op_id"]],
               "d15ca4d0-0000-4000-8000-000000000001", 1000, stale="discard")
    arrivals = [sub, fav, x]
    if kind == "copy":
        again = dict(x)
        again.pop("stale")
        again["via"] = COPY_INSTALL
        arrivals.append(again)
    elif kind == "slot":
        for stale in (None, "merge"):
            again = dict(x)
            again.pop("stale")
            again["repeat"] = True
            if stale:
                again["stale"] = stale
            arrivals.append(again)
    elif kind == "copy_admitted":
        x = dict(x)
        x.pop("stale")
        x["normalized_time"] = x["fact"]["client_time"]
        arrivals[2] = x
        again = dict(x)
        again["via"] = COPY_INSTALL
        again["stale"] = "discard"
        arrivals.append(again)
    y = follow(x, "episode.mark_played", {"episode": ep, "reset_position": False}, [x["fact"]["op_id"]],
               [fav["fact"]["op_id"]] if kind != "copy_admitted" else [x["fact"]["op_id"]], "d15ca4d0-0000-4000-8000-000000000002", 3000)
    arrivals.append(y)
    c = {k: v for k, v in src.items() if k != "expected"}
    c["arrivals"] = arrivals
    c["expected"] = dict(src["expected"])
    return c


DISCARD_VECTORS = [
    ("CompactionDiscardThenDependents", ["plain"], "a change discarded under consent and one depending on it, admitted"),
    ("CompactionDiscardThroughCopyTransport", ["copy", "copy_admitted"],
     "a discarded change repeated through a copy transport, and an admitted one repeated there under discard: duplicates"),
    ("CompactionDiscardConsumedSlotKeepsResult", ["slot"], "a discarded change repeated in its consumed slot, with and without consent"),
]


def discard_vectors():
    out = []
    for name, kinds, about in DISCARD_VECTORS:
        cases = []
        for kind in kinds:
            for compacted in (False, True):
                c = discard_case(kind)
                plain = rules.run_case(c)
                if compacted:
                    c = compact_at(c, set(range(len(c["arrivals"]))))
                    if strip(rules.run_case(c)) != strip(plain):
                        raise SystemExit("%s: a compaction changed the fold" % name)
                exp = dict(c["expected"])
                for k in ("resolutions", "outcomes", "records", "decisions"):
                    if k in plain:
                        exp[k] = plain[k]
                c["expected"] = exp
                c["about"] = about + (", compacted after every arrival" if compacted else ", uncompacted")
                cases.append(c)
        out.append((name, cases))
    return out


def strip(result):
    return {k: result[k] for k in ("resolutions", "outcomes", "records") if k in result}


def main(argv):
    if len(argv) != 1:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    global OUT_DIR
    out_dir = OUT_DIR = argv[0]
    sources = {}
    for name, files, select, insert, late, about in VECTORS:
        cases = []
        for fn in files:
            if fn not in sources:
                sources[fn] = load_vector_file(os.path.join(out_dir, fn))["cases"]
            # The smallest scenarios first: each vector stays small, and every
            # case of it is a whole case of the shared file.
            for src in sorted(sources[fn], key=lambda x: len(json.dumps(x))):
                if has_recovery(src) or not select(src):
                    continue
                for c in insert(src, late):
                    if len(cases) >= MAX_CASES:
                        break
                    got = rules.run_case(c)
                    if not late and strip(got) != strip(rules.run_case(src)):
                        raise SystemExit("%s: a compaction changed the fold of a %s case" % (name, fn))
                    exp = dict(src["expected"])
                    for k in ("resolutions", "outcomes", "records", "decisions"):
                        if k in got:
                            exp[k] = got[k]
                    c["expected"] = exp
                    c["about"] = about
                    cases.append(c)
        if not cases:
            raise SystemExit("%s: no source case" % name)
        write(out_dir, name, cases)
    for name, cases in discard_vectors():
        write(out_dir, name, cases)
    return 0


def write(out_dir, name, cases):
    stem = "rules_compaction_" + "".join("_" + ch.lower() if ch.isupper() else ch for ch in name[len("Compaction"):]).lstrip("_")
    path = os.path.join(out_dir, stem + ".json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump({"suite": "rules", "vector": name, "cases": cases}, fh, ensure_ascii=False, indent=1, sort_keys=True)
        fh.write("\n")
    print("%s: %d cases" % (path, len(cases)))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
