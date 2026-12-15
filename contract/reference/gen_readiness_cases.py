#!/usr/bin/env python3
"""Write the readiness rule's vectors (PROTOCOL §17.13, "Readiness") with expected results from
the Python reference.

Usage: python3 contract/reference/gen_readiness_cases.py OUT_FILE

Each case is a recovered archive in which a recovery left a rejected dependency's current
receipt later than its dependent's: the dependency's original receipt was lost and it was
pushed again on the restored timeline, where it was rejected again, while the dependent's
original receipt came back. The dependent must run no earlier than the dependency's receipt,
also when it names the dependency only as its previous_op_id. `run_order` (informative, not
read by implementations) lists the order the reference's replay runs the facts in.
"""

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import ntp_contract as c  # noqa: E402
import rules  # noqa: E402

ACCOUNT = "7ead0000-0000-4000-8000-0000000000ac"
NAMESPACE = "7ead0000-0000-4000-8000-0000000000a5"
A = "7ead0000-0000-4000-8000-00000000000a"
B = "7ead0000-0000-4000-8000-00000000000b"
CAPS = ["favorites", "history", "inbox", "queue", "statistics"]
T0 = 1760000000000


def op(n):
    return "7ead0000-0000-4000-8000-%012x" % (0x100 + n)


def policy(op_id, author, seq, action, t, deps=(), prev=None):
    f = {"author_id": author, "author_seq": seq, "client_time": t, "dependencies": sorted(deps, key=lambda x: x.encode()),
         "op_id": op_id, "payload": {"new_episodes_action": action},
         "targets": [{"entity": "account", "id": ACCOUNT}], "type": "account.set_discovery_policy", "type_version": 1}
    if prev is not None:
        f["previous_op_id"] = prev
    return f


def recovered(fact, t, receipt, edges=(), receive=None):
    return {"capabilities": CAPS, "edges": list(edges), "fact": fact, "normalized_time": t, "receipt": receipt,
            "receive_time": t if receive is None else receive, "recovery": True}


def case(name, arrivals):
    cs = {"name": name, "account_id": ACCOUNT, "namespace": NAMESPACE, "arrivals": arrivals}
    order = []
    run = rules.Engine._rebuild_run

    def traced(self, inner, item):
        if item[1] == "fact":
            order.append(item[2])
        return run(self, inner, item)

    rules.Engine._rebuild_run = traced
    try:
        cs["expected"] = rules.run_case(cs)
    finally:
        rules.Engine._rebuild_run = run
    # The last rebuild's order is the archive's.
    seen, last = set(), []
    for x in reversed(order):
        if x in seen:
            break
        seen.add(x)
        last.append(x)
    cs["run_order"] = list(reversed(last))
    return cs


def cases():
    out = []
    for prev_only in (False, True):
        r, x, z = op(1), op(2), op(3)
        # R: lost at (1, 2), pushed again after the restore and rejected again at (2, 4): an
        # invalid action. X: its dependent, by the same author, recovered at (1, 3). Z: another
        # device's change at (2, 3), between X's receipt and R's.
        rf = policy(r, A, 1, "never", T0 + 1000)
        xf = policy(x, A, 2, "queue", T0 + 2000, deps=() if prev_only else (r,), prev=r)
        zf = policy(z, B, 1, "inbox", T0 + 1500)
        arrivals = [
            recovered(rf, T0 + 50000, {"epoch": 2, "seq": 4, "index": 0, "outcome": "rejected", "reason": "invalid_payload"}),
            recovered(zf, T0 + 1500, {"epoch": 2, "seq": 3, "index": 0, "outcome": "applied"}),
            recovered(xf, T0 + 2000, {"epoch": 1, "seq": 3, "index": 0, "outcome": "applied"}),
            {"recovery_end": True, "receive_time": T0 + 60000},
        ]
        how = "names it only as its previous_op_id" if prev_only else "depends on it"
        out.append(case("a recovered fact that %s runs no earlier than its rejected dependency's later receipt" % how, arrivals))
        # The same archive in the other upload order: the dependent first (it waits for its
        # dependency, which arrives in a later request).
        arrivals = [
            recovered(zf, T0 + 1500, {"epoch": 2, "seq": 3, "index": 0, "outcome": "applied"}),
            {"recovery_end": True, "receive_time": T0 + 55000},
            recovered(rf, T0 + 50000, {"epoch": 2, "seq": 4, "index": 0, "outcome": "rejected", "reason": "invalid_payload"}),
            recovered(xf, T0 + 2000, {"epoch": 1, "seq": 3, "index": 0, "outcome": "applied"}),
            {"recovery_end": True, "receive_time": T0 + 60000},
        ]
        out.append(case("the same, its dependency uploaded after another request (%s)" % how, arrivals))
    # A provisionally admitted rejected dependency (PROTOCOL §6.11: a node without effects) is
    # ready only once it is a node. R: rejected at (1, 2) for a capability its device lacked; its
    # previous fact P lost and pushed again at (2, 4); R pushed again at (2, 5) and admitted, which
    # its original rejection then replaced (a superseded receipt). X: another device's fact
    # depending on R, at (1, 3). In receipt order R waits for P, and X for R: P, R, X.
    p, r, x = op(11), op(12), op(13)
    pf = policy(p, A, 1, "inbox", T0 + 1000)
    rf = policy(r, A, 2, "queue", T0 + 2000, deps=(p,), prev=p)
    xf = policy(x, B, 1, "nothing", T0 + 3000, deps=(r,))
    rejected = recovered(rf, T0 + 2000, {"epoch": 1, "seq": 2, "index": 0, "outcome": "rejected", "reason": "capability_not_declared"})
    dependent = recovered(xf, T0 + 3000, {"epoch": 1, "seq": 3, "index": 0, "outcome": "applied"}, edges=(r,))
    again = recovered(pf, T0 + 1000, {"epoch": 2, "seq": 4, "index": 0, "outcome": "applied"}, receive=T0 + 50000)
    admitted = recovered(rf, T0 + 2000, {"epoch": 2, "seq": 5, "index": 0, "outcome": "applied"}, edges=(p,), receive=T0 + 51000)
    end = {"recovery_end": True, "receive_time": T0 + 60000}
    out.append(case("a fact whose dependency a superseded receipt admitted waits until that dependency is a node",
                    [again, admitted, rejected, dependent, end]))
    out.append(case("the same, the dependent uploaded before its dependency's original rejection", [again, admitted, dependent, rejected, end]))
    return out


def main(argv):
    if len(argv) != 1:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    doc = {"suite": "rules", "cases": cases()}
    with open(argv[0], "w", encoding="utf-8") as f:
        f.write(json.dumps(doc, indent=1, sort_keys=True, ensure_ascii=False) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
