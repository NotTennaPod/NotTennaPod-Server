"""The Python reference's model of protocol 2's rules (PROTOCOL §17), for the contract-v2 vectors.

Written from docs/PROTOCOL.md §17 and docs/CONTRACT.md, never from the Go implementation. Standard
library only. Each function states one rule; check_vectors.py runs the vector files through them, and
gen_protocol2_vectors.py writes the files with them. Every function raises ContractError for input
the contract says must be rejected.

- Primitives (§17.8, §17.12, §17.15): the sync stamp, the commit seal, the receipt hash, the backup
  manifest's MAC and the self-checking credential.
- The running record and the absence check (§17.8, §17.9): what a checked request is answered, and
  what the client does with it.
- The `state` snapshot (§17.11): its full and delta forms, their items and manifest, and a device
  applying them.
- The recovery fork (§17.11, §17.14, §17.18): the chain a device sends, the server's answer, the keys
  the device lists and its records once it has caught up.
- Cut coverage on a phone that prunes (§17.12, §17.18): the displayed history and accepted resets.
"""

import base64
import hashlib
import hmac

import ntp_contract as c

DAY = 86_400_000
HEARTBEAT = 5 * 60_000
HEARTBEAT_GAP = 15 * 60_000
HISTORY_WINDOW = 30 * DAY
MAX_FRONTIER_PAGE = 4096
MAX_SNAPSHOT_KEYS = 20_000
MAX_CHAIN = 64
WEB_SESSION = 30 * DAY


def _err(message, code="invalid_value"):
    return c.ContractError(code, message)


def _hmac(key, data):
    return hmac.new(bytes(key), bytes(data), hashlib.sha256).digest()


def _exact(obj, members, what):
    if not isinstance(obj, dict) or set(obj) != set(members):
        raise _err("%s must have exactly the members %s" % (what, ", ".join(sorted(members))))


def _int(v, what, lo=0):
    if isinstance(v, bool) or not isinstance(v, int) or v < lo or v > c.MAX_SAFE_INTEGER:
        raise _err("%s is not an integer of at least %d" % (what, lo))
    return v


def _str(v, what):
    if not isinstance(v, str) or not v:
        raise _err("%s is not a non-empty string" % what)
    return v


def _hex(v, n, what):
    if not isinstance(v, str) or len(v) != 2 * n or any(ch not in "0123456789abcdef" for ch in v):
        raise _err("%s is not %d bytes of lowercase hex" % (what, n))
    return v


def _position(v, what):
    if not isinstance(v, list) or len(v) != 2:
        raise _err("%s is not [epoch, seq]" % what)
    return (_int(v[0], what + " epoch", 1), _int(v[1], what + " seq"))


# ---------------------------------------------------------------------------
# Primitives
# ---------------------------------------------------------------------------

STAMP_MEMBERS = ("account_id", "log_id", "head_seq", "time", "key_id")


def stamp_mac(receipt_key, stamp):
    """§17.8: lowercase hex of HMAC-SHA256(stamp_key, UTF-8(JCS(stamp without mac))), with
    stamp_key = HMAC-SHA256(receipt_key, UTF-8("nottennapod sync stamp"))."""
    _exact(stamp, STAMP_MEMBERS, "a sync stamp")
    c._need_uuid(stamp["account_id"], "account_id")
    c._need_uuid(stamp["log_id"], "log_id")
    _int(stamp["head_seq"], "head_seq")
    _int(stamp["time"], "time")
    _str(stamp["key_id"], "key_id")
    key = _hmac(receipt_key, b"nottennapod sync stamp")
    return _hmac(key, c.canonical(stamp)).hex()


def stamp_counts(receipt_keys, stamp, account_id, log_id):
    """§17.8: a stamp counts only when its MAC verifies under the receipt key it names and it names
    this account and log; otherwise it counts as absent (never an error)."""
    if not isinstance(stamp, dict) or "mac" not in stamp:
        return False
    body = {k: v for k, v in stamp.items() if k != "mac"}
    key = receipt_keys.get(body.get("key_id"))
    if key is None:
        return False
    try:
        want = stamp_mac(key, body)
    except c.ContractError:
        return False
    return (hmac.compare_digest(want, stamp["mac"]) and body["account_id"] == account_id
            and body["log_id"] == log_id)


def receipt_hash(obj):
    """§17.3, §17.12: lowercase hex of the first 16 bytes of SHA-256 of the canonical object: a
    receipt's receipt_hash, and a seal member's version (of the receipt, or of the decision)."""
    if not isinstance(obj, dict):
        raise _err("a receipt or decision is an object")
    return hashlib.sha256(c.canonical(obj)).digest()[:16].hex()


def _member_key(m):
    return (m["kind"].encode("utf-8"), m["id"].encode("utf-8"))


def members_digest(members):
    """§17.12: the members, sorted by (kind, id) with no repeat, hashed: lowercase hex of
    SHA-256(UTF-8(JCS(members)))."""
    if not isinstance(members, list):
        raise _err("members is a list")
    for m in members:
        _exact(m, ("kind", "id", "version"), "a seal member")
        if m["kind"] not in ("fact", "decision"):
            raise _err("a seal member's kind is fact or decision")
        _str(m["id"], "a seal member's id")
        _hex(m["version"], 16, "a seal member's version")
    for a, b in zip(members, members[1:]):
        if not _member_key(a) < _member_key(b):
            raise _err("seal members are not sorted by (kind, id) without repeats")
    return hashlib.sha256(c.canonical(members)).hexdigest()


SEAL_MEMBERS = ("account_id", "log_id", "epoch", "seq", "time", "digest", "prev_digest",
                "members_digest", "member_count", "key_id")


def seal_mac(receipt_key, seal):
    """§17.12: lowercase hex of HMAC-SHA256(seal_key, UTF-8(JCS(seal without mac))), with
    seal_key = HMAC-SHA256(receipt_key, UTF-8("nottennapod commit seal"))."""
    _exact(seal, SEAL_MEMBERS, "a seal")
    key = _hmac(receipt_key, b"nottennapod commit seal")
    return _hmac(key, c.canonical(seal)).hex()


def seal(receipt_key, header, members):
    """A seal for a commit's header and its members: (members_digest, mac). `header` is the seal
    without members_digest and mac; member_count must be the members' number."""
    digest = members_digest(members)
    if header.get("member_count") != len(members):
        raise _err("member_count is not the number of members")
    body = dict(header, members_digest=digest)
    return digest, seal_mac(receipt_key, body)


MANIFEST_KINDS = ("daily", "on_demand", "anchor", "pre_replace", "first_compaction")
MANIFEST_MEMBERS = ("format", "version", "server_id", "key_id", "kind", "created_at", "main", "libraries")
LIBRARY_MEMBERS = ("account_id", "log_id", "epoch", "head_seq", "head_digest", "base_position", "base",
                   "settled")


def _file(v, what):
    _exact(v, ("file", "size", "sha256"), what)
    _str(v["file"], what + " file")
    _int(v["size"], what + " size", 1)
    _hex(v["sha256"], 32, what + " sha256")


def check_manifest(m):
    """§17.15: the manifest's form: every account listed once, sorted by account_id; a library has a
    base file exactly when it has a base position; a library without a base is never settled."""
    _exact(m, MANIFEST_MEMBERS, "a backup manifest")
    if m["format"] != "nottennapod-backup-manifest" or m["version"] != 1:
        raise _err("not a version 1 backup manifest")
    _str(m["server_id"], "server_id")
    _str(m["key_id"], "key_id")
    if m["kind"] not in MANIFEST_KINDS:
        raise _err("unknown backup kind")
    _int(m["created_at"], "created_at")
    _file(m["main"], "main")
    libs = m["libraries"]
    if not isinstance(libs, list):
        raise _err("libraries is a list")
    for lib in libs:
        _exact(lib, LIBRARY_MEMBERS, "a library")
        c._need_uuid(lib["account_id"], "account_id")
        c._need_uuid(lib["log_id"], "log_id")
        _int(lib["epoch"], "epoch", 1)
        _int(lib["head_seq"], "head_seq")
        _hex(lib["head_digest"], 32, "head_digest")
        if (lib["base_position"] is None) != (lib["base"] is None):
            raise _err("a library has a base file exactly when it has a base position")
        if lib["base"] is not None:
            _position(lib["base_position"], "base_position")
            _file(lib["base"], "base")
        if not isinstance(lib["settled"], bool) or (lib["settled"] and lib["base"] is None):
            raise _err("a library without a base is never settled")
    ids = [lib["account_id"] for lib in libs]
    if ids != sorted(ids) or len(set(ids)) != len(ids):
        raise _err("libraries are not sorted by account_id, one per account")


def manifest_mac(receipt_key, manifest):
    """§17.15 with §11.2: padded standard base64 of HMAC-SHA256(backup MAC key,
    "nottennapod-backup-manifest\\0" ‖ UTF-8(JCS(manifest without mac))), the backup MAC key being
    HMAC-SHA256(receipt_key, UTF-8("nottennapod backup MAC key"))."""
    check_manifest(manifest)
    key = _hmac(receipt_key, b"nottennapod backup MAC key")
    return base64.b64encode(_hmac(key, b"nottennapod-backup-manifest\x00" + c.canonical(manifest))).decode("ascii")


CLAIM_MEMBERS = ("v", "kind", "account_id", "install_id", "nonce_sha256", "credentials_version",
                 "auth_revision", "issued_at", "expires_at", "key_id", "random")
CREDENTIAL_LABEL = b"nottennapod credential\x00"


def check_claims(cl):
    """§17.15: a credential's claims. A device token is bound to an installation and never expires;
    a web session expires 30 days after its issue and is bound to an installation or to none."""
    _exact(cl, CLAIM_MEMBERS, "credential claims")
    if cl["v"] != 1 or cl["kind"] not in ("device", "web"):
        raise _err("claims are version 1 of a device or web credential")
    c._need_uuid(cl["account_id"], "account_id")
    if (cl["install_id"] is None) != (cl["nonce_sha256"] is None):
        raise _err("install_id and nonce_sha256 are both present or both null")
    if cl["install_id"] is not None:
        c._need_uuid(cl["install_id"], "install_id")
        _hex(cl["nonce_sha256"], 32, "nonce_sha256")
    elif cl["kind"] == "device":
        raise _err("a device token is bound to an installation")
    _int(cl["credentials_version"], "credentials_version")
    _int(cl["auth_revision"], "auth_revision")
    _int(cl["issued_at"], "issued_at")
    want = cl["issued_at"] + WEB_SESSION if cl["kind"] == "web" else None
    if cl["expires_at"] != want:
        raise _err("expires_at is issued_at + 30 days for a web session and null for a device token")
    _str(cl["key_id"], "key_id")
    if len(c.b64url_decode(cl["random"])) != 32:
        raise _err("random is 32 bytes")


def credential_key(receipt_key, credential_file):
    """HMAC-SHA256(receipt_key, "nottennapod credential\\0" ‖ credential.key)."""
    return _hmac(receipt_key, CREDENTIAL_LABEL + bytes(credential_file))


def issue_credential(receipt_key, credential_file, claims):
    """§17.15: ntp2_<claims>.<mac>: claims is base64url (no padding) of UTF-8(JCS(claims)); mac is
    base64url of HMAC-SHA256(credential_key, "nottennapod credential\\0" ‖ claims), claims being that
    base64url text."""
    check_claims(claims)
    text = c.b64url_encode(c.canonical(claims))
    mac = _hmac(credential_key(receipt_key, credential_file), CREDENTIAL_LABEL + text.encode("ascii"))
    return "ntp2_" + text + "." + c.b64url_encode(mac)


def verify_credential(receipt_key, credential_file, token):
    """The claims of a credential this server issued under this credential.key; ContractError for any
    other token (a changed byte, another credential.key, claims that are not canonical)."""
    if not isinstance(token, str) or not token.startswith("ntp2_") or token.count(".") != 1:
        raise _err("not an ntp2_ credential", "invalid_credential")
    text, mac_text = token[len("ntp2_"):].split(".")
    try:
        mac = c.b64url_decode(mac_text)
        raw = c.b64url_decode(text)
        claims = c.strict_decode(raw)
    except c.ContractError as e:
        raise _err(str(e), "invalid_credential") from None
    want = _hmac(credential_key(receipt_key, credential_file), CREDENTIAL_LABEL + text.encode("ascii"))
    if not hmac.compare_digest(mac, want):
        raise _err("the credential's MAC does not verify", "invalid_credential")
    if c.canonical(claims) != raw:
        raise _err("the claims are not canonical JSON", "invalid_credential")
    check_claims(claims)
    return claims


# ---------------------------------------------------------------------------
# The running record and the absence check (§17.8, §17.9)
# ---------------------------------------------------------------------------


def heartbeat_times(runs):
    """A case's heartbeats: [from, to] runs, one heartbeat every 5 minutes from `from` through `to`."""
    for a, b in runs:
        if b < a or (b - a) % HEARTBEAT:
            raise _err("a heartbeat run [from, to] spans whole 5-minute steps")
        t = a
        while t <= b:
            yield t
            t += HEARTBEAT


def _normalize(intervals):
    out = []
    for s, e in sorted(intervals):
        if out and s <= out[-1][1]:
            out[-1][1] = max(out[-1][1], e)
        else:
            out.append([s, e])
    return out


def server_alive(heartbeats, restores=()):
    """§17.8: the running record. A heartbeat extends the current interval to its time, or starts a
    new one when more than 15 minutes have passed since the interval's end. A restore puts back the
    record as the backup left it (what the lost server wrote after the backup is gone) and writes the
    interval [backup time, restore time]: the record of that span was lost, so it counts as running.
    Returned normalized: sorted, overlapping intervals joined."""
    events = [(t, 0, t) for t in heartbeat_times(heartbeats)] + [(r["restore_time"], 1, r) for r in restores]
    events.sort(key=lambda e: (e[0], e[1]))
    record = []  # intervals in the order written; the current interval is the last
    states = [(None, [])]  # (time, the record after the events up to that time)
    for t, kind, x in events:
        if kind == 0:
            if record and t - record[-1][1] <= HEARTBEAT_GAP:
                record[-1] = (record[-1][0], t)
            else:
                record.append((t, t))
        else:
            b = x["backup_time"]
            if not b <= t:
                raise _err("a backup is older than its restore")
            record = list([rec for when, rec in states if when is None or when <= b][-1])
            record.append((b, t))
        states.append((t, list(record)))
    return _normalize(record)


def downtime(alive, start, end):
    """The part of [start, end] that no interval of the running record covers."""
    covered = 0
    for s, e in alive:
        lo, hi = max(s, start), min(e, end)
        if hi > lo:
            covered += hi - lo
    return (end - start) - covered


def verifiable(commit, server):
    """§17.3, §17.11: the header of a commit {seq, digest} (and epoch, when given) a device names, when
    the server can verify it: it is on the current chain (`server.chain`: the headers the server holds,
    from its log and its commit index) and either still in the log (at or after the commit before the
    log floor) or in the index at or after the replay base's position F. Otherwise None."""
    for h in server["chain"]:
        if h["seq"] == commit["seq"]:
            if h["digest"] != commit["digest"] or commit.get("epoch", h["epoch"]) != h["epoch"]:
                return None
            if h["seq"] >= server["log_floor_seq"] - 1 or (h["epoch"], h["seq"]) >= tuple(server["f"]):
                return h
            return None
    return None


def snapshot_form(since, keys, server):
    """§17.11: whether a `state` snapshot request is served as a delta: `since` is a commit the server
    can verify, at or after the account's change-position start, with at most 20,000 keys. Otherwise
    the snapshot is full."""
    if since is None or len(keys) > MAX_SNAPSHOT_KEYS:
        return "full"
    if verifiable(since, server) is None:
        return "full"
    if since["seq"] < server["changes_from"]:
        return "full"
    return "delta"


def absence(case):
    """§17.8–§17.9: what a checked request is answered and what the client does.

    The lineage check comes first (§17.5): a cursor off the current chain where the server keeps its
    digest (in the log, from the commit before the log floor, or in the commit index at or after the
    smaller of F and the log floor) is answered 409 lineage_mismatch, and the client recovers (§6.11).
    Before that the server keeps no digest and cannot tell.

    The stamp counts when present and valid (a stamp that fails verification counts as absent). A
    counted stamp older than 30 days (strictly more than 30 × 86,400,000 ms) answers 410
    history_expired with `away` when its away time (the time since the stamp less the server's
    downtime in that span) is more than 30 days and `outage` otherwise; else a cursor below the log
    floor (seq < floor_seq − 1) answers `floor`, with or without a stamp. The client merges whatever
    it has not sent (`merge`), reconnects silently with nothing to send (`silent`), or proceeds when
    the request is not refused. It takes what changed by a reconnect pull while the cursor is served,
    else by a `state` snapshot from its cursor, which the server serves as a delta or full."""
    now = case["now"]
    alive = server_alive(case.get("heartbeats", ()), case.get("restores", ()))
    stamp = case["stamp_time"] if case.get("stamp_valid", True) else None
    floor_seq = case["floor_seq"]
    below_floor = case["cursor_seq"] < floor_seq - 1
    digest_kept = not below_floor or case["cursor_seq"] >= min(case["f_seq"], floor_seq)
    if digest_kept and not case["cursor_on_chain"]:
        return {"server_alive": alive, "error": "lineage_mismatch"}
    out = {"server_alive": alive, "reason": None, "days": None, "away_days": None, "unavailable_days": None}
    if stamp is not None:
        down = downtime(alive, stamp, now)
        away = (now - stamp) - down
        out.update(days=(now - stamp) // DAY, away_days=away // DAY, unavailable_days=down // DAY)
        if now - stamp > HISTORY_WINDOW:
            out["reason"] = "away" if away > HISTORY_WINDOW else "outage"
    if out["reason"] is None and below_floor:
        out["reason"] = "floor"
    if out["reason"] is None:
        out.update(days=None, away_days=None, unavailable_days=None, client="proceed", catch_up=None, log=None)
        return out
    out["client"] = "merge" if case["unsent"] > 0 else "silent"
    if not below_floor:
        out["catch_up"] = "pull"
    else:
        cursor = {"epoch": 1, "seq": case["cursor_seq"], "digest": "00" * 32}
        server = {"chain": [cursor] if case["cursor_on_chain"] else [], "log_floor_seq": floor_seq,
                  "f": [1, case["f_seq"]], "changes_from": case["changes_from"]}
        out["catch_up"] = "delta" if snapshot_form(cursor, [], server) == "delta" else "state"
    out["log"] = "outage" if out["reason"] == "outage" else "away"
    return out


# ---------------------------------------------------------------------------
# The state snapshot (§17.11)
# ---------------------------------------------------------------------------

def record_key(r):
    return (r["entity"].encode("utf-8"), r["id"].encode("utf-8"), r["field_group"].encode("utf-8"))


def _key_of(r):
    return {"entity": r["entity"], "id": r["id"], "field_group": r["field_group"]}


def wire_record(r):
    """A record as the wire carries it (§4): its key, value and provenance."""
    return {k: r[k] for k in ("entity", "id", "field_group", "value", "provenance")}


def _record_item(r):
    return {"record": wire_record(r)}


def _frontier_pages(frontier):
    ids = sorted(frontier, key=lambda s: s.encode("utf-8"))
    return [{"frontier": ids[i:i + MAX_FRONTIER_PAGE]} for i in range(0, len(ids), MAX_FRONTIER_PAGE)]


def _queue_key_items(queue_keys):
    return [{"queue_key": q} for q in sorted(queue_keys, key=lambda q: (q["episode_id"], q["generation_id"]))]


def _evidence_after(evidence, position):
    """Evidence items by publication position [epoch, seq, index], those published after `position`."""
    return [e["item"] for e in sorted(evidence, key=lambda e: tuple(e["pub"])) if tuple(e["pub"][:2]) > tuple(position)]


def snapshot(server, since=None, keys=()):
    """§17.11: the snapshot items the server serves for a `state` request, and whether they form a
    delta.

    A full snapshot: every record by (entity, id, field_group); the causal frontier in pages of at
    most 4,096 IDs; the queue keys; the evidence published after F; the floor. A delta from `since`: a {record} for every key whose record changed after
    `since`, that was removed after it or that the device lists, or a {record_removed} for such a key
    the server has no record for, in key order; then the frontier pages and queue keys as a full
    snapshot carries them; the evidence published after the later of `since` and F; the floor.

    The floor carries the sync stamp the server issues at the snapshot's head (§17.8), signed with
    the receipt key its key_id names in `server.keys`."""
    form = snapshot_form(since, list(keys), server)
    records = {record_key(r): r for r in server["records"]}
    items = []
    if form == "full":
        items += [_record_item(records[k]) for k in sorted(records)]
    else:
        touched = {}
        for r in server["records"]:
            if r["changed_seq"] > since["seq"]:
                touched[record_key(r)] = _key_of(r)
        for r in server["removals"]:
            if r["seq"] > since["seq"]:
                touched[record_key(r)] = _key_of(r)
        for k in keys:
            touched[record_key(k)] = _key_of(k)
        for k in sorted(touched):
            items.append(_record_item(records[k]) if k in records else {"record_removed": touched[k]})
    items += _frontier_pages(server["frontier"])
    items += _queue_key_items(server["queue_keys"])
    after = tuple(server["f"])
    if form == "delta":
        after = max(after, (since["epoch"], since["seq"]))
    items += _evidence_after(server.get("evidence", ()), after)
    st = server["floor"]["sync_stamp"]
    signed = dict(st, mac=stamp_mac(bytes.fromhex(server["keys"][st["key_id"]]), st))
    items.append({"floor": dict(server["floor"], sync_stamp=signed)})
    return form == "delta", items


def manifest(items):
    """§3.7: {item_count, snapshot_digest}, the digest chained over every item."""
    return {"item_count": len(items), "snapshot_digest": c.chain_digest(items).hex()}


_ORDER = {"record": 0, "record_removed": 0, "frontier": 1, "queue_key": 2, "accepted": 3, "decision": 3,
          "seal": 3, "cut_coverage": 3, "floor": 5}


def check_snapshot(items, given_manifest):
    """A device's checks before it applies a `state` snapshot: the manifest covers every item; the
    items come in §17.11's order (records and removals by key, frontier pages of at most 4,096 IDs,
    queue keys, evidence, then one floor last)."""
    if given_manifest != manifest(items):
        raise _err("the manifest does not cover the items", "invalid_snapshot")
    stage, last_key = -1, None
    for i, it in enumerate(items):
        if not isinstance(it, dict) or len(it) != 1:
            raise _err("an item has one member", "invalid_snapshot")
        (kind, body), = it.items()
        if kind not in _ORDER:
            raise _err("unknown item %s" % kind, "invalid_snapshot")
        rank = _ORDER[kind]
        if rank < stage or (kind == "floor" and i != len(items) - 1):
            raise _err("items out of order", "invalid_snapshot")
        stage = rank
        if rank == 0:
            k = record_key(body)
            if last_key is not None and not last_key < k:
                raise _err("records out of order", "invalid_snapshot")
            last_key = k
        if kind == "frontier" and (not body or len(body) > MAX_FRONTIER_PAGE):
            raise _err("a frontier page holds 1 to 4,096 IDs", "invalid_snapshot")
    if not items or "floor" not in items[-1]:
        raise _err("a snapshot ends with its floor", "invalid_snapshot")


def apply_snapshot(device, delta, items):
    """A device applying a checked snapshot: a full one replaces its records; a delta changes them by
    its items. Either way its causal frontier and queue keys become the snapshot's."""
    records = {} if not delta else {record_key(r): r for r in device["records"]}
    frontier, queue_keys = [], []
    for it in items:
        (kind, body), = it.items()
        if kind == "record":
            records[record_key(body)] = body
        elif kind == "record_removed":
            records.pop(record_key(body), None)
        elif kind == "frontier":
            frontier += body
        elif kind == "queue_key":
            queue_keys.append(body)
    return {"records": [records[k] for k in sorted(records)],
            "frontier": sorted(frontier, key=lambda s: s.encode("utf-8")), "queue_keys": queue_keys}


# ---------------------------------------------------------------------------
# The recovery fork (§17.11, §17.14, §17.18)
# ---------------------------------------------------------------------------


def device_state(steps, recovery_floor):
    """What a device keeps for a later fork, from the steps it applied: the digests it holds (its
    retained seals and its cursor), the record keys each commit carried, its fork floor and cursor.

    - `protocol2_from {seq, digest}`: the cursor at which the library first ran protocol 2; the fork
      floor (earlier commits have no recorded keys).
    - `pull {seq, digest, keys}`: a pulled commit, its keys recorded at its own seq.
    - `delta {since, head, digest, keys, seals}`: keys recorded at the head; the fork floor stays.
    - `full {head, digest, seals}`: the records replaced wholesale: the recorded keys are cleared and
      the fork floor becomes the head. Its seals stay as evidence, never as fork candidates.
    The device prunes seals and keys published at or before the recovery floor it applied."""
    held, keys, fork_floor, cursor = {}, {}, None, None
    for step in steps:
        (kind, s), = step.items()
        if kind == "protocol2_from":
            fork_floor = cursor = s["seq"]
            held[s["seq"]] = s["digest"]
        elif kind == "pull":
            cursor = s["seq"]
            held[s["seq"]] = s["digest"]
            keys[s["seq"]] = list(s["keys"])
        elif kind == "delta":
            if s["since"] != cursor:
                raise _err("a delta starts at the device's cursor")
            cursor = s["head"]
            held[s["head"]] = s["digest"]
            for x in s.get("seals", ()):
                held[x["seq"]] = x["digest"]
            keys[s["head"]] = keys.get(s["head"], []) + list(s["keys"])
        elif kind == "full":
            cursor = fork_floor = s["head"]
            keys = {}
            held[s["head"]] = s["digest"]
            for x in s.get("seals", ()):
                held[x["seq"]] = x["digest"]
        else:
            raise _err("unknown device step %s" % kind)
    floor_seq = recovery_floor[1]
    held = {q: d for q, d in held.items() if q > floor_seq or q == cursor}
    keys = {q: k for q, k in keys.items() if q > floor_seq}
    return {"held": held, "keys": keys, "fork_floor": fork_floor, "cursor": cursor}


def fork_chain(state):
    """§17.14: the chain a recovering device sends: its cursor, then for k = 0, 1, 2, … the latest
    commit it holds at or below cursor − 2^k, and last the earliest commit it holds at or after its
    fork floor; at most 64. What it holds is what pruning at the recovery floor left (device_state)."""
    held = sorted(q for q in state["held"] if q >= state["fork_floor"])
    cursor = state["cursor"]
    chain = [cursor]
    k = 0
    while len(chain) < MAX_CHAIN:
        target = max(cursor - 2 ** k, held[0])
        below = [q for q in held if q <= target and q < chain[-1]]
        if not below:
            break
        chain.append(below[-1])
        k += 1
    return [{"seq": q, "digest": state["held"][q]} for q in chain]


def fork_answer(server, chain):
    """§17.14: the server's answer to a recovery snapshot request: `cursor` when the device's cursor
    (the chain's first entry) is a commit of the current chain; else `fork` at the latest other listed
    commit of the current chain at or after F; else `full`. Returns (answer, header or None)."""
    h = verifiable(chain[0], server)
    if h is not None:
        return "cursor", h
    for entry in chain[1:]:  # latest first
        h = verifiable(entry, server)
        if h is not None and (h["epoch"], h["seq"]) >= tuple(server["f"]):
            return "fork", h
    return "full", None


def fork_keys(state, fork_seq):
    """§17.14: the keys the device lists for the fork delta: every key a commit after the fork carried
    (a delta's at its head), sorted, without repeats."""
    out = {}
    for q, ks in state["keys"].items():
        if q > fork_seq:
            for k in ks:
                out[record_key(k)] = _key_of(k)
    return [out[k] for k in sorted(out)]


def recover(case):
    """A recovery fork case end to end: the device's chain, the server's answer, the keys, and the
    device's records once it has caught up (a pull from its cursor, a delta from the fork with its
    keys, or a full snapshot), which must be the server's."""
    dev = case["device"]
    state = device_state(dev["steps"], dev["recovery_floor"])
    chain = fork_chain(state)
    answer, at = fork_answer(case["server"], chain)
    keys = fork_keys(state, at["seq"]) if answer == "fork" else []
    delta, items = snapshot(case["server"], at, keys)
    after = apply_snapshot({"records": dev["records"]}, delta, items)
    return {"fork_floor": state["fork_floor"], "chain": chain, "answer": answer,
            "fork": at if answer == "fork" else None, "keys": keys,
            "records_after": [wire_record(r) for r in after["records"]]}


# ---------------------------------------------------------------------------
# Cut coverage on a phone that prunes (§17.12, §17.18)
# ---------------------------------------------------------------------------


class Phone(object):
    """What a protocol-2 phone holds for cut coverage and what it displays.

    It applies pulls (nodes with their edges, times and publication positions; the identity merges
    and history records the pull carried; the server's cut_coverage answers), attaches by a
    snapshot, prunes at a floor, and holds pending facts. `walk=True` is the unpruned graph oracle:
    it never prunes and lets a removal hide what its causal past holds instead of its list.

    - A removal hides X exactly when X is in its covered list and the removal currently applies to
      X's episode (its episode's root is X's), unless a restore cancelled it.
    - A clear or reset covers a retained X when X is in its causal past over retained nodes, and a
      pruned X (or one the phone never held) exactly when X is not in its uncovered answer.
    - Pruning at a floor deletes a node published at or before it, learned before the oldest outbox
      entry was authored and named by no outbox entry; before it does, each retained clear and reset
      adds the nodes about to go that it does not cover to its uncovered list, and raises `through`
      to the floor. A node an outbox entry held back at an earlier pruning at the same floor goes at
      a later one, so every pruning extends the lists, whatever `through` already is.
    - Displayed history of a root episode with pending facts: its record's time, the entries a
      pending restore brings back (from the removal's list, unless another accepted cut hides them)
      and pending entries, less what a pending cut covers (what was known when it was authored); an
      accepted reset's cut of one of the phone's own sessions: the newest export it covers."""

    def __init__(self, walk=False):
        self.walk = walk
        self.nodes = {}  # id -> node (retained or pruned)
        self.pruned = set()
        self.clock = 0
        self.merged = {}
        self.history = {}
        self.lists = {}  # removal -> {node: time}
        self.through = {}  # clear or reset -> through seq
        self.uncovered = {}  # clear or reset -> set of nodes
        self.exports = {}  # own session -> {ordinal: node}, kept whatever is pruned
        self.outbox = []

    # -- events ----------------------------------------------------------------

    def apply(self, event):
        (kind, e), = event.items()
        self.clock += 1
        if kind == "snapshot":
            self.nodes, self.pruned, self.lists, self.through, self.uncovered = {}, set(), {}, {}, {}
            self.history = {}
        if kind in ("pull", "snapshot"):
            for n in e["nodes"]:
                n = dict(n, clock=self.clock)
                self.nodes[n["id"]] = n
                ex = n.get("export")
                if ex is not None and n.get("own"):
                    self.exports.setdefault(ex["session"], {})[ex["ordinal"]] = n["id"]
            if "merged" in e:
                self.merged = dict(e["merged"])
            if "history" in e:
                self.history = dict(e["history"])
            for a in e.get("cut_coverage", ()):
                if "covered" in a:
                    self.lists[a["cut"]] = {x["node"]: x["time"] for x in a["covered"]}
                else:
                    self.uncovered.setdefault(a["cut"], set()).update(a["uncovered"])
                    self.through[a["cut"]] = max(self.through.get(a["cut"], 0), a["through"][1])
            self.outbox = [p for p in self.outbox if p["id"] not in self.nodes]
            if e.get("floor") is not None and not self.walk:
                self.prune(e["floor"])
        elif kind == "pending":
            self.outbox.append(dict(e, clock=self.clock))
        else:
            raise _err("unknown phone event %s" % kind)

    def prune(self, floor):
        oldest = min([p["clock"] for p in self.outbox] or [None], key=lambda v: float("inf") if v is None else v)
        named = {p.get("restore") for p in self.outbox}
        going = [n for n in self.nodes.values() if n["id"] not in self.pruned and n["pub"] <= floor
                 and (oldest is None or n["clock"] < oldest) and n["id"] not in named]
        for cut in self._retained_cuts(("clear", "reset")):
            domain = "entry" if cut["cut"] == "clear" else "export"
            past = self._past(cut["id"])
            for n in going:
                if n.get(domain) and n["id"] not in past:
                    self.uncovered.setdefault(cut["id"], set()).add(n["id"])
            self.through[cut["id"]] = max(self.through.get(cut["id"], 0), floor)
        for n in going:
            self.pruned.add(n["id"])
            self.lists.pop(n["id"], None)
            self.through.pop(n["id"], None)
            self.uncovered.pop(n["id"], None)

    # -- coverage --------------------------------------------------------------

    def _retained(self, x):
        return x in self.nodes and x not in self.pruned

    def _retained_cuts(self, kinds):
        return [n for n in self.nodes.values() if n.get("cut") in kinds and self._retained(n["id"])]

    def _past(self, x):
        """The causal past of x over retained nodes."""
        seen, stack = set(), [x]
        while stack:
            for d in self.nodes[stack.pop()]["edges"]:
                if d not in seen and self._retained(d):
                    seen.add(d)
                    stack.append(d)
        return seen

    def root(self, e):
        while e in self.merged:
            e = self.merged[e]
        return e

    def covers(self, cut, x):
        if self._retained(x) or self.walk:
            return x in self._past(cut)
        return x not in self.uncovered.get(cut, ())

    def _list(self, removal):
        if not self.walk:
            return self.lists.get(removal, {})
        ep = self.root(self.nodes[removal]["episode"])
        past = self._past(removal)
        return {x: self.nodes[x]["time"] for x in past
                if self.nodes[x].get("entry") and self.root(self.nodes[x]["episode"]) == ep}

    def _cancelled(self):
        out = {n["restore"] for n in self.nodes.values() if n.get("restore") and self._retained(n["id"])}
        return out | {p["restore"] for p in self.outbox if p.get("restore")}

    def _hidden(self, x, ep, besides):
        cancelled = self._cancelled()
        for r in self._retained_cuts(("removal",)):
            if r["id"] != besides and r["id"] not in cancelled and self.root(r["episode"]) == ep \
                    and x in self._list(r["id"]):
                return True
        return any(self.covers(c["id"], x) for c in self._retained_cuts(("clear",)))

    def displayed_history(self, ep):
        pending = [p for p in self.outbox if p.get("clear") or self.root(p.get("episode", "")) == ep]
        if not pending:
            return self.history.get(ep)
        visible = []
        if self.history.get(ep) is not None:
            visible.append((self.history[ep], 0))
        for p in pending:
            r = p.get("restore")
            if r is not None and self._retained(r):
                for x, t in sorted(self._list(r).items()):
                    if not self._hidden(x, ep, r):
                        visible.append((t, self.nodes[x]["clock"] if x in self.nodes else 0))
            if p.get("entry"):
                visible.append((p["time"], p["clock"]))
        for p in pending:
            if p.get("clear") or p.get("remove"):
                visible = [v for v in visible if v[1] >= p["clock"]]
        return max(t for t, _ in visible) if visible else None

    def reset_ordinal(self, reset, session):
        for ordinal in sorted(self.exports.get(session, {}), reverse=True):
            if self.covers(reset, self.exports[session][ordinal]):
                return ordinal
        return None

    def displayed(self, episodes):
        resets = []
        for cut in sorted(self._retained_cuts(("reset",)), key=lambda n: n["id"]):
            for s in sorted(self.exports):
                resets.append({"reset": cut["id"], "session": s, "ordinal": self.reset_ordinal(cut["id"], s)})
        return {"history": {e: self.displayed_history(e) for e in sorted(episodes)}, "resets": resets}


def phone_displayed(case, walk=False):
    """A cut_coverage case's phone after its events: the displayed history of the case's episodes
    and each accepted reset's cut of the phone's own sessions."""
    phone = Phone(walk)
    for event in case["phone"]:
        phone.apply(event)
    return phone.displayed(case["episodes"])
