#!/usr/bin/env python3
"""Independent reference for PROTOCOL §11.7: a server library exported as an Android
AntennaPod 3.12.1 database backup and as OPML.

Written from docs/PROTOCOL.md (§11.7 the export, §4 the records, §8.8 statistics) and
Android AntennaPod 3.12.1's own source (tag 3.12.1). It never reads the Go or Swift
exporters. Standard library only; queue keys and the 3.12.1 DDL come from
`ntp_contract.py` and `import_android.py`.

    python3 contract/reference/export_android.py INPUT.json [--db OUT.db] [--roles OUT.json] [--opml OUT.opml]
    python3 contract/reference/export_android.py --from-android ANDROID.db [--db OUT.db] [--roles OUT.json] ...

`INPUT.json` is an export vector's `input` (docs/CONTRACT.md, "Export vectors"); without an
output option the expected result (`expected`) is printed as JSON. `--from-android` takes
the input from an Android file through the import instead (`input_from_android`): the
expectation of a server round trip of a file the import transforms.

The input is what an export reads in its one read transaction: the account's live records
(`{entity, id, field_group, value}`, as the rule vectors' `expected.records` give them),
each podcast's creation rank, the catalog items (`episode_id`, `rowid`, `pub_date`), the
sealed secrets the `credentials` records name (unsealed: `{username, password}`), the
export's start time and the browser's UTC offset in minutes.

Every rule applied here is stated in §11.7.
"""

import datetime
import functools
import json
import os
import re
import sqlite3
import sys
import uuid as uuidlib

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import import_android as ia  # noqa: E402  (the 3.12.1 DDL)
import ntp_contract as nc  # noqa: E402

USER_VERSION = 3110000
INT32_MIN, INT32_MAX = -2 ** 31, 2 ** 31 - 1
MAX_OFFSET_MINUTES = 14 * 60
SHOWN_STATES = ("subscribed", "archived", "not_subscribed")
STATE_CODES = {"subscribed": 0, "not_subscribed": 1, "archived": 2}
ACTION_CODES = {"global": 0, "inbox": 1, "nothing": 2, "queue": 3}
FUNDING_TITLE_SEPARATOR = "\u001f"
FUNDING_ENTRIES_SEPARATOR = "\u001e"
OPML_TITLE = "NotTennaPod Subscriptions"
MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")

def _columns(table):
    """The columns of a 3.12.1 table, in DDL order."""
    for ddl in ia.SCHEMA_3_12_1 + [ia.EXPORT_TABLE_DDL]:
        m = re.match(r"CREATE TABLE (\w+) ?\((.*)\)$", ddl)
        if m and m.group(1) == table:
            return [c.strip().split()[0] for c in m.group(2).split(",")]
    raise KeyError(table)


TABLES = ("android_metadata", "Feeds", "FeedItems", "FeedMedia", "DownloadLog", "Queue", "SimpleChapters",
          "Favorites", ia.EXPORT_TABLE)
SCHEMA = ia.SCHEMA_3_12_1 + [ia.EXPORT_TABLE_DDL]
COLUMNS = {t: _columns(t) for t in TABLES}


class ExportError(Exception):
    """The export fails with a reason (PROTOCOL §11.7); nothing is written."""

    def __init__(self, reason, detail=""):
        Exception.__init__(self, "%s: %s" % (reason, detail) if detail else reason)
        self.reason = reason


# ---------------------------------------------------------------------------
# Small value helpers
# ---------------------------------------------------------------------------

def _int(v):
    """A JSON integer, else None (booleans are not integers)."""
    return v if isinstance(v, int) and not isinstance(v, bool) else None


def _str(v):
    return v if isinstance(v, str) else None


def clamp32(n):
    """Android's FeedMedia int columns: values beyond 32 bits are clamped to the bound."""
    return max(INT32_MIN, min(INT32_MAX, n))


def _decimal(v):
    """`metadata.media.size` is a decimal string; anything else counts as 0."""
    if isinstance(v, str) and re.fullmatch(r"-?[0-9]+", v):
        return int(v)
    return 0


def payment_link(funding):
    """FeedFunding.getPaymentLinksAsString: `url` U+001F `content`, joined by U+001E; NULL
    when there is no entry; an absent url or content is the text "null", as Java's
    StringBuilder.append(null) writes it."""
    if not isinstance(funding, list) or not funding:
        return None
    parts = []
    for f in funding:
        f = f if isinstance(f, dict) else {}
        url, content = _str(f.get("url")), _str(f.get("content"))
        parts.append(("null" if url is None else url) + FUNDING_TITLE_SEPARATOR
                     + ("null" if content is None else content))
    return FUNDING_ENTRIES_SEPARATOR.join(parts)


def _offset(inp):
    off = inp.get("utc_offset_minutes")
    if off is None:
        return 0
    if _int(off) is None or abs(off) > MAX_OFFSET_MINUTES:
        raise ExportError("invalid_request", "utc_offset_minutes must be an integer within ±840")
    return off


def _local(export_time, offset_minutes):
    """The export's start time as a naive date-time in the browser's fixed offset."""
    secs = export_time // 1000  # floor: the second the export started in
    return datetime.datetime(1970, 1, 1) + datetime.timedelta(seconds=secs + offset_minutes * 60)


def file_name(kind, export_time, offset_minutes):
    """The phone's file names, dated yyyy-MM-dd in the browser's offset."""
    d = _local(export_time, offset_minutes).strftime("%Y-%m-%d")
    return ("NotTennaPodBackup-%s.db" if kind == "android_db" else "nottennapod-feeds-%s.opml") % d


def date_created(export_time, offset_minutes):
    """OpmlWriter's `dd MMM yy HH:mm:ss Z`, Locale.US, in the browser's offset."""
    t = _local(export_time, offset_minutes)
    sign = "+" if offset_minutes >= 0 else "-"
    a = abs(offset_minutes)
    return "%02d %s %02d %02d:%02d:%02d %s%02d%02d" % (t.day, MONTHS[t.month - 1], t.year % 100, t.hour, t.minute,
                                                       t.second, sign, a // 60, a % 60)


# ---------------------------------------------------------------------------
# The library: what the export reads
# ---------------------------------------------------------------------------

class Library(object):
    """The input, indexed: live records by (entity, id) and field group, ranks, catalog."""

    def __init__(self, inp):
        self.inp = inp
        self.records = {}
        for r in inp.get("records", []):
            if r.get("tombstone"):
                continue
            self.records.setdefault((r["entity"], r["id"]), {})[r["field_group"]] = r["value"]
        self.ranks = inp.get("podcast_ranks", {})
        self.catalog = {c["episode_id"]: c for c in inp.get("catalog", [])}
        self.secrets = inp.get("secrets", {})
        self.export_time = inp["export_time"]
        self.offset = _offset(inp)

    def ids(self, entity):
        return sorted(i for (e, i) in self.records if e == entity)

    def group(self, entity, eid, group):
        return self.records.get((entity, eid), {}).get(group)

    def value(self, entity, eid, group, member):
        v = self.group(entity, eid, group)
        return v.get(member) if isinstance(v, dict) else None


def shown_podcasts(lib):
    """The exported podcasts (subscribed, archived, not_subscribed) in (creation rank, ID)
    order: Feeds.id 1..P. A podcast without a rank sorts as rank -1 (PodcastRanks)."""
    ids = [p for p in lib.ids("podcast") if lib.value("podcast", p, "subscription", "state") in SHOWN_STATES]
    return sorted(ids, key=lambda p: (lib.ranks.get(p, -1), p))


def stored_episodes(lib, feed_ids):
    """Stored episodes of the exported podcasts in base-number order: catalogued ones by
    (catalog rowid, episode ID), then the uncatalogued (listening placeholders) by ID."""
    out = []
    for e in lib.ids("episode"):
        identity = lib.group("episode", e, "identity")
        if not isinstance(identity, dict) or identity.get("merged_into") is not None:
            continue
        if identity.get("podcast_id") not in feed_ids:
            continue
        out.append(e)
    big = 1 << 62

    def key(e):
        c = lib.catalog.get(e)
        return (c["rowid"] if c is not None else big, e)
    return sorted(out, key=key)


class Episode(object):
    """One stored episode's derived values (§11.7)."""

    def __init__(self, lib, eid):
        g = lambda group: lib.group("episode", eid, group)  # noqa: E731
        self.id = eid
        identity = g("identity")
        self.podcast_id = identity.get("podcast_id")
        occ = identity.get("occurrence") if isinstance(identity.get("occurrence"), dict) else {}
        self.occurrence = occ
        self.metadata = g("metadata")
        meta = self.metadata if isinstance(self.metadata, dict) else None
        # Media: with a metadata record, its media (an object with a non-empty URL);
        # without one, the occurrence's enclosure. A metadata record without media never
        # falls back to the occurrence.
        self.media = None
        if meta is not None:
            m = meta.get("media")
            if isinstance(m, dict) and isinstance(m.get("url"), str) and m["url"] != "":
                self.media = {"url": m["url"], "size": _decimal(m.get("size")), "mime_type": _str(m.get("mime_type")),
                              "duration": _int(m.get("duration"))}
        enclosure = _str(occ.get("enclosure_url")) or None
        if meta is None and enclosure is not None:
            self.media = {"url": enclosure, "size": 0, "mime_type": None, "duration": None}
        # The media row's address: the media's; without media, the enclosure the episode was
        # registered with (the feed's own address, which Android keeps on its media row when a
        # refresh drops the enclosure); NULL only when no enclosure is known.
        self.address = self.media["url"] if self.media is not None else enclosure
        self.title = _str(meta.get("title")) if meta is not None else _str(occ.get("title"))
        # pubDate: the feed's date, else the catalog's effective date, else the occurrence's
        # publication time, else 0 (never the export or projection time). A date from the
        # catalog is one the feed never gave (the server's first sight of the episode): the
        # roles sidecar marks the row never_dated.
        pub = _int(meta.get("pub_date")) if meta is not None else None
        self.never_dated = False
        if pub is None and eid in lib.catalog:
            pub = lib.catalog[eid]["pub_date"]
            self.never_dated = True
        if pub is None:
            pub = _int(occ.get("publication_time"))
        self.pub_date = pub if pub is not None else 0
        guid = _str(occ.get("guid"))
        self.guid = guid if guid else None
        ps = (g("play_state") or {}).get("play_state")
        self.read = {"new": -1, "played": 1}.get(ps, 0)
        self.position = _int((g("position") or {}).get("position")) or 0
        self.played_ms = _int((g("played_time") or {}).get("played_ms")) or 0
        self.last_played = _int((g("last_played") or {}).get("time")) or 0
        self.history = _int((g("history") or {}).get("time"))
        measured = g("measured_duration")
        self.measured = _int(measured.get("duration_ms")) if isinstance(measured, dict) else None
        self.has_measured = isinstance(measured, dict)
        units = (g("statistics_units") or {}).get("units")
        self.units = sorted([u for u in units if isinstance(u, dict)], key=lambda u: u["id"]) \
            if isinstance(units, list) else []
        self.favorite = (g("favorite") or {}).get("on") is True
        self.queue_key = None
        if (g("queue_membership") or {}).get("in_queue") is True:
            key = _str((g("queue_position") or {}).get("key"))
            if key is not None and nc.is_valid_queue_key(key):
                self.queue_key = key
        self.chapters = meta.get("chapters") if meta is not None else None

    def duration(self):
        """R-duration: the measured duration whenever its record exists (zero included), else
        the media's duration, else 0; clamped."""
        if self.has_measured:
            d = self.measured or 0
        elif self.media is not None:
            d = self.media["duration"] or 0
        else:
            d = 0
        return clamp32(d)

    def has_media_row(self):
        """R-media: media, or retained listening state."""
        return (self.media is not None or self.position > 0 or self.played_ms > 0 or self.last_played > 0
                or self.history is not None or self.has_measured or len(self.units) > 0)


# ---------------------------------------------------------------------------
# The database export
# ---------------------------------------------------------------------------

def _feed_row(lib, pid, feed_id):
    md = lib.group("podcast", pid, "metadata")
    meta = md if isinstance(md, dict) else {}
    status = lib.group("podcast", pid, "refresh_status")
    status = status if isinstance(status, dict) else {}
    policy = lib.group("podcast", pid, "policy")
    policy = policy if isinstance(policy, dict) else {}
    username = password = None
    secret_id = lib.value("podcast", pid, "credentials", "secret_id")
    if lib.group("podcast", pid, "credentials") is not None:
        secret = lib.secrets.get(secret_id) if isinstance(secret_id, str) else None
        if not isinstance(secret, dict):
            # The secret does not open: a database export fails rather than writing a backup
            # that breaks this subscription on restore (OPML carries no credentials).
            raise ExportError("credentials_unavailable", "the credentials of a podcast cannot be read")
        username, password = _str(secret.get("username")), _str(secret.get("password"))
    last_attempt = _int(status.get("last_attempt"))
    keep = policy.get("keep_updated")
    return {
        "id": feed_id,
        "title": _str(meta.get("title")),
        "custom_title": None,
        "file_url": None,
        "download_url": _str(lib.value("podcast", pid, "identity", "refresh_url")),
        "downloaded": last_attempt if last_attempt is not None else lib.export_time,
        "link": _str(meta.get("link")),
        "description": _str(meta.get("description")),
        "payment_link": payment_link(meta.get("funding")),
        "last_update": None,
        "language": _str(meta.get("language")),
        "author": _str(meta.get("author")),
        "image_url": _str(meta.get("image_url")),
        "type": _str(meta.get("type")),
        "feed_identifier": None,
        "auto_download": 1,
        "username": username,
        "password": password,
        "include_filter": "",
        "exclude_filter": "",
        "minimal_duration_filter": -1,
        "keep_updated": 0 if keep is False else 1,
        "is_paged": 1 if meta.get("paged") is True else 0,
        "next_page_link": _str(meta.get("next_page_url")),
        "hide": "",
        "sort_order": None,
        "last_update_failed": 1 if status.get("error") is not None else 0,
        "auto_delete_action": 0,
        "feed_playback_speed": -1,  # REAL: stored as -1.0 by the column's affinity
        "feed_skip_silence": 1,
        "feed_volume_adaption": 0,
        "tags": "#root",
        "feed_skip_intro": 0,
        "feed_skip_ending": 0,
        "episode_notification": 0,
        "state": STATE_CODES[lib.value("podcast", pid, "subscription", "state")],
        "new_episodes_action": ACTION_CODES.get(policy.get("new_episodes_action"), 0),
    }


def _item_row(ep, item_id, feed_id):
    meta = ep.metadata if isinstance(ep.metadata, dict) else {}
    transcript_url = _str(meta.get("transcript_url"))
    keep_transcript = bool(transcript_url)  # only with a non-empty URL
    return {
        "id": item_id,
        "title": ep.title,
        "pubDate": ep.pub_date,
        "read": ep.read,
        "link": _str(meta.get("link")),
        "description": _str(meta.get("description")),
        "payment_link": _str(meta.get("payment_link")),
        "media": None,
        "feed": feed_id,
        "has_simple_chapters": 1 if isinstance(meta.get("chapters"), list) else 0,
        "item_identifier": ep.guid,
        "image_url": _str(meta.get("image_url")),
        "auto_download": 1,
        "podcastindex_chapter_url": _str(meta.get("chapter_url")),
        "podcastindex_transcript_type": _str(meta.get("transcript_type")) if keep_transcript else None,
        "podcastindex_transcript_url": transcript_url if keep_transcript else None,
        "social_interact_url": _str(meta.get("social_interact_url")),
    }


def _unit_item_row(ep, unit, item_id, feed_id):
    """A unit carries its episode's metadata (Android shows it as the episode's), with its own
    PLAYED flag; chapters stay on the episode's own row."""
    row = _item_row(ep, item_id, feed_id)
    row.update({"read": 1 if unit.get("played") is True else 0, "has_simple_chapters": 0, "auto_download": 0})
    return row


def _media_row(ep, media_id, item_id):
    m = ep.media
    return {
        "id": media_id, "duration": ep.duration(), "file_url": None,
        "download_url": ep.address, "downloaded": 0, "position": clamp32(ep.position),
        "filesize": m["size"] if m is not None else 0, "mime_type": m["mime_type"] if m is not None else None,
        "playback_completion_date": ep.history if ep.history is not None else 0, "feeditem": item_id,
        "played_duration": clamp32(ep.played_ms), "has_embedded_picture": 0, "last_played_time": ep.last_played,
    }


def _unit_media_row(ep, unit, item_id):
    m = ep.media
    history = _int(unit.get("history"))
    return {
        "id": item_id, "duration": clamp32(_int(unit.get("duration_ms")) or 0), "file_url": None,
        "download_url": ep.address, "downloaded": 0,
        "position": clamp32(_int(unit.get("position")) or 0), "filesize": m["size"] if m is not None else 0,
        "mime_type": m["mime_type"] if m is not None else None,
        "playback_completion_date": history if history is not None else 0, "feeditem": item_id,
        "played_duration": clamp32(_int(unit.get("played_ms")) or 0), "has_embedded_picture": 0,
        "last_played_time": _int(unit.get("last_played")) or 0,
    }


def _table_row(item, media, role, feed_url, episode=None, ep=None):
    """The export table's row for one FeedItems row (§11.7, "The export table"): what the file
    holds for it (feed and its address, date, media row), and for an episode row the server's episode: its
    registered occurrence, whether its date is the catalog's, whether its media row holds its
    metadata's media, that media's duration and its measured duration (zero included)."""
    r = {c: None for c in ia.EXPORT_TABLE_COLUMNS}
    r.update({"id": item["id"], "role": role, "episode": episode, "feed": item["feed"], "feed_url": feed_url,
              "pub_date": item["pubDate"]})
    if media is not None:
        r.update({"media_id": media["id"], "download_url": media["download_url"], "filesize": media["filesize"],
                  "mime_type": media["mime_type"], "duration": media["duration"]})
    if ep is not None:
        occ = ep.occurrence
        r.update({"e0": 1 if ep.id.startswith("e0:") else 0, "k": _str(occ.get("k")), "v": _str(occ.get("v")), "guid": _str(occ.get("guid")),
                  "enclosure_url": _str(occ.get("enclosure_url")), "title": _str(occ.get("title")),
                  "publication_time": _int(occ.get("publication_time")), "never_dated": 1 if ep.never_dated else 0,
                  "media": 1 if ep.media is not None else 0,
                  "media_duration": ep.media["duration"] if ep.media is not None else None,
                  "measured_duration": (ep.measured or 0) if ep.has_measured else None})
    return r


def _chapter_start(v):
    if isinstance(v, str) and re.fullmatch(r"-?[0-9]+", v):
        return int(v)
    return _int(v) or 0


def export_database(inp):
    """The Android rows (per table, in id order), the roles sidecar and the ID map.
    Raises ExportError."""
    lib = Library(inp)
    podcasts = shown_podcasts(lib)
    feed_of = {p: i + 1 for i, p in enumerate(podcasts)}
    rows = {t: [] for t in TABLES}
    rows["android_metadata"].append({"locale": "en_US"})
    header = {c: None for c in ia.EXPORT_TABLE_COLUMNS}
    header.update({"id": 0, "role": "format", "version": ia.EXPORT_TABLE_VERSION})
    rows[ia.EXPORT_TABLE].append(header)
    for p in podcasts:
        rows["Feeds"].append(_feed_row(lib, p, feed_of[p]))
    feed_url = {f["id"]: f["download_url"] for f in rows["Feeds"]}

    episodes = [Episode(lib, e) for e in stored_episodes(lib, feed_of)]
    # Pass 1: in base-number order each episode takes a block of IDs: its units' first, in
    # unit-ID order, then its own, so the episode rows keep the base numbers' relative order
    # and each episode's row has a higher ID than its units' (prefix sums over the unit
    # counts). Every media row has its item's ID.
    item_of, unit_ids = {}, {}
    counter = 0
    for ep in episodes:
        unit_ids[ep.id] = list(range(counter + 1, counter + 1 + len(ep.units)))
        counter += len(ep.units) + 1
        item_of[ep.id] = counter
    roles = []
    chapter_id = 0
    queued, favorites = [], []
    for ep in episodes:
        feed_id = feed_of[ep.podcast_id]
        item_id = item_of[ep.id]
        for unit, uid in zip(ep.units, unit_ids[ep.id]):
            if (_int(unit.get("last_played")) or 0) > ep.last_played:
                # The unit would become the state row on a re-import.
                raise ExportError("unit_after_episode", "a statistics unit was played after its episode")
            item, media = _unit_item_row(ep, unit, uid, feed_id), _unit_media_row(ep, unit, uid)
            rows["FeedItems"].append(item)
            rows["FeedMedia"].append(media)
            rows[ia.EXPORT_TABLE].append(_table_row(item, media, "unit", feed_url[feed_id], episode=item_id))
            roles.append({"id": uid, "role": "unit", "episode": item_id})
        item = _item_row(ep, item_id, feed_id)
        media = _media_row(ep, item_id, item_id) if ep.has_media_row() else None
        rows["FeedItems"].append(item)
        if media is not None:
            rows["FeedMedia"].append(media)
        rows[ia.EXPORT_TABLE].append(_table_row(item, media, "episode", feed_url[feed_id], ep=ep))
        role = {"id": item_id, "role": "episode"}
        if ep.never_dated:
            role["never_dated"] = True
        roles.append(role)
        if isinstance(ep.chapters, list):
            for c in ep.chapters:
                c = c if isinstance(c, dict) else {}
                chapter_id += 1
                rows["SimpleChapters"].append({"id": chapter_id, "title": _str(c.get("title")),
                                               "start": _chapter_start(c.get("start")), "feeditem": item_id,
                                               "link": _str(c.get("link")), "image_url": _str(c.get("image_url"))})
        if ep.queue_key is not None:
            queued.append((ep.queue_key, ep.id, item_id, feed_id))
        if ep.favorite:
            favorites.append((feed_id, item_id))

    # Queue: in (queue key, episode ID) order, ids 0..n-1 as Android's setQueue writes them.
    def by_key(a, b):
        c = nc.compare_queue_keys(a[0], b[0])
        return c if c != 0 else (a[1] > b[1]) - (a[1] < b[1])
    for i, (_, _, item_id, feed_id) in enumerate(sorted(queued, key=functools.cmp_to_key(by_key))):
        rows["Queue"].append({"id": i, "feeditem": item_id, "feed": feed_id})
    for i, (feed_id, item_id) in enumerate(sorted(favorites), 1):
        rows["Favorites"].append({"id": i, "feeditem": item_id, "feed": feed_id})
    for t in ("FeedItems", "FeedMedia", ia.EXPORT_TABLE):
        rows[t].sort(key=lambda r: r["id"])
    roles.sort(key=lambda r: r["id"])
    return {
        "file_name": file_name("android_db", lib.export_time, lib.offset),
        "user_version": USER_VERSION,
        "tables": rows,
        "roles": roles,
        "ids": {"feeds": {p: feed_of[p] for p in podcasts}, "items": {e.id: item_of[e.id] for e in episodes}},
    }


# ---------------------------------------------------------------------------
# OPML
# ---------------------------------------------------------------------------

def _valid_xml_char(c):
    o = ord(c)
    return (o in (0x9, 0xA, 0xD) or 0x20 <= o <= 0xD7FF or 0xE000 <= o <= 0xFFFD or 0x10000 <= o <= 0x10FFFF)


def xml_attribute(s):
    for c in s:
        if not _valid_xml_char(c):
            raise ExportError("invalid_xml_character", "U+%04X" % ord(c))
    return (s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")
            .replace("\t", "&#9;").replace("\n", "&#10;").replace("\r", "&#13;"))


def nocase_key(s):
    """SQLite's NOCASE: ASCII A-Z folded, then compared by UTF-8 bytes (code points)."""
    return "".join(chr(ord(c) + 32) if "A" <= c <= "Z" else c for c in s).encode("utf-8", "surrogatepass")


def opml_document(inp):
    """The OPML document's text. Raises ExportError."""
    lib = Library(inp)
    podcasts = shown_podcasts(lib)
    feed_of = {p: i + 1 for i, p in enumerate(podcasts)}
    subscribed = [p for p in podcasts if lib.value("podcast", p, "subscription", "state") == "subscribed"]

    def order(p):
        t = _str(lib.value("podcast", p, "metadata", "title"))
        return (0, b"", feed_of[p]) if t is None else (1, nocase_key(t), feed_of[p])
    lines = ['<?xml version="1.0" encoding="UTF-8" standalone="no"?>', '<opml version="2.0">', "  <head>",
             "    <title>%s</title>" % OPML_TITLE,
             "    <dateCreated>%s</dateCreated>" % date_created(lib.export_time, lib.offset), "  </head>"]
    outlines = []
    for p in sorted(subscribed, key=order):
        title = _str(lib.value("podcast", p, "metadata", "title"))
        url = _str(lib.value("podcast", p, "identity", "refresh_url"))
        if url is None:
            raise ExportError("missing_source", "a subscribed podcast has no feed address")
        text = title if title else url  # getHumanReadableIdentifier
        attrs = [("text", text), ("title", text)]
        ftype = _str(lib.value("podcast", p, "metadata", "type"))
        if ftype is not None:
            attrs.append(("type", ftype))
        attrs.append(("xmlUrl", url))
        link = _str(lib.value("podcast", p, "metadata", "link"))
        if link is not None:
            attrs.append(("htmlUrl", link))
        outlines.append("    <outline %s />" % " ".join('%s="%s"' % (k, xml_attribute(v)) for k, v in attrs))
    if outlines:
        lines += ["  <body>"] + outlines + ["  </body>"]
    else:
        lines.append("  <body />")
    lines.append("</opml>")
    return "\n".join(lines)


def export_opml(inp):
    lib = Library(inp)
    return {"file_name": file_name("opml", lib.export_time, lib.offset), "document": opml_document(inp)}


# ---------------------------------------------------------------------------
# An Android file through the import, then the export (the round trip's expectation)
# ---------------------------------------------------------------------------

ROUND_TRIP_NAMESPACE = "7d2f4c1e-9a3b-4e5d-8f60-1a2b3c4d5e6f"
ROUND_TRIP_IMPORT_TIME = 1767225600000   # 2026-01-01T00:00:00Z
ROUND_TRIP_EXPORT_TIME = 1767312000000   # 2026-01-02T00:00:00Z


def _clean(v):
    """A text value as the import stores it: without URL userinfo (PROTOCOL §9.4)."""
    t = ia._text(v)
    return ia.strip_userinfo(t) if t is not None else None


def _funding(payment_link_text):
    """Android's FeedFunding.extractPaymentLinks, as a podcast metadata record's funding."""
    if payment_link_text is None or payment_link_text.strip() == "":
        return []
    if FUNDING_ENTRIES_SEPARATOR not in payment_link_text and FUNDING_TITLE_SEPARATOR not in payment_link_text:
        return [{"url": payment_link_text, "content": ""}]
    out = []
    for entry in payment_link_text.split(FUNDING_ENTRIES_SEPARATOR):
        parts = entry.split(FUNDING_TITLE_SEPARATOR)
        if parts[0].strip() == "":
            continue
        out.append({"url": parts[0], "content": parts[1] if len(parts) > 1 and parts[1].strip() != "" else ""})
    return out


def _releases(plan, items, media):
    """The release groups of every disputed GUID (import_android.release_groups over the
    same rows the import partitions), keyed by their sorted members: `{index, first, pt}`."""
    out = {}
    for p in plan["podcasts"]:
        by_guid = {}
        for iid in sorted(i for e in p["episodes"] for i in e["source_item_ids"]):
            raw = items[iid].get("item_identifier")
            g = nc.guid_trim(ia.strip_userinfo(raw)) if isinstance(raw, str) else None
            if g is None:
                continue
            m = media.get(iid)
            d = items[iid].get("pubDate")
            by_guid.setdefault(g, []).append({
                "id": iid, "u": ia.normalized_enclosure(m.get("download_url")) if m is not None else None,
                "d": None if d is None else ia._int(d)})
        for occs in by_guid.values():
            rels = ia.release_groups(occs)
            if len(rels) < 2:
                continue
            for i, r in enumerate(rels):
                out[tuple(r["members"])] = {"index": i, "first": r["first"], "pt": r["pt"]}
    return out


def _registered_occurrence(e, first, media, release):
    """The occurrence the import registers an episode with (its identity record): the raw
    evidence of its first row in the import's row order (GUID, enclosure, date, title, each
    without userinfo); for a disputed GUID's release the evidence of the row that created it:
    the earliest release its GUID and date, a later one also its enclosure."""
    ident = e["identity"]
    if release is not None:
        row = release["first"]
        if release["index"] == 0:
            occ = {"k": ident["k"], "v": ident["v"]}
        else:
            m = media[row]
            enc = _clean(m.get("download_url"))
            g = nc.guid_trim(ia.strip_userinfo(first["item_identifier"]))
            occ = {"k": "rss-guid+enclosure", "v": nc.episode_v_guid_enclosure(g, ia.normalized_enclosure(enc)),
                   "enclosure_url": enc}
        occ["guid"] = nc.guid_trim(ia.strip_userinfo(first["item_identifier"]))
        if release["pt"] is not None:
            occ["publication_time"] = release["pt"]
        return occ
    k, v = (ident["k"], ident["v"]) if "v" in ident else ("none", "")
    occ = {"k": k, "v": v}
    raw = first.get("item_identifier")
    guid = nc.guid_trim(ia.strip_userinfo(raw)) if isinstance(raw, str) else None
    if guid is not None:
        occ["guid"] = guid
    fm = media.get(first["id"])
    enc = _clean(fm.get("download_url")) if fm is not None else None
    if enc and k != "none":
        occ["enclosure_url"] = enc
    pub = first.get("pubDate")
    if pub is not None:
        occ["publication_time"] = ia._int(pub)
    title = _clean(first.get("title"))
    if title is not None:
        occ["title"] = title
    return occ


def input_from_android(path, import_time=ROUND_TRIP_IMPORT_TIME, export_time=ROUND_TRIP_EXPORT_TIME,
                       namespace=ROUND_TRIP_NAMESPACE):
    """The export input of the library PROTOCOL §11.5's import makes from an Android file, as
    `import_android.py` expects it (`plan_import`): the records the import writes, the
    podcasts' creation order and the catalog's insertion order. The expectation of a
    round trip of a file the import transforms (merged feeds, skipped feeds, units) is the
    export of this input, independent of the Go code.

    What the import writes, beyond what `import_android` states (docs/CONTRACT.md, "Round
    trips"): podcasts are created in creating-feed-ID order and catalog items inserted in the
    order of each episode's lowest source item ID (so ties in Android's lists keep Android's
    relative order); an episode is registered with its first row's evidence, a disputed
    GUID's release with its creating row's (`_registered_occurrence`); a podcast's metadata
    is its creating feed's; an episode's metadata is its first row's in the import's row
    order (by pubDate, undated last, then item ID), with its media when that row's media row
    has an address; a measured duration only when > 0; secrets from the credentials feed
    (its columns, else its URL's userinfo). A NotTennaPod export whose table the import
    applies (PROTOCOL §11.5, §11.7) gives each episode the table's occurrence and its episode
    row's metadata, with the table's date, media and durations."""
    lib = ia.read_library(path)
    plan = ia.plan_import(lib)
    feeds = {f["id"]: f for f in lib["feeds"]}
    items = {i["id"]: i for i in lib["items"]}
    media = {}
    for m in sorted(lib["media"], key=lambda m: m["id"]):
        media.setdefault(m.get("feeditem"), m)
    records, ranks, catalog, secrets = [], {}, [], {}

    def rec(entity, eid, group, value):
        records.append({"entity": entity, "id": eid, "field_group": group, "value": value})

    def row_order(iid):
        d = items[iid].get("pubDate")
        return (d is None or ia._int(d) == 0, ia._int(d), iid)

    pid_of_item = {}
    episodes = []
    for n, p in enumerate(sorted(plan["podcasts"], key=lambda p: p["creating_feed_id"]), 1):
        pid = nc.podcast_id(namespace, "00000000-0000-4000-8000-%012x" % p["creating_feed_id"])
        gid = nc.generation_id(namespace, pid, "00000000-0000-4000-9000-%012x" % p["creating_feed_id"])
        ranks[pid] = n * 1048576
        feed = feeds[p["creating_feed_id"]]
        rec("podcast", pid, "identity", {"aliases": [{"url": p["url"], "normalized": p["normalized_url"]}],
                                         "refresh_url": p["url"]})
        rec("podcast", pid, "subscription", {"state": p["state"], "generation_id": gid})
        rec("podcast", pid, "policy", {"new_episodes_action": p["new_episodes_action"],
                                       "keep_updated": p["keep_updated"]})
        if p["credentials"]:
            cf = feeds[p["credentials_feed_id"]]
            user, pw = ia._text(cf.get("username")), ia._text(cf.get("password"))
            if not user and not pw:
                info = ia.split_userinfo(cf.get("download_url") or "")[1] or ""
                user, _, pw = info.partition(":")
            sid = "00000000-0000-4000-a000-%012x" % p["creating_feed_id"]
            secrets[sid] = {"username": user or "", "password": pw or ""}
            rec("podcast", pid, "credentials", {"secret_id": sid})
        rec("podcast", pid, "metadata", {
            "revision": "00000000-0000-4000-b000-%012x" % p["creating_feed_id"], "title": _clean(feed.get("title")),
            "description": _clean(feed.get("description")), "author": _clean(feed.get("author")),
            "language": _clean(feed.get("language")), "link": _clean(feed.get("link")),
            "image_url": _clean(feed.get("image_url")), "type": _clean(feed.get("type")),
            "funding": _funding(_clean(feed.get("payment_link"))), "paged": ia._int(feed.get("is_paged")) > 0,
            "next_page_url": _clean(feed.get("next_page_link")), "fetch_time": import_time})
        for e in p["episodes"]:
            episodes.append((pid, gid, e))
    keys = {}
    n_bits = max(8, (2 * len(plan["queue"]) + 1).bit_length())
    for i, iid in enumerate(plan["queue"]):
        keys[iid] = nc.format_queue_key(n_bits, 2 * i + 1)
    releases = _releases(plan, items, media)
    for pid, gid, e in sorted(episodes, key=lambda x: min(x[2]["source_item_ids"])):
        members = e["source_item_ids"]
        table = e.get("export_table")  # a NotTennaPod export's table, applied (§11.7)
        first = items[table["item_id"] if table is not None else min(members, key=row_order)]
        ident = e["identity"]
        k, v = (ident["k"], ident["v"]) if "v" in ident else ("none", "")
        # An e0 identity is a persisted occurrence ID (§3.3): UUIDv5 of the import and the row.
        eid = nc.episode_id(namespace, pid, k, v) if k != "none" else \
            "e0:" + str(uuidlib.uuid5(uuidlib.UUID(namespace), "item:%d" % ident["source_item_id"]))
        if table is not None:
            occ = table["occurrence"]
        else:
            occ = _registered_occurrence(e, first, media, releases.get(tuple(sorted(members))))
        rec("episode", eid, "identity", {"podcast_id": pid, "occurrence": occ})
        fm = media.get(first["id"])
        url = _clean(fm.get("download_url")) if fm is not None else None
        pub = first.get("pubDate")
        duration = ia._int(fm.get("duration")) if fm is not None else None
        meta_pub = ia._int(pub) if pub is not None else None
        if table is not None:
            url = url if table["media"] else None
            duration = table["media_duration_ms"]
            meta_pub = None if table["never_dated"] else meta_pub
        rec("episode", eid, "metadata", {
            "revision": "00000000-0000-4000-c000-%012x" % first["id"], "title": _clean(first.get("title")),
            "description": _clean(first.get("description")), "link": _clean(first.get("link")),
            "pub_date": meta_pub, "image_url": _clean(first.get("image_url")),
            "payment_link": _clean(first.get("payment_link")),
            "media": None if not url else {"url": url, "size": str(ia._int(fm.get("filesize"))),
                                           "mime_type": _clean(fm.get("mime_type")), "duration": duration},
            "chapters": e["chapters"], "chapter_url": _clean(first.get("podcastindex_chapter_url")),
            "transcript_url": _clean(first.get("podcastindex_transcript_url")),
            "transcript_type": _clean(first.get("podcastindex_transcript_type")),
            "social_interact_url": _clean(first.get("social_interact_url")), "fetch_time": import_time})
        catalog.append({"episode_id": eid, "rowid": len(catalog) + 1,
                        "pub_date": ia._int(pub) if pub is not None else import_time})
        rec("episode", eid, "play_state", {"generation_id": gid, "play_state": e["play_state"]})
        rec("episode", eid, "position", {"generation_id": gid, "position": e["position_ms"], "claim_id": None})
        b = e["baseline"]
        if b is not None:
            rec("episode", eid, "played_time", {"generation_id": gid, "played_ms": b["played_ms"]})
            if b["last_played"] is not None:
                rec("episode", eid, "last_played", {"generation_id": gid, "time": b["last_played"]})
        if e["history"] is not None:
            rec("episode", eid, "history", {"generation_id": gid, "time": e["history"]})
        measured = e["duration_ms"] if e["duration_ms"] is not None and e["duration_ms"] > 0 else None
        if table is not None:
            measured = table["measured_duration_ms"]
        if measured is not None:
            rec("episode", eid, "measured_duration", {"generation_id": gid, "duration_ms": measured,
                                                      "installation_id": namespace})
        if e["units"]:
            rec("episode", eid, "statistics_units", {"generation_id": gid, "units": [
                {"id": "u-%010d" % u["source_item_id"], "played_ms": u["played_ms"],
                 "last_played": u["last_played"] or 0, "history": u["history"], "duration_ms": u["duration_ms"],
                 "played": u["played"], "position": u["position_ms"]} for u in e["units"]]})
        rec("episode", eid, "favorite", {"generation_id": gid, "on": e["favorite"]})
        queued = [i for i in members if i in keys]
        if e["queued"] and queued:
            rec("episode", eid, "queue_membership", {"generation_id": gid, "in_queue": True})
            rec("episode", eid, "queue_position", {"generation_id": gid, "key": keys[queued[0]],
                                                   "position_id": namespace})
    records.sort(key=lambda r: (r["entity"], r["id"], r["field_group"]))
    return {"records": records, "podcast_ranks": ranks, "catalog": catalog, "secrets": secrets,
            "export_time": export_time, "utc_offset_minutes": 0}


# ---------------------------------------------------------------------------
# A vector's expected result, and writing the file
# ---------------------------------------------------------------------------

def expected(inp):
    """`{android_db, opml}`, each the result or `{error: reason}`."""
    out = {}
    for kind, fn in (("android_db", export_database), ("opml", export_opml)):
        try:
            out[kind] = fn(inp)
        except ExportError as e:
            out[kind] = {"error": e.reason}
    return out


def write_database(path, result, export_table=True):
    """Writes `export_database`'s rows as an Android 3.12.1 file: the exact 3.12.1 DDL and the
    export table's, explicit IDs, page_size 4096, journal_mode DELETE, user_version 3110000,
    then integrity_check. `export_table=False` leaves the export table out (a plain Android
    file of the same rows, for tests)."""
    for suffix in ("", "-journal", "-wal", "-shm"):
        if os.path.exists(path + suffix):
            os.remove(path + suffix)
    conn = sqlite3.connect(path)
    try:
        conn.execute("PRAGMA page_size = 4096")
        conn.execute("PRAGMA journal_mode = DELETE")
        conn.execute("BEGIN")
        for ddl in SCHEMA if export_table else ia.SCHEMA_3_12_1:
            conn.execute(ddl)
        for t in TABLES if export_table else TABLES[:-1]:
            cols = COLUMNS[t]
            for r in result["tables"][t]:
                conn.execute("INSERT INTO %s (%s) VALUES (%s)" % (t, ",".join(cols), ",".join("?" * len(cols))),
                             [r[c] for c in cols])
        conn.execute("PRAGMA user_version = %d" % USER_VERSION)
        conn.commit()
        if conn.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise ExportError("internal", "integrity_check failed")
        if conn.execute("PRAGMA user_version").fetchone()[0] != USER_VERSION:
            raise ExportError("internal", "user_version")
    finally:
        conn.close()


def roles_sidecar(result):
    """The roles sidecar file (docs/CONTRACT.md, "Export vectors"): `items` lists every
    FeedItems.id once, `{id, role: "episode", never_dated?: true}` or `{id, role: "unit",
    episode}`; a unit takes its episode's mark."""
    return {"format": "nottennapod-export-roles-v1", "items": result["roles"]}


def dumps(obj):
    return json.dumps(obj, indent=1, sort_keys=True, ensure_ascii=False) + "\n"


def main(argv):
    args = argv[1:]
    if args[:1] == ["--from-android"] and len(args) >= 2:
        inp = input_from_android(args[1])
        args = args[1:]
    elif not args or args[0].startswith("-"):
        sys.stderr.write(__doc__.split("\n\n")[2] + "\n")
        return 2
    else:
        with open(args[0], encoding="utf-8") as f:
            inp = json.load(f)
    opts = dict(zip(args[1::2], args[2::2]))
    if not opts:
        sys.stdout.write(dumps(expected(inp)))
        return 0
    try:
        if "--db" in opts or "--roles" in opts:
            db = export_database(inp)
            if "--db" in opts:
                write_database(opts["--db"], db)
            if "--roles" in opts:
                with open(opts["--roles"], "w", encoding="utf-8") as f:
                    f.write(dumps(roles_sidecar(db)))
        if "--opml" in opts:
            with open(opts["--opml"], "w", encoding="utf-8", newline="") as f:
                f.write(opml_document(inp))
    except ExportError as e:
        sys.stderr.write("export failed: %s\n" % e)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
