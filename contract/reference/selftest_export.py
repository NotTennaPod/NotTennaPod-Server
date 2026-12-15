#!/usr/bin/env python3
"""Self-tests for export_android.py (PROTOCOL §11.7: a server library as an Android
AntennaPod 3.12.1 database backup and OPML), and the export vectors.

    python3 contract/reference/selftest_export.py            # run every check, exit 0 on success
    python3 contract/reference/selftest_export.py --write    # regenerate contract/vectors/export

Checks:
- every case's file: the exact 3.12.1 DDL, `user_version` 3110000, page size 4096, journal
  mode DELETE, integrity, and its rows read back exactly;
- the worked examples by hand: the measured zero (R-duration), state without media
  (R-media), statistics units' IDs and roles, the undated placeholder exported at two
  different times, the queue, favourites and tie order, OPML order, escaping and offsets;
- Android's own statistics SQL (`import_android.android_numbers`) over each file equals the
  PROTOCOL §8.8 projection of its records, except where a value beyond 32 bits is clamped;
- Android's import of each file (`import_android.analyze`) gives back every episode's state,
  its units as units (the episode's own row the state row), the queue and the favourites;
- round trips: every import fixture's library exported and imported again, and the server
  libraries' exports imported again (their export table applied), give back every episode as
  its own episode with its registered occurrence, metadata, measured duration, state and
  units, and export as the same file again; by name, a later release after a statistics
  reset, a re-dated release and a measured zero beside a unit;
- with the shared comparison checker (`backupchecker/`, a pinned copy): every roles sidecar,
  the `never-dated` set over the episode its feed never dated, and Android's list queries
  ordering tied episodes the same with and without statistics units;
- the vectors on disk equal a fresh computation.

The cases are defined in CASES below, grouped into the vector files.
"""

import calendar
import json
import os
import shutil
import sqlite3
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import export_android as ex  # noqa: E402
import import_android as ia  # noqa: E402
import ntp_contract as nc  # noqa: E402

REPO = os.path.dirname(os.path.dirname(HERE))
VECTORS = os.path.join(REPO, "contract", "vectors", "export")
SCRATCH = os.path.join(REPO, ".work", "export-selftest")
FORMAT = "nottennapod-export-android-v1"

FAILURES = []


def check(cond, what):
    if not cond:
        FAILURES.append(what)
        print("FAIL: " + what)


def eq(got, want, what):
    if got != want:
        FAILURES.append(what)
        print("FAIL: %s\n  got:  %r\n  want: %r" % (what, got, want))


def ms(y, mo, d, h=12, mi=0, s=0):
    return calendar.timegm((y, mo, d, h, mi, s)) * 1000


NS = "5e3a7c10-4b2d-4f6e-8a91-0c2b3d4e5f60"


def uuid(n):
    return "00000000-0000-4000-8000-%012x" % n


def qkey(m, n=8):
    return nc.format_queue_key(n, m)


# ---------------------------------------------------------------------------
# A small builder of export inputs: records as PROTOCOL §4 gives them
# ---------------------------------------------------------------------------

def podcast_metadata(title, **kw):
    v = {"revision": uuid(9000 + len(title or "")), "title": title, "description": None, "author": None,
         "language": None, "link": None, "image_url": None, "type": "rss", "funding": [], "paged": False,
         "next_page_url": None, "fetch_time": ms(2026, 11, 1)}
    v.update(kw)
    return v


def episode_metadata(title, url=None, duration=1800000, size="1000", mime="audio/mpeg", **kw):
    v = {"revision": uuid(8000), "title": title, "description": None, "link": None, "pub_date": None,
         "image_url": None, "payment_link": None,
         "media": None if url is None else {"url": url, "size": size, "mime_type": mime, "duration": duration},
         "chapters": None, "chapter_url": None, "transcript_url": None, "transcript_type": None,
         "social_interact_url": None, "fetch_time": ms(2026, 11, 1)}
    v.update(kw)
    return v


class Builder(object):
    def __init__(self, export_time=ms(2026, 11, 28, 20, 30), offset=0):
        self.records, self.ranks, self.catalog, self.secrets = [], {}, [], {}
        self.export_time, self.offset = export_time, offset
        self.pods, self.gens, self.eps = {}, {}, {}
        self.n = 0

    def _rec(self, entity, eid, group, value):
        self.records.append({"entity": entity, "id": eid, "field_group": group, "value": value})

    def podcast(self, key, url, state="subscribed", rank=None, metadata=None, policy=None, secret=None,
                refresh_status=None, merged_into=None):
        self.n += 1
        pid = nc.podcast_id(NS, uuid(100 + self.n))
        gid = nc.generation_id(NS, pid, uuid(200 + self.n))
        self.pods[key], self.gens[key] = pid, gid
        self.ranks[pid] = rank if rank is not None else self.n * 1048576
        self._rec("podcast", pid, "identity", {"aliases": [{"url": url, "normalized": nc.normalize_url(url)}],
                                               "refresh_url": url})
        sub = {"state": state, "generation_id": gid}
        if state == "merged":
            sub = {"state": "merged", "merged_into": self.pods[merged_into]}
        self._rec("podcast", pid, "subscription", sub)
        if metadata is not None:
            self._rec("podcast", pid, "metadata", metadata)
        if policy is not None:
            self._rec("podcast", pid, "policy", policy)
        if secret is not None:
            sid = uuid(300 + self.n)
            self._rec("podcast", pid, "credentials", {"secret_id": sid})
            if secret is not False:
                self.secrets[sid] = secret
        if refresh_status is not None:
            self._rec("podcast", pid, "refresh_status", refresh_status)
        return pid

    def episode(self, pkey, key, guid=None, enclosure=None, occ_title=None, occ_time=None, metadata=None,
                catalog=None, play_state=None, position=None, played_ms=None, last_played=None, history=None,
                measured=None, units=None, favorite=None, queue=None, merged_into=None, release=False):
        """`history`: a time, or "cut" for a record whose entries were all cut (time null).
        `queue`: a key (queued), or ("out", key) for a membership record that is not in the queue.
        `release`: a later release of a disputed GUID (§9.7), registered with `enclosure` and
        `occ_time`."""
        pid, gid = self.pods[pkey], self.gens[pkey]
        if release:
            k, v = "rss-guid+enclosure", nc.episode_v_guid_enclosure(guid, nc.normalize_url(enclosure))
        elif guid is not None:
            k, v = "rss-guid", guid
        elif enclosure is not None:
            k, v = "enclosure", nc.normalize_url(enclosure)
        else:
            k, v = "none", ""
        eid = nc.episode_id(NS, pid, k if k != "none" else "rss-guid", v or key)
        assert eid not in self.eps.values(), key
        self.eps[key] = eid
        occ = {"k": k, "v": v}
        if guid is not None:
            occ["guid"] = guid
        if enclosure is not None:
            occ["enclosure_url"] = enclosure
        if occ_title is not None:
            occ["title"] = occ_title
        if occ_time is not None:
            occ["publication_time"] = occ_time
        identity = {"podcast_id": pid, "occurrence": occ}
        if merged_into is not None:
            identity["merged_into"] = self.eps[merged_into]
        self._rec("episode", eid, "identity", identity)
        if metadata is not None:
            self._rec("episode", eid, "metadata", metadata)
        if catalog is not None:
            rowid, pub = catalog
            self.catalog.append({"episode_id": eid, "rowid": rowid, "pub_date": pub})
        if play_state is not None:
            self._rec("episode", eid, "play_state", {"generation_id": gid, "play_state": play_state})
        if position is not None:
            self._rec("episode", eid, "position", {"generation_id": gid, "position": position, "claim_id": uuid(7)})
        if played_ms is not None:
            self._rec("episode", eid, "played_time", {"generation_id": gid, "played_ms": played_ms})
        if last_played is not None:
            self._rec("episode", eid, "last_played", {"generation_id": gid, "time": last_played})
        if history is not None:
            self._rec("episode", eid, "history", {"generation_id": gid, "time": None if history == "cut" else history})
        if measured is not None:
            self._rec("episode", eid, "measured_duration", {"generation_id": gid, "duration_ms": measured,
                                                            "installation_id": uuid(5)})
        if units is not None:
            self._rec("episode", eid, "statistics_units", {"generation_id": gid, "units": units})
        if favorite is not None:
            self._rec("episode", eid, "favorite", {"generation_id": gid, "on": favorite})
        if queue is not None:
            out = isinstance(queue, tuple)
            self._rec("episode", eid, "queue_membership", {"generation_id": gid, "in_queue": not out})
            key_ = queue[1] if out else queue
            if key_ is not None:
                self._rec("episode", eid, "queue_position", {"generation_id": gid, "key": key_,
                                                             "position_id": uuid(600 + len(self.records))})
        return eid

    def input(self):
        records = sorted(self.records, key=lambda r: (r["entity"], r["id"], r["field_group"]))
        return {"records": records, "podcast_ranks": dict(sorted(self.ranks.items())),
                "catalog": sorted(self.catalog, key=lambda c: c["rowid"]), "secrets": dict(sorted(self.secrets.items())),
                "export_time": self.export_time, "utc_offset_minutes": self.offset}


def unit(uid, played_ms=0, last_played=0, history=None, duration_ms=0, played=False, position=0):
    return {"id": uid, "played_ms": played_ms, "last_played": last_played, "history": history,
            "duration_ms": duration_ms, "played": played, "position": position}


CDN = "https://cdn.example.invalid"


# ---------------------------------------------------------------------------
# The cases
# ---------------------------------------------------------------------------

def case_podcast_columns():
    b = Builder(offset=60)
    b.podcast("full", "https://feeds.example.invalid/full.xml", rank=3 * 1048576, metadata=podcast_metadata(
        "Full Show", description="<p>Show notes</p>", author="Example Author", language="en-GB",
        link="https://example.invalid/full", image_url="https://example.invalid/full.jpg", type="rss",
        funding=[{"url": "https://pay.example.invalid/a", "content": "Support us"},
                 {"url": "https://pay.example.invalid/b", "content": None}, {"url": None, "content": "No address"}],
        paged=True, next_page_url="https://feeds.example.invalid/full.xml?page=2"),
        policy={"new_episodes_action": "queue", "keep_updated": False},
        secret={"username": "listener", "password": "pässwörd 🔑"},
        refresh_status={"last_attempt": ms(2026, 11, 28, 6), "last_success": ms(2026, 11, 20),
                        "error": {"label": "http_error", "code": 404, "detail": "Not Found"},
                        "next_attempt": ms(2026, 11, 28, 7)})
    b.podcast("bare", "https://feeds.example.invalid/bare.xml", rank=1 * 1048576)
    b.podcast("archived", "https://feeds.example.invalid/archived.xml", state="archived", rank=2 * 1048576,
              metadata=podcast_metadata("Archived Show", type="atom", funding=[]),
              policy={"new_episodes_action": "nothing", "keep_updated": True},
              refresh_status={"last_attempt": None, "last_success": None, "error": None, "next_attempt": None})
    b.podcast("preview", "https://feeds.example.invalid/preview.xml", state="not_subscribed", rank=4 * 1048576,
              metadata=podcast_metadata("Preview Show", type=None, link="https://example.invalid/preview"),
              policy={"new_episodes_action": "inbox", "keep_updated": True},
              refresh_status={"last_attempt": ms(2026, 11, 27), "last_success": ms(2026, 11, 27), "error": None,
                              "next_attempt": None})
    b.podcast("global", "https://feeds.example.invalid/global.xml", rank=5 * 1048576,
              metadata=podcast_metadata(None, type=None),
              policy={"new_episodes_action": "global", "keep_updated": True})
    b.episode("preview", "listened", guid="pv-1", enclosure=CDN + "/pv-1.mp3",
              metadata=episode_metadata("Previewed", CDN + "/pv-1.mp3", pub_date=ms(2026, 10, 1)),
              catalog=(1, ms(2026, 10, 1)), play_state="played", played_ms=900000, last_played=ms(2026, 11, 2),
              history=ms(2026, 11, 2))
    return {"name": "podcast-columns",
            "description": "every Feeds column: full metadata with funding (an entry without content and one "
                           "without an address), credentials, a refresh error, keep updated off and the queue "
                           "action; a podcast without metadata, policy or refresh status (the export time as "
                           "its last refresh attempt); archived with an Atom type, empty funding and an unknown "
                           "last attempt; a preview (not subscribed) with a listened episode; a podcast whose "
                           "metadata has no title; creation ranks in another order than the IDs",
            "input": b.input()}


def case_credentials_unavailable():
    b = Builder()
    b.podcast("private", "https://private.example.invalid/feed.xml", metadata=podcast_metadata("Private Show"),
              secret=False)
    b.podcast("open", "https://open.example.invalid/feed.xml", metadata=podcast_metadata("Open Show"))
    return {"name": "credentials-unavailable",
            "description": "a credentials record whose secret does not open: the database export fails "
                           "(credentials_unavailable), the OPML export does not",
            "input": b.input()}


def case_episode_columns():
    b = Builder()
    b.podcast("show", "https://feeds.example.invalid/show.xml", metadata=podcast_metadata("Episode Columns"))
    b.episode("show", "full", guid="full-1", enclosure=CDN + "/full.mp3", metadata=episode_metadata(
        "Full Episode", CDN + "/full.mp3", duration=2700000, size="45000000", mime="audio/mp4",
        description="<p>Notes with <b>markup</b></p>", link="https://example.invalid/ep/full",
        pub_date=ms(2026, 9, 1, 6), image_url="https://example.invalid/full-ep.jpg",
        payment_link="https://pay.example.invalid/ep",
        chapters=[{"start": "0", "title": "Intro", "link": None, "image_url": None},
                  {"start": "60500", "title": "Main", "link": "https://example.invalid/c",
                   "image_url": "https://example.invalid/c.jpg"},
                  {"start": "60500", "title": None, "link": None, "image_url": None}],
        chapter_url="https://example.invalid/chapters.json", transcript_url="https://example.invalid/t.vtt",
        transcript_type="text/vtt", social_interact_url="https://social.example.invalid/@show/1"),
        catalog=(10, ms(2026, 9, 1, 6)), play_state="played", position=0, played_ms=2700000,
        last_played=ms(2026, 9, 3), history=ms(2026, 9, 3, 13), favorite=True)
    b.episode("show", "empty-chapters", guid="empty-ch", enclosure=CDN + "/empty-ch.mp3",
              metadata=episode_metadata("Empty chapter list", CDN + "/empty-ch.mp3", pub_date=ms(2026, 9, 8),
                                        chapters=[], transcript_type="application/json"),
              catalog=(11, ms(2026, 9, 8)), play_state="new")
    b.episode("show", "no-title", enclosure=CDN + "/no-title.mp3",
              metadata=episode_metadata(None, CDN + "/no-title.mp3", pub_date=ms(2026, 9, 15)),
              catalog=(12, ms(2026, 9, 15)), play_state="unplayed", position=125000, last_played=ms(2026, 9, 16))
    b.episode("show", "undated-catalogued", guid="undated-cat", enclosure=CDN + "/undated.mp3",
              metadata=episode_metadata("Undated in the feed", CDN + "/undated.mp3"),
              catalog=(13, ms(2026, 10, 2, 9, 41)))
    b.episode("show", "dated-placeholder", guid="ph-dated", enclosure=CDN + "/ph-dated.mp3",
              occ_title="Dated placeholder", occ_time=ms(2026, 8, 20), play_state="played",
              played_ms=300000, last_played=ms(2026, 11, 3), history=ms(2026, 11, 3))
    b.episode("show", "undated-placeholder", guid="ph-undated", occ_title="Undated placeholder",
              position=40000, played_ms=40000, last_played=ms(2026, 11, 4))
    b.episode("show", "bare-placeholder", guid="ph-bare", play_state="unplayed")
    return {"name": "episode-columns",
            "description": "every FeedItems and FeedMedia column: full metadata with chapters (equal starts, null "
                           "members), transcript, social and payment links; an empty chapter list (the flag set, no "
                           "rows) and a transcript type without its URL (dropped); a NULL title; an enclosure-only "
                           "episode with a position; an undated catalogued episode (the catalog's first-seen date); "
                           "placeholders: dated with an enclosure and listening, undated without an enclosure "
                           "with listening (pubDate 0, a media row without an address), and one without any state "
                           "(no media row)",
            "input": b.input()}


def _undated_placeholder(export_time, offset):
    b = Builder(export_time=export_time, offset=offset)
    b.podcast("show", "https://feeds.example.invalid/placeholder.xml", metadata=podcast_metadata("Placeholder Show"))
    b.episode("show", "undated", guid="undated-ph", enclosure=CDN + "/undated-ph.mp3", occ_title="Never dated",
              play_state="played", position=0, played_ms=1200000, last_played=ms(2026, 11, 5),
              history=ms(2026, 11, 5))
    b.episode("show", "catalogued", guid="cat-1", enclosure=CDN + "/cat-1.mp3",
              metadata=episode_metadata("Catalogued", CDN + "/cat-1.mp3", pub_date=ms(2026, 10, 30)),
              catalog=(1, ms(2026, 10, 30)))
    return b.input()


def case_undated_placeholder_first():
    return {"name": "undated-placeholder-first-export",
            "description": "an undated, uncatalogued listening placeholder: pubDate 0, never the export time",
            "input": _undated_placeholder(ms(2026, 11, 6, 8), 0)}


def case_undated_placeholder_later():
    return {"name": "undated-placeholder-later-export",
            "description": "the same records exported 22 days later in another offset: the same rows (pubDate 0), "
                           "only the file names, dateCreated and the bare podcast's attempt time change",
            "input": _undated_placeholder(ms(2026, 11, 28, 23, 15), 330)}


def case_r_media():
    b = Builder()
    b.podcast("show", "https://feeds.example.invalid/media.xml", metadata=podcast_metadata("Media Rules"))
    b.episode("show", "state-no-media", guid="nm-state", metadata=episode_metadata("State without media",
              pub_date=ms(2026, 7, 1)), catalog=(1, ms(2026, 7, 1)), play_state="unplayed", position=120000,
              played_ms=600000, last_played=ms(2026, 7, 4), history=ms(2026, 7, 4, 13))
    b.episode("show", "measured-only", guid="nm-measured", metadata=episode_metadata("Only a measured duration",
              pub_date=ms(2026, 7, 2)), catalog=(2, ms(2026, 7, 2)), measured=1234567)
    b.episode("show", "units-no-media", guid="nm-units", metadata=episode_metadata("Units without media",
              pub_date=ms(2026, 7, 3)), catalog=(3, ms(2026, 7, 3)), play_state="played", played_ms=500000,
              last_played=ms(2026, 7, 9), history=ms(2026, 7, 9),
              units=[unit("u-nm-1", played_ms=700000, last_played=ms(2026, 7, 8), history=ms(2026, 7, 8),
                          duration_ms=1800000, played=True)])
    b.episode("show", "metadata-without-media", guid="nm-occ", enclosure=CDN + "/occ-only.mp3",
              metadata=episode_metadata("Feed dropped the enclosure", pub_date=ms(2026, 7, 5)),
              catalog=(4, ms(2026, 7, 5)), play_state="played", favorite=True, queue=qkey(1))
    b.episode("show", "history-cut", guid="nm-cut", metadata=episode_metadata("History cut",
              pub_date=ms(2026, 7, 6)), catalog=(5, ms(2026, 7, 6)), history="cut", play_state="played")
    b.episode("show", "media-url-empty", guid="nm-empty-url", metadata=episode_metadata(
        "Media without an address", url="", duration=999000, pub_date=ms(2026, 7, 7)), catalog=(6, ms(2026, 7, 7)))
    b.episode("show", "dropped-after-listening", enclosure=CDN + "/dropped.mp3",
              metadata=episode_metadata("Enclosure dropped after listening", pub_date=ms(2026, 7, 8)),
              catalog=(7, ms(2026, 7, 8)), position=60000, played_ms=60000, last_played=ms(2026, 7, 10),
              units=[unit("u-dropped", played_ms=20000, last_played=ms(2026, 7, 9), duration_ms=1500000)])
    return {"name": "media-rules",
            "description": "R-media: state without an enclosure (position, played time, last played, history) keeps "
                           "a media row without an address; a measured duration alone keeps one (with that "
                           "duration); units on an episode without media; a metadata record without media never "
                           "takes the occurrence's enclosure, and played, favourite and queue need no media row; a "
                           "history record whose entries were all cut is no state; a media object without an "
                           "address is no media; an episode known by its enclosure alone whose feed then dropped "
                           "the enclosure, with listening and a unit: its media rows keep the enclosure it was "
                           "registered with (the feed's own address), so a re-import keeps it one episode",
            "input": b.input()}


def case_r_duration():
    b = Builder()
    b.podcast("show", "https://feeds.example.invalid/duration.xml", metadata=podcast_metadata("Duration Rules"))
    b.episode("show", "measured-zero", guid="d-zero", enclosure=CDN + "/d-zero.mp3",
              metadata=episode_metadata("Measured zero", CDN + "/d-zero.mp3", duration=3600000,
                                        pub_date=ms(2026, 6, 1)),
              catalog=(1, ms(2026, 6, 1)), play_state="played", played_ms=0, measured=0)
    b.episode("show", "measured-other", guid="d-other", enclosure=CDN + "/d-other.mp3",
              metadata=episode_metadata("Measured differs", CDN + "/d-other.mp3", duration=3600000,
                                        pub_date=ms(2026, 6, 2)),
              catalog=(2, ms(2026, 6, 2)), played_ms=60000, last_played=ms(2026, 6, 3), measured=1800000)
    b.episode("show", "feed-duration", guid="d-feed", enclosure=CDN + "/d-feed.mp3",
              metadata=episode_metadata("Feed duration", CDN + "/d-feed.mp3", duration=2400000,
                                        pub_date=ms(2026, 6, 3)),
              catalog=(3, ms(2026, 6, 3)), play_state="played")
    return {"name": "duration-rules",
            "description": "R-duration, the worked example: media duration 3600000, measured 0, played, played "
                           "time 0: FeedMedia.duration 0, and Android's total and include-marked played time add "
                           "nothing; a measured duration replacing the feed's; the feed's duration without a "
                           "measured one",
            "input": b.input()}


def case_measured_zero_with_units():
    b = Builder()
    b.podcast("show", "https://feeds.example.invalid/zero.xml", metadata=podcast_metadata("Measured Zero"))
    b.episode("show", "zero", guid="zero", enclosure=CDN + "/current.mp3",
              metadata=episode_metadata("Zero with a unit", CDN + "/current.mp3", duration=3600000,
                                        pub_date=ms(2026, 1, 1)),
              catalog=(1, ms(2026, 1, 1)), play_state="played", played_ms=0, last_played=ms(2026, 2, 1), measured=0,
              units=[unit("u-zero", duration_ms=1500000)])
    return {"name": "measured-zero-with-units",
            "description": "R-duration's measured zero on an episode with a statistics unit of 1500000: the "
                           "episode's row 0 and the unit's 1500000; the export table holds the feed's 3600000 and "
                           "the measured 0, so a re-import keeps both and Android's numbers stay the same",
            "input": b.input()}


def case_clamps():
    b = Builder()
    b.podcast("show", "https://feeds.example.invalid/clamps.xml", metadata=podcast_metadata("Clamps"))
    b.episode("show", "big", guid="big", enclosure=CDN + "/big.mp3",
              metadata=episode_metadata("Beyond 32 bits", CDN + "/big.mp3", duration=2 ** 33, size="5000000000",
                                        pub_date=ms(2026, 5, 1)),
              catalog=(1, ms(2026, 5, 1)), position=2 ** 31 + 5, played_ms=2 ** 40, last_played=2 ** 41,
              history=ms(2026, 5, 2),
              units=[unit("u-big", played_ms=2 ** 35, last_played=ms(2026, 5, 1, 13), duration_ms=-(2 ** 34),
                          position=2 ** 31)])
    return {"name": "clamps",
            "description": "values beyond 32 bits: duration, position and played time (the episode's and a unit's, "
                           "a negative one included) clamped to Android's int bounds; the file size and last-played "
                           "time kept whole",
            "clamped": True, "input": b.input()}


def case_units():
    b = Builder()
    b.podcast("show", "https://feeds.example.invalid/units.xml", metadata=podcast_metadata("Units Show"))
    b.podcast("other", "https://feeds.example.invalid/units-other.xml", metadata=podcast_metadata("Other Units"))
    b.episode("show", "many", guid="many", enclosure=CDN + "/many.mp3",
              metadata=episode_metadata("Three units", CDN + "/many.mp3", duration=3000000, pub_date=ms(2026, 4, 3)),
              catalog=(3, ms(2026, 4, 3)), play_state="played", position=0, played_ms=1000000,
              last_played=ms(2026, 4, 20), history=ms(2026, 4, 20),
              units=[unit("u-many-c", played_ms=0, last_played=ms(2026, 4, 10), history=None, duration_ms=3000000),
                     unit("u-many-a", played_ms=1500000, last_played=ms(2026, 4, 5), history=ms(2026, 4, 5),
                          duration_ms=3000000, played=True),
                     unit("u-many-b", played_ms=200000, last_played=ms(2026, 4, 20), history=None,
                          duration_ms=2900000, position=200000)])
    b.episode("show", "one", guid="one", enclosure=CDN + "/one.mp3",
              metadata=episode_metadata("One unit", CDN + "/one.mp3", duration=1200000, pub_date=ms(2026, 4, 1)),
              catalog=(1, ms(2026, 4, 1)), play_state="unplayed", position=300000, played_ms=300000,
              last_played=ms(2026, 4, 2), units=[unit("u-one", played_ms=1200000, last_played=ms(2026, 3, 30),
                                                      history=ms(2026, 3, 30), duration_ms=1200000, played=True)])
    b.episode("show", "plain", guid="plain", enclosure=CDN + "/plain.mp3",
              metadata=episode_metadata("No units", CDN + "/plain.mp3", pub_date=ms(2026, 4, 2)),
              catalog=(2, ms(2026, 4, 2)))
    b.episode("other", "reset", guid="reset", enclosure=CDN + "/reset.mp3",
              metadata=episode_metadata("Units after a reset", CDN + "/reset.mp3", pub_date=ms(2026, 4, 4)),
              catalog=(4, ms(2026, 4, 4)), units=[])
    b.episode("other", "covered", guid="covered", enclosure=CDN + "/covered.mp3",
              metadata=episode_metadata("Unit played time reset", CDN + "/covered.mp3", pub_date=ms(2026, 4, 5)),
              catalog=(5, ms(2026, 4, 5)), favorite=True, play_state="played",
              units=[unit("u-covered", played_ms=0, last_played=0, history=None, duration_ms=1800000, played=True)])
    return {"name": "statistics-units",
            "description": "statistics units: an episode with three (written in unit-ID order, a unit whose played "
                           "time a reset cleared, one with a position), one with one unit, one without, one whose "
                           "units a reset removed (an empty list: no media row by itself) and one whose only unit was "
                           "never played since a reset; in catalog order each episode takes a block of IDs, its units' "
                           "first and then its own row's, and every media row its item's ID",
            "input": b.input()}


def case_units_metadata():
    b = Builder()
    b.podcast("show", "https://feeds.example.invalid/notes.xml", metadata=podcast_metadata("Kept Notes"))
    b.episode("show", "rich", guid="rich-1", enclosure=CDN + "/rich.mp3", metadata=episode_metadata(
        "Rich episode", CDN + "/rich.mp3", duration=1800000, size="28800000", mime="audio/mpeg",
        description="<p>Saved full show notes</p>", link="https://example.invalid/ep/rich", pub_date=ms(2026, 1, 1),
        image_url="https://example.invalid/rich.jpg", payment_link="https://pay.example.invalid/rich",
        chapters=[{"start": "0", "title": "Start", "link": None, "image_url": None},
                  {"start": "90000", "title": "Middle", "link": "https://example.invalid/m", "image_url": None}],
        chapter_url="https://example.invalid/rich-chapters.json", transcript_url="https://example.invalid/rich.txt",
        transcript_type="text/plain", social_interact_url="https://social.example.invalid/@notes/1"),
        catalog=(1, ms(2026, 1, 1)), position=90000, played_ms=90000, last_played=ms(2026, 2, 1),
        units=[unit("u-rich-1", played_ms=30000, last_played=ms(2026, 1, 2), duration_ms=1700000),
               unit("u-rich-2", played_ms=0, last_played=0, duration_ms=1800000, played=True)])
    return {"name": "units-keep-metadata",
            "description": "an episode with full metadata and two statistics units: every unit row carries the "
                           "episode's metadata (show notes, image, links, transcript, social and payment links, "
                           "media size and type) and its own statistics values, chapters stay on the episode's "
                           "own row, so a re-import takes the episode's metadata whichever row it reads first",
            "input": b.input()}


def case_later_release():
    b = Builder()
    b.podcast("show", "https://feeds.example.invalid/reused.xml", metadata=podcast_metadata("Reused GUID"))
    b.episode("show", "first", guid="late", enclosure=CDN + "/late-a.mp3",
              metadata=episode_metadata("Late dispute (first)", CDN + "/late-a.mp3", duration=1000000,
                                        pub_date=ms(2024, 1, 1)),
              catalog=(1, ms(2024, 1, 1)), play_state="played", played_ms=1000000, last_played=ms(2024, 1, 2),
              history=ms(2024, 1, 2))
    b.episode("show", "second", guid="late", enclosure=CDN + "/late-b.mp3", occ_time=ms(2024, 1, 21), release=True,
              metadata=episode_metadata("Late dispute (re-dated)", CDN + "/late-a.mp3", duration=1000000,
                                        pub_date=ms(2024, 1, 14)),
              catalog=(2, ms(2024, 1, 14)), play_state="unplayed", position=500000, played_ms=500000,
              last_played=ms(2024, 2, 1), units=[unit("u-late-b", duration_ms=1100000)])
    return {"name": "later-release-units",
            "description": "a disputed GUID's later release (PROTOCOL §9.7), registered with its own enclosure "
                           "(late-b) and date, whose metadata (its first row's) holds the first release's "
                           "enclosure: the episode's row and its unit's hold its metadata's address and date, and "
                           "the export table its registered occurrence, so a re-import makes the two releases "
                           "again",
            "input": b.input()}


def _two_releases(b, second_metadata, played_ms=1000000, second_played_ms=500000, units=None):
    b.podcast("show", "https://feeds.example.invalid/reused.xml", metadata=podcast_metadata("Reused GUID"))
    b.episode("show", "first", guid="late", enclosure=CDN + "/late-a.mp3",
              metadata=episode_metadata("Late dispute (first)", CDN + "/late-a.mp3", duration=1000000,
                                        pub_date=ms(2024, 1, 1)),
              catalog=(1, ms(2024, 1, 1)), play_state="played", played_ms=played_ms, last_played=ms(2024, 1, 2),
              history=ms(2024, 1, 2))
    b.episode("show", "second", guid="late", enclosure=CDN + "/late-b.mp3", occ_time=ms(2024, 1, 21), release=True,
              metadata=second_metadata, catalog=(2, second_metadata["pub_date"]), play_state="unplayed", position=500000,
              played_ms=second_played_ms, last_played=ms(2024, 2, 1), units=units)


def case_release_after_reset():
    b = Builder()
    _two_releases(b, episode_metadata("Late dispute (re-dated)", CDN + "/late-a.mp3", duration=1000000,
                                      pub_date=ms(2024, 1, 14)), played_ms=0, second_played_ms=0)
    return {"name": "release-after-reset",
            "description": "the later release of a disputed GUID after a statistics reset (no units, played time "
                           "0): its rows hold the first release's address, and only the export table holds the "
                           "release it was registered as, so a re-import keeps the two episodes with their states",
            "input": b.input()}


def case_release_redated():
    b = Builder()
    _two_releases(b, episode_metadata("Late dispute (re-dated)", CDN + "/current-release.mp3", duration=1000000,
                                      pub_date=ms(2024, 1, 22)), units=[unit("u-late-b", duration_ms=1100000)])
    return {"name": "release-redated",
            "description": "a later release whose feed re-dated it after its registration (Jan 22 against Jan 21) "
                           "and moved its enclosure: its rows, its unit's included, hold its current address and "
                           "date, which a re-import keeps; the export table holds its registered occurrence",
            "input": b.input()}


def case_unit_after_episode():
    b = Builder()
    b.podcast("show", "https://feeds.example.invalid/guard.xml", metadata=podcast_metadata("Guard"))
    b.episode("show", "late-unit", guid="late", enclosure=CDN + "/late.mp3",
              metadata=episode_metadata("A unit played later", CDN + "/late.mp3", pub_date=ms(2026, 3, 1)),
              catalog=(1, ms(2026, 3, 1)), last_played=ms(2026, 3, 2), played_ms=1000,
              units=[unit("u-late", played_ms=5000, last_played=ms(2026, 3, 3), duration_ms=1800000)])
    return {"name": "unit-after-episode",
            "description": "a unit last played after its episode: the database export is refused "
                           "(unit_after_episode), since the unit would become the state row on a re-import; OPML "
                           "is unaffected",
            "input": b.input()}


def case_lists():
    b = Builder()
    b.podcast("a", "https://feeds.example.invalid/a.xml", metadata=podcast_metadata("Lists A"))
    b.podcast("b", "https://feeds.example.invalid/b.xml", metadata=podcast_metadata("Lists B"))
    same = ms(2026, 2, 2, 7)
    # Equal dates within podcast a, catalogued in the order opposite to their IDs' order.
    ids = {}
    for i, key in enumerate(("tie-1", "tie-2", "tie-3")):
        ids[key] = b.episode("a", key, guid=key, enclosure=CDN + "/%s.mp3" % key,
                             metadata=episode_metadata("Same title", CDN + "/%s.mp3" % key, pub_date=same),
                             catalog=(30 - i, same), play_state="new")
    b.episode("b", "b-new", guid="b-new", enclosure=CDN + "/b-new.mp3",
              metadata=episode_metadata("B new", CDN + "/b-new.mp3", pub_date=same), catalog=(5, same),
              play_state="new", queue=qkey(5), favorite=True)
    b.episode("a", "a-queued-first", guid="a-q1", enclosure=CDN + "/a-q1.mp3",
              metadata=episode_metadata("A queued first", CDN + "/a-q1.mp3", pub_date=ms(2026, 1, 5)),
              catalog=(40, ms(2026, 1, 5)), queue=qkey(1), favorite=True)
    b.episode("a", "a-queued-last", guid="a-q3", enclosure=CDN + "/a-q3.mp3",
              metadata=episode_metadata("A queued last", CDN + "/a-q3.mp3", pub_date=ms(2026, 1, 6)),
              catalog=(41, ms(2026, 1, 6)), queue=qkey(9), favorite=True)
    b.episode("b", "b-equal-key", guid="b-eq", enclosure=CDN + "/b-eq.mp3",
              metadata=episode_metadata("B equal key", CDN + "/b-eq.mp3", pub_date=ms(2026, 1, 7)),
              catalog=(6, ms(2026, 1, 7)), queue=qkey(5), favorite=False)
    b.episode("b", "b-removed", guid="b-out", enclosure=CDN + "/b-out.mp3",
              metadata=episode_metadata("B left the queue", CDN + "/b-out.mp3", pub_date=ms(2026, 1, 8)),
              catalog=(7, ms(2026, 1, 8)), queue=("out", qkey(3)))
    b.episode("b", "b-no-key", guid="b-nokey", enclosure=CDN + "/b-nokey.mp3",
              metadata=episode_metadata("B without a key", CDN + "/b-nokey.mp3", pub_date=ms(2026, 1, 9)),
              catalog=(8, ms(2026, 1, 9)), queue=None)
    # Two undated placeholders with equal (zero) dates: by episode ID, after every catalogued one.
    b.episode("a", "ph-x", guid="ph-x", occ_title="Placeholder", play_state="played", favorite=True)
    b.episode("a", "ph-y", guid="ph-y", occ_title="Placeholder", play_state="played", queue=qkey(7))
    return {"name": "lists-and-ties",
            "description": "the queue across podcasts in key order (an equal key broken by episode ID; a membership "
                           "out of the queue and an in-queue record without a key are not queued), favourites "
                           "feed by feed and by item ID, NEW; equal-date, equal-title episodes numbered by catalog "
                           "order against their ID order, and two undated placeholders numbered by ID after them",
            "input": b.input()}


def ties_with_units(with_units=True):
    b = Builder()
    b.podcast("a", "https://feeds.example.invalid/ties-a.xml", metadata=podcast_metadata("Ties A"))
    b.podcast("b", "https://feeds.example.invalid/ties-b.xml", metadata=podcast_metadata("Ties B"))
    same, done = ms(2026, 3, 3, 7), ms(2026, 3, 10)
    for i in range(5):
        units = [unit("u-%d-%d" % (i, j), played_ms=1000, last_played=ms(2026, 3, 4), duration_ms=1800000)
                 for j in range({0: 1, 2: 2, 3: 1}.get(i, 0))]
        b.episode("a", "t%d" % i, guid="tie-u-%d" % i, enclosure=CDN + "/tie-u-%d.mp3" % i,
                  metadata=episode_metadata("Same title", CDN + "/tie-u-%d.mp3" % i, pub_date=same),
                  catalog=(i + 1, same), play_state="new" if i % 2 else "played", played_ms=5000,
                  last_played=done, history=done, favorite=True, queue=qkey(2 * i + 1),
                  units=units if with_units and units else None)
    b.episode("b", "other", guid="tie-u-b", enclosure=CDN + "/tie-u-b.mp3",
              metadata=episode_metadata("Same title", CDN + "/tie-u-b.mp3", pub_date=same), catalog=(6, same),
              play_state="new", played_ms=5000, last_played=done, history=done, favorite=True)
    return b.input()


def case_ties_with_units():
    return {"name": "ties-with-units",
            "description": "equal title, date, completion time and last played across five catalogued episodes, "
                           "three of them with statistics units, and one of another podcast: each episode's units "
                           "and then its own row take a block of IDs in catalog order, so every Android list keeps "
                           "the episodes' tie order it has without the units",
            "input": ties_with_units()}


def case_excluded():
    b = Builder()
    b.podcast("kept", "https://feeds.example.invalid/kept.xml", metadata=podcast_metadata("Kept"))
    b.podcast("removed", "https://feeds.example.invalid/removed.xml", state="removed",
              metadata=podcast_metadata("Removed"))
    b.podcast("merged", "https://feeds.example.invalid/merged.xml", state="merged", merged_into="kept",
              metadata=podcast_metadata("Merged away"))
    b.episode("kept", "survivor", guid="surv", enclosure=CDN + "/surv.mp3",
              metadata=episode_metadata("Survivor", CDN + "/surv.mp3", pub_date=ms(2026, 1, 1)),
              catalog=(2, ms(2026, 1, 1)), play_state="played", queue=qkey(3))
    b.episode("kept", "merged-ep", guid="merged-ep", enclosure=CDN + "/merged-ep.mp3",
              metadata=episode_metadata("Merged episode", CDN + "/merged-ep.mp3", pub_date=ms(2026, 1, 1)),
              catalog=(1, ms(2026, 1, 1)), merged_into="survivor", favorite=True)
    b.episode("removed", "gone", guid="gone", enclosure=CDN + "/gone.mp3",
              metadata=episode_metadata("Of a removed podcast", CDN + "/gone.mp3", pub_date=ms(2026, 1, 2)),
              catalog=(3, ms(2026, 1, 2)), favorite=True, queue=qkey(1))
    b.episode("merged", "away", guid="away", enclosure=CDN + "/away.mp3",
              metadata=episode_metadata("Of a merged podcast", CDN + "/away.mp3", pub_date=ms(2026, 1, 3)),
              catalog=(4, ms(2026, 1, 3)), play_state="played")
    return {"name": "excluded",
            "description": "removed and merged podcasts and their episodes are not exported, nor an episode merged "
                           "into another (its favourite and queue entry with it)",
            "input": b.input()}


def case_opml_order():
    b = Builder(export_time=ms(2026, 11, 28, 20, 30, 7), offset=345)
    titles = ["beta", "Alpha", "alpha", "Élan", "zeta", "Zeta", "ÄBC", "_under", "[bracket]", "日本語 café 😀"]
    for i, t in enumerate(titles):
        b.podcast("t%d" % i, "https://feeds.example.invalid/%d.xml" % i, rank=(20 - i) * 1048576,
                  metadata=podcast_metadata(t, type="rss" if i % 3 else None,
                                            link=None if i % 2 else "https://example.invalid/%d" % i))
    b.podcast("untitled", "https://feeds.example.invalid/untitled.xml?a=1&b=2", metadata=podcast_metadata(None))
    b.podcast("empty", "https://feeds.example.invalid/empty.xml", metadata=podcast_metadata(""))
    b.podcast("unfetched", "https://feeds.example.invalid/unfetched.xml")
    b.podcast("escaped", "https://feeds.example.invalid/esc.xml?x=1&y=%22",
              metadata=podcast_metadata('Zed & <tags> "double" \'single\'\tTab\nLine\rCR', type="",
                                        link='https://example.invalid/?q=<&x="'))
    b.podcast("archived", "https://feeds.example.invalid/archived.xml", state="archived",
              metadata=podcast_metadata("Archived (not listed)"))
    b.podcast("preview", "https://feeds.example.invalid/preview.xml", state="not_subscribed",
              metadata=podcast_metadata("Preview (not listed)"))
    return {"name": "opml-order-and-escaping",
            "description": "OPML: subscribed podcasts only, ordered by title as SQLite's NOCASE (ASCII folding "
                           "only, NULL first, then the empty title), then Feeds.id; a podcast without a title is "
                           "written with its feed address; type and htmlUrl only when present (an empty type "
                           "kept); attribute escaping of & < > \" tab, line feed and carriage return; dateCreated "
                           "at +0545",
            "input": b.input()}


def case_offset(name, offset, export_time, description):
    b = Builder(export_time=export_time, offset=offset)
    b.podcast("one", "https://feeds.example.invalid/offset.xml", metadata=podcast_metadata("Offset Show"))
    return {"name": name, "description": description, "input": b.input()}


def case_empty():
    b = Builder(export_time=ms(2026, 12, 31, 23, 59, 59))
    return {"name": "empty-library", "description": "an empty library: only android_metadata; OPML with an empty "
                                                    "body", "input": b.input()}


def case_invalid_xml():
    b = Builder()
    b.podcast("bad", "https://feeds.example.invalid/bad.xml", metadata=podcast_metadata("Bell \u0007 in a title"))
    return {"name": "opml-invalid-character",
            "description": "a title holding a character XML cannot carry: the OPML export fails "
                           "(invalid_xml_character), the database export does not",
            "input": b.input()}


CASES = {
    "feeds.json": [case_podcast_columns, case_credentials_unavailable],
    "episodes.json": [case_episode_columns, case_undated_placeholder_first, case_undated_placeholder_later,
                      case_clamps],
    "media.json": [case_r_media, case_r_duration, case_measured_zero_with_units],
    "units.json": [case_units, case_units_metadata, case_later_release, case_release_after_reset,
                   case_release_redated, case_unit_after_episode],
    "lists.json": [case_lists, case_ties_with_units, case_excluded],
    "opml.json": [case_opml_order,
                  lambda: case_offset("offset-minus-0930", -570, ms(2026, 11, 28, 5, 10),
                                      "dateCreated and the file date at -0930, the day before the UTC date"),
                  lambda: case_offset("offset-plus-1400", 840, ms(2026, 11, 28, 11, 0),
                                      "dateCreated and the file date at +1400, the day after the UTC date"),
                  case_empty, case_invalid_xml],
}


def build_case(fn):
    c = fn()
    out = {"format": FORMAT, "name": c["name"], "description": c["description"], "input": c["input"],
           "expected": ex.expected(c["input"])}
    if c.get("clamped"):
        out["clamped"] = True
    return out


def vector_file(cases):
    return {"suite": "export_android", "cases": [build_case(f) for f in cases]}


def all_cases():
    return {name: [build_case(f) for f in fns] for name, fns in CASES.items()}


# ---------------------------------------------------------------------------
# Checks
# ---------------------------------------------------------------------------

def by_name():
    return {c["name"]: c for cs in all_cases().values() for c in cs}


def table(case, t):
    cols = ex.COLUMNS[t]
    return [dict(zip(cols, [r[c] for c in cols])) for r in case["expected"]["android_db"]["tables"][t]]


def write_case_db(case):
    os.makedirs(SCRATCH, exist_ok=True)
    path = os.path.join(SCRATCH, case["name"] + ".db")
    ex.write_database(path, case["expected"]["android_db"])
    return path


def test_files():
    for name, case in sorted(by_name().items()):
        db = case["expected"]["android_db"]
        if "error" in db:
            continue
        path = write_case_db(case)
        conn = sqlite3.connect(path)
        try:
            schema = [r[0] for r in conn.execute("SELECT sql FROM sqlite_master WHERE name != 'sqlite_sequence' "
                                                 "ORDER BY rowid")]
            eq(schema, ex.SCHEMA, "%s: the exact 3.12.1 DDL and the export table" % name)
            eq([conn.execute("PRAGMA %s" % p).fetchone()[0] for p in ("user_version", "page_size", "journal_mode",
                                                                     "encoding", "integrity_check")],
               [3110000, 4096, "delete", "UTF-8", "ok"], "%s: file properties" % name)
            for t in ex.TABLES:
                cols = ex.COLUMNS[t]
                got = [list(r) for r in conn.execute("SELECT %s FROM %s ORDER BY rowid" % (",".join(cols), t))]
                want = [[r[c] for c in cols] for r in db["tables"][t]]
                eq(got, want, "%s: %s rows read back" % (name, t))
        finally:
            conn.close()


def test_worked_examples():
    cases = by_name()
    # R-duration: the measured zero.
    c = cases["duration-rules"]
    media = table(c, "FeedMedia")
    eq([(m["id"], m["duration"]) for m in media], [(1, 0), (2, 1800000), (3, 2400000)],
       "duration-rules: measured 0 wins over 3600000; a measured duration replaces the feed's")
    path = write_case_db(c)
    a = ia.android_numbers(path)["per_feed"][0]
    eq((a["total_ms"], a["played_marked_ms"]), (1800000 + 2400000, 60000 + 2400000),
       "duration-rules: Android's total and include-marked played time add nothing for the measured zero")

    # R-media.
    c = cases["media-rules"]
    items = {r["title"]: r for r in table(c, "FeedItems")}
    media = {m["feeditem"]: m for m in table(c, "FeedMedia")}
    m = media[items["State without media"]["id"]]
    eq((m["download_url"], m["mime_type"], m["filesize"], m["position"], m["played_duration"], m["last_played_time"],
        m["playback_completion_date"], m["duration"]),
       (None, None, 0, 120000, 600000, ms(2026, 7, 4), ms(2026, 7, 4, 13), 0),
       "media-rules: state without an enclosure keeps a media row without an address")
    eq(media[items["Only a measured duration"]["id"]]["duration"], 1234567, "media-rules: measured duration only")
    for t in ("Feed dropped the enclosure", "History cut", "Media without an address"):
        check(items[t]["id"] not in media, "media-rules: no media row for %r" % t)
    eq(sorted(r["role"] for r in c["expected"]["android_db"]["roles"]).count("unit"), 2, "media-rules: two units")
    dropped = [r["id"] for r in table(c, "FeedItems") if r["title"] == "Enclosure dropped after listening"]
    eq([(media[i]["download_url"], media[i]["mime_type"], media[i]["filesize"]) for i in dropped],
       [(CDN + "/dropped.mp3", None, 0)] * 2,
       "media-rules: without media, the media rows keep the registered enclosure (episode and unit)")

    # The episode its feed never dated (the catalog's date) is marked in the roles sidecar.
    c = cases["episode-columns"]
    marked = [r["id"] for r in c["expected"]["android_db"]["roles"] if r.get("never_dated")]
    eq([r["title"] for r in table(c, "FeedItems") if r["id"] in marked], ["Undated in the feed"],
       "episode-columns: only the catalogued episode the feed never dated is never_dated")

    # The undated placeholder, exported at two different times: the same rows.
    first, later = cases["undated-placeholder-first-export"], cases["undated-placeholder-later-export"]
    for t in ("FeedItems", "FeedMedia", "Queue", "Favorites", "SimpleChapters"):
        eq(table(first, t), table(later, t), "undated placeholder: %s equal across two exports" % t)
    eq([r["pubDate"] for r in table(first, "FeedItems")], [ms(2026, 10, 30), 0],
       "undated placeholder: pubDate 0, after the catalogued episode")
    eq((first["expected"]["android_db"]["file_name"], later["expected"]["android_db"]["file_name"],
        later["expected"]["opml"]["file_name"]),
       ("NotTennaPodBackup-2026-11-06.db", "NotTennaPodBackup-2026-11-29.db", "nottennapod-feeds-2026-11-29.opml"),
       "undated placeholder: file names dated in the browser's offset")

    # Statistics units: IDs and roles. In catalog order (One unit, No units, Three units,
    # Units after a reset, Unit played time reset) each episode takes a block: units, then its row.
    c = cases["statistics-units"]
    items = table(c, "FeedItems")
    eq([(r["id"], r["title"], r["read"], r["auto_download"]) for r in items],
       [(1, "One unit", 1, 0), (2, "One unit", 0, 1), (3, "No units", 0, 1), (4, "Three units", 1, 0),
        (5, "Three units", 0, 0), (6, "Three units", 0, 0), (7, "Three units", 1, 1), (8, "Units after a reset", 0, 1),
        (9, "Unit played time reset", 1, 0), (10, "Unit played time reset", 1, 1)],
       "statistics-units: blocks in catalog order, units in unit-ID order, each episode's own row after its units")
    eq([(r["id"], r["feeditem"], r["played_duration"]) for r in table(c, "FeedMedia")],
       [(1, 1, 1200000), (2, 2, 300000), (3, 3, 0), (4, 4, 1500000), (5, 5, 200000), (6, 6, 0), (7, 7, 1000000),
        (8, 8, 0), (9, 9, 0), (10, 10, 0)],
       "statistics-units: every media row has its item's ID")
    eq(c["expected"]["android_db"]["roles"],
       [{"id": 1, "role": "unit", "episode": 2}, {"id": 2, "role": "episode"}, {"id": 3, "role": "episode"},
        {"id": 4, "role": "unit", "episode": 7}, {"id": 5, "role": "unit", "episode": 7},
        {"id": 6, "role": "unit", "episode": 7}, {"id": 7, "role": "episode"}, {"id": 8, "role": "episode"},
        {"id": 9, "role": "unit", "episode": 10}, {"id": 10, "role": "episode"}], "statistics-units: roles")

    # Units keep their episode's metadata and their own statistics.
    c = cases["units-keep-metadata"]
    items, media = table(c, "FeedItems"), {m["feeditem"]: m for m in table(c, "FeedMedia")}
    meta_cols = ("title", "pubDate", "link", "description", "payment_link", "feed", "item_identifier", "image_url",
                 "podcastindex_chapter_url", "podcastindex_transcript_type", "podcastindex_transcript_url",
                 "social_interact_url")
    episode = items[-1]
    check(episode["description"] == "<p>Saved full show notes</p>" and episode["has_simple_chapters"] == 1,
          "units-keep-metadata: the episode's row")
    for u in items[:-1]:
        eq([u[k] for k in meta_cols], [episode[k] for k in meta_cols], "units-keep-metadata: unit %d's metadata" % u["id"])
        eq((u["has_simple_chapters"], u["auto_download"]), (0, 0), "units-keep-metadata: unit %d's flags" % u["id"])
        eq((media[u["id"]]["download_url"], media[u["id"]]["filesize"], media[u["id"]]["mime_type"]),
           (CDN + "/rich.mp3", 28800000, "audio/mpeg"), "units-keep-metadata: unit %d's media" % u["id"])
    eq([(media[u["id"]]["duration"], media[u["id"]]["played_duration"], u["read"]) for u in items],
       [(1700000, 30000, 0), (1800000, 0, 1), (1800000, 90000, 0)], "units-keep-metadata: each row's own statistics")
    eq({r["feeditem"] for r in table(c, "SimpleChapters")}, {episode["id"]}, "units-keep-metadata: chapters")

    # A later release: its rows hold its metadata's address and date; the table its registration.
    c = cases["later-release-units"]
    items, media = table(c, "FeedItems"), {m["feeditem"]: m for m in table(c, "FeedMedia")}
    eq([(r["id"], r["item_identifier"], r["pubDate"], media[r["id"]]["download_url"], r["title"]) for r in items],
       [(1, "late", ms(2024, 1, 1), CDN + "/late-a.mp3", "Late dispute (first)"),
        (2, "late", ms(2024, 1, 14), CDN + "/late-a.mp3", "Late dispute (re-dated)"),
        (3, "late", ms(2024, 1, 14), CDN + "/late-a.mp3", "Late dispute (re-dated)")],
       "later-release-units: the unit holds its episode's address and date")
    rows = {r["id"]: r for r in table(c, ia.EXPORT_TABLE)}
    eq([(rows[i]["role"], rows[i]["episode"], rows[i]["e0"], rows[i]["k"], rows[i]["enclosure_url"],
         rows[i]["publication_time"]) for i in (1, 2, 3)],
       [("episode", None, 0, "rss-guid", CDN + "/late-a.mp3", None), ("unit", 3, None, None, None, None),
        ("episode", None, 0, "rss-guid+enclosure", CDN + "/late-b.mp3", ms(2024, 1, 21))],
       "later-release-units: the export table holds the release's registered occurrence")

    # The export table: its header, and every row's role, file values and episode values.
    c = cases["measured-zero-with-units"]
    rows = table(c, ia.EXPORT_TABLE)
    eq((rows[0]["id"], rows[0]["role"], rows[0]["version"], [k for k, v in rows[0].items() if v is not None]),
       (0, "format", 1, ["id", "role", "version"]), "the export table's header")
    eq([(r["id"], r["role"], r["episode"], r["media_id"], r["duration"], r["media"], r["media_duration"],
         r["measured_duration"]) for r in rows[1:]],
       [(1, "unit", 2, 1, 1500000, None, None, None), (2, "episode", None, 2, 0, 1, 3600000, 0)],
       "measured-zero-with-units: the rows' durations, and the feed's and the measured one in the table")
    path = write_case_db(c)
    a = ia.android_numbers(path)["per_feed"][0]
    eq((a["total_ms"], a["played_marked_ms"]), (1500000, 0),
       "measured-zero-with-units: Android counts the unit, and nothing for the measured zero")
    c = cases["episode-columns"]
    rows = {r["id"]: r for r in table(c, ia.EXPORT_TABLE)}
    by_title = {r["title"]: r["id"] for r in table(c, "FeedItems")}
    eq([(rows[by_title[t]]["never_dated"], rows[by_title[t]]["media"], rows[by_title[t]]["media_id"] is not None)
        for t in ("Undated in the feed", "Dated placeholder", "Undated placeholder", "Full Episode")],
       [(1, 1, True), (0, 1, True), (0, 0, True), (0, 1, True)],
       "episode-columns: the catalog's date and the media flags in the table")
    c = cases["media-rules"]
    rows = {r["id"]: r for r in table(c, ia.EXPORT_TABLE)}
    by_title = {r["title"]: r["id"] for r in table(c, "FeedItems")}
    eq([(rows[by_title[t]]["media"], rows[by_title[t]]["download_url"]) for t in
        ("Feed dropped the enclosure", "Enclosure dropped after listening", "State without media")],
       [(0, None), (0, CDN + "/dropped.mp3"), (0, None)],
       "media-rules: an address that is the registered enclosure is no media in the table")

    # Ties with units: the episode rows keep the catalog order.
    c = cases["ties-with-units"]
    roles = c["expected"]["android_db"]["roles"]
    eps = [r["id"] for r in roles if r["role"] == "episode"]
    by_id = {r["id"]: r["item_identifier"] for r in table(c, "FeedItems")}
    eq([by_id[i] for i in eps], ["tie-u-0", "tie-u-1", "tie-u-2", "tie-u-3", "tie-u-4", "tie-u-b"],
       "ties-with-units: episode rows in catalog order")
    eq([r["id"] for r in roles], list(range(1, 11)), "ties-with-units: dense IDs")
    eq(cases["unit-after-episode"]["expected"]["android_db"], {"error": "unit_after_episode"},
       "unit-after-episode: refused")
    check("document" in cases["unit-after-episode"]["expected"]["opml"], "unit-after-episode: OPML still exported")

    # Lists and ties.
    c = cases["lists-and-ties"]
    items = {r["id"]: r for r in table(c, "FeedItems")}
    eq([items[i]["item_identifier"] for i in sorted(items)],
       ["b-new", "b-eq", "b-out", "b-nokey", "tie-3", "tie-2", "tie-1", "a-q1", "a-q3"]
       + sorted(["ph-x", "ph-y"], key=lambda g: c["expected"]["android_db"]["ids"]["items"][
           nc.episode_id(NS, nc.podcast_id(NS, uuid(101)), "rss-guid", g)]),
       "lists-and-ties: catalog order, then placeholders by ID")
    queue = [(items[q["feeditem"]]["item_identifier"], q["id"]) for q in table(c, "Queue")]
    eq([g for g, _ in queue][:1] + [g for g, _ in queue][3:], ["a-q1", "ph-y", "a-q3"],
       "lists-and-ties: queue order by key")
    eq(sorted([g for g, _ in queue][1:3]), ["b-eq", "b-new"], "lists-and-ties: the equal keys")
    eq([q["id"] for q in table(c, "Queue")], [0, 1, 2, 3, 4], "lists-and-ties: Queue.id 0..n-1")
    favs = table(c, "Favorites")
    eq([(f["feed"], items[f["feeditem"]]["item_identifier"]) for f in favs],
       [(1, "a-q1"), (1, "a-q3"), (1, "ph-x"), (2, "b-new")], "lists-and-ties: favourites feed by feed")
    c = cases["excluded"]
    eq(([f["title"] for f in table(c, "Feeds")], [i["title"] for i in table(c, "FeedItems")],
        table(c, "Favorites"), len(table(c, "Queue"))), (["Kept"], ["Survivor"], [], 1),
       "excluded: removed, merged and merged-into episodes are not exported")

    # Feeds.
    c = cases["podcast-columns"]
    feeds = table(c, "Feeds")
    eq([(f["id"], f["title"], f["state"], f["new_episodes_action"], f["keep_updated"]) for f in feeds],
       [(1, None, 0, 0, 1), (2, "Archived Show", 2, 2, 1), (3, "Full Show", 0, 3, 0), (4, "Preview Show", 1, 1, 1),
        (5, None, 0, 0, 1)], "podcast-columns: rank order, state, action and keep updated")
    full = feeds[2]
    eq((full["payment_link"], full["username"], full["password"], full["last_update_failed"], full["downloaded"],
        full["is_paged"]),
       ("https://pay.example.invalid/a\x1fSupport us\x1ehttps://pay.example.invalid/b\x1fnull\x1enull\x1fNo address",
        "listener", "pässwörd 🔑", 1, ms(2026, 11, 28, 6), 1), "podcast-columns: the full podcast")
    eq((feeds[0]["downloaded"], feeds[1]["downloaded"], feeds[1]["payment_link"]),
       (c["input"]["export_time"], c["input"]["export_time"], None),
       "podcast-columns: an unknown last attempt is the export time; empty funding is NULL")
    eq(cases["credentials-unavailable"]["expected"]["android_db"], {"error": "credentials_unavailable"},
       "credentials-unavailable: the database export fails")

    # OPML.
    c = cases["opml-order-and-escaping"]
    doc = c["expected"]["opml"]["document"]
    texts = [ln.split('text="', 1)[1].split('"', 1)[0] for ln in doc.split("\n") if "<outline" in ln]
    # NULL titles (no metadata, or a null title) first, by Feeds.id, then the empty title, then
    # NOCASE: ASCII folded, so "[" and "_" (0x5B, 0x5F) sort before every letter; equal
    # folded titles by Feeds.id (creation rank); non-ASCII by code point, unfolded.
    eq(texts, ["https://feeds.example.invalid/untitled.xml?a=1&amp;b=2", "https://feeds.example.invalid/unfetched.xml",
               "https://feeds.example.invalid/empty.xml", "[bracket]", "_under", "alpha", "Alpha", "beta",
               "Zed &amp; &lt;tags&gt; &quot;double&quot; 'single'&#9;Tab&#10;Line&#13;CR", "Zeta", "zeta",
               "ÄBC", "Élan", "日本語 café 😀"], "opml: NOCASE order, NULL and empty titles first")
    check("<dateCreated>29 Nov 26 02:15:07 +0545</dateCreated>" in doc, "opml: dateCreated at +0545")
    check(doc.startswith('<?xml version="1.0" encoding="UTF-8" standalone="no"?>\n<opml version="2.0">\n'),
          "opml: declaration")
    check(not doc.endswith("\n"), "opml: no final line break, as Android's serializer")
    check('type="" xmlUrl="https://feeds.example.invalid/esc.xml?x=1&amp;y=%22" '
          'htmlUrl="https://example.invalid/?q=&lt;&amp;x=&quot;" />' in doc, "opml: escaped attributes")
    for name, stamp, fname in (("offset-minus-0930", "27 Nov 26 19:40:00 -0930", "nottennapod-feeds-2026-11-27.opml"),
                               ("offset-plus-1400", "29 Nov 26 01:00:00 +1400", "nottennapod-feeds-2026-11-29.opml")):
        o = cases[name]["expected"]["opml"]
        check("<dateCreated>%s</dateCreated>" % stamp in o["document"], "%s: dateCreated" % name)
        eq(o["file_name"], fname, "%s: file name" % name)
    eq(cases["empty-library"]["expected"]["opml"]["document"],
       '<?xml version="1.0" encoding="UTF-8" standalone="no"?>\n<opml version="2.0">\n  <head>\n'
       '    <title>NotTennaPod Subscriptions</title>\n    <dateCreated>31 Dec 26 23:59:59 +0000</dateCreated>\n'
       '  </head>\n  <body />\n</opml>', "empty-library: the whole document")
    eq(cases["opml-invalid-character"]["expected"]["opml"], {"error": "invalid_xml_character"},
       "opml-invalid-character: refused")
    check("tables" in cases["opml-invalid-character"]["expected"]["android_db"],
          "opml-invalid-character: the database is still exported")


def plan_of(case):
    """The PROTOCOL §8.8 inputs of every exported episode, from the records, in the shape
    import_android's projection reads (one feed per podcast, Feeds.id as its ID)."""
    inp = case["input"]
    lib = ex.Library(inp)
    podcasts = ex.shown_podcasts(lib)
    feed_of = {p: i + 1 for i, p in enumerate(podcasts)}
    plan = {"podcasts": [{"creating_feed_id": feed_of[p], "source_feed_ids": [feed_of[p]],
                          "state": lib.value("podcast", p, "subscription", "state"), "episodes": []}
                         for p in podcasts]}
    for e in ex.stored_episodes(lib, feed_of):
        ep = ex.Episode(lib, e)
        plan["podcasts"][feed_of[ep.podcast_id] - 1]["episodes"].append({
            "baseline": {"played_ms": ep.played_ms, "last_played": ep.last_played or None},
            "history": ep.history, "duration_ms": ep.duration() if ep.has_media_row() else 0,
            "play_state": {-1: "new", 1: "played"}.get(ep.read, "unplayed"), "position_ms": ep.position,
            "units": [{"played_ms": u["played_ms"], "last_played": u["last_played"] or None, "history": u["history"],
                       "duration_ms": u["duration_ms"], "played": u["played"], "position_ms": u["position"]}
                      for u in ep.units]})
    return plan


def test_statistics():
    for name, case in sorted(by_name().items()):
        if "error" in case["expected"]["android_db"] or case.get("clamped"):
            continue
        path = write_case_db(case)
        plan = plan_of(case)
        android = ia.android_numbers(path)
        proj = ia.project(plan, [{"from": w["from"], "to": w["to"]} for w in android["windows"]])
        _, _, diffs = ia.compare(plan, android, proj)
        eq(diffs, [], "%s: Android's statistics SQL over the file equals the projection of the records" % name)


def test_reimport():
    """Android's import of the file (import_android) gives every episode back with its state,
    and its units as units of it."""
    for name, case in sorted(by_name().items()):
        db = case["expected"]["android_db"]
        if "error" in db:
            continue
        path = write_case_db(case)
        out = ia.analyze(path)
        roles = {r["id"]: r for r in db["roles"]}
        items = {r["id"]: r for r in table(case, "FeedItems")}
        media = {m["feeditem"]: m for m in table(case, "FeedMedia")}
        got = {}
        for p in out["podcasts"]:
            for e in p["episodes"]:
                got[e["state_item_id"]] = e
        episodes = [i for i, r in roles.items() if r["role"] == "episode"]
        eq(sorted(got), sorted(episodes), "%s: every episode row is a state row on re-import" % name)
        for i in episodes:
            e = got.get(i)
            if e is None:
                continue
            want_units = sorted(u for u, r in roles.items() if r["role"] == "unit" and r["episode"] == i)
            eq(sorted(e["source_item_ids"]), sorted([i] + want_units), "%s: item %d's rows group back" % (name, i))
            r, m = items[i], media.get(i)
            eq((e["play_state"], e["position_ms"], e["history"]),
               ({-1: "new", 1: "played"}.get(r["read"], "unplayed"), m["position"] if m else 0,
                (m["playback_completion_date"] or None) if m else None), "%s: item %d's state" % (name, i))
        fav_rows = {f["feeditem"] for f in table(case, "Favorites")}
        eq(sorted(e["state_item_id"] for e in got.values() if e["favorite"]), sorted(fav_rows),
           "%s: favourites" % name)
        eq(out["queue"], [q["feeditem"] for q in table(case, "Queue")], "%s: queue order" % name)
        # Only a preview without listening is skipped (Android's import keeps it; ours calls it unused).
        previews = {f["id"] for f in table(case, "Feeds") if f["state"] == 1}
        eq([s for s in out["result"]["skipped"] if s["reason"] != "unused_preview" or s["source_feed_id"] not in previews]
           + out["result"]["ambiguous"], [], "%s: nothing skipped or ambiguous" % name)


def _state(e):
    b = e["baseline"] or {}
    units = sorted(((u["played_ms"], u["last_played"], u["history"], u["duration_ms"], u["played"], u["position_ms"])
                    for u in e["units"]), key=repr)
    return (e["play_state"], e["position_ms"], e["favorite"], e["queued"], e["history"],
            b.get("played_ms", 0), b.get("last_played"), tuple(units))


def round_trip_fixtures():
    import selftest_import as si
    out = [(name, os.path.join(si.VECTORS, name + ".db")) for name in sorted(si.FIXTURES)]
    out += [(name, os.path.join(si.REAL_DIR, name + ".db")) for name in si.REAL_FIXTURES]
    return out


def _library(inp):
    """An export input's library without its IDs: per podcast in Feeds.id order, its episodes in
    base-number order, each with its registered occurrence, its metadata without the members an
    import sets itself (revision, fetch time), its measured duration (None without the record)
    and its catalog date (None outside the catalog)."""
    lib = ex.Library(inp)
    out = []
    for p in ex.shown_podcasts(lib):
        eps = []
        for e in ex.stored_episodes(lib, {p}):
            occ = lib.group("episode", e, "identity")["occurrence"]
            md = lib.group("episode", e, "metadata")
            md = None if md is None else {k: v for k, v in md.items() if k not in ("revision", "fetch_time")}
            measured = lib.group("episode", e, "measured_duration")
            eps.append({"occurrence": occ, "metadata": md,
                        "measured": measured["duration_ms"] if measured is not None else None,
                        "catalog_date": lib.catalog[e]["pub_date"] if e in lib.catalog else None})
        out.append(eps)
    return out


def _reimport(db, name, export_time=ex.ROUND_TRIP_EXPORT_TIME):
    """The export input of the library an import of `db`'s file makes."""
    os.makedirs(SCRATCH, exist_ok=True)
    out = os.path.join(SCRATCH, name + ".db")
    ex.write_database(out, db)
    return out, ex.input_from_android(out, export_time=export_time)


def test_round_trip_expectation():
    """The import's library of every import fixture (`input_from_android`), exported and
    imported again, is the same library: the same episodes (each with its identity evidence,
    metadata, state and units), podcasts and queue, and its export is the same file."""
    for name, path in round_trip_fixtures():
        before = ia.plan_import(ia.read_library(path))
        first = ex.input_from_android(path)
        db = ex.export_database(first)
        out, second = _reimport(db, "round-trip-" + name)
        after = ia.plan_import(ia.read_library(out))
        eq(after["result"].get("export_table"), {"status": "applied"},
           "round trip of %s: the import applies the export table" % name)
        eq(sum(len(p["episodes"]) for p in after["podcasts"]), sum(len(p["episodes"]) for p in before["podcasts"]),
           "round trip of %s: every episode stays its own episode" % name)
        if name == "merged-rows":  # a disputed GUID's two releases, the later one with a unit
            eq(sum(len(p["episodes"]) for p in after["podcasts"]), 19, "round trip of merged-rows: 19 episodes")
        eq([(p["state"], p["keep_updated"], p["new_episodes_action"], p["credentials"], p["url"])
            for p in after["podcasts"]],
           [(p["state"], p["keep_updated"], p["new_episodes_action"], p["credentials"], p["url"])
            for p in sorted(before["podcasts"], key=lambda p: p["creating_feed_id"])],
           "round trip of %s: podcasts" % name)
        for i, (pb, pa) in enumerate(zip(sorted(before["podcasts"], key=lambda p: p["creating_feed_id"]),
                                         after["podcasts"])):
            eq(sorted(map(_state, pa["episodes"]), key=repr), sorted(map(_state, pb["episodes"]), key=repr),
               "round trip of %s: podcast %d's episodes and units" % (name, i + 1))
        eq(_library(second), _library(first), "round trip of %s: identities and metadata" % name)
        again = ex.export_database(second)
        for t in ex.TABLES:
            eq(again["tables"][t], db["tables"][t], "round trip of %s: the second export's %s" % (name, t))
        eq(again["roles"], db["roles"], "round trip of %s: the second export's roles" % name)
        guid_b = {i["id"]: (i.get("feed"), nc.guid_trim(ia._text(i.get("item_identifier"))))
                  for i in ia.read_library(path)["items"]}
        feed_rank = {p["creating_feed_id"]: n for n, p in enumerate(
            sorted(before["podcasts"], key=lambda p: p["creating_feed_id"]), 1)}
        group = {fid: p["creating_feed_id"] for p in before["podcasts"] for fid in p["source_feed_ids"]}
        guid_a = {r["id"]: (r["feed"], r["item_identifier"]) for r in db["tables"]["FeedItems"]}
        eq([guid_a[i] for i in after["queue"]],
           [(feed_rank[group[guid_b[i][0]]], guid_b[i][1]) for i in before["queue"]],
           "round trip of %s: queue order" % name)


# Server libraries whose export, imported again, must give back every episode as its own
# episode with all its metadata, and the same file when exported again.
REIMPORT_CASES = ("units-keep-metadata", "later-release-units", "release-after-reset", "release-redated",
                  "media-rules", "duration-rules", "measured-zero-with-units", "statistics-units", "ties-with-units",
                  "lists-and-ties", "episode-columns", "podcast-columns", "undated-placeholder-first-export")


def _representational(w, g):
    """PROTOCOL §11.7's representational differences of a re-import, applied to the expected
    episode `w` given the re-imported `g`: a listening placeholder gains a metadata record
    built from its row and a catalog item; a transcript type without its URL and a media
    object without an address are not in the file."""
    w = json.loads(json.dumps(w))
    if w["metadata"] is None:
        w["metadata"], w["catalog_date"] = g["metadata"], g["catalog_date"]
        return w
    md = w["metadata"]
    if not md.get("transcript_url"):
        md["transcript_type"] = None
    if isinstance(md.get("media"), dict) and not md["media"].get("url"):
        md["media"] = None
    return w


def test_reimport_keeps_library():
    """A server library's export imported again (its export table applied): every episode its
    own episode with its registered occurrence, its metadata (address, date, media and its
    duration included), its measured duration (zero included) and its catalog date, exactly,
    apart from the representational differences PROTOCOL §11.7 names; and the same file, every
    table and the roles, when exported again (but for the refresh state the import does not
    carry: Feeds.downloaded and last_update_failed)."""
    cases = by_name()
    for name in REIMPORT_CASES:
        c = cases[name]
        db = c["expected"]["android_db"]
        path, after = _reimport(db, "reimport-" + name, export_time=c["input"]["export_time"])
        eq(ia.plan_import(ia.read_library(path))["result"].get("export_table"), {"status": "applied"},
           "%s: the import applies the export table" % name)
        want, got = _library(c["input"]), _library(after)
        eq([len(p) for p in got], [len(p) for p in want], "%s: every episode stays its own episode" % name)
        for pw, pg in zip(want, got):
            for w, g in zip(pw, pg):
                eq(g, _representational(w, g), "%s: an episode after a re-import" % name)
        again = ex.export_database(after)
        for t in ex.TABLES:
            drop = ("downloaded", "last_update_failed") if t == "Feeds" else ()
            eq([{k: v for k, v in r.items() if k not in drop} for r in again["tables"][t]],
               [{k: v for k, v in r.items() if k not in drop} for r in db["tables"][t]],
               "%s: the second export's %s" % (name, t))
        eq(again["roles"], db["roles"], "%s: the second export's roles" % name)


def _states(path):
    return sorted((e["play_state"], e["position_ms"], [u["duration_ms"] for u in e["units"]])
                  for p in ia.plan_import(ia.read_library(path))["podcasts"] for e in p["episodes"])


def test_reimport_exact():
    """The three cases a re-import by Android's rows alone gets wrong, exact with the table: a
    later release after a statistics reset stays its own episode with its state; a re-dated
    release keeps its current address and date; a measured zero stays zero, and Android's
    statistics over the second export equal the first's."""
    cases = by_name()
    c = cases["release-after-reset"]
    path, after = _reimport(c["expected"]["android_db"], "exact-reset")
    eq(_states(path), [("played", 0, []), ("unplayed", 500000, [])],
       "release-after-reset: two episodes with their states")
    eq([(e["occurrence"]["k"], e["occurrence"].get("enclosure_url")) for e in _library(after)[0]],
       [("rss-guid", CDN + "/late-a.mp3"), ("rss-guid+enclosure", CDN + "/late-b.mp3")],
       "release-after-reset: each release registered as it was")
    c = cases["release-redated"]
    _, after = _reimport(c["expected"]["android_db"], "exact-redated")
    second = _library(after)[0][1]
    eq((second["metadata"]["media"]["url"], second["metadata"]["pub_date"], second["occurrence"]["enclosure_url"],
        second["occurrence"]["publication_time"]),
       (CDN + "/current-release.mp3", ms(2024, 1, 22), CDN + "/late-b.mp3", ms(2024, 1, 21)),
       "release-redated: the current address and date, and the registered occurrence")
    # The episode row holds the metadata: a unit row whose show notes alone changed (a column
    # the table does not describe) leaves the episode's as they were.
    path, _ = _reimport(c["expected"]["android_db"], "exact-redated-notes")
    conn = sqlite3.connect(path)
    try:
        conn.execute("UPDATE FeedItems SET title = 'Changed', description = 'Changed' WHERE id = 2")
        conn.commit()
    finally:
        conn.close()
    second = _library(ex.input_from_android(path))[0][1]
    eq((second["metadata"]["title"], second["metadata"]["media"]["url"]),
       ("Late dispute (re-dated)", CDN + "/current-release.mp3"), "release-redated: the metadata is the episode row's")
    c = cases["measured-zero-with-units"]
    db = c["expected"]["android_db"]
    first_path, after = _reimport(db, "exact-zero")
    eq((_library(after)[0][0]["measured"], _library(after)[0][0]["metadata"]["media"]["duration"]), (0, 3600000),
       "measured-zero-with-units: the measured zero and the feed's duration")
    again = os.path.join(SCRATCH, "exact-zero-again.db")
    ex.write_database(again, ex.export_database(after))
    eq([m["duration"] for m in ex.export_database(after)["tables"]["FeedMedia"]], [1500000, 0],
       "measured-zero-with-units: the second export's durations")
    eq(ia.android_numbers(again), ia.android_numbers(first_path),
       "measured-zero-with-units: Android's statistics SQL gives the same numbers before and after")


def _unit_played_later():
    """A 60-minute episode beside a 25-minute statistics unit, both listened to."""
    b = Builder()
    b.podcast("show", "https://feeds.example.invalid/later.xml", metadata=podcast_metadata("Later Unit"))
    b.episode("show", "hour", guid="hour", enclosure=CDN + "/hour.mp3",
              metadata=episode_metadata("An hour", CDN + "/hour.mp3", duration=3600000, pub_date=ms(2026, 1, 1)),
              catalog=(1, ms(2026, 1, 1)), play_state="played", played_ms=100000, last_played=ms(2026, 2, 1),
              units=[unit("u-hour", duration_ms=1500000, played_ms=50000, last_played=ms(2026, 1, 15))])
    return b.input()


def test_reimport_after_android_listening():
    """An export imported into Android, whose unit row (shown as its episode) is then played
    after the episode row: the export table no longer describes the rows (the unit is now the
    state row), so the server's import reads the file by the ordinary rules, and Android's
    statistics over the next export equal those over Android's file. The same files as
    exported apply the table and come back exactly."""
    for name, inp, unit_row in (("measured-zero", by_name()["measured-zero-with-units"]["input"], 1),
                                ("unit-played-later", _unit_played_later(), 1)):
        db = ex.export_database(inp)
        path, after = _reimport(db, "listened-%s-untouched" % name, export_time=inp["export_time"])
        eq(ia.plan_import(ia.read_library(path))["result"].get("export_table"), {"status": "applied"},
           "%s as exported: the table applies" % name)
        eq(_library(after), _library(inp), "%s as exported: the library comes back exactly" % name)
        again = ex.export_database(after)
        eq(again["tables"], db["tables"], "%s as exported: the second export equals the first" % name)
        conn = sqlite3.connect(path)
        try:
            conn.execute("UPDATE FeedMedia SET last_played_time = ?, position = 60000, "
                         "played_duration = played_duration + 60000 WHERE id = ?", (ms(2026, 2, 9), unit_row))
            conn.commit()
        finally:
            conn.close()
        lib = ia.read_library(path)
        plan = ia.plan_import(lib)
        eq(plan["result"].get("export_table"), {"status": "ignored", "reason": "rows_changed"},
           "%s, a unit played after its episode: the table is ignored" % name)
        lib["export_table"] = None
        plain = ia.plan_import(lib)
        plain["result"]["export_table"] = plan["result"]["export_table"]
        eq(plan, plain, "%s, a unit played after its episode: imported by the ordinary rules" % name)
        out = os.path.join(SCRATCH, "listened-%s-again.db" % name)
        ex.write_database(out, ex.export_database(ex.input_from_android(path, export_time=inp["export_time"])))
        eq(ia.android_numbers(out), ia.android_numbers(path),
           "%s, a unit played after its episode: Android's statistics stay the same" % name)


# ---------------------------------------------------------------------------
# The shared comparison checker (NotTennaPod-iOS TestSupport/BackupChecker, copied unchanged)
# ---------------------------------------------------------------------------

CHECKER = os.path.join(HERE, "backupchecker")


def checker():
    sys.path.insert(0, CHECKER)
    import compare_libraries  # noqa: E402
    return compare_libraries


def test_checker_copy():
    """The checker's files are the pinned copy."""
    import hashlib
    with open(os.path.join(CHECKER, "SOURCE.json"), encoding="utf-8") as f:
        source = json.load(f)
    files = sorted(f for f in os.listdir(CHECKER) if f != "SOURCE.json" and not f.startswith("__"))
    eq(files, sorted(source["sha256"]), "the checker's files")
    for name, digest in sorted(source["sha256"].items()):
        with open(os.path.join(CHECKER, name), "rb") as f:
            eq(hashlib.sha256(f.read()).hexdigest(), digest, "the checker's %s is the pinned copy" % name)


def _write_roles(path, roles):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(roles, f)


def test_roles_with_checker():
    """Every case's roles sidecar is one the checker reads (every row once, units naming an
    episode row of their feed), and the never_dated mark covers exactly that episode's date: two
    files that differ only in the date of the episode its feed never dated compare equal under
    `never-dated` with the marks and differ without them."""
    cl = checker()
    cases = by_name()
    for name, case in sorted(cases.items()):
        db = case["expected"]["android_db"]
        if "error" in db:
            continue
        path = write_case_db(case)
        roles = os.path.join(SCRATCH, name + ".roles.json")
        _write_roles(roles, ex.roles_sidecar(db))
        read = cl.read_roles(roles, path)
        eq(sorted(read), [r["id"] for r in table(case, "FeedItems")], "%s: the checker reads every row's role" % name)
        _, diffs = cl.compare(path, path, roles, roles, ["device-only", "D1", "ids"])
        eq(diffs, [], "%s: the file equals itself under the checker" % name)
    c = cases["episode-columns"]
    db = c["expected"]["android_db"]
    undated = [r["id"] for r in table(c, "FeedItems") if r["title"] == "Undated in the feed"]
    left, right = write_case_db(c), os.path.join(SCRATCH, "episode-columns-later.db")
    ex.write_database(right, db)
    conn = sqlite3.connect(right)
    try:
        conn.execute("UPDATE FeedItems SET pubDate = pubDate + 60000 WHERE id = ?", undated)
        conn.commit()
    finally:
        conn.close()
    marked, unmarked = os.path.join(SCRATCH, "marked.json"), os.path.join(SCRATCH, "unmarked.json")
    _write_roles(marked, ex.roles_sidecar(db))
    _write_roles(unmarked, {"items": [{k: v for k, v in r.items() if k != "never_dated"} for r in db["roles"]]})
    _, diffs = cl.compare(left, right, marked, marked, ["never-dated"])
    eq(diffs, [], "never-dated: the marked episode's other date is the one named difference")
    _, diffs = cl.compare(left, right, unmarked, unmarked, ["never-dated"])
    check(len(diffs) > 0, "never-dated: without the mark the dates differ")


def test_list_order_with_units():
    """Android's list queries, run as the checker runs them (Android 3.12.1's source, each tie
    completed by its table entry), order the episode rows of a library with statistics units as
    they order the same library without them."""
    cl = checker()
    table_ = cl.load_tie_order()
    orders = []
    for label, inp in (("with", ties_with_units(True)), ("without", ties_with_units(False))):
        db = ex.export_database(inp)
        path = os.path.join(SCRATCH, "ties-%s-units.db" % label)
        os.makedirs(SCRATCH, exist_ok=True)
        ex.write_database(path, db)
        episode_rows = {r["id"] for r in db["roles"] if r["role"] == "episode"}
        guid = {r["id"]: r["item_identifier"] for r in db["tables"]["FeedItems"]}
        state = cl.N.normalize(path, [])["state"]
        conn = cl.N.open_readonly(path)
        lists = {}
        try:
            for name, tkey, sql, _, _ in cl.list_queries(state, False):
                if name == "feeds":
                    continue
                rows, _ = cl.run_list(conn, sql, table_[tkey])
                lists[name] = [guid[r["item_id"]] for r in rows if r["item_id"] in episode_rows]
        finally:
            conn.close()
        orders.append(lists)
    with_units, without = orders
    eq(sorted(with_units), sorted(without), "ties with units: the same lists")
    for name in sorted(without):
        eq(with_units.get(name), without[name], "ties with units: %s orders the episodes as without units" % name)
    check(any(len(v) >= 5 for v in without.values()), "ties with units: the lists hold the tied episodes")


def test_reasons_documented():
    """Every failure reason the reference gives is one §11.7 names."""
    with open(os.path.join(REPO, "docs", "PROTOCOL.md"), encoding="utf-8") as f:
        protocol = f.read()
    section = protocol[protocol.index("### 11.7 Library export"):protocol.index("## 12. The read API")]
    with open(os.path.join(HERE, "export_android.py"), encoding="utf-8") as f:
        import re
        reasons = set(re.findall(r'ExportError\("([a-z_]+)"', f.read()))
    check(reasons >= {"credentials_unavailable", "unit_after_episode", "invalid_xml_character"},
          "the reference's reasons were found")
    for r in sorted(reasons):
        check(re.search(r"\b%s\b" % r, section) is not None, "§11.7 names the failure reason %s" % r)


def test_vectors_on_disk():
    fresh = {name: vector_file(fns) for name, fns in CASES.items()}
    on_disk = sorted(f for f in os.listdir(VECTORS) if f.endswith(".json")) if os.path.isdir(VECTORS) else []
    eq(on_disk, sorted(fresh), "the export vector files")
    for name, doc in sorted(fresh.items()):
        p = os.path.join(VECTORS, name)
        if not os.path.exists(p):
            continue
        with open(p, encoding="utf-8") as f:
            disk = json.load(f)
        check(disk == json.loads(ex.dumps(doc)), "vector %s equals a fresh computation (run --write)" % name)


def write_vectors():
    os.makedirs(VECTORS, exist_ok=True)
    for name, fns in sorted(CASES.items()):
        with open(os.path.join(VECTORS, name), "w", encoding="utf-8") as f:
            f.write(ex.dumps(vector_file(fns)))
        print("wrote export/%s (%d cases)" % (name, len(fns)))


def main(argv):
    if "--write" in argv:
        write_vectors()
    tests = [test_files, test_worked_examples, test_statistics, test_reimport, test_round_trip_expectation,
             test_reimport_keeps_library, test_reimport_exact, test_reimport_after_android_listening,
             test_checker_copy, test_roles_with_checker, test_list_order_with_units,
             test_reasons_documented, test_vectors_on_disk]
    for t in tests:
        n = len(FAILURES)
        try:
            t()
        except Exception as e:  # a crash is a failure, reported with its test
            import traceback
            traceback.print_exc()
            FAILURES.append("%s raised %r" % (t.__name__, e))
        print("%s %s" % ("ok  " if len(FAILURES) == n else "FAIL", t.__name__))
    shutil.rmtree(SCRATCH, ignore_errors=True)
    if FAILURES:
        print("%d failure(s)" % len(FAILURES))
        return 1
    print("selftest_export: all checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
