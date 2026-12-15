#!/usr/bin/env python3
"""Compares two Android AntennaPod 3.12.1 databases as the same library, whatever their IDs.

Two exporters of one library (the phone, the server, a source Android file) number feeds, items
and media differently. This checker relabels every ID by content and compares what Android
presents, field by field, and the order of every Android list, query by query.

usage: compare_libraries.py LEFT.db RIGHT.db
           (--left-roles FILE | --left-android-made) (--right-roles FILE | --right-android-made)
           [--ignore SET ...] [--tie-order FILE] [--json diff.json]

Exit 0 when the libraries are equal, 1 on differences, 2 when a file cannot be read, a roles
argument is missing or wrong, or a list needs a tie order the table does not have.

Roles (required for every file; never guessed from IDs):
  --*-roles FILE      a sidecar written by the exporter that made the file. JSON:
                        {"items": [{"id": 1, "role": "episode"},
                                   {"id": 9, "role": "unit", "episode": 4},
                                   {"id": 5, "role": "episode", "never_dated": true}, ...]}
                      It lists every FeedItems.id exactly once. A unit names its episode, an
                      episode row of the same feed. `never_dated` marks an episode whose feed
                      never gave it a date (see the `never-dated` set); a unit takes its
                      episode's mark.
  --*-android-made    the file is a library Android made itself: every row is an episode. A
                      file Android pulled after importing one of our exports is not Android-made
                      (Android's import copies the file whole); it takes that export's sidecar.

How the comparison works:
  1. Both files are normalized with normalize.normalize() (Android 3.12.1's cursor semantics).
  2. Feeds are labelled by download_url; items by (feed label, role, item_identifier, media
     download_url, pubDate, title). Equal labels form a counted multiset. Each feed's and item's
     fields are compared with every ID replaced by the label it points to (an item's feed, a
     unit's episode, a download-log target); raw ID numbers are never compared, only the order
     they give Android's lists. Where several rows share a label, every reference to one of them
     (queue entry, unit's episode, download-log target, list position) also names that row's
     values, so a queued row cannot trade places with its unqueued twin; rows equal in label and
     every value are interchangeable. An item's second and later FeedMedia rows (normalize
     presents the first; Android's statistics sum them all) are compared as a multiset of all
     their columns but the IDs.
  3. Order is compared separately: each Android list query below runs verbatim, as
     Android 3.12.1's source builds it, on both files. Where its ORDER BY leaves rows tied, the
     tie completion comes from android_tie_order.json for that query, never from this SQLite's
     plan, so the result means the same on any SQLite. The ordered lists of labels must be equal.
  4. The anomaly counts of normalize (rows Android never presents) must be equal per kind.

Lists (PodDBAdapter.java and DBReader.java at 3.12.1; each source is also in the tie-order table):
  feeds          DBReader.getFeedList -> getAllFeedsCursor: ORDER BY Feeds.title COLLATE NOCASE ASC
  feed_episodes  one per feed: DBReader.getFeed(id, filtered=true) -> getItemsOfFeedCursor with
                 the feed's own filter (`hide`) and sort order (`sort_order`, NULL and
                 GLOBAL_DEFAULT -> the global default DATE_NEW_OLD)
  episodes       AllEpisodesFragment: getEpisodes(default filter "", DATE_NEW_OLD)
  inbox          InboxFragment: getEpisodes(NEW, DATE_NEW_OLD)
  favorites      FavoritesFragment: getEpisodes(IS_FAVORITE + all feed states, DATE_NEW_OLD)
  downloads      CompletedDownloadsFragment: getEpisodes(DOWNLOADED + all feed states, DATE_NEW_OLD)
  history        PlaybackHistoryFragment: getEpisodes(IS_IN_HISTORY + all feed states,
                 COMPLETION_DATE_NEW_OLD)
  queue          DBReader.getQueue -> getQueueCursor: ORDER BY Queue.id
Each list is read whole (LIMIT 0, 2147483647, as the Downloads screen asks); the screens page by
150 with the same query.

Named ignore sets (--ignore); there are no others, and none covers order or roles:
  device-only  what a device keeps for itself and an exporter of another device's library cannot
               know: Feeds custom_title, file_url, downloaded (last refresh attempt),
               last_update, feed_identifier, last_update_failed, auto_download, include_filter,
               exclude_filter, minimal_duration_filter, hide, sort_order, auto_delete_action,
               feed_playback_speed, feed_skip_silence, feed_volume_adaption, feed_skip_intro,
               feed_skip_ending, episode_notification, tags; FeedItems.auto_download; the
               DownloadLog. Each feed's episode list then runs with Android's defaults (no
               filter, the global sort order) on both files, since its filter and sort order
               are among these columns.
  D1           FeedMedia downloaded, file_url, has_embedded_picture (normalize's D1). A list
               whose filter names downloaded or not_downloaded (Downloads, a feed's list with
               such a `hide`) runs with that one condition left out on both files, keeping
               its sort order and its other conditions; the report names each such list.
  ids          normalize's ids set (FeedMedia.id, SimpleChapters.id, DownloadLog.id). Raw IDs
               are always relabelled here, so it changes nothing; it is accepted so the same
               command line works for both checkers.
  never-dated  the date of an episode whose feed never dated it: each exporter writes the date it
               first saw the episode, so two exporters may differ there. For rows a sidecar
               marks never_dated (and their units): pubDate leaves the label and the fields, and
               the rows leave the order of lists sorted by date; their membership of each list is
               still compared. A row the other file does not mark keeps its date there, so the
               labels differ and the comparison fails.

Independent of the Swift tree and of the server: written from the Android source, sharing no code
with either app. Runs on the macOS system Python 3.9.
"""
import argparse
import hashlib
import json
import os
import sqlite3
import sys
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import normalize as N  # noqa: E402

TIE_ORDER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "android_tie_order.json")

IGNORE_SETS = ("device-only", "D1", "ids", "never-dated")

DEVICE_ONLY_FEED_FIELDS = ("custom_title", "file_url", "last_refresh_attempt", "last_update",
                           "feed_identifier", "last_update_failed", "hide", "sort_order")
DEVICE_ONLY_FEED_PREFERENCES = ("auto_download", "include_filter", "exclude_filter",
                                "minimal_duration_filter", "auto_delete_action",
                                "feed_playback_speed", "skip_silence", "volume_adaption",
                                "skip_intro", "skip_ending", "episode_notification", "tags")


class InputError(Exception):
    """A file, sidecar or table the comparison cannot use (exit 2)."""


# --- Android 3.12.1's list queries, as PodDBAdapter builds them -----------------------------------
# PodDBAdapter.java:273-293 KEYS_FEED_ITEM_WITHOUT_DESCRIPTION, :295-308 KEYS_FEED_MEDIA,
# :310-347 KEYS_FEED, :349-350 JOIN_FEED_ITEM_AND_MEDIA, :357-360 SELECT_FEED_ITEMS_AND_MEDIA.

KEYS_FEED_ITEM_WITHOUT_DESCRIPTION = (
    "FeedItems.id AS item_id, FeedItems.title, FeedItems.pubDate, FeedItems.read, FeedItems.link, "
    "FeedItems.payment_link, FeedItems.media, FeedItems.feed, FeedItems.has_simple_chapters, "
    "FeedItems.item_identifier, FeedItems.image_url, FeedItems.auto_download, "
    "FeedItems.podcastindex_chapter_url, FeedItems.social_interact_url, "
    "FeedItems.podcastindex_transcript_type, FeedItems.podcastindex_transcript_url, "
    "FeedItems.id IN (SELECT Favorites.feeditem FROM Favorites) AS is_favorite, "
    "FeedItems.id IN (SELECT Queue.feeditem FROM Queue) AS is_in_queue")
KEYS_FEED_MEDIA = (
    "FeedMedia.id AS media_id, FeedMedia.duration, FeedMedia.file_url, FeedMedia.download_url, "
    "FeedMedia.downloaded, FeedMedia.position, FeedMedia.filesize, FeedMedia.mime_type, "
    "FeedMedia.playback_completion_date, FeedMedia.feeditem, FeedMedia.played_duration, "
    "FeedMedia.has_embedded_picture, FeedMedia.last_played_time")
KEYS_FEED = (
    "Feeds.id AS feed_id, Feeds.title, Feeds.custom_title, Feeds.file_url, Feeds.download_url, "
    "Feeds.downloaded, Feeds.link, Feeds.description, Feeds.payment_link, Feeds.last_update, "
    "Feeds.language, Feeds.author, Feeds.image_url, Feeds.type, Feeds.feed_identifier, "
    "Feeds.is_paged, Feeds.next_page_link, Feeds.last_update_failed, Feeds.auto_download, "
    "Feeds.keep_updated, Feeds.username, Feeds.password, Feeds.hide, Feeds.sort_order, "
    "Feeds.auto_delete_action, Feeds.feed_volume_adaption, Feeds.include_filter, "
    "Feeds.exclude_filter, Feeds.minimal_duration_filter, Feeds.feed_playback_speed, "
    "Feeds.feed_skip_silence, Feeds.tags, Feeds.feed_skip_intro, Feeds.feed_skip_ending, "
    "Feeds.episode_notification, Feeds.state, Feeds.new_episodes_action")
JOIN_FEED_ITEM_AND_MEDIA = " LEFT JOIN FeedMedia ON FeedItems.id=FeedMedia.feeditem "
SELECT_FEED_ITEMS_AND_MEDIA = ("SELECT " + KEYS_FEED_ITEM_WITHOUT_DESCRIPTION + ", " + KEYS_FEED_MEDIA
                               + " FROM FeedItems" + JOIN_FEED_ITEM_AND_MEDIA)
WHOLE_LIST = " LIMIT 0, 2147483647"

# SortOrder.java:15-31 codes; FeedItemSortQuery.generateFrom.
SORT_CODES = {1: "DATE_OLD_NEW", 2: "DATE_NEW_OLD", 3: "EPISODE_TITLE_A_Z", 4: "EPISODE_TITLE_Z_A",
              5: "DURATION_SHORT_LONG", 6: "DURATION_LONG_SHORT", 7: "EPISODE_FILENAME_A_Z",
              8: "EPISODE_FILENAME_Z_A", 9: "SIZE_SMALL_LARGE", 10: "SIZE_LARGE_SMALL",
              11: "GLOBAL_DEFAULT", 106: "COMPLETION_DATE_NEW_OLD"}
ORDER_BY = {
    "EPISODE_TITLE_A_Z": "FeedItems.title ASC",
    "EPISODE_TITLE_Z_A": "FeedItems.title DESC",
    "DURATION_SHORT_LONG": "FeedMedia.duration ASC",
    "DURATION_LONG_SHORT": "FeedMedia.duration DESC",
    "SIZE_SMALL_LARGE": "FeedMedia.filesize ASC",
    "SIZE_LARGE_SMALL": "FeedMedia.filesize DESC",
    "COMPLETION_DATE_NEW_OLD": "FeedMedia.playback_completion_date DESC",
    "DATE_OLD_NEW": "FeedItems.pubDate ASC",
    "EPISODE_FILENAME_A_Z": "link ASC",
    "EPISODE_FILENAME_Z_A": "link DESC",
    "DATE_NEW_OLD": "FeedItems.pubDate DESC",
}
GLOBAL_SORT = "DATE_NEW_OLD"  # UserPreferences.getPrefGlobalSortedOrder default (:871-874)


def sort_query(sort_order):
    """FeedItemSortQuery.generateFrom: null and GLOBAL_DEFAULT take the global default."""
    if sort_order is None or sort_order == "GLOBAL_DEFAULT":
        sort_order = GLOBAL_SORT
    return ORDER_BY[sort_order]


def filter_query(properties):
    """FeedItemFilterQuery.generateFrom for FeedItemFilter(properties) (FeedItemFilter.java:59-83)."""
    p = set(properties)
    statements = []
    if "played" in p:
        statements.append("FeedItems.read = 1 ")
    elif "unplayed" in p:
        statements.append(" NOT FeedItems.read = 1 ")
    elif "new" in p:
        statements.append("FeedItems.read = -1 ")
    if "paused" in p:
        statements.append(" (FeedMedia.position NOT NULL AND FeedMedia.position > 0 ) ")
    elif "not_paused" in p:
        statements.append(" (FeedMedia.position IS NULL OR FeedMedia.position = 0 ) ")
    if "queued" in p:
        statements.append("FeedItems.id IN (SELECT feeditem FROM Queue) ")
    elif "not_queued" in p:
        statements.append("FeedItems.id NOT IN (SELECT feeditem FROM Queue) ")
    if "downloaded" in p:
        statements.append("FeedMedia.downloaded > 0 ")
    elif "not_downloaded" in p:
        statements.append("FeedMedia.downloaded = 0 ")
    if "has_media" in p:
        statements.append("FeedMedia.id NOT NULL ")
    elif "no_media" in p:
        statements.append("FeedMedia.id IS NULL ")
    if "is_favorite" in p:
        statements.append("FeedItems.id IN (SELECT feeditem FROM Favorites) ")
    elif "not_favorite" in p:
        statements.append("FeedItems.id NOT IN (SELECT feeditem FROM Favorites) ")
    if "is_in_history" in p:
        statements.append("FeedMedia.playback_completion_date > 0 ")
    states = [s for s, name in (("0", "include_subscribed"), ("2", "include_archived"),
                                ("1", "include_not_subscribed")) if name in p]
    if len(states) != 3:
        statements.append("FeedItems.feed IN (SELECT id FROM Feeds WHERE state IN ("
                          + ",".join(states or ["0"]) + "))")
    if not statements:
        return ""
    return " (" + " AND ".join(statements) + ") "


ALL_FEED_STATES = ["include_subscribed", "include_archived", "include_not_subscribed"]


def episodes_query(properties, sort_order):
    """PodDBAdapter.getEpisodesCursor (:1119-1124)."""
    where = filter_query(properties)
    where_clause = "" if where == "" else " WHERE " + where
    return SELECT_FEED_ITEMS_AND_MEDIA + where_clause + "ORDER BY " + sort_query(sort_order) + WHOLE_LIST


def feed_items_query(feed_id, properties, sort_order):
    """PodDBAdapter.getItemsOfFeedCursor (:1011-1020); the filter gets all feed states."""
    where = filter_query(list(properties) + ALL_FEED_STATES)
    where_and = "" if where == "" else " AND " + where
    return (SELECT_FEED_ITEMS_AND_MEDIA + " WHERE FeedItems.feed=" + str(feed_id) + where_and
            + " ORDER BY " + sort_query(sort_order) + WHOLE_LIST)


QUEUE_QUERY = ("SELECT " + KEYS_FEED_ITEM_WITHOUT_DESCRIPTION + ", " + KEYS_FEED_MEDIA
               + " FROM Queue INNER JOIN FeedItems ON item_id = Queue.feeditem"
               + JOIN_FEED_ITEM_AND_MEDIA + " ORDER BY Queue.id")  # getQueueCursor (:1059-1065)
FEEDS_QUERY = "SELECT " + KEYS_FEED + " FROM Feeds ORDER BY Feeds.title COLLATE NOCASE ASC"  # :993-996

# The screens' lists: (filter properties, sort order). The FeedItemFilter constructors add a
# leading empty token when the screen's filter is empty; it matches nothing and is left out.
SCREEN_LISTS = {
    "episodes": ([], "DATE_NEW_OLD"),        # AllEpisodesFragment.java:56-58, 74-80
    "inbox": (["new"], "DATE_NEW_OLD"),       # InboxFragment.java:98-100
    "favorites": (["is_favorite"] + ALL_FEED_STATES, "DATE_NEW_OLD"),   # FavoritesFragment.java:21-22, 62-63
    "downloads": (["downloaded"] + ALL_FEED_STATES, "DATE_NEW_OLD"),    # CompletedDownloadsFragment.java:313-315
    "history": (["is_in_history"] + ALL_FEED_STATES, "COMPLETION_DATE_NEW_OLD"),  # PlaybackHistoryFragment.java:28-29, 106
}


DOWNLOAD_CONDITIONS = ("downloaded", "not_downloaded")


def list_queries(state, device_only, d1=False):
    """Every list query for a normalized file: (name, table key, sql, sort order, filter). Under d1
    each filter loses its download condition (FeedMedia.downloaded), and nothing else."""
    def without_download(props):
        return [p for p in props if not (d1 and p in DOWNLOAD_CONDITIONS)]
    out = [("feeds", "feeds", FEEDS_QUERY, None, [])]
    for fid in sorted(state["feeds"], key=int):
        feed = state["feeds"][fid]
        if device_only:
            hide, sort = [], None
        else:
            hide = without_download(feed["hide"])
            code = feed["sort_order"]
            if isinstance(code, dict):
                raise InputError(f"feed {fid}: sort_order {code['invalid']!r} makes Android throw "
                                 "(Feed.setSortOrder / SortOrder.fromCodeString)")
            sort = SORT_CODES[code] if code is not None else None
        effective = GLOBAL_SORT if sort in (None, "GLOBAL_DEFAULT") else sort
        out.append((f"feed_episodes[{fid}]", f"feed_episodes/{effective}",
                    feed_items_query(int(fid), hide, sort), effective, hide))
    for name, (props, sort) in SCREEN_LISTS.items():
        props = without_download(props)
        out.append((name, name, episodes_query(props, sort), sort, props))
    out.append(("queue", "queue", QUEUE_QUERY, None, []))
    return out


# --- tie order ------------------------------------------------------------------------------------

def load_tie_order(path=TIE_ORDER):
    with open(path, encoding="utf-8") as fh:
        table = json.load(fh)
    return table["queries"]


def _fold_nocase(v):
    # SQLite NOCASE folds ASCII letters only.
    if isinstance(v, str):
        return "".join(chr(ord(c) + 32) if "A" <= c <= "Z" else c for c in v)
    return v


def _null_first(v):
    return (0, 0) if v is None else (1, v)


class _Desc:
    __slots__ = ("v",)

    def __init__(self, v):
        self.v = v

    def __lt__(self, other):
        return other.v < self.v

    def __eq__(self, other):
        return self.v == other.v


def order_terms(sql):
    """The ORDER BY terms of a list query as (result column, collation), or None when the key is
    not a result column (Queue.id: unique per queue row, so the query has no ties)."""
    order_by = sql.rsplit("ORDER BY ", 1)[1].split(" LIMIT ")[0].strip()
    terms = []
    for term in order_by.split(","):
        words = term.split()
        column = words[0].split(".")[-1]
        if words[0] == "Queue.id":
            return None
        terms.append((column, "NOCASE" if "NOCASE" in words else None))
    return terms


def run_list(db, sql, entry):
    """A list query's rows in Android's order: the query's own ORDER BY, each run of tied rows
    ordered by the table entry's completion. Returns (ordered rows, rows in this SQLite's order)."""
    cur = db.execute(sql)
    cols = [d[0] for d in cur.description]
    raw = [dict(zip(cols, r)) for r in cur]
    terms = order_terms(sql)

    def tie_value(row):
        if terms is None:
            return object()  # never equal: no ties
        return tuple(_fold_nocase(row[c]) if coll == "NOCASE" else row[c] for c, coll in terms)

    def completion_key(row):
        out = []
        for term in entry["tie_completion"]:
            v = _null_first(row[term["column"]])
            out.append(_Desc(v) if term["direction"] == "DESC" else v)
        return out
    ordered, i = [], 0
    while i < len(raw):
        j, first = i + 1, tie_value(raw[i])
        while j < len(raw) and tie_value(raw[j]) == first:
            j += 1
        ordered.extend(sorted(raw[i:j], key=completion_key))
        i = j
    return ordered, raw


# --- roles ----------------------------------------------------------------------------------------

def read_roles(path, db_path):
    """{item id: {"role", "episode"?, "never_dated"}} for every FeedItems.id, from a sidecar file
    or, when path is None, as an Android-made file (every row an episode)."""
    db = N.open_readonly(db_path)
    try:
        rows = {r[0]: r[1] for r in db.execute("SELECT id, feed FROM FeedItems")}
    finally:
        db.close()
    if path is None:
        return {i: {"role": "episode", "never_dated": False} for i in rows}
    with open(path, encoding="utf-8") as fh:
        data = json.load(fh)
    entries = data.get("items") if isinstance(data, dict) else None
    if not isinstance(entries, list):
        raise InputError(f"{path}: a roles sidecar is an object with an \"items\" list")
    roles = {}
    for e in entries:
        if not isinstance(e, dict) or not isinstance(e.get("id"), int) or isinstance(e.get("id"), bool):
            raise InputError(f"{path}: entry {e!r} has no integer id")
        if e["id"] in roles:
            raise InputError(f"{path}: FeedItems.id {e['id']} is listed twice")
        role = e.get("role")
        if role == "episode":
            nd = e.get("never_dated", False)
            if not isinstance(nd, bool):
                raise InputError(f"{path}: never_dated of {e['id']} is not a boolean")
            roles[e["id"]] = {"role": "episode", "never_dated": nd}
        elif role == "unit":
            if not isinstance(e.get("episode"), int) or "never_dated" in e:
                raise InputError(f"{path}: unit {e['id']} needs an integer episode and no never_dated")
            roles[e["id"]] = {"role": "unit", "episode": e["episode"]}
        else:
            raise InputError(f"{path}: FeedItems.id {e['id']} has role {role!r}, not episode or unit")
    missing = sorted(set(rows) - set(roles))
    extra = sorted(set(roles) - set(rows))
    if missing or extra:
        raise InputError(f"{path} does not match {db_path}: FeedItems ids without a role {missing[:10]}"
                         f"{'...' if len(missing) > 10 else ''}, roles for absent ids {extra[:10]}"
                         f"{'...' if len(extra) > 10 else ''}")
    for iid, r in roles.items():
        if r["role"] == "unit":
            ep = roles.get(r["episode"])
            if ep is None or ep["role"] != "episode":
                raise InputError(f"{path}: unit {iid} names {r['episode']}, which is not an episode row")
            if rows[r["episode"]] != rows[iid]:
                raise InputError(f"{path}: unit {iid} is in another feed than its episode {r['episode']}")
            r["never_dated"] = ep["never_dated"]
    return roles


# --- relabelling ----------------------------------------------------------------------------------

def _key(x):
    return json.dumps(x, sort_keys=True, ensure_ascii=False)


def _digest(x):
    return hashlib.sha256(_key(x).encode("utf-8")).hexdigest()[:12]


# Every FeedMedia column but id and feeditem, read as Android's cursor reads it.
EXTRA_MEDIA_COLUMNS = (("duration", N.get_int), ("file_url", N.get_string), ("download_url", N.get_string),
                       ("downloaded", N.get_long), ("position", N.get_int), ("filesize", N.get_long),
                       ("mime_type", N.get_string), ("playback_completion_date", N.get_long),
                       ("played_duration", N.get_int), ("has_embedded_picture", N.get_int),
                       ("last_played_time", N.get_long))


class Side:
    """One file, normalized, with its roles and its labels."""

    def __init__(self, db_path, roles_path, ignore):
        self.path = db_path
        self.ignore = set(ignore)
        self.norm = N.normalize(db_path, [t for t in ignore if t in ("D1", "ids")])
        self.roles = read_roles(roles_path, db_path)
        st = self.norm["state"]
        self.feed_label = {fid: f["download_url"] for fid, f in st["feeds"].items()}
        # (feed label, role, item_identifier, media download_url, title) and pubDate.
        self.dated_label = {}
        for iid, it in st["items"].items():
            media_url = it["media"]["download_url"] if it["media"] else None
            self.dated_label[iid] = ([self.feed_label[str(it["feed"])], self.roles[int(iid)]["role"],
                                      it["item_identifier"], media_url, it["title"]], it["pub_date"])
        # Under never-dated a row its sidecar marks loses its date; a row the other file does not
        # mark keeps its date there, so the two labels still differ.
        self.dateless = set()
        if "never-dated" in self.ignore:
            self.dateless = {iid for iid in self.dated_label if self.roles[int(iid)]["never_dated"]}
        self.item_label = {iid: lab + [None if iid in self.dateless else date]
                           for iid, (lab, date) in self.dated_label.items()}
        self.extra_media = self._extra_media()

    def _extra_media(self):
        """{item id: [its second and later FeedMedia rows]}: Android's statistics sum every media row
        of an item (FeedItems LEFT JOIN FeedMedia), not only the one its screens show."""
        extra = (self.norm.get("anomalies") or {}).get("extra_media_rows", [])
        if not extra:
            return {}
        db = N.open_readonly(self.path)
        try:
            db.row_factory = sqlite3.Row
            rows = {N.get_long(r["id"]): r for r in db.execute("SELECT * FROM FeedMedia")}
        finally:
            db.close()
        out = {}
        for e in extra:
            m = rows[e["media"]]
            v = {}
            for column, get in EXTRA_MEDIA_COLUMNS:
                try:
                    v[column] = get(m[column])
                except N.BlobValue:
                    v[column] = "<blob>"
            if "D1" in self.ignore:
                for column in ("downloaded", "file_url", "has_embedded_picture"):
                    del v[column]
            out.setdefault(str(N.get_int(e["item"])), []).append(v)
        return {iid: sorted(vs, key=_key) for iid, vs in out.items()}

    def relabel(self, ambiguous=frozenset()):
        """Relabelled values. A reference to a row whose label is in `ambiguous` (several rows share
        it, in either file) also names that row's relabelled value, so it keeps naming the same row:
        a queue entry, a unit's episode, a download-log entry and a list position. Rows equal in
        label and value cannot be told apart, and are interchangeable."""
        st = self.norm["state"]
        self.feed_values = {}
        for fid, f in st["feeds"].items():
            v = dict(f, preferences=dict(f["preferences"]))
            if "device-only" in self.ignore:
                for k in DEVICE_ONLY_FEED_FIELDS:
                    v.pop(k, None)
                for k in DEVICE_ONLY_FEED_PREFERENCES:
                    v["preferences"].pop(k, None)
            self.feed_values.setdefault(_key(self.feed_label[fid]), []).append(v)
        self.item_values, self.item_tag = {}, {}
        # Episodes first: a unit's value names its episode's tag.
        for iid, it in sorted(st["items"].items(), key=lambda kv: self.roles[int(kv[0])]["role"] == "unit"):
            v = dict(it, feed=self.feed_label[str(it["feed"])], extra_media=self.extra_media.get(iid, []))
            role = self.roles[int(iid)]
            if role["role"] == "unit":
                v["episode"] = self.item_tag[str(role["episode"])]
            if v["media"] is not None:
                v["media"] = {k: x for k, x in v["media"].items() if k != "id"}
            if v["chapters"] is not None:
                v["chapters"] = [{k: x for k, x in c.items() if k != "id"} for c in v["chapters"]]
            if "device-only" in self.ignore:
                v.pop("auto_download")
            if iid in self.dateless:
                v.pop("pub_date")
            label = self.item_label[iid]
            self.item_values.setdefault(_key(label), []).append(v)
            self.item_tag[iid] = label + ["#" + _digest(v)] if _key(label) in ambiguous else label
        self.download_log = None
        if "download_log" in st and "device-only" not in self.ignore:
            log = []
            for e in st["download_log"]:
                v = {k: x for k, x in e.items() if k not in ("id", "feedfile")}
                t = e["target"]
                if t and t.get("feed") is not None:
                    v["target"] = {"feed": self.feed_label[str(t["feed"])]}
                elif t and t.get("item") is not None:
                    v["target"] = {"item": self.item_tag[str(N.get_int(t["item"]))]}
                log.append(v)
            self.download_log = sorted(log, key=lambda v: (-v["completion_date"], _key(v)))
        self.anomaly_counts = {k: len(v) for k, v in (self.norm.get("anomalies") or {}).items()}

    def row_label(self, row, is_feed):
        if is_feed:
            return self.feed_label[str(N.get_long(row["feed_id"]))]
        return self.item_tag.get(str(N.get_int(row["item_id"])), ["<an item Android drops: no feed row>"])


def _diff(a, b, path):
    import compare_roundtrip as R
    return list(R.diff(a, b, path))


# --- the comparison -------------------------------------------------------------------------------

def compare(left_db, right_db, left_roles, right_roles, ignore=(), tie_order=TIE_ORDER):
    """left_roles/right_roles: a sidecar path, or None for an Android-made file.
    Returns (report lines, differences as (path, left, right))."""
    for t in ignore:
        if t not in IGNORE_SETS:
            raise InputError(f"unknown ignore set {t!r}; known: {list(IGNORE_SETS)}")
    ignore = list(dict.fromkeys(ignore))
    table = load_tie_order(tie_order)
    left = Side(left_db, left_roles, ignore)
    right = Side(right_db, right_roles, ignore)
    counts = Counter(map(_key, left.item_label.values())), Counter(map(_key, right.item_label.values()))
    ambiguous = {k for c in counts for k, n in c.items() if n > 1}
    left.relabel(ambiguous)
    right.relabel(ambiguous)

    report = [f"ignore: {ignore}"]
    for name, side in (("left", left), ("right", right)):
        report.append(f"{name}: user_version {side.norm['meta']['user_version']} {side.norm['meta']['counts']}")
    diffs = []

    def compare_multiset(kind, lv, rv):
        for k in sorted(set(lv) | set(rv)):
            a, b = sorted(lv.get(k, []), key=_key), sorted(rv.get(k, []), key=_key)
            if len(a) != len(b):
                diffs.append((f"/{kind}[{k}]", f"{len(a)} row(s)", f"{len(b)} row(s)"))
                continue
            for i, (x, y) in enumerate(zip(a, b)):
                diffs.extend(_diff(x, y, f"/{kind}[{k}]#{i}"))
    compare_multiset("feeds", left.feed_values, right.feed_values)
    compare_multiset("items", left.item_values, right.item_values)
    if left.download_log is not None or right.download_log is not None:
        diffs.extend(_diff(left.download_log, right.download_log, "/download_log"))
    diffs.extend(_diff(left.anomaly_counts, right.anomaly_counts, "/anomaly_counts"))

    lmap = _lists(left, table, report)
    rmap = _lists(right, table, report)
    for name in sorted(set(lmap) | set(rmap)):
        a, b = lmap.get(name), rmap.get(name)
        if a is None or b is None or len(a) != len(b):
            diffs.append((f"/lists/{name}", f"{len(a or [])} list(s)", f"{len(b or [])} list(s)"))
            continue
        for (la, da), (lb, db) in zip(sorted(a, key=_key), sorted(b, key=_key)):
            if Counter(map(_key, la)) != Counter(map(_key, lb)):
                diffs.append((f"/lists/{name}/members", _counter_delta(la, lb), _counter_delta(lb, la)))
                continue
            oa = [x for x, d in zip(la, da) if not d]
            ob = [x for x, d in zip(lb, db) if not d]
            if oa != ob:
                i = next((i for i, (x, y) in enumerate(zip(oa, ob)) if x != y), min(len(oa), len(ob)))
                diffs.append((f"/lists/{name}/order[{i}]", oa[i:i + 3], ob[i:i + 3]))
    return report, diffs


def _lists(side, table, report):
    """{list name: [(labels in Android's order, [set aside from the order?])]}; a feed's list is
    named by the feed's label, so the two files' lists meet by content."""
    db = N.open_readonly(side.path)
    out = {}
    try:
        st, d1 = side.norm["state"], "D1" in side.ignore
        filters = {name: props for name, _, _, _, props in list_queries(st, "device-only" in side.ignore)}
        for name, tkey, sql, sort, props in list_queries(st, "device-only" in side.ignore, d1):
            if props != filters[name]:
                report.append(f"{os.path.basename(side.path)}: {name} compared without its download "
                              "condition (D1)")
            entry = table.get(tkey)
            if entry is None:
                raise InputError(f"no tie-order entry {tkey!r} for list {name}; "
                                 "add it from Android's recorded result")
            rows, _ = run_list(db, sql, entry)
            is_feed = name == "feeds"
            by_date = sort in ("DATE_NEW_OLD", "DATE_OLD_NEW")
            labels = [side.row_label(r, is_feed) for r in rows]
            aside = [(not is_feed and by_date and str(N.get_int(r["item_id"])) in side.dateless) for r in rows]
            if name.startswith("feed_episodes["):
                name = f"feed_episodes[{_key(side.feed_label[name[len('feed_episodes['):-1]])}]"
            out.setdefault(name, []).append((labels, aside))
    finally:
        db.close()
    return out


def _counter_delta(a, b):
    d = Counter(map(_key, a)) - Counter(map(_key, b))
    return sorted(d.elements())[:5]


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("left_db")
    ap.add_argument("right_db")
    lg = ap.add_mutually_exclusive_group(required=True)
    lg.add_argument("--left-roles", metavar="FILE")
    lg.add_argument("--left-android-made", action="store_true")
    rg = ap.add_mutually_exclusive_group(required=True)
    rg.add_argument("--right-roles", metavar="FILE")
    rg.add_argument("--right-android-made", action="store_true")
    ap.add_argument("--ignore", nargs="*", default=[], metavar="SET", help=f"named sets: {list(IGNORE_SETS)}")
    ap.add_argument("--tie-order", default=TIE_ORDER)
    ap.add_argument("--json", help="write the report and the differences here")
    a = ap.parse_args(argv)
    try:
        report, diffs = compare(a.left_db, a.right_db, a.left_roles, a.right_roles, a.ignore, a.tie_order)
    except Exception as err:  # unreadable input is not "equal"
        print(f"ERROR: {type(err).__name__}: {err}", file=sys.stderr)
        return 2
    for line in report:
        print(line)
    for p, l, r in diffs:
        print(f"DIFF {p}: left={json.dumps(l, ensure_ascii=False)} right={json.dumps(r, ensure_ascii=False)}")
    if a.json:
        with open(a.json, "w", encoding="utf-8") as fh:
            json.dump({"report": report, "diffs": [list(x) for x in diffs]}, fh, indent=1, ensure_ascii=False)
    print("EQUAL" if not diffs else f"{len(diffs)} difference(s)")
    return 0 if not diffs else 1


if __name__ == "__main__":
    sys.exit(main())
