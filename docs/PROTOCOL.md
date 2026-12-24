# NotTennaPod sync protocol and server behaviour

This document defines how NotTennaPod clients (iOS, Android and the web client) and NotTennaPod-Server keep one person's podcast library in sync, and what the server does. It is normative: a client or a server that follows it interoperates with the others. Where it says *must*, a client or server that does otherwise is wrong.

**Two protocol versions.** Sections 1–16 define protocol 1, under which nothing is ever compacted. Protocol 2 ([§17](#17-protocol-version-2-bounded-history)) bounds history: the server keeps a 30-day detailed window and a compact form for life, phones keep their current state, unsent changes and recent evidence, and a device that comes back after any absence or restore merges by itself, at the cost of what changed. A section that protocol 2 changes says so in a "Protocol 2" line, and §17 decides. A protocol-2 server serves protocol 1 to each account until that account's first compaction.

The executable definition is the contract in `contract/`: the shared vectors in `contract/vectors/` and the independent Python reference in `contract/reference/`. [CONTRACT.md](CONTRACT.md) documents the vector formats and the rules at vector level. When this document and the vectors disagree, the vectors and the code decide, and this document is corrected.

## Contents

1. Overview and guarantees
2. The AntennaPod reference release
3. Encodings and identity
4. Data model
5. Accounts, authentication and installations
6. The sync protocol
7. Operations and conflict rules
8. Playback, history and statistics
9. Discovery, refresh and parsing
10. Capabilities, errors and versioning
11. Backup, restore and import
12. The read API
13. The media relay
14. Service operation
15. Client obligations
16. Acceptance scenarios
17. Protocol version 2: bounded history

---

## 1. Overview and guarantees

### 1.1 Modes

- **Standalone**: an app without an account, as AntennaPod is. Nothing in this document applies to it.
- **Server mode**: a device signed in to one account on one server. It uses a local library dedicated to that account, separate from its standalone library, and synchronizes it in the background. Switching back to standalone touches neither library.
- **Web client**: an online-only client the server serves, using the same protocol as the phones.

### 1.2 Architecture

- **Every phone is a full replica** of its account's library (catalog and state) and works on it locally. It records its changes as immutable **facts** in a durable local **outbox** and receives other devices' changes from the server's per-account **change log**.
- **The server** stores each account's accepted facts and its own **decisions**, orders them in the change log, derives the account's state from them with the rules of §7 and §8, refreshes feeds, and serves the web client.
- **Feeds are refreshed everywhere.** Phones keep refreshing as in standalone mode; the server refreshes too. Episode identity is derived the same way on every device (§3.3), so discoveries made independently agree.
- **Listening is recorded as sessions** (§8). Position, played state, last played, history and statistics are derived from them.

### 1.3 Guarantees

1. **Standalone is unchanged.** Without a server each app behaves as it does today; server mode is opt-in per device.
2. **No dependency on the server.** In server mode a phone still opens at once, plays, streams, downloads, refreshes, discovers new episodes and records every change, whether or not the server is reachable, for as long as it is unreachable. Sign-in problems, server errors, version mismatches and recovery pause sync only. Sync never seeks, pauses or replaces playing audio, and its work never starves audio or the interface.
3. **Nothing a person did is lost.** Every accepted fact is kept for the life of the account (version 1 compacts nothing; protocol 2 keeps every effect for life and the signed evidence as long as a backup could need it, §17.2). Unsent changes never expire. A restored or replaced server never empties or rolls back a phone. Recovery can restore only facts that survive in a backup or on at least one replica; no screen may claim full recovery when facts were destroyed.
4. **Devices converge.** Once devices have exchanged all changes they show the same subscriptions, episode states, queue, favorites, Inbox, history and statistics. Explicit actions always win over automatic filing.
5. **AntennaPod's meaning is preserved.** Inbox (NEW), played, queue, favorites, history and statistics behave as in the reference AntennaPod release (§2), except for the documented server-mode corrections:
   - auto-download is decoupled from the Inbox (§9.10);
   - a new subscription made while the server is unreachable stays a preview until the server is reachable (§15.2);
   - unsubscribing deletes the podcast's episode state on every device (§7.2);
   - statistics resets stay effective under concurrency (§8.8);
   - where play was pressed last owns the position (§8.1), and the queue merges as one device would have made it (§7.6).

### 1.4 What is synced

Synced: subscriptions and their lifecycle; four account-level podcast policies (the new-episodes action and its account default, keep updated, feed credentials, and the queue's enqueue location and keep-sorted order); listening sessions and the episode state derived from them (position, played, last played, measured duration); the Inbox; the queue; favorites; history; statistics; the catalog's canonical metadata.

Never synced: app and playback settings; every other per-podcast setting (custom title, tags and folders, speed, skip silence, volume adaptation, skip intro and ending, auto-download and its filter, auto-delete, notifications, episode-list filter and sort); downloads and storage; network rules; local-folder podcasts and everything about them; previews nobody listened to; which episode is loaded in the player; the standalone library.

### 1.5 Terms

| Term | Meaning |
| --- | --- |
| account | one person's private library on a server; nothing is shared or compared across accounts |
| installation | one app install's library for one account, or one browser profile; identified by a client-generated UUID |
| author | the installation (or derived branch, §6.10) that created a fact; immutable |
| fact | one immutable operation with a globally unique `op_id` (§6.1) |
| decision | an immutable, signed server choice: an identity allocation, an admission, a resolved queue effect, a fetch's result (§6.1) |
| node | a fact or decision in the account's causal graph |
| receipt | the server's signed record of a fact's first acceptance |
| commit | one entry of the change log, with sequence number `seq` |
| generation | one subscription lifecycle of a podcast; a re-subscription after removal opens a new one |
| record | the published value of one field group of one entity (§4) |
| cut | a history removal or clear, or a statistics reset: it suppresses exactly what it observed |
| capability | an optional feature area a client may skip (§10.1) |

---

## 2. The AntennaPod reference release

NotTennaPod follows the behaviour of **AntennaPod's latest tagged release**. The release the clients, the parser, the shared fixtures and the import are currently built around is **AntennaPod 3.12.1**; it moves forward as new releases come out. Version numbers in the code, tests and test data record what each part was built and checked against.

Where this document says "Android" it means that release's behaviour, as its source and its emulator show it. Parsing reproduces that release's parser exactly (§9.2); the database import reads that release's backup format (§11.5); queue commands, sort orders, completion and statistics reproduce its rules (§7, §8). Its defects are not reproduced where they lose or corrupt data; each such correction is named where it applies.

---

## 3. Encodings and identity

Everything here must give byte-identical results in every implementation (Go, Swift, Kotlin/Java, TypeScript and the Python reference). Vectors: `canonical_json`, `ids`, `guid`, `url`, `length_prefixed`, `content_hash`, `mac`, `digest_chain`, `cursor`, `parts`, `causal_order`, `time_normalization`, `queue_*`.

### 3.1 Canonical JSON

- **RFC 8785 (JCS)**: object members sorted by the UTF-16 code units of their names, no insignificant whitespace, minimal string escaping, UTF-8 output. Hash input is `UTF-8(JCS(value))`.
- **Numbers** are integers within `[-(2^53-1), 2^53-1]`, written without exponent or fraction. Anything that can exceed that range (128-bit position IDs, dyadic numerators, unbounded byte counts) is a string. Floating-point numbers never appear on the wire.
- **Absent optional fields are omitted**, never `null`, unless the schema gives `null` a meaning (for example a history time of `null` means "not in History").
- **Strict decoding** (the sync bodies, §6.13) rejects: invalid UTF-8, duplicate member names, lone surrogate escapes, unescaped control characters, trailing data, a leading byte-order mark, nesting deeper than 64 levels (the outermost container is level 1), and any number with a fraction (including `1.0`), an exponent, `-0`, leading zeros or a value out of range. Noncharacters and top-level scalars are accepted.
- A fact nests at most 32 levels, so commits and pages that embed it stay within 64.

### 3.2 Primitive encodings

| Kind | Encoding |
| --- | --- |
| UUID (account, namespace, installation, op, decision, session, position write, transaction, recovery, log, secret) | lowercase hyphenated 36 characters; other forms are rejected |
| podcast ID | `p1:` + 64 lowercase hex |
| generation ID | `g1:` + 64 lowercase hex |
| episode ID | `e1:` + 64 lowercase hex; or `e0:` + UUID for an item with neither GUID nor enclosure, or a persisted occurrence ID (§9.7) |
| derived author | `a1:` + 64 lowercase hex (§6.10) |
| time instant | integer milliseconds since the Unix epoch, UTC; sub-millisecond precision truncated toward negative infinity |
| duration, position, contribution | integer milliseconds ≥ 0 |
| bytes (hashes, digests, MACs) | lowercase hex |
| base64url (cursors, parts, page tokens) | RFC 4648 §5 alphabet, no padding; `=`, other characters and non-zero unused trailing bits are rejected |
| queue key | `q1:` + decimal `n` + `:` + lowercase hex `m` (§3.6) |
| enumerations | lowercase snake_case |

Display formatting is local; protocol data never uses RFC 3339 strings.

### 3.3 Identity derivations

`L(f1, …, fk)` is, for each field, its UTF-8 bytes preceded by their length as a 4-byte unsigned big-endian integer. Unicode is never normalized.

| Identity | Derivation |
| --- | --- |
| podcast | `P = "p1:" + hex(SHA-256(L("podcast-v1", A, creating_id)))` |
| generation | `G = "g1:" + hex(SHA-256(L("generation-v1", A, P, creating_id)))` |
| episode | `E = "e1:" + hex(SHA-256(L("episode-v1", A, P, K, V)))` |
| derived author | `D = "a1:" + hex(SHA-256(L("author-v1", A, root_op_id)))` |

- `A` is the **account namespace**: a random UUID assigned with the account, never changed, delivered to a device at first attachment, and used only in derivations.
- `creating_id` is the `op_id` of the `podcast.subscribe` or `podcast.register_preview` fact that created the podcast or opened the generation, or the ID of the `import.podcast` decision that did (§11.5). Because podcast IDs are a function of that fact, a restored server that replays the fact recreates exactly the same ID and every episode ID derived from it.
- **Episode `K` and `V`**, in this order (with the evidence of §9.7):
  1. **a lookup alias** the server has published for the item (by GUID if the item has one; by enclosure only if it has none): that episode's ID;
  2. `K = "rss-guid"` (or `"atom-id"` for Atom feeds), `V` = the GUID, if present and not disputed;
  3. for a **disputed** GUID, the release the item belongs to (§9.7); a new release takes `K = "rss-guid+enclosure"`, `V` = GUID + U+001F + normalized enclosure URL;
  4. `K = "enclosure"`, `V` = the normalized enclosure URL, if there is no GUID;
  5. otherwise (nothing to play) a random `e0:` UUID chosen once by the device; such items carry no listening state.
- Derivations are versioned and frozen; a change is a new version with a new prefix, and existing IDs stay valid forever.
- Queue entries need no ID: an episode is queued at most once. Session, proposal, secret and transition IDs are random UUIDs.

### 3.4 GUIDs

As Android's `GuidValidator` and Java's `String.trim()`: XML decoding happens in the parser; then leading and trailing code points ≤ U+0020 are removed (not other Unicode spaces). The GUID is **absent** if the result is empty or exactly `null`. Case and inner whitespace are kept.

### 3.5 URL normalization (version 1, frozen)

A string algorithm, not a URL parser, so that every language agrees:

1. Without a `scheme:` prefix matching `^[A-Za-z][A-Za-z0-9+.-]*:` the string is used unchanged.
2. Lowercase the scheme (ASCII).
3. If the rest starts with `//`, the authority runs to the first `/`, `?` or `#`. Userinfo (up to and including the **last** `@`) is kept unchanged. Of the host-and-port:
   - bracketed (`[`): the host runs to the first `]`; a following `:` starts the port; anything else after `]` makes the whole a host without a port; no `]` makes the whole the host;
   - not bracketed: exactly one `:` separates host and port; none, or more than one, makes the whole the host;
   - ASCII letters in the host are lowercased, except inside a percent triplet;
   - the port is removed with its `:` when empty, `80` with `http`, or `443` with `https`; any other port is kept as written.
4. Remove the fragment (from the first `#` after the authority, or the first `#` of the rest when there is no authority).
5. Keep everything else exactly: path, percent-escapes and their case, query and its order, trailing slashes, dot segments.

`http://` and `https://` differ. Tracking or token parameters are never stripped. The server stores the raw URL a client sent and compares normalized forms. Normalization is idempotent.

### 3.6 Queue position keys

A key is the reduced dyadic rational `m / 2^n` with `m` odd and `0 < m/2^n < 1`, written `q1:<n>:<m hex>`. Decoders reject even `m`, leading zeros, uppercase hex, values outside (0, 1) and `n` above 1,048,576. Keys compare numerically (`m1·2^n2` against `m2·2^n1`, arbitrary precision), never bytewise.

**Allocation** of a key strictly between `L` and `R` (keys, or the sentinels 0 and 1), for a persisted position-write ID `U` (the 128 bits of a random UUID, big-endian):

1. choose the smallest `n ≥ 1` with `(R − L)·2^n > 2^130`;
2. let `r = 2U + 1`; choose the smallest `m > L·2^n` with `m ≡ r (mod 2^129)`.

Then `m < R·2^n`, `m` is odd, and distinct `U` never give equal keys. A key must carry its position ID's residue; a retry reuses both. Keys are a materialization of the queue's order (§7.6), never an input to it.

### 3.7 Hashes, MACs, digests and cursors

- **Fact content hash**: `hex(SHA-256(UTF-8(JCS(fact))))` over the fact as received.
- **Receipt and decision MAC**: `hex(HMAC-SHA256(key[key_id], UTF-8(JCS(object without mac, plus member account_id))))`. `account_id` binds the MAC to the account and is not sent.
- **Commit digest chain**: `d(0)` = 32 zero bytes; `d(seq) = SHA-256(d(prev) ‖ UTF-8(JCS(commit)))`. The first commit of a new epoch chains from the restored head's digest.
- **Snapshot digest**: `s(0)` = 32 zero bytes; `s(i) = SHA-256(s(i−1) ‖ UTF-8(JCS(item_i)))` over whole items.
- **Cursor**: base64url of `UTF-8(JCS({log_id, epoch, seq, digest}))`, exactly those members (`seq` 0 is an empty log). Clients treat it as opaque and compare it only for equality.
- **Page tokens** are opaque to clients, which send them back unchanged. Pull and snapshot tokens are signed: base64url of canonical JSON (with the signing `key_id`), `.`, and the base64url HMAC-SHA256 under that receipt key of the domain `"ntp-page-token-v1\0"` followed by the JSON; they are useless in another account or after the lineage changes. Read-list tokens (§12) are not signed: they name a view of the server's in-memory registry and an offset, and are honoured only for that view's account and query, while its incarnation, lineage and generation are current: another account's or an expired view is `410 view_expired`, another query `400 invalid_request`.

---

## 4. Data model

Every synced entity has **field groups**: the unit of a record, of revision and of conflict resolution. The server publishes each changed field group as a **record** `{entity, id, field_group, value}` or `{entity, id, field_group, tombstone: true}` with its `provenance` (the sorted IDs of the nodes that determine it). A record exists once a contribution touches its group, with the folded value even when that equals the default. Closing a generation tombstones every episode record of that generation. Clients ignore groups they do not implement but keep their source facts.

### 4.1 Account

| Group | Value | Capability |
| --- | --- | --- |
| `discovery_policy` | `{new_episodes_action}`: `inbox`, `queue` or `nothing` (default `inbox`) | core |
| `queue_policy` | `{enqueue_location, keep_sorted, sort_order}` (defaults `back`, off, `date_new_old`) | queue |

History cuts and statistics cuts are facts, not account records; their effects appear in episode records.

### 4.2 Podcast

| Group | Value | Written by |
| --- | --- | --- |
| `identity` | `{aliases: [{url, normalized}], refresh_url}` | server |
| `identity_rules` | `{disputed_guids: [{guid, releases: [{episode_id, publication_time, enclosures}]}], disputed_enclosures, aliases: [{kind, value, episode_id}]}`: only what a device cannot derive (§9.7) | server |
| `subscription` | `{state, generation_id}`; `state` ∈ `not_subscribed`, `subscribed`, `archived`, `removed`, `merged` (with `merged_into`) | facts |
| `policy` | `{new_episodes_action, keep_updated}`; action ∈ `global`, `inbox`, `queue`, `nothing` | facts |
| `credentials` | `{secret_id}` (§5.8) | facts |
| `metadata` | `{revision, title, description, author, language, link, image_url, type, funding, paged, next_page_url, fetch_time}` | observations (§9.4) |
| `refresh_status` | `{last_attempt, last_success, error: {label, code, detail} or null, next_attempt}` | server |

### 4.3 Episode

| Group | Value | Capability |
| --- | --- | --- |
| `identity` | `{podcast_id, occurrence, merged_into?}`: the first evidence the episode was registered with | core |
| `metadata` | `{revision, title, description, link, pub_date, image_url, payment_link, media: {url, size, mime_type, duration}, chapters, chapter_url, transcript_url, transcript_type, social_interact_url, fetch_time}` | core |
| `admission` | `{generation_id, admission_id, proposal_id, source, action}` | core |
| `play_state` | `{generation_id, play_state}`; `new`, `unplayed` or `played` | core (`new` is shown only with `inbox`) |
| `position` | `{generation_id, position, claim_id}`: the claim that set it, so a change of owner is visible when the number is unchanged | core |
| `last_played` | `{generation_id, time}` | core |
| `measured_duration` | `{generation_id, duration_ms, installation_id}` | core |
| `favorite` | `{generation_id, on}` | favorites |
| `history` | `{generation_id, time}`; `null` when every entry is cut | history |
| `played_time` | `{generation_id, played_ms}` | statistics |
| `statistics_units` | imported rows that became one episode but keep their own statistics (§11.5) | statistics |
| `queue_membership` | `{generation_id, in_queue, reason?}` | queue |
| `queue_position` | `{generation_id, key, position_id}` | queue |

Defaults: play state `unplayed`, position 0 without a claim, favorite off. Catalog metadata is not per generation and stays after an unsubscribe; every other episode group is per generation.

An episode a device knows only from a fact (a listening placeholder) exists locally with the minimal metadata the fact carried until its catalog record arrives. Placeholders are never dropped.

### 4.4 Device-only state

Never sent: downloads, files and the download log; the discovery ledger (§9.10); notifications shown; local-folder podcasts (their IDs live in a device-local namespace); unregistered previews; device and per-podcast settings; the five-second save journal (§8.2) until exported; the loaded episode, the active session's pending-finalization reference, export watermarks and the physical-installation nonce (§5.3).

---

## 5. Accounts, authentication and installations

The server is for a household on a private network (Tailscale): sound security, sized for a home.

### 5.1 Accounts and administration

- The first account is created by **setup**: `POST /v1/setup {username, password, setup_code}` in one write transaction that checks no administrator exists (others get `409 setup_complete`). While no administrator exists the server generates a 10-character setup code, writes it to `setup-code` in the data directory (mode 0600) and prints it to the terminal (in the container image, the container's console, `docker logs`, counts as the terminal, not as a log); the file is deleted once setup completes. The code is required even from loopback, because a local HTTPS proxy makes every request look local.
- Administrators (an administrator's web session, `/v1/admin/accounts`) list, create, rename, disable and enable accounts, grant and revoke administration, reset passwords and delete accounts (the request repeats the username). The last active administrator cannot be disabled, demoted or deleted.
- **Disable**: sign-in is refused and every credential of the account answers `403 forbidden`; enabling restores them.
- **Password change** (`POST /v1/account/password {current, new}`) and **reset** revoke every device token and web session of the account. The caller of a self-change (a change, or an administrator's reset of their own account) stays signed in: its credential, whose claims carry the old credentials version (§17.15), is ended with the others and replaced in the same transaction by one of the same kind and installation, a browser's in its session cookie (the old one cleared) and a device's as `{token}` in the answer.
- **Delete** removes the account and all its data by cascade. Devices keep their local server library until the person removes it.
- Every query and record is scoped to the authenticated account; IDs in URLs or bodies are never trusted for authorization.

### 5.2 Secrets at rest

| Secret | Form | Stored as |
| --- | --- | --- |
| username | 1–64 of `A–Z a–z 0–9 . _ -`, unique case-insensitively | as entered, plus a lowercase key |
| password | 8–1024 bytes of UTF-8 | Argon2id PHC string (m = 64 MiB, t = 3, p = 4, 16-byte salt, 32-byte hash); parameters read from the string; at most two verifications at once |
| device token | `ntp1_` + base64url of 32 random bytes (a protocol-2 server issues `ntp2_` tokens that a restore can check, §17.15); `Authorization: Bearer` | SHA-256 of the token; never expires |
| web session | the same form (a protocol-2 server's `ntp2_` session is re-issued bound to the browser's installation when it registers, §17.15), in a cookie of its own named `ntp_s_` + the first 16 hex digits of its SHA-256 (HTTP-only, `SameSite=Strict`, `Path=/`, `Secure` on an HTTPS origin); sessions issued by earlier servers are in `ntp_session`, and move to a cookie of their own, `ntp_session` cleared, when they are next extended | SHA-256; expires after 30 days unused, extended (and its cookie re-sent under its own name) at most once an hour; an expired session is deleted when it is next presented, never extended |
| feed credentials | secrets (§5.8) | AES-256-GCM under `secrets.key` in the data directory |

Secrets never appear in logs, URLs, error messages, facts, commits or records. Every response is JSON with `Cache-Control: no-store`.

### 5.3 Device sign-in and installations

`POST /v1/auth/device {username, password, install_id, instance_nonce, device: {name, platform, app_version, capabilities}}` → `{token, account: {account_id, namespace, username}, install_id}`.

- The password is verified outside any transaction; the token is issued in one write transaction only if the login's credentials version is unchanged and the account active, so a sign-in that verified an old password never completes after a reset.
- **Instance nonce**: a random value the physical installation keeps where backups and migrations cannot copy it (iOS: a `ThisDeviceOnly` Keychain item; Android: no-backup storage; a browser: beside its installation ID). It tells a copied library from the device that created it.
- An unknown `install_id` is registered. A known one with the **same** nonce is **resumed**: revocation cleared, the new token replaces the installation's earlier tokens, unsent operations stay valid. A known one with a **different** nonce answers `409 installation_conflict` and changes nothing; the client takes a fresh installation ID and signs in with it in the same step.
- `capabilities` lists the optional capabilities (§10.1); unknown names are `400 invalid_request`. `PUT /v1/installations/self {name?, app_version?, capabilities?}` updates the caller (an app update declares a new capability here before requesting its snapshot, §6.8).
- **Successor installation** without a password: `POST /v1/installations/successor {install_id, instance_nonce, device}` with a device token or a bound web session, idempotent by the new `install_id` (the client persists it first). It issues a new credential of the caller's kind bound to the successor (for a web session, in a cookie of its own, §5.4). With the **same** nonce the old installation is marked superseded: its credentials may only repeat the request or sign out, other requests get `409 installation_superseded`, and they are revoked when the successor's credential is first used. With a **different** nonce (a copy) the original is untouched.
- `GET /v1/installations` lists the account's installations, each with `last_synced_at` (§17.8; null until a stamp of it is acknowledged); `POST /v1/installations/{id}/revoke` revokes one (its row stays: the server never deletes data because a device was removed); `POST /v1/auth/device/sign-out` deletes the caller's token. `last_seen_at` is updated at most once a minute.
- A token that stops working only pauses sync ("Sign in again"); the library and outbox stay and are sent after signing in again.

### 5.4 Web sign-in and request protection

- `POST /v1/auth/web {username, password}` sets the session cookie. The browser profile then registers its installation with `POST /v1/installations {install_id, instance_nonce, name, platform: "web", app_version, capabilities}`, which binds the session (idempotent; same rules as §5.3; an installation superseded by a same-nonce successor that is not yet used, or has no web session left, may still be bound, as a superseded credential; in the second case the successor's next use revokes it again, as a first use does). `POST /v1/auth/web/sign-out` deletes the session in use (with every web session of its installation, when it is bound to one) and the web sessions of every installation on its same-nonce supersession path (its successors, used or not; never device tokens, never a copy), and clears every session cookie the request carries. `GET /v1/session` describes it.
- **A browser may hold several session cookies.** Each name only ever holds one session, so an answer that arrives late can bring back an old session but never replace a newer one. The server considers every session cookie the request carries: of the usable ones (only those of the account `X-NotTennaPod-Account` names when it is present; none of it but another usable: `409 account_changed`; a superseded session counts, §5.3), it drops each one whose installation has a successor or copy (following `created_from`) bound to another usable one, and uses the one issued last of the rest (latest issue time, then larger hash). A cookie is cleared only once its session is known gone for good: absent, or deleted in the same write transaction (an expired one is deleted there unless a renewal won). Web sign-in clears the session cookies the request carries. Known limitation: in a copied browser profile (§6.10), a renewal answer for the original's session that arrives after the copy signs out can bring that session back into the copy, whose conflict cleanup then signs the original out.
- Every POST, PUT and DELETE requires `Content-Type: application/json`. A request with an `Origin` header must match the browser-facing origin exactly. Web sign-in, setup and every cookie-authenticated state change must carry a matching `Origin`. Bearer requests carry none. GET never changes state.
- The browser-facing origin is `--public-url` when given; otherwise `https` for a TLS connection or a loopback peer sending `X-Forwarded-Proto: https`, else `http`, with the `Host` header's host and port.
- Every app request from the web client carries `X-NotTennaPod-Account`; a credential of another account answers `409 account_changed`.

### 5.5 Rate limits

Failed sign-ins (device, web and setup code) are counted per normalized username and, for non-loopback peers, per IP. After 5 failures within 15 minutes, attempts are refused for `2^(failures−5)` seconds, at most 15 minutes, with `429 rate_limited` and `retry_after`. Refused attempts are not verified and do not count. A success resets the counters. An unknown username costs the same Argon2id work as a known one and gets the same answer. Excess verifications get `503 server_busy`. Counters are in memory.

### 5.6 Host names

The server answers only these `Host` names, before routing or authentication: loopback names and addresses (any port); the address the connection arrived at and the listen host name; this machine's Tailscale addresses and MagicDNS name, from the verified `tailscale` command; `--public-url`'s host; and names given with `--allow-host` (repeatable). Ports are not compared. Any other host gets `421` with a message naming `--allow-host`.

### 5.7 Authorization

| Endpoint | Credential |
| --- | --- |
| `GET /v1/info`, `GET /healthz` | none |
| `POST /v1/setup` | setup code; matching `Origin` |
| `POST /v1/auth/device` | password |
| `POST /v1/auth/web` | password; matching `Origin` |
| `POST /v1/auth/device/sign-out`, `PUT /v1/installations/self` | device token |
| `POST /v1/installations` | web session (binds it once) |
| `POST /v1/installations/successor` | device token, or a bound web session; also a superseded installation's credential |
| `POST /v1/auth/web/sign-out`, `GET /v1/session` | web session |
| `GET /v1/installations`, `POST /v1/installations/{id}/revoke`, `POST /v1/account/password` | device token or web session |
| sync: `/v1/push`, `/v1/pull`, `/v1/snapshot`, `/v1/secrets/{id}`, `/v1/refresh`, `/v1/events`, `/v1/sync/recovery/*` | device token, or a web session bound to a web installation; the envelope's `install_id` must be the credential's |
| read API, media, import | web session bound to a web installation |
| export: `POST /v1/export`, `GET /v1/export/{id}`, `GET /v1/export/{id}/file` (§11.7) | web session bound to a web installation |
| `GET /v1/diagnostics` | web session, bound or not; `?account=` naming another account needs an administrator's |
| `/v1/admin/*` | an administrator's web session |

Missing, unknown, revoked or expired credentials answer `401 unauthorized`; a disabled account or a non-administrator on an admin endpoint `403 forbidden`. Any handler that issues or rebinds a credential, and every read that serves account data, re-validates the credential, its installation and the account inside its own transaction, so a revocation, reset, demotion or disable that lands during a request always wins.

### 5.8 Feed credentials as secrets

Feed credentials never appear in facts, commits or records. A push (or recovery upload) may carry `secrets: [{secret_id, username, password, approved_origins}]` beside its operations; `secret_id` is a client-chosen UUID. A request carries at most 500 secrets (`413 payload_too_large`); a username and a password are at most 4,096 UTF-8 bytes each, and `approved_origins` lists at most 16 origins (`400 invalid_request`). The server seals each secret (AES-256-GCM, additional data = account and secret ID) before admitting the operations, idempotently by ID (another value under a known ID is `invalid_request`). `podcast.subscribe` and `podcast.set_credentials` reference `secret_id`; a referenced secret the server does not hold makes the fact wait with `dependency_missing` naming it. Installations fetch values with `GET /v1/secrets/{secret_id}`.

`approved_origins` (normalized `scheme://host[:port]`) is part of the secret: credentials are sent only to those origins (§9.3). Any change of the set is a new secret written through the `credentials` register. Automatic moves never change it. Framed parts are sealed at rest too, so refused content never reaches the database in clear.

---

## 6. The sync protocol

Every request carries `NotTennaPod-Protocol: 1`. `GET /v1/info` answers `{server_id, version, protocol: {min, max}, setup_required, bounds}`.

**Protocol 2:** requests carry `NotTennaPod-Protocol: 2`; the server answers `protocol: {min: 1, max: 2}` and records each installation's version (§17.1).

A JSON response of at least 1 KiB is gzip-compressed (`Content-Encoding: gzip`) when the request's `Accept-Encoding` allows gzip (RFC 9110: `gzip;q=0` refuses it, `*` covers it); otherwise, and without the header, it is sent as is. The API's JSON responses carry `Vary: Accept-Encoding`. The event stream and media are never compressed. Canonical bytes, digests and bounds apply to the decoded body, which is the same either way. Request bodies are sent uncompressed.

### 6.1 Facts, decisions and receipts

**Fact** (immutable; hashed):

| Field | Type | Notes |
| --- | --- | --- |
| `op_id` | UUID | account-scoped; a retry reuses it |
| `author_id` | UUID | immutable source installation |
| `author_seq` | integer ≥ 1 | strictly increasing per author |
| `previous_op_id` | UUID | the author's previous fact; omitted for its first |
| `dependencies` | node IDs | sorted, unique: the causal frontier the action observed; must include `previous_op_id` |
| `type`, `type_version` | string, integer ≥ 1 | the operation vocabulary only grows |
| `client_time` | integer ms | the action's time; never the causal order |
| `targets` | `[{entity, id, generation?}]` | sorted by `(entity, id, generation)`: every affected podcast and episode, with its generation |
| `payload` | object | schema per type and version; unknown members are rejected |

**Validation has two levels.** A fact that is not a strictly decodable object, or whose `op_id` is missing or not a UUID, is **unarchivable**: the request is `400 invalid_request` and nothing is consumed. Any other envelope or payload fault (missing or extra fields, wrong forms, `author_seq` or `type_version` below 1, `previous_op_id` as `null` or equal to `op_id`, unsorted or duplicate `dependencies` or `targets`, a self-dependency) is **rejected**: archived with a receipt and a reason, consuming its slot.

**No credentials in any string.** Before archiving, the server checks every string and object key of a received fact, whatever its validity, for a URL authority with userinfo: a string that is one URL (starts with `scheme://` and holds no whitespace or control characters) is refused if an `@` precedes its first `/`, `?` or `#`; in other text an embedded `scheme://` URL's authority also ends at whitespace, control characters, `<`, `>` and the quotation mark that opened it. A refused fact makes the request `invalid_request` (`invalid_part` for a framed fact), and nothing is archived.

**Receipt** (immutable; signed): `{op_id, content_hash, outcome, reason?, normalized_time, epoch, seq, index, frontier?, sort_values?, key_id, mac}`.

- `outcome` ∈ `applied`, `superseded`, `not_applied`, `rejected` is the outcome at first acceptance; `reason` (snake_case) accompanies `not_applied` and `rejected`. Later arrivals change projections, never receipts.
- `(epoch, seq, index)` is the commit revision and the position in the commit: a total order matching admission order.
- A **rejected** fact is archived but is not a causal node. Its receipt's `normalized_time` is the receive time and it carries `frontier`: the sorted causal-node IDs it observed, resolved through other rejected facts (empty for an envelope rejection). A dependency on a rejected fact stands for its frontier.
- `sort_values` are the canonical sort values (§7.6) the server recorded when it admitted a queue placement, a move or a sort command: `[{episode_id, generation_id, values: {title, podcast_id, podcast_title, publication_time, duration}}…]`, sorted by episode ID, then generation ID. A placement (add, restore, play bundle) or a move (move, run move) records its members that pass their checks, including those of an add that places nothing because they are already queued; an add, restore or bundle under keep-sorted at its place also records every member then in the queue; a sort command records the queue then. It is present only when it lists at least one member and never travels in a fact. Every client keeps a receipt exactly as received, members it does not use included: the MAC covers all of them, and a recovery upload sends the receipt back whole (§6.11).

**Decision** (immutable; signed; a causal node): `{decision_id, decision_type, decision_version, dependencies, normalized_time, epoch, seq, index, subject, inputs, result, key_id, mac}`.

- `decision_id` is a random UUID (or a UUIDv5 for import decisions); op IDs and decision IDs share one ID space.
- `normalized_time = max(server_now, max(normalized_time of dependencies))`, except for `podcast.resolution`, which takes its registration's normalized time (its only dependency): what a device recorded while its registration waited keeps the time the person acted (§6.9, §15.2). A decision's normalized time is stored with it and never recomputed.
- The **rank** is `(epoch, seq, decision_id)`. Decisions with equal `(decision_type, subject)` compete: the smallest rank is effective, the others stay as evidence (§6.11). `queue.layout` is the exception: layouts never compete, every one is effective and kept as signed evidence, and a member's published key is its latest key write (§7.6).

| Decision type | Subject | Decides |
| --- | --- | --- |
| `podcast.resolution` | the fact's `op_id` | the podcast and generation a subscribe or register-preview acts on (§7.2) |
| `podcast.alias` | `alias:` + normalized URL | which podcast owns a feed URL |
| `podcast.moved` | `moved:<G>:<refresh id>` | a permanent move of a generation's refresh URL (§9.6) |
| `podcast.merge` | the source podcast | a podcast merge (§9.7) |
| `episode.guid_change` | podcast and new GUID | a GUID-change match (§9.7) |
| `episode.merge` | the source episode | an episode merge (§9.7) |
| `episode.occurrence_mapping` | podcast, GUID and release | a reused GUID's release groups (§9.7) |
| `catalog.refresh` | `refresh:<P>:<refresh id>:<part>` | one server fetch's outcome and changed records (§9.6) |
| `discovery.admission` | `admission:<G>:<E>` | the one filing of an episode in a generation (§9.5) |
| `queue.layout` | the account's queue | queue keys that make the published order the replay's (§7.6) |
| `import.manifest`, `import.podcast`, `import.episode` | the import | a library import (§11.5) |

### 6.2 Commits and the change log

One log per account. A commit is `{epoch, seq, accepted: [{fact, receipt}], decisions, slots, records}`:

- `accepted` sorted by `op_id`, `decisions` by `decision_id`, `slots` by `(install_id, install_seq)`, `records` by `(entity, id, field_group)`;
- `accepted` and `decisions` hold entries first committed here (a recovered entry is re-committed unchanged, with its original epoch and seq);
- `slots` lists every transport slot consumed: `{install_id, install_seq, op_id, content_hash, result}` with `result` ∈ `accepted`, `duplicate`, `op_id_conflict`;
- each record appears once per commit with its final value and the union of provenance.

Writes are serialized server-wide; a commit and all its effects are one transaction, so `seq` is contiguous and log order equals commit order. Commits are stored as canonical bytes and served byte for byte.

**Protocol 2:** every commit has a signed seal with its member list (§17.12); commits below the 30-day log floor are deleted (§17.5).

### 6.3 Lineage and epochs

A push, pull or capability snapshot names the client's `cursor` and transport position `{install_id, acked_install_seq}`. Before consuming or serving anything the server checks:

- an unknown `log_id` → `409 lineage_unknown` (the account's log is not the one the device knew);
- a different epoch, a digest that does not match the server's at that `seq`, a `seq` above the head, or `acked_install_seq` above the installation's consumed watermark → `409 lineage_mismatch` (the server lost acknowledged work: the client runs recovery, §6.11).

A restore moves every account to a new epoch (§11.3). A normal restart keeps the lineage.

**Protocol 2:** on a compacted account a push, pull or `upgrade` snapshot also presents `sync_stamp` and may answer `410 history_expired`, after which the device reconnects and merges by itself (§17.9); a protocol-2 `lineage_unknown` names the account's current library (§17.16).

### 6.4 Push

Request: `{cursor, install_id, acked_install_seq, operations: [{install_seq, fact} | {install_seq, part}], secrets?}`, with `install_seq` contiguous and ascending. Each envelope's `install_seq` is assigned when it is committed to the outbox. Response: `{head, install_watermark, results: [{install_seq, status, receipt?, missing?, parts_present?}]}`.

One push is one write transaction and at most one commit. The credential and installation are re-validated inside it (§5.7); then the lineage (§6.3); then each operation in order, with `next` = the installation's consumed watermark + 1:

| Situation | Result | Consumed |
| --- | --- | --- |
| `install_seq < next`, same content as recorded | the slot's original result (`duplicate` with the original receipt, or `op_id_conflict`) | no (already) |
| `install_seq < next`, different content | `installation_conflict`; stop | no |
| `install_seq > next` | `gap`; stop | no |
| a part, assembly incomplete | `part_stored` with `parts_present`; stop | no |
| a part of another framing transaction, or failed reassembly | `installation_conflict` / `invalid_part`; stop | no |
| known `op_id`, same content | `duplicate` with the original receipt | yes (a new slot) |
| known `op_id` (or a decision ID), different content | `op_id_conflict`, no receipt | yes |
| envelope fault | `accepted`, receipt `rejected` | yes |
| unknown type or version | `version_unsupported`; stop | no |
| a dependency, `previous_op_id` or referenced secret neither a node nor an archived rejected fact | `dependency_missing` with `missing`; stop | no |
| impossible author history, capability not declared, invalid payload | `accepted`, receipt `rejected` | yes |
| otherwise | `accepted`, applied by its type's handler | yes |

- Processing stops at the first result that consumes nothing; later slots wait. Local use and pulling continue.
- A transient failure rolls everything back and answers `503 server_busy`; the client resends the same slots.
- A push the server has read whole runs to its end whether or not its client still waits (a server shutdown still stops it, rolling it back); resending the same slots then answers them `duplicate` with their receipts. Every push is answered within 20 s: one whose work runs longer answers `503 server_busy` with `retry_after` and goes on. One installation's pushes run one at a time: a push that arrives while another of the same installation runs waits for it, and answers `503 server_busy` with `retry_after` if that one has not ended within 18 s. The recovery inventory, upload and finish requests likewise run to their end.
- **Author history**: a fact whose `previous_op_id` is an admitted fact of another author or with a higher `author_seq` is rejected (`impossible_author_history`). A fact whose author position is already held is not refused: it roots a derived branch (§6.10).
- **Capabilities**: a newly authored fact outside the installation's current capabilities is rejected (`capability_not_declared`).
- `op_id_conflict` is a client fault shown in sync diagnostics; consuming it keeps one bad envelope from blocking the outbox.
- An operation is retired from the outbox only after its receipt and state are included in a locally committed pull (`install_watermark` at that pull's head).

**Protocol 2:** a fact below the published horizon is answered `late` unless the push carries `stale` consent; consent, discard precedence and the answers of compacted slots are in §17.7. A push never issues a stamp. A push the server has read runs to its end even if the client leaves, one at a time per installation (§17.20).

### 6.5 Framed parts

A fact larger than the unframed bound is sent as parts of one slot: `part = {transaction_id, part_index, part_count, content_hash, data}`, where `data` is base64url of a non-empty slice of `UTF-8(JCS(fact))`, slices in index order concatenate to the whole, and `content_hash` is the fact's. Parts are stored durably (sealed) and are idempotent by index; the slot is consumed only when every part is present and the bytes are the canonical JSON of an object with that hash. A slot's assembly belongs to its first framing transaction until the slot is consumed. A library persists a fact's framing transaction ID with its outbox entry and never reframes a slot. Abandoned assemblies stay, within the bounds, until cleanup.

### 6.6 Pull

Request: `{cursor, install_id, acked_install_seq, page?, limit?}`. The first request (no `page`) runs the lineage checks and fixes the head `H`. Response page: `{head, from, has_more, next?, install_watermark, items}`, where items are `{commit}` or, for a commit larger than the page bound, `{commit_part: {seq, part_index, part_count, data}}`.

- Paging is position-based and retry-safe: sending the same `page` token returns the same logical page; the client advances only with the newly returned `next`. Commits up to `H` are immutable, so pull views keep no server state.
- `install_watermark` is the installation's consumed watermark as of `H`.
- The client stages every page and applies nothing until the last page arrives and every commit verifies against the digest chain from `from` to `head`.

**Protocol 2:** pages start at the log floor and carry seals and cut-coverage answers; the last page at the head carries `sync_stamp`, `recovery_floor` and `horizon` (§17.10).

### 6.7 Snapshot

Request: `{mode, cursor?, recovery_id?, field_groups?, install_id, acked_install_seq, page?, limit?}`:

- `attach`: first attachment; no cursor.
- `upgrade`: a capability upgrade on the same lineage, restricted to `field_groups`; the cursor is required and lineage-checked.
- `recovery`: after a restore (§6.11).

Response page: `{head, has_more, next?, install_watermark, items, manifest?}`. Items are `{accepted: {fact, receipt}}`, `{decision}`, `{record}`, or `{item_part: {index, part_index, part_count, data}}`. Order: admitted facts and decisions in causal order (§6.9), then rejected entries by their receipts' `(epoch, seq, op_id)`, then records by `(entity, id, field_group)`. The last page carries `manifest = {item_count, snapshot_digest}`, which the client verifies before switching.

**Protocol 2:** on a compacted account every snapshot but a recovery `prefix` answer is a `state` snapshot: records, the frontier in pages, queue keys and the evidence after the recovery floor, not the whole archive; a `since` request gets only what changed after a commit the device holds; views are materialized as jobs and fetched in the background (§17.11).

A snapshot is a durable view materialized at `H` from one read transaction, outside the write lock. Equivalent first requests (the same installation, mode, field groups and head) share one view. A view is built to its end whether or not its client still waits, and a first request is answered within 20 s: one whose view is not ready by then answers `503 server_busy` with `retry_after`, and its repeat is served from the view once it is published. A view unused for 24 hours, or whose log or epoch is no longer current, is deleted; its page token then answers `410 view_expired`, and the client restarts the snapshot from the beginning, applying nothing staged.

### 6.8 Applying pulls and snapshots on a device

- Build the next replica in staging, in bounded chunks, without holding the live database's write lock or the audio thread, then switch the base and cursor atomically. Only bounded cutovers take the live write lock; if a cutover would exceed the local latency bound, apply smaller complete commits.
- Local facts made while staging stay in a durable overlay and are replayed over the new base at the switch. No snapshot replaces the live outbox.
- What a person sees is the accepted base plus unacknowledged local facts and pending registrations (masking). Applying records creates no facts.
- Fetch every secret referenced by staged records before activating a snapshot or advancing the cursor; a failed fetch blocks activation and is retried.
- Before applying a pull that would remove more than 75% of the queue's entries, keep a local copy of the queue for diagnostics for at least 30 days.
- A capability upgrade stages the missing field groups on the same lineage and keeps concurrent local edits.

**Protocol 2:** a device keeps only the evidence after the last recovery floor it applied and prunes older history as §17.18 allows.

### 6.9 Causal order and normalized time

**Topological order** of a set of nodes closed under dependencies: Kahn's algorithm with the ready set ordered by `(normalized_time, node ID bytewise)`; repeatedly emit the smallest ready node. A missing dependency is `dependency_missing`; a cycle is invalid. Facts and decisions are ordered together; ranks play no part. A pairwise comparator is never a substitute (it need not be transitive). The server maintains this order incrementally: a new node goes immediately before the first node after its last dependency whose priority is greater than its own.

**Normalized time** at first acceptance: `lower` = the maximum normalized time of the resolved dependencies (−∞ if none); `normalized = min(max(client_time, lower), receive_time)`, and `lower` if `receive_time < lower`. It is stored in the receipt and never recomputed. Causality always wins; among concurrent facts the earlier normalized time, then the smaller ID, comes first. A bad clock can distort dates and genuine concurrent tie-breaks, never beat a fact that observed it. A fact that depends on a registration's resolution is bounded below by the registration's time, not by when the server resolved it (§6.1).

### 6.10 Copied installations

A copy (a restored phone backup, a device migration) duplicates a library: its outbox, its author and transport identities, its archive and its player state. Three things can then diverge.

- **Transport.** A library that meets another's slot (`installation_conflict`, or an `installation_superseded` it did not cause) takes a fresh nonce and a new transport installation `T'`, renumbers its outstanding envelopes onto `T'` (fact IDs, authors, order, dependencies and framing unchanged), registers `T'` with a successor request (or signs in), and keeps its author.
- **Author history.** Every archived fact with well-formed coordinates holds a position in receipt order. A fact inherits the effective author of its `previous_op_id` when that is an archived fact of the same `author_id`, otherwise its `author_id`. The first fact at a position holds it; a later, different fact at that position roots a **derived branch** whose effective author is `D(X)` (§3.3); facts chained to it inherit it. Rejected facts hold their position. Nothing is refused or remapped, and recovery recomputes the same branches from the same receipts.
- **Local detection** (the normal case): at launch, before writing, a library whose stored nonce differs from the device's takes the device's nonce, a new transport `T'` and a new author `F = T'`; writes `installation.fork {author, head}` as `F`'s first fact (`head` is the library's own writing tip; no fork when it never wrote as `author`), depending on the copied frontier; exports any unexported save of the copied open session as a passive checkpoint authored by `F`; seals that session locally without a fact; and keeps the copied player state and pending finalization. New listening starts new sessions. Admission: `author` ≠ `F`, `F` has no earlier fact, and `head` is a fact of `author` among the dependencies; otherwise `rejected` / `invalid_payload`.
- **Sessions** follow the save tree (§8.5).

### 6.11 Recovery after a restore

After a restore every device answers `lineage_mismatch` once and recovers. Recovery is a union of what the restored server lacks, independent of upload order; uploads consume no transport slots.

| Step | Request | Notes |
| --- | --- | --- |
| start | persist a `recovery_id`; `POST /v1/installations/successor` with the same nonce, once | resumptions reuse both; the local library and player stay usable throughout |
| snapshot | `POST /v1/snapshot {mode: "recovery", recovery_id, install_id, acked_install_seq, cursor?}` | `{prefix: true, cursor, head, install_watermark}` when the restored log still holds the device's cursor commit (catch up by pulls; inventory only receipted pushes not yet pulled); otherwise a full paged snapshot. A first request with `limit: 1` or without a cursor only opens the recovery: it answers `{head, install_watermark, items: [], has_more: true, next}` without preparing the snapshot, which its `next` page prepares when asked |
| inventory | `POST /v1/sync/recovery/inventory {recovery_id, entries}` | entries `{kind: "fact", op_id, content_hash, position: [epoch, seq, index]}` or `{kind: "decision", decision_id, rank: [epoch, seq]}`, at most 2,000 per request and within `max_request_bytes`; each answered `have`, `need` or `conflict`. Earlier servers take inventory bodies of at most 64 KiB, so a client that may meet one (a phone) keeps each inventory request within 64 KiB and sends smaller batches after a `413`. The web client is served by the server it syncs with, so it meets no earlier server and is exempt |
| upload | `POST /v1/sync/recovery/upload {recovery_id, entries, secrets?}` | entries `{fact, receipt}`, `{decision}` or `{part, receipt}`, in causal order, a fact's decisions right after it, at most 500 per request (`413 payload_too_large`) and within `max_request_bytes`; each answered `joined`, `known`, `replaced`, `dependency_missing`, `invalid_receipt`, `invalid`, `conflict` or `part_stored` |
| catch up | pull through every commit from the snapshot head; switch the base; push the remaining outbox under the successor | an outbox operation that already holds an old-lineage receipt is uploaded, not pushed |
| finish | `POST /v1/sync/recovery/finish {recovery_id, complete}` | `complete: false` when anything was `invalid_receipt` or `conflict`, or facts are known lost |

Rules:

- Every receipt and decision MAC is verified; a failure is `invalid_receipt`, never joined, and listed.
- A joined entry is archived at its original position and its effects derived there. Normalized times are never reclamped. A decision that names a podcast the archive does not create (yet) applies nothing, as in every replay of such an archive; a recovered creation of it at an earlier position changes the archive before the decision, so the account is derived over the decision again. A recovered removal closes its generation from its position on; removed generations stay removed.
- **Original receipts replace provisional ones.** A fact re-pushed after the restore got a later receipt; when its verified earlier original arrives, it replaces the provisional receipt (kept as superseded, so a later upload of it is `have`), the fact is re-ranked and re-applied, and it is re-committed so that clients replace the receipt they hold. An original that admits a fact the archived receipt rejects replaces it even while the archive lacks one of the fact's dependencies: the fact is held back until the dependency arrives and then takes effect, without the original being uploaded again.
- **Competing decisions.** For resolution decisions (`discovery.admission`, `catalog.refresh`, `podcast.moved`) only the effective one (smallest rank) contributes. Identity decisions compete by the evidence they decide (the normalized URL, the fact, the source podcast, the source episode, podcast and GUID, a release) and never split anything: when a recovered earlier decision differs from a provisional one, the earlier becomes effective and the provisional one's creations are merged into it by a new merge decision with `reason: "recovered"`.
- Recovered facts create no decisions at their own acceptance. At the end of each upload request the server resolves any subscribe still without an effective resolution, and publishes the queue (§7.6). A lost admission is not re-decided; the server's own discovery files what is still eligible.
- **Lost-timeline evidence.** A verified receipt or decision at an epoch at or above the account's current one, for an entry the archive does not hold, proves an undetected rollback: in the same transaction the server runs the restore transition for the whole server (§11.3) before joining it.
- Every result is idempotent by ID; recovery and pushes answer `server_busy` with `retry_after` while an account rebuild runs.
- An upload's derivation may outlast its request: the server continues it and answers `server_busy` with `retry_after`, to the uploader too. Repeating the request evaluates it afresh: entries already joined answer `known`, and conditional answers are re-evaluated. A request that joins nothing (such a repeat, or a framed fact's part that does not complete it) is answered at once, without deriving the account. While a derivation continues, an identical request waits for it; any other upload of the account waits for the account's next derivation, which joins every upload that arrived meanwhile, and answers `server_busy` with `retry_after` when it is not done in time. A derivation after a restore gives the whole archive's replay. Everything a restore lost, and everything after it, sorts after the restored archive's last entry, so it starts from the restored database itself (the restore checkpoint, §17.15) when that is the replay of its archive (settled: nothing held back for good, such as a registration joined without the podcast or generation its resolution names, or a fact a superseded provisional receipt admitted, or an admitted fact whose receipt replaced another, without a dependency the archive holds; a backup taken during an unfinished recovery can hold one) and nothing the upload joins sorts before the backup's head; otherwise from the replay base (§17.13), or the whole archive. A push that creates the podcast or generation such a registration names, or adds the dependency such a fact waits for, derives the account again before its commit is published, so the held-back entry takes effect and everything after it is derived as in the whole archive's replay. Only the held-back entry waits: what depends on it takes effect at its own position meanwhile, so a device that never returns doesn't freeze another device's later history. The push is answered as any push (§6.4). It publishes only with the authority its request would have at publication: after a lost-timeline transition the upload ran itself, that authority holds only on the timeline the transition made, and any later transition voids it. A server restart resumes it.
- A browser is a recovery source only for the receipts its journal retained.

**Protocol 2:** recovery replays from the library's replay base at the recovery floor, refuses with `before_floor`, once the account is compacted, any join that would change what lies at or before it, derives once for every device that recovers together, proves completeness with seals, and stays open for 30 days of server running time; it starts from the restore checkpoint when nothing reaches at or before the backup's head, derives only what changed, catches a device up from its fork, and merges what can't rejoin by itself, logging what can't be recovered (§17.13, §17.14).

### 6.12 Events

`GET /v1/events` is a server-sent-event stream for one account. Clients ignore event names they do not recognize. On opening and whenever the head changes, `event: changed` carries the account's head (`log_id`, `epoch`, `seq`) as JSON. Every 25 s the server sends `event: heartbeat` with `data: {}` so a browser can detect silence. A heartbeat alone calls for no read. The server rechecks the credential before sending a head and periodically while connected. If the credential stops being valid, it sends `event: closed` with `data: {}` and ends the stream.

Changes are hints. A client pulls or re-reads its views on a newer head and catches up on reconnect. The browser also revalidates on focus and when the tab becomes visible. After about a minute without an event it revalidates and opens a new stream, even if the old connection still appears open.

### 6.13 Bounds

Advertised in `GET /v1/info`'s `bounds`:

| Bound | Value |
| --- | --- |
| `max_request_bytes` | 4 MiB |
| `max_operations` per push | 500 |
| `max_unframed_fact_bytes` | 256 KiB |
| `max_part_bytes` | 256 KiB |
| `max_part_count` per fact | 64 |
| `max_framed_fact_bytes` | 8 MiB |
| `max_fact_depth` | 32 |
| `page_bytes` (pull, snapshot) | 1 MiB |
| `recovery_inventory` | 2,000 entries |
| `history_window_days`, `recovery_open_running_days`, `max_frontier_page` | protocol 2 only (§17.19): 30, 30, 4,096 |

Push, the recovery inventory and the recovery upload take bodies up to `max_request_bytes`, and an import chunk its encoded chunk (§11.5); other endpoints' bodies are limited to 64 KiB. The sync bodies (push, pull, snapshot, `POST /v1/refresh` and the three recovery calls) are decoded strictly (§3.1). The other endpoints' bodies are typed JSON objects that refuse unknown members and trailing data, without §3.1's further checks (duplicate members, invalid UTF-8, lone surrogates); `POST /v1/admin/keys` also refuses invalid UTF-8 and a lone surrogate escape in its body as `400 passphrase_invalid` (§11.1). An oversized unframed request is refused before anything is consumed (`413 payload_too_large`); the client reframes it. Operation designs keep every fact well below 8 MiB; large logical batches (catalog observations) are several facts.

### 6.14 Scheduling

Push soon after local actions and at the checkpoint cadence (§8.2); pull at launch and foreground, after a push, on network return, on an event hint, and at permitted background intervals. Retries use exponential backoff with jitter, capped at a few minutes, and resume indefinitely.

---

## 7. Operations and conflict rules

### 7.1 How state is computed

The accepted facts and decisions are the source; records are caches. For any entity, the server folds every contribution in the deterministic causal order (§6.9), scoped to its exact generation.

- A handler records **contributions** `(scope, node, effect)`, where the scope is one episode within one generation, one podcast, or the account. A fact affecting several entities contributes to each explicitly (bulk members, an unsubscribe's fan-out to its generation, a cut's fan-out to the episodes it covers).
- **The fold unit is the whole scope**: after a push, every scope a new node contributed to is refolded from all its contributions through one state machine that produces every field group together, so conditional effects and bundles are re-evaluated with everything they depend on. Changed groups are published as records.
- **The default register rule**: explicit contributions beat automatic ones (admissions, imports); among explicit ones the last in order wins. Field-specific rules below override it.
- **Outcome** at acceptance compares the fold with and without the fact: `applied` if it determines a value it writes (or its conditional effect fired), `superseded` if a later-ordered fact decides every value it wrote, `not_applied` with a reason if a rule made it ineffective at its place. A bulk fact is `not_applied` only if every member fails, with the first member's reason.
- **Effects that depend on a device's settings or state** (enqueue location, "Enqueue downloaded", "Delete removes from queue", "Keep skipped episodes", the smart mark-as-played threshold, completion, the current episode) are decided on the device where the action happened and sent explicitly. Receivers and the server never re-derive them.
- **Explicit intent beats automatic filing.** A **barrier** prevents automatic Inbox filing from undoing an interaction: an explicit play-state command, a dismissal, a queue add or restore, a session start, and listening activity. Favorites and metadata reads are not barriers. Automatic queue membership never overrides an explicit membership decision. Undo is an explicit compensating fact and can restore NEW.

**Episode references.** Every episode a fact acts on is an `EpisodeRef`: `{episode_id, podcast_id, generation_id, occurrence: {k, v, guid?, enclosure_url?, title?, publication_time?}}`, where `k`/`v` are the identity kind and value the device derived the ID from (`k: "none"`, `v: ""` for an `e0:` episode) and the rest is the raw evidence of the release acted on. It also serves as the placeholder metadata. The first accepted fact naming an episode registers it with its podcast and occurrence; later facts never change that. Acceptance checks, in order: `unknown_podcast`, `unknown_generation`, `episode_podcast_mismatch`, `generation_closed`. A fact naming a merged identity is routed to the survivor (§9.7) before any state check.

### 7.2 Generations and subscriptions

A generation is opened by a subscribe or register-preview fact (or an import decision) and identified by `G` (§3.3). Which podcast and generation such a fact acts on is decided once at acceptance and persisted as its `podcast.resolution` decision `{podcast_id, generation_id, mode}`:

| Mode | When | Effect |
| --- | --- | --- |
| `created` | the URL is not an alias in the account | the fact creates the podcast and its first generation; the alias is claimed by a `podcast.alias` decision |
| `joined` | P has a live generation L and the fact's `observed` is absent, names L, or names L's removed predecessor | the fact acts on L |
| `opened` | every generation of P is closed and `observed` names the latest as `removed` | the fact opens a new generation |
| `stale` | anything else | `not_applied` / `stale_subscribe`: a request that did not observe a removal cannot revive the podcast; the device explains and offers an explicit retry with a current observation |

Concurrent subscribes are serialized by acceptance: the first opens a generation, the next joins it. A device that assumed its own `P`/`G` remaps when the resolution says otherwise, before sending anything that depends on it.

| Operation | Payload | Effect |
| --- | --- | --- |
| `podcast.subscribe` | `{feed_url, observed?: {podcast_id, generation_id, state}, policy?: {new_episodes_action, keep_updated}, credentials_secret?}` | as the table below; a created or opened generation takes the given policy or the defaults (`global`, keep updated on); subscribing from a preview turns keep updated on and keeps the action |
| `podcast.register_preview` | `{feed_url, observed?}` | creates a `not_subscribed` generation (keep updated off) if none is live; never downgrades |
| `podcast.archive`, `podcast.restore` | `{}` | state `archived` / `subscribed`; nothing else changes (archived NEW episodes are hidden, as in Android) |
| `podcast.unsubscribe` | `{}` | closes the generation: state `removed`; every episode state of the generation hidden; identities and aliases stay |
| `podcast.set_policy` | `{new_episodes_action?, keep_updated?}` (at least one) | each present field is an independent explicit register |
| `podcast.set_credentials` | `{secret_id}` or `{clear: true}` | the `credentials` register |
| `podcast.change_url` | `{url}` | claims the normalized URL as an alias and makes it the generation's refresh URL; owned by another podcast → `not_applied` / `alias_conflict` (both identities and URLs stay; no merge) |

| Fact | No live generation | Live `not_subscribed` | Live `subscribed` | Live `archived` | Named generation closed |
| --- | --- | --- | --- | --- | --- |
| subscribe | created, `subscribed` | joined, `subscribed` | joined, no change | joined, `subscribed` | opened, or stale |
| register_preview | created, `not_subscribed` | no change | no change | no change | as subscribe, `not_subscribed` |
| archive / restore | `not_applied` | `not_applied` / `not_subscribed` | `archived` / no change | no change / `subscribed` | `generation_closed` |
| unsubscribe | `not_applied` | close | close | close | no change |

- **Removal is final for its generation**: it hides all of the generation's state, whatever the order of other writes to it. A fact naming a generation already closed when it is accepted is `not_applied` / `generation_closed`; old facts remain only as evidence. Re-subscribing starts fresh state and defaults.
- A remote unsubscribe hides the podcast at once but pins any playing local media until that playback ends; cleanup of files runs after. It never stops audio.
- The refresh URL belongs to a generation: its opening fact's `feed_url`, replaced by later `change_url` and move writes of that generation. Aliases are permanent and keep the raw spelling of their first claim. Alias claims are serialized: of concurrent edits claiming one URL, only the first wins.
- Device clean-up of previews never propagates. Previews nobody listened to are never registered.

### 7.3 Episode state, Inbox and favorites

| Operation | Payload | Effect |
| --- | --- | --- |
| `episode.mark_played` | `{episode, reset_position}` | play state `played` (explicit); position 0 if `reset_position` (a claim, §8.1). Menu and multi-select send `reset_position: true`; a swipe toggle on an unplayed episode `false`. Queue, history and statistics unchanged |
| `episode.mark_unplayed` | `{episode}` | `unplayed` (explicit) |
| `episode.reset_position` | `{episode}` | `unplayed`, position 0 (a claim) |
| `episode.restore_state` | `{episode, play_state, position}` | Undo: both set explicitly (may restore `new`); a claim |
| `inbox.dismiss` | `{episodes: [EpisodeRef…]}` (sorted) | per member, at its place: `new` → `unplayed`, otherwise nothing; always a barrier |
| `inbox.dismiss_all` | as `inbox.dismiss` | exactly the NEW episodes the device saw (hidden archived and preview ones included); episodes filed concurrently elsewhere stay NEW |
| `favorite.set` | `{episode, on}` | the `favorite` register |
| `account.set_discovery_policy` | `{new_episodes_action}` (target the account) | the account register |

`new` is produced only by an admitted filing into the Inbox (automatic) or by `episode.restore_state` (explicit). An automatic `new` applies only if the scope holds no barrier contribution at all, whatever their order. Inbox dismissals come from: remove from Inbox (menu, multi-select, swipe, per podcast), a swipe toggle on a NEW episode, a download request with "Enqueue downloaded", and a completed download.

### 7.4 History

| Operation | Capability | Payload | Effect |
| --- | --- | --- | --- |
| listening activity (§8) | core | | a history entry at the fact's normalized time |
| `history.remove` | history | `{episode}` | a cut suppressing exactly this episode's covered entries |
| `history.restore` | history | `{episode, removal, time}` | cancels exactly the named removal's cut (`time` is evidence); only the first restore of a removal takes effect (`not_applied` / `already_restored` otherwise); an unknown removal waits (`dependency_missing`) |
| `history.clear` | history | `{}` (no targets) | a cut suppressing every covered entry, fanned out to every episode holding one |

**A cut observes its causal past**: an entry is covered if it is an ancestor of the cut. Before creating a cut a device exports its unexported saves (§8.2), and the cut's dependencies are the device's whole known frontier (every known fact no other known fact depends on). Unobserved concurrent activity survives, whatever the wall clock says. History time is the greatest unsuppressed entry's time, else `null`. Cuts never change last played, position or played time.

### 7.5 Account settings

`account.set_discovery_policy` and `account.set_queue_policy` (`{enqueue_location?, sorting?: {keep_sorted, sort_order}}`, at least one; `enqueue_location` and `sorting` are independent registers). Changes apply to later operations only; nothing is re-filed or re-sorted retroactively, except that the queue replay applies the policy in force at each step (§7.6).

- `enqueue_location` ∈ `back`, `front`, `after_current`, `random`.
- `sort_order` is one of Android's queue sort orders: `episode_title_a_z`, `episode_title_z_a`, `feed_title_a_z`, `feed_title_z_a`, `duration_short_long`, `duration_long_short`, `date_old_new`, `date_new_old`, `random`, `smart_shuffle_old_new`, `smart_shuffle_new_old`. `{keep_sorted: true, sort_order: random}` is `rejected` / `invalid_payload`.

### 7.6 The queue

The queue is a set of unique episodes (membership) plus an order. **The order is what one device would show if every queue command had been made on it, one after another, in the deterministic order (§6.9), each executed as Android executes it.** Keys are how every device stores and displays that order; the server chooses them and publishes them as records. Devices apply records; they never replay.

**Membership** uses the register rule: explicit decisions (adds, restores, removals, clears, completion and skip removals) — the last in order wins. An automatic add (a filing) applies only if the scope has no explicit membership decision at all (otherwise `not_applied` / `explicit_state`). A clear names only what it observed, so a concurrent add of another episode stays; a removal beats a concurrent move (a move never adds). Archived and preview podcasts' episodes stay queued; a closed generation hides its entries.

**Placement intent.** Every placement carries `place`, the gap the device actually resolved against its queue: `{kind: "start"}`, `{kind: "after", after: EpisodeRef}` or `{kind: "end"}`. A placement without `place` is `rejected` / `invalid_payload`. An `after` anchor is context, never a target: an anchor that is removed, closed or merged never makes a command fail.

| Command | Android | `place` |
| --- | --- | --- |
| add, back | append | `end` |
| add, front | index 0, after the consecutive run of episodes downloading at the head | `start`, or `after` the last of that run |
| add, after current | after the current episode, then after the downloading run that follows it; if the current episode is not queued, the front scan | `after` the last episode passed, or `start` |
| add, random | a random index i, immutable on retry | i = 0 → `start`; otherwise `after` the episode at i−1 |
| Undo of a removal | `addQueueItemAt(saved index)` at Undo time | the index resolved against the queue at Undo time, clamped to [0, length], then as random's rule |
| drag, Move to top, Move to bottom, multi-select move | the run's resulting position | `start`, `after` the episode now before the run, or `end` |
| play bundle, filing | as an add at the account's location | as above |

Local-folder entries never sync: a gap next to them is projected onto the nearest synced episode before the inserted run (or `start`); the device keeps its local entries' places with device-only anchors, rewritten after every local insertion or move.

| Operation | Payload |
| --- | --- |
| `queue.add` | `{members: [placement…], place}`: members in their requested order; each placement `{episode, key, position_id}` is the device's key prediction |
| `queue.restore` | `{members: [placement…], place}` (Undo of a removal); never sorts |
| `queue.remove` | `{episodes: [EpisodeRef…], reason}` (sorted); `reason` ∈ `user`, `download_deleted` |
| `queue.move` | `{episode, key, position_id, place}` |
| `queue.reorder`, multi-item move | `{run: [EpisodeRef…], place, members?}`: the complete selected run in its resulting order; `members` are optional key predictions |
| `queue.reorder`, sort dialog | `{sort: {sort_order, permutation?}, observed: [EpisodeRef…]}`; sent even when it changes nothing locally; `permutation` is the device's resulting order for `random` |
| `queue.clear` | `{observed: [EpisodeRef…]}` (sorted) |
| `session.start.queue_bundle` | `{key, position_id, place}` |

Keys must parse, lie strictly between the sentinels and carry their position ID's residue; an episode appears once per fact. Completion, skip and clear removals come from their own facts (reasons `completed`, `skipped`, `cleared`). Clients apply commands as the replay does: insert at `place`, then stable-sort if keep-sorted is on.

**The replay.** State: a structure of entries (one per episode identity and generation class, including entries out of the queue and ghosts), membership at the current step, the sorting policy at the current step, and the final identity mapping. Steps, in the deterministic order:

| Step | Effect |
| --- | --- |
| add, restore, play bundle, filing | place only the members not in the queue immediately before this step, at `place`, in requested order; if any was placed and keep-sorted is on here, sort (a restore never sorts). A command that places nothing has no placement effect, but its membership effects (explicit provenance, the barrier) still apply |
| move, multi-item move | take the run out and insert it at `place`; acts on out entries too |
| removal, clear, completion or skip removal (if effective at its place) | membership out; the entry keeps its place in the structure |
| sort dialog | stable sort of the in-members only, permuted among the slots they occupy; out entries and ghosts keep their slots; `random` replays its recorded permutation |
| keep-sorted trigger | as a sort with the account's order |
| policy change | update the sorting policy |
| a filing that does not apply, a placement on a closed generation | a **ghost** at `place` if the episode has no entry: never a member, never sorted, never moves an entry; it exists so that anchors resolve |

`after P` resolves right after P's entry, ghosts included; if P has no entry at all the command goes to `end` (logged in diagnostics); if P is in the moved run, after its nearest predecessor outside the run. Merges apply from the start of history (the replay reruns from the earliest command naming either identity); a run naming both aliases keeps the first. Entries are keyed by generation class, so an anchor recorded against a closed generation never follows a new subscription's placement. An Android database import is one step at its manifest's place: its episodes at the end in the backup's global `Queue` order, once every imported podcast's decisions are present (§11.5).

**Sort values.** A sort uses canonical values (title, podcast ID, podcast title, publication time and duration) the server records at admission, in the receipt's `sort_values` (§6.1): a placement (add, restore, play bundle) or a move (move, run move) records those of its members that pass their checks, including members of an add that places nothing because they are already queued; an add, restore or bundle under keep-sorted at its place also records every member then queued; a sort command records every member then queued. A sort step uses its trigger's recorded values, and for a member not covered there, the values recorded with that member's latest placement at or before the step. A metadata change alone never re-sorts. Comparators are Android's (`FeedItemPermutors`), stable over the current order; missing values default to `""`, 0 and 0; titles compare by Unicode simple lowercase, then code point; smart shuffle reproduces Android's algorithm, breaking ties between equally large groups by podcast ID. The one documented exception to arrival independence: a metadata correction racing a sort can change which values the sort used.

**Keys and `queue.layout`.** Publication rule, a transaction invariant: **no commit publishes keys that differ from the replay's order.** Every commit whose inputs can change queue membership or order (queue commands, listening facts that change a completion or skip removal, generation closes, identity decisions, admissions, imports, receipt replacement, recovery requests) derives the replay's order of in-members, and if the published keys do not give it, records one `queue.layout` decision and publishes its keys.

- An in-member's **published key** is its latest key write in rank order `(epoch, seq, index, ID)` (in one commit: the fact, then its decisions, then the layout). A placement writes keys only for the members it actually places; a move or run move writes for every member carrying a key, out members included; an add or restore member already queued writes nothing; failing members and rejected facts write nothing.
- A layout's `result` lists only the members whose key changes: the in-members along the first longest increasing run of published keys keep theirs, the others get fresh keys left to right. `inputs: {frontier, mapping_version, policy}`; its dependencies are the queue frontier and every causal input the replay read.
- `queue_position` records are republished only when they change. Layouts are archived and recovered but never applied as order; a stale layout can change keys, never the order. Different recovery request partitions may give different keys, never a different order.

**A start without a bundle.** A `session.start` without a queue bundle, from any client, is the device's statement that the episode is queued: the server adds nothing to the queue for it and makes no decision, whatever the installation declared. A device that queues the episode it starts sends the add as the start's bundle, which needs the queue capability (from a client without it, a bundle is `rejected` / `capability_not_declared`); a client without the capability therefore never queues an episode by playing it. **Server-resolved filings.** A server filing into the queue (§9.5) without a device's bundle is resolved once at the account's location (`after_current` becomes the back, `front` the front, `random` drawn once) in its `discovery.admission`; retries, recovery and replay reuse the decision.

### 7.7 Merges

Only the server merges or splits identities (§9.7); clients never do, and in server mode phones do not run AntennaPod's duplicate repair.

- An **episode merge** moves the source's contributions in every scope (and its listening indexes, catalog item and aliases) to the root survivor, which is refolded from the union: sessions keep their IDs; membership and position stay registers, so one queue item survives; explicit removals and dismissals are kept; of two admissions, the earlier one's filing counts. The source keeps its `identity` record with `merged_into` and its state records are tombstoned. A merge never touches playback.
- When a merge or mapping puts two effects of one node in one scope, they become a compound applied in a fixed order: membership effects before position-only effects, then by original episode ID.
- A **podcast merge** maps every source episode (re-derived under the survivor, through the survivor's evidence) and every generation: the source's live generation joins the survivor's live class; closed source generations stay closed and contribute nothing, even where episode IDs match. Subscription properties are the survivor's, unless the survivor's latest generation is removed and the source's is live. Later facts are routed by their original identity and generation; an unsubscribe that observed the merge closes the joined class; a pre-merge removal closes only the class it named.

### 7.8 Reason codes

| Reason | Outcome | Meaning |
| --- | --- | --- |
| `unknown_field`, `missing_field`, `invalid_author_id`, `invalid_author_seq`, `invalid_previous_op_id`, `invalid_dependencies`, `unsorted_dependencies`, `invalid_type`, `invalid_type_version`, `invalid_client_time`, `invalid_targets`, `unsorted_targets`, `invalid_payload` | `rejected` | envelope or payload fault |
| `impossible_author_history`, `capability_not_declared` | `rejected` | author chain or capability fault |
| `unknown_podcast`, `unknown_generation`, `episode_podcast_mismatch`, `generation_closed` | `not_applied` | acceptance checks |
| `stale_subscribe`, `alias_conflict`, `not_subscribed`, `explicit_state` | `not_applied` | subscription, URL and queue rules |
| `foreign_session`, `session_ordinal_conflict`, `session_sealed`, `session_finalized`, `already_restored` | `not_applied` | listening and history rules (§8) |
| `not_playable`, `ineligible`, `already_admitted` | `not_applied` | discovery (§9.5) |

---

## 8. Playback, history and statistics

The originating player reports what happened; the server never infers completion from a remote duration or position. Device playback never waits for the server.

### 8.1 Sessions and ownership claims

A **session** is one continuous period of listening to one episode on one author: a UUID, an episode and generation, a starting position, numbered checkpoints and at most one end. It corresponds to Android's played-duration baseline, taken when media becomes current in the running player. Pause and resume keep the session; reloading the player after process death takes a new accounting baseline; the next intentional playback takes a new session, as Android does.

**Position ownership claims**, folded in the deterministic order, decide which listening owns the position. The latest claim owns it. Claims are:

- an intentional `session.start` (a play, a continuous-play transition, an intentional seek that takes over from a known newer claim);
- an intentional resume of an open session: a `session.checkpoint` with `claim: true`;
- `episode.mark_played` with reset, `episode.reset_position`, and a position-restoring `episode.restore_state`.

So **where play was pressed last owns the position.** A claim is recorded when playback actually starts after the person's command (READY), with that moment's time, never backdated. Only the person's play command creates a claim: in-app play buttons, lock screen, Control Center, headphone and remote Play, CarPlay and Android Auto, Siri and Shortcuts, widgets. Buffering, interruption-end and focus resumption, un-ducking, reconnection and Cast restoration never do. A play that fails or is cancelled records nothing. Automatic restoration of a paused player is not a claim and emits no fact at all: it initializes only a local accounting baseline and cannot write position, enqueue, dismiss NEW or create history.

**Claims belong to a writing path.** Each checkpoint, end, finalization and leave resolves against the latest claim on its own path (its author's continuation and the shared prefix it inherited), so a copy's resume cannot be taken back by the original's ordinary checkpoint. Only checkpoints on the owning claim's path, after it, move the position. An explicit reset bars later checkpoints of older sessions unless a new claim is made on that path. A new session that follows a legitimate completion does not invalidate it.

### 8.2 Recording and exporting

- Every five-second save, and the saves at start, resume, pause, stop and end, durably records position, time and contribution in a local journal. Each save has a random ID, the session's next save index, and its baseline (a UUID begun whenever the player loads the episode).
- **Contribution** (Android's `played_duration` increment): 0 at the start; on a save beyond the session's start position it is `position − start_position`, otherwise it keeps its previous value (the below-baseline rewind rule). Forward seeks count, backward seeks can lower it, speed does not scale it.
- **Wire checkpoints** are created from the journal at most once a minute while playing, at every intentional resume (a claiming checkpoint), and at pause, stop, end, switch and any explicit action needing the latest checkpoint (history clear, statistics reset, position reset). The export watermark and the outbox insert are one transaction. Numbered facts are never thinned or rewritten.
- A process restart exports the latest unexported save before anything else, as a passive export. A recorded claim is owed durably until its outbox insert succeeds, and is flushed before any later fact of the device; later saves never replace it.

| Operation | Capability | Payload |
| --- | --- | --- |
| `session.start` | core | `{episode, session_id, start_position, activity, baseline?, observed_claim?, duration?, queue_bundle?}` |
| `session.checkpoint` | core | `{episode, session_id, ordinal ≥ 1, position, contribution ≥ 0, activity, claim?, observed_claim?, save?, duration?}` |
| `session.end` | core | `{episode, session_id, ordinal ≥ 1, position, contribution ≥ 0, activity, reason, completed, threshold_ms, remove_from_queue, history, save?, duration?}` |
| `session.finalize` | core | `{episode, session_id, ordinal ≥ 1, claim_id, completed, threshold_ms, remove_from_queue, history}` |
| `episode.leave` | core | `{episode, transition_id, reason, position, observed_claim?, completed, threshold_ms, remove_from_queue, history}` |

- `ordinal`: a session's checkpoints and end share one sequence from 1, strictly increasing, assigned by the device and never renumbered.
- `activity`: the save is a listening position save (it sets last played and history and dismisses NEW). An end that only seals (for example `superseded`, sealing a paused session at its pre-adoption position) has `activity: false`.
- `claim` (strict boolean, default false) and `observed_claim` (a UUID, only with `claim`): a claiming checkpoint must have `activity: true` and cover a new, non-passive save. Malformed claim fields are `rejected` / `invalid_payload`.
- `save: {id, index, first?, baseline, passive}`: the exported save's identity; `first` is the first save it covers (absent when it covers no new save); `passive` marks a restart or tail export. Phones always send it.
- `reason` ∈ `ended`, `skipped`, `switched`, `removed`, `suspended`, `superseded`. `completed` and `threshold_ms` are the device's decision; `remove_from_queue` is the device's queue decision for a skip with "Keep skipped episodes" off; `history` is the end, skip, switch or finalization history mark Android writes (`playback_completion_date`).
- `session.finalize` is the lazy completion of a paused previous episode: it names the session, the latest ordinal the device holds, and `claim_id`, the claim whose position the device evaluated (the path's latest claim). It adds no contribution and does not reopen the session.
- `duration` is the device's measured duration, a register (the last in order wins), with the reporting author as `installation_id`.

### 8.3 The episode fold

| Contribution | Effect at its place |
| --- | --- |
| `session.start` | a claim: position := `start_position`; `new` → `unplayed` (never `played` → `unplayed`); a barrier; a listening activity if `activity` |
| `session.checkpoint` | if its path's claim is current: position := `position`; if `activity`: `new` → `unplayed`, a barrier, a listening activity; the session's contribution at this ordinal. With `claim`: first a claim at this node |
| `session.end` | as a checkpoint, then the session is sealed; if `completed` and its path's claim is still current, the **completion bundle**; otherwise, if `remove_from_queue`, queue out with reason `skipped`; if `history`, a history mark |
| `session.finalize` | if `completed` and `claim_id` is still the current claim, the completion bundle under it; else if `remove_from_queue`, queue out (`skipped`); if `history`, a history mark |
| `episode.leave` | if `history`, a history mark; if no earlier leave of the same `transition_id` was effective: if `completed` and the current claim equals `observed_claim` (both absent counts as equal), the completion bundle under that claim; else if `remove_from_queue`, queue out (`skipped`) |

A checkpoint or end writes the position (and an end's bundle fires) only if its ordinal exceeds every ordinal of its session ranked before it.

**Admission checks** for session facts, after §7.1's: a checkpoint, end or finalize naming a session without an accepted start, or an ordinal the session does not have, is `rejected` / `invalid_payload`; a different episode or generation than the start is `rejected`; a fact from outside the session's author lineage is `not_applied` / `foreign_session`; a different fact at an existing or lower ordinal is `session_ordinal_conflict` (reported before `session_sealed`); anything after the end is `session_sealed`; a second finalization is `session_finalized`. Starts, checkpoints and ends are `applied` whenever admitted (they record progress even when another session owns the position); a finalization or leave whose completion or removal did not fire is `superseded`.

### 8.4 Completion

- The originating device evaluates its own measured duration and smart threshold. A natural end completes. A switch, skip, lazy finalization or leave completes only within the threshold. A skip outside it never marks played and removes from the queue only if "Keep skipped episodes" is off. Pausing, suspension and supersession never complete.
- The **completion bundle** is one conditional effect: play state `played`, position 0 under the validated claim (which stays current), queue membership out with reason `completed`. Its history mark is separate. It is evaluated **at its place in the deterministic order**: a takeover or explicit reset ordered before it suppresses it, even if it arrived later; recomputation then restores the prior state. A replay of a played episode stays played unless marked unplayed, as in Android.
- `episode.leave` records Android's switch-away effect for an episode that was loaded but not played in that load (continuous playback off, a paused load, Cast adoption): its history mark and its threshold completion. It is not a claim, not a barrier, does not dismiss NEW and adds no contribution. Only the first effective leave of a pending transition (`transition_id`, which a copy of the library keeps) completes or removes. The device records it only from that exact pending transition.
- The device stores the pending previous-episode transition with its current-episode preference. Loading a different episode consumes it and records the finalization (or leave) before the new episode starts. Resuming the same episode consumes it without completion and starts a new session if the previous one was sealed. An open session abandoned by app removal stands at its latest checkpoint.
- Auto-delete and choosing the next item are decided once, on the originating device; it selects the next queue item before removing the completed one. Loading the next item paused fabricates no listening. An incoming completion never makes another device delete media.

### 8.5 Copies: a session's saves form a tree

A session's **family** is every continuation of it: its author's, and those of derived branches or local-detection authors whose lineage descends from it. The exported saves of a family form a tree: each continuation is a path (its exports, preceded by the exports it shares with its ancestors); two paths branch after their last common export (at the smaller-index export when both next cover the same first save).

- **Played time** of a family: the sum over the tree's edges of child minus parent contribution, plus the root's, at least zero. The shared prefix counts once; each continuation counts its own change, including rewinds; the result does not depend on which library kept the author or on arrival order.
- **Claims past a divergence**: a continuation's export claims if it is not passive, covers a new save, and is its first export under a baseline that neither the start nor any export at or before its branch point uses. A session with a single continuation keeps its start's claim through reloads. Without a claim of its own, an export writes under the latest claim on its path.
- A passive export of a save that another export of the family descends from writes no position.
- **Copied finalizations**: a descendant author may finalize a session it holds the pending transition of. In a family of several continuations, a finalization is eligible only if no export of another continuation descends from the save it names; only the first eligible finalization in order takes effect; ineligible ones keep only their history mark.
- A statistics reset covers every exported save in its causal past and, along each path, every node before a covered one.

### 8.6 Applying a remote position

- Sync never seeks, pauses or replaces playing audio. An active old session does not become newer because a pull arrived; its later checkpoints cannot take ownership back.
- A loaded but paused player adopts a newer position (including an explicit reset to zero): it seals its local session at the pre-adoption position and contribution without listening activity, and changes the resume position. The remote jump is not counted as local listening. An intentional resume then claims at the adopted position.
- Adoption waits for a view that includes the device's own latest local claim (acknowledged and covered by the view's head, or still pending, in which case the overlay wins). A position whose `claim_id` is one of the device's own continuation's facts is its own.
- Starting playback uses the newest locally available position, including unsent local changes; it never waits for a pull.

### 8.7 Last played and history

- `last_played` is the greatest normalized time of actual listening position saves, including start or resume at READY. Selecting an episode paused and adopting a remote position are not listening activity.
- History entries are those saves plus the end, skip, switch, finalization and leave marks. A lazy finalization days later can update history without changing the statistics month.
- Both use the source facts' times; receiving or recovery time is never listening time.

**Following the last listen.** At launch, on returning to the foreground, after sync and when playback becomes idle, a paused or empty player follows the live episode with the greatest positive `last_played.time`, breaking ties by larger episode ID in byte order. The phone has the records and the browser reads the same choice in the summary (§12). History marks, queue order, imported extra statistics units and the time a checkpoint arrived do not decide it. Normalization (§6.9) limits clock skew, though truly concurrent offline listening can still be ordered differently from what happened.

Keep playing or preparing audio untouched, including an interruption waiting to resume. Wait for a view covering local listening, including the last pause save. Keep the latest settled time and episode per library, even after clearing the player. Only a newer listen elsewhere changes the selection. Keep the existing player if the episode is unavailable or finished or reset to zero. A new start at zero can appear when its claim wrote both the listening and position records. Use the episode’s current position under §8.6, including later changes for the same episode. Show it paused. This is a local restoration. It never completes the previous episode, adds history, changes the queue, deletes a file or starts media. Play uses the normal resume and streaming rules.

### 8.8 Statistics

- **Played time** of an episode: Σ over its sessions (families, §8.5) of `max(0, C_latest − C_cut)`, plus its uncovered imported baselines. `C_latest` is the contribution at the session's greatest ordinal; `C_cut` is the contribution at its **effective cut**, the greatest ordinal any reset covered (0 without one). A session whose end was covered contributes 0 thereafter. Sessions that never owned the position still count. Removed generations never count.
- **`statistics.reset`** (`{}`, no targets, capability statistics) is a cut over its causal past: per session the greatest covered ordinal (only admitted checkpoints and ends give ordinals), fanned out to every episode holding such a session. Concurrent resets union by ordinal, never by numeric contribution, so a rewind cannot resurrect cleared listening, and listening before a reset on another device stays cleared. This corrects Android, whose stale in-memory baseline can undo a reset. Example: reset at contribution 20, rewind to 10, reset again, advance to 15: 5 counts.
- **Projections** (the read API and clients compute them from records, as Android does):
  - per podcast: subscribed and archived podcasts' episodes, each episode's whole played time filtered by `last_played` in `[from, to)`;
  - per month: each episode's whole residual total in the UTC month of its `last_played`, preview episodes included; never split across months;
  - episodes started: history time present and played time > 0 (with "include marked as played": also played or position > 0); not date-filtered;
  - include marked as played: played time if nonzero, else the duration if played; all-time range; total duration sums durations;
  - duration: the measured duration register, else the feed duration.
- Imported rows that became one episode but keep their own statistics are `statistics_units` (§11.5), each counted as Android counts a row.

---

## 9. Discovery, refresh and parsing

### 9.1 Who refreshes

- **Phones** refresh as in standalone mode, directly from publishers with the account's feed credentials: subscribed podcasts with keep updated on, on their schedule and on pull-to-refresh; a manual refresh of one podcast even with keep updated off. They never wait for the server.
- **The server** refreshes every account's subscribed, keep-updated podcasts on a persistent schedule and on request (`POST /v1/refresh`, §9.6).
- **The web client** cannot fetch feeds; it relies on the server.
- Archived, preview and removed podcasts are not refreshed, except by an explicit refresh of one podcast.

### 9.2 Parsing

The server's parser (`internal/feed`, parser version `ntp-go/2`) is a faithful port of the reference release's SAX pipeline, and every client parses with the same rules and declares a parser version. Expected outputs come from running the reference release's unchanged parser classes on its emulator; they are the shared feed vectors (`contract/vectors/feeds`, `feed_values.json`, `feed_date_symbols.json`) every implementation passes.

- **Decoding**: commons-io `XmlStreamReader` rules (BOM, 4-byte guess, prolog encoding; charset names include the aliases Android knows beyond the IANA and WHATWG tables, such as `8859-1`; ISO-2022-JP reads its JIS X 0201 Roman set, `ESC ( J`, as Java's decoder does, with 0x5C the yen sign and 0x7E the overline); malformed UTF-8 becomes one U+FFFD per maximal subpart; an unknown charset is a parser error.
- **Type**: Android's `TypeGetter`, which reads the document with Android's own pull parser (libcore `KXmlParser`, namespace aware, not relaxed) up to the first start tag: `rss` (version absent, 2.0, 0.91 or 0.92) or Atom `feed`; another root, text, an entity or anything that parser refuses before the root is a website (jsoup's title), a document that ends first is an unknown type, and an attribute prefix it cannot resolve is "Unable to get type".
- **XML**: Expat's well-formedness and limits (the XML declaration's syntax at the very start and nowhere else, processing instruction targets, XML characters everywhere, character references to legal characters only); internal DTD entities expanded at use, external entities never fetched; an undeclared entity skipped when the DOCTYPE names an external subset and the document is not `standalone="yes"`, and malformed otherwise; namespaces registered as Android's SAX prefix mapping does (a namespace registers when first declared with its canonical prefix; the Podcasting 2.0 URI under any prefix; unprefixed elements fall to the default namespace; an unbound prefix is malformed).
- **Handler state** exactly as Android's `SyndHandler` and `HandlerState`; namespace handlers for RSS 2.0, Atom, iTunes, content, Dublin Core, Media RSS, Podlove simple chapters and Podcasting 2.0, rule for rule (description-if-longer by UTF-16 length, the 16 KiB enclosure-size floor, Android's API 36 MIME map, `media:content` `isDefault`, `itunes:new-feed-url` only when it starts with `http`).
- **Values**: Android's `DateUtils` (with Android 16's ICU zone names and tzdata history; `parseOrNullIfFuture` against the fetch time), `DurationParser`, chapter time strings, and `HtmlCompat.fromHtml(…).toString()` for titles, descriptions and author.
- **After parsing**: a feed without a title, or an item without one, is a parser error. A feed without an image gets the cover marker `antennapod_generative_cover:<download URL>`. An HTML page gives Android's "unsupported type (html)" error with its title.
- **Server budgets** (Android has none; hitting one is a parser error and keeps the previous catalog): Expat's entity amplification rule and 16 MiB of expanded entity text; 64 MiB of retained decoded text; 100,000 items; 256 levels of nesting. Parsing checks cancellation throughout, so the fetch deadline also stops it.

### 9.3 Fetching

- GET with the server's user agent and `Accept-Encoding: gzip`; only `http` and `https`; URL userinfo and fragments are never sent.
- **Conditional requests** use the last successful response's `ETag` and `Last-Modified`, only for the same representation key (the URL fetched after redirects and the credential revision). A `304` without a matching stored response is an error. A forced fetch (a single podcast's refresh request, §9.6), the first fetch after a failure, a generation's first population, and a fetch after a URL or credential change send no validators; a refresh of every podcast is an ordinary fetch and sends them.
- **Unreliable ETags**: a host whose ETag fails to match an unchanged body while its `Last-Modified` is unchanged (a request with `If-None-Match` got a `200` whose body and non-empty `Last-Modified` equal the stored response's) is sent only `If-Modified-Since` from then on, and is fetched without validators at its first scheduled fetch 24 hours or more after its last full response (the stored response's evaluation time), so a change its validators hide shows within 24 hours plus one interval with its jitter, later only by a failure's backoff or a `Retry-After`. The mark is kept with the stored response, so it survives a restart, and is forgotten when the URL, the representation key or the credentials change. A host whose `Last-Modified` changes is never marked, and an unmarked host gets no such daily fetch.
- **Redirects**: at most 20, manual, resolved against the URL that answered; a `Location` that is missing, not `http`/`https`, without a host or longer than the URL bound fails the fetch with `http status` (the redirect's code); `Authorization` is dropped on a cross-origin hop. A **permanent move** is Android's: the first hop is 301 or 308, or the second URL is the first upgraded from `http` to `https`. Temporary redirects never add aliases.
- **Credentials** are decrypted only inside the fetch and sent as Android does (after a `401`: ISO-8859-1 Basic, then once UTF-8), and only to the secret's approved origins.
- **Bounds**: 30 s to first byte, 120 s total, 64 MiB decoded body, 16 KiB per URL; a `Content-Length` that disagrees with the body is an error; nothing partial is kept.
- **Destinations**: loopback and unspecified addresses are refused after resolution, on every hop; LAN addresses are allowed.
- **Errors** use Android's download-error labels (`unauthorized`, `forbidden`, `not found`, `http status`, `I/O`, `too many redirects`, `size limit`, `time limit`, `parser exception`, `unsupported type`, `unsupported type html`) with a sanitized detail (no credentials, userinfo or query strings).
- **Stored response**: the last successful body per podcast, gzip-compressed and sealed, with its representation key, validators, source URL, evaluation time, parser version and unreliable-ETag mark, so a parser upgrade can re-parse without refetching.

### 9.4 Catalog observations and canonical metadata

**`catalog.observe`** (core): `{podcast_id, batch_id, parser_version, fetch_time, feed?: {base, fields}, items: [{episode: EpisodeRef, base, fields}]}`, one fact per chunk within the fact bounds. Targets are the podcast and every episode, without generations: observations are catalog evidence, accepted whatever the subscription state.

- A device sends only records that are new or differ from the canonical record it holds; unchanged refreshes upload nothing. Each record is whole (every field, `null` where the feed lacks it). `base` names the canonical revision the device last received for that record (omitted or `null` without one). `items` may be empty only when `feed` is sent. URLs carry no userinfo.
- **Replacement rule**, per record in rank order: an observation replaces the current record if there is none, if it names the current revision as its `base`, or if it is concurrent (another base) and its fetch time is later. A server fetch names the revision current when the fetch started; a device's fetch time is clamped to its fact's normalized time. So a phone that reaches a publisher the server cannot still repairs metadata for every device, and a newer parser never overrides a newer observation by itself.
- An episode missing from a later fetch keeps its catalog item and metadata: episodes are never deleted because they left the feed. A failed fetch writes no observation. Metadata changes never file or sort.
- Devices keep showing their own parse until the canonical record arrives. A canonical update never replaces a media URL that is working for the playing device, and never interrupts playback.
- A podcast's catalog items record which episodes the catalog knows from feeds, with each item's effective publication date (its date, or the first observation's time when it has none, as Android persists a null date as "now"). A listening placeholder never makes an episode known to the catalog.

### 9.5 Discovery proposals and admission

**`discovery.propose`** (core), one fact per eligible playable discovery, after its batch's observations: `{podcast_id, generation_id, episode, batch_id, pub_date, newest_before_batch, gained_media?: {catalog_only_observation}, action, policy_node, queue_bundle?}`. `action` is the new-episodes action as the device knew it, with `global` resolved through the account default; `policy_node` is the policy write it read.

**Eligibility** (Android's rule): the live generation is subscribed; the batch is not the generation's first population for its source (first subscription, preview registration, imports never file); the item is playable (has an enclosure); and either its publication date is missing or not before the newest effective date before the batch, or it is a gained-media transition (the catalog knew it as catalog-only, the proposal names that observation, and it now has an enclosure). A gained-media item never changes an episode with explicit state and never turns a played episode back to new. Devices send proposals only for eligible discoveries.

**Admission**: the first eligible proposal accepted for `(G, E)` is admitted by a `discovery.admission` decision (`result: {episode_id, generation_id, action, proposal_id, source, key?, position_id?}`); later ones are `not_applied` / `already_admitted` and never re-file. Other outcomes: the acceptance checks of §7.1, `not_subscribed`, `not_playable`, `ineligible`. The filing acts at the proposal's place, with the proposal as its origin:

- `inbox`: an automatic NEW, not applied wherever any barrier exists;
- `queue`: an automatic add with the proposal's bundle (or the server's resolution for a device without the queue capability), not applied if the scope has an explicit membership decision; under keep-sorted it is a sort trigger;
- `nothing`: no effect; the filing is used up.

The resolved action stands even if the policy changed since. A device converges on the admission record: a losing proposal's local filing is replaced by the admitted one, except where its person already acted. A proposal naming a closed generation is `generation_closed`; late observations still update the catalog but never file, download or notify for a closed generation.

**The server's own discoveries** follow the same rules against its own fetch history: on a successful fetch, each item new to the server's fetch history (or known there as catalog-only and now playable) is admitted if the generation the fetch started under is still live and subscribed, its first population is recorded, and the date rule holds against the newest effective date the server's fetches had seen before. Each such admission is its own filing place and sort trigger, in the fetch's item order. First population is recorded per generation by the first successful fetch's `catalog.refresh` part 0, which admits nothing; a retry after a failed first fetch is still first population; a feed that later becomes empty is not.

### 9.6 Server refresh

- **Which**: every podcast whose live generation is subscribed with keep updated on; one podcast through the refresh API whatever its state (a removed podcast's explicit refresh updates the catalog but files nothing); a newly subscribed or registered generation at once.
- **Schedule**: every `--refresh-interval` (default one hour) per podcast with ±10% jitter, persisted per account and podcast, so a restart or wake runs what is overdue, spread out. At most 4 fetches at a time and 1 per host; while another account has refreshes waiting, an account uses at most half; accounts take turns, the one with fewest running first, then the one served longest ago.
- **Quiet podcasts** (the server's own schedule only; phones refresh on theirs, §9.1): a podcast whose catalog the server's successful fetches have found unchanged for 30 days is fetched every 6 hours, and after 90 days every 24 hours, or every `--refresh-interval` if that is longer; jitter applies as above, so a nominal 24 hours can be 26.4.
  - The quiet time is counted from the start of the last successful fetch that found catalog activity: a new item, whatever its date; a changed item record; or an item new to the server's fetch history (or newly playable there). An item a phone observed first is such activity when the server's own next fetch applies it.
  - A change to the podcast's own metadata alone, a `304`, a failure and a re-parse are not activity, and keep the quiet time. Publication dates are never used.
  - The quiet time starts at a podcast's first successful fetch, so a podcast without a recorded quiet start (a new subscription, an import, a first attachment) is fetched every `--refresh-interval` for at least 30 days. A URL a person sets, new credentials or a new generation start it again, from the first successful fetch that uses them, as does a clock that went back; a move the server's own fetch applies (a permanent redirect or a fetched `itunes:new-feed-url`, Moves below) keeps it.
  - A fetch that finds activity makes the next interval `--refresh-interval` at once. A deadline recomputed after a clock jump uses the podcast's own interval (§14).
- **Failures** back off from 15 minutes, doubling up to 24 hours, with jitter. `Retry-After` on 429 or 503 is a lower bound on the next attempt, capped at 30 days, and kept across restarts.
- **Coalescing**: one fetch per account and podcast at a time; a manual request during a fetch joins it, except that a single podcast's request joining an ordinary (not forced) fetch is answered by a forced fetch after it. One fetch context per account and podcast, so credentials and validators are never shared between accounts.
- **Moves**: a successful fetch that reports a permanent move, or a fetched `itunes:new-feed-url`, writes `podcast.moved`: the generation's refresh URL becomes the new URL if the generation and its refresh-URL write are still the ones captured when the fetch started (a person's newer edit wins); each 301 or 308 target and the fetched new feed URL become aliases if unclaimed (a claimed one triggers a podcast merge, §9.7). Approved credential origins never change.
- **Outcome**: a failed fetch keeps the catalog and updates `refresh_status` with Android's label and a sanitized detail; a successful one applies, in one server commit, the changed records as `catalog.refresh` parts of at most 200 items, the admissions, the move and the status. `refresh_status` is published when its outcome class or error changes, and at most once a day otherwise. Its `next_attempt` is the attempt planned when the status was published: a request, and a fetch that finds catalog activity, can bring the real one forward.
- **Refresh API**: `POST /v1/refresh {podcast_id}` refreshes that podcast whatever its state or policy (a forced fetch); with no body it refreshes every podcast whose live generation is subscribed with keep updated on (ordinary fetches, with validators). It answers `202` at once with each podcast's live status. Phones never wait for it. Refreshing every podcast does not bring one forward past its `Retry-After`: it is fetched when that ends, which its status shows; refreshing one podcast fetches it at once regardless.
  - **Requests** are kept with the podcast's schedule, so a restart loses none: each gets the podcast's next `request_seq`, which its answer carries (`null` for a podcast a refresh of every podcast left to its `Retry-After`, which records no request). The attempt that answers a request is the next one to end, whatever its outcome (success, `304`, failure); a request that joins a running fetch is answered by it, except when a single podcast's request joins an ordinary (not forced) fetch: that fetch then answers only the requests made before it started, and a forced fetch after it answers the rest. A request is answered only with an outcome a person can see: an outcome that cannot be written is recorded as an `I/O` failure instead (the catalog untouched), and an attempt that could neither read its context nor write an outcome or that failure answers nothing: its requests stay pending, and the podcast runs again after a minute, whether or not it is kept updated, each such wait in a row twice the last, up to 15 minutes. Such an attempt also tries to back the podcast's schedule off as after a failure; one whose only failure is an initial context read that returns an error without panicking only waits, as above. An outcome, once written, stands: nothing that goes wrong after it is written replaces it. `done_seq` is the newest request answered. A request for a podcast merged before it ran is answered without a fetch; one a later `Retry-After` holds back during a refresh of every podcast is answered and left to its schedule.
  - **Status**: `GET /v1/refresh?podcast_id=a,b,…` (the parameter comma-separated or repeated, at most 500 podcasts, at least one) answers `200` with the named podcasts' statuses in that order, each once, and schedules nothing; a podcast the account does not have is left out. Each podcast is read by its keys, never the library. A request is answered once `done_seq` reaches its `request_seq`, or the podcast is merged (`merged_into`). An unchanged feed commits nothing and sends no event, so this read is how a client learns that its refresh ended.
  - **Items**, in both answers: `{podcast_id, last_attempt, last_success, error, next_attempt, in_progress, request_seq, done_seq, running, merged_into}`; times in ms or `null`; `in_progress` is a fetch running or a request waiting for one; `running` is a fetch running now; in a status read `request_seq` is the newest request's (`null`: none yet).
- **Re-parse**: when the parser version changes, each stored response is re-parsed with its own source and evaluation time; changed records are `catalog.refresh` parts with outcome `re-parse`, naming as base the revision their original fetch wrote and keeping the original fetch time. A re-parse never proposes, admits, moves or changes `refresh_status`. After 3 timeouts for one parser version the response counts as unparseable.

### 9.7 Identity reconciliation

Only the server decides identity, by decisions that recovery restores before dependent facts.

- **Evidence**: every observation records occurrences `(GUID, enclosure, publication date) → episode`; a server fetch's decisions carry all the evidence it records (an item it writes no record for included), so a rebuild or recovery derives the same rules. A device observation counts as evidence for an episode only if that episode is the plain derivation of its occurrence or a published rule's result. **Lookup aliases** exist only by server decision (a GUID-change match or a merge).
- **Disputed enclosure**: an enclosure observed under two different GUIDs is disputed and never used for lookup (a bulletin feed reusing `/latest.mp3`). Different GUIDs never share identity through an enclosure.
- **Reused GUID**: a GUID observed with different, non-empty enclosures and two non-null publication dates more than 7 days apart becomes disputed. Duration differences and missing dates are never dispute evidence (signed URLs and dynamic ads vary for one release). For a disputed GUID the server keeps **release groups**: occurrences within 7 days of each other are one release, whatever their enclosures; the earliest release keeps the original `rss-guid` ID; a later release takes `rss-guid+enclosure` of its first enclosure, or, when an earlier release already uses that pair (rotating enclosures), a persisted `e0:` occurrence ID. Each grouping is an `episode.occurrence_mapping` decision, published in `identity_rules`. Every device and the server resolve an item with a disputed GUID to the release whose publication date lies within 7 days of its own; without a date, to the release listing its enclosure if exactly one does, otherwise the original. A fact's contributions follow the release its occurrence resolves to; facts without occurrence evidence, and ambiguous ones, stay with the original and are listed in diagnostics. Nothing is copied to both.
- **GUID change**: on a complete successful server fetch (never a device observation or a re-parse), the old candidates are the episode roots the server's earlier fetches saw that no item of this fetch resolves to, and the new candidates are this fetch's items that resolve to an episode new to the server's history. A pair matches when both have identical non-empty titles and identical non-null publication dates to the second; only a one-to-one match across both whole sets counts. A match records the new GUID as a lookup alias of the old root (`episode.guid_change`) and merges the new item's episode into it if one exists. A rolling feed whose new item has the same title but another date stays separate.
- **Episode merges** (`episode.merge {from, into}`) always name the root survivor, the episode that appeared first; a later merge of a survivor rewrites existing redirects so every redirect is one step and no cycle forms. Effects in §7.7.
- **Podcast merges** happen only when a server fetch's permanent move or fetched new feed URL lands on an alias of another podcast: the same feed answers at both URLs. The survivor is the podcast created first. Titles, `podcast:guid`, artwork or overlapping episodes never merge podcasts; different feed URLs (a public feed and a subscriber feed) stay separate podcasts. Effects in §7.7; the source's subscription record becomes `{state: merged, merged_into}`.
- **Clients** derive with `identity_rules` (§3.3), redirect `merged_into` identities (show and act on the survivor, move local downloads and positions without interrupting playback), and never merge or split.

### 9.8 Feed discovery from a web page

Adding a podcast by URL (the web client's search and add) follows Android's flow: Java trim; strip `feed://`, `pcast://`, `pcast:`, `itpc://` and `antennapod-subscribe://`; unwrap `antennapod.org/deeplink/subscribe?url=` and `subscribeonandroid.com/`; prepend `http://` without a scheme. A feed is returned as is. An HTML page yields its head `<link>` elements whose `rel` is `alternate` or `feed` and `type` `application/rss+xml` or `application/atom+xml` with a non-empty `href`, titled by the `title` attribute (else the `href`), in Android's order (by the URL's `String.hashCode`); relative URLs resolve per RFC 3986 against the page URL, a link back to the page itself is dropped, and at most 1,000 links (4 MiB of resolved URLs) are kept. A `401` asks for credentials for the origin that answered it; confirming approves exactly that origin plus any the person adds. Userinfo in the address is the person's credentials for that origin and never stays in a stored URL. Addresses on which Android crashes are reported as unusable. `POST /v1/read/preview` runs this for the web client.

### 9.9 Device follow-ups: the discovery ledger

Auto-download, new-episode notifications and similar device effects run from a durable local **ledger** of new releases on each device:

- Entries come only from playable, eligible discoveries, from the device's own refresh or delivered by sync as an admission. Backfill, first population, catalog-only items, initial snapshots, metadata updates and imports never add entries. Entries are deduplicated by generation and playable occurrence and follow merges, so a release discovered twice is handled once.
- Recovery and catch-up compare admission IDs with the device's durable seen set: handled admissions never repeat; a genuinely unseen eligible release delivered in a recovery snapshot is considered. First attachment and import mark existing admissions as seen.
- Auto-download evaluates entries under the device's own settings; in server mode it does not require the episode to be in the Inbox.
- Download effects follow Android: a download request with "Enqueue downloaded" adds to the queue at the device-resolved place (which also dismisses NEW); a completed download dismisses NEW; cancelling a download removes from the queue only if that download's request added it; deleting a download with "Delete removes from queue" removes it. Android's "auto-download queued episodes" path stays.
- Notifications follow the device's per-podcast setting, once per entry.

### 9.10 Auto-download and the Inbox

In server mode the shared Inbox follows only the new-episodes action. With auto-download on and the action set to queue or nothing, new episodes do not land in the Inbox (Android forces them there when auto-download is on).

---

## 10. Capabilities, errors and versioning

### 10.1 Capabilities

| Capability | Contents |
| --- | --- |
| core (required) | accounts and sign-in; subscriptions and their policies and credentials; the catalog; played and unplayed; position; listening sessions; last played; discovery proposals |
| `inbox` | showing `new`; `inbox.dismiss`, `inbox.dismiss_all` |
| `queue` | the queue and its operations; the queue policy |
| `favorites` | `favorite.set` |
| `history` | the History list; `history.remove`, `history.restore`, `history.clear` |
| `statistics` | the statistics screens; `statistics.reset` |

- A client declares its capabilities at sign-in or installation registration; the server records them per installation and rejects newly authored writes outside them. Recovery may retransmit accepted facts of any capability.
- Every operation writes only its own field groups, so a client never overwrites data it does not understand. A core-only client still sends session contributions.
- Core effects on optional data are applied by the server whatever the client declared: starting playback dismisses NEW; completion removes the episode from the queue and sets history; unsubscribing deletes queue entries, favorites, history and statistics.
- The server sends every record; a client ignores groups it does not show but keeps their source facts. A client without `inbox` shows `new` as unplayed. A client that gains a capability requests an `upgrade` snapshot of its groups.
- The phones implement every capability; the web client implements all of them too.

### 10.2 Versions

- **Protocol version**: an integer. `GET /v1/info` gives the supported range; the client uses the highest common version on every request. Without one, sync pauses with "This server needs updating" or "This app needs updating"; the app keeps working and recording.
- **Operation types** carry `type` and `type_version`; the vocabulary only grows, and the server accepts every type and version any released client produced. An unknown one is `version_unsupported` and not consumed: the client pauses pushing (pulling continues) until the server is upgraded.
- **Records** evolve additively; clients ignore what they do not know. A semantic change to an existing core field needs a negotiated version and a same-lineage projection snapshot for compatible clients.
- **Identity derivations** are frozen per version (§3.3).
- **Protocol 2** (§17) is served to an account's protocol-2 installations; once the account's first compaction starts, protocol-1 requests to it answer `426 version_unsupported` (§17.1).

### 10.3 Errors

Every response is JSON with a correct HTTP status, except the files a client downloads (an export's file, §11.7; media, §13). Errors are `{"error": code, "message": text, "retry_after"?: seconds, "missing"?: [IDs], "export"?: export}`. A non-JSON response (an HTML error page, a proxy login page, a redirect) is a transient failure, never success.

| Code | HTTP | Client behaviour |
| --- | --- | --- |
| `unauthorized` | 401 | pause sync; ask to sign in again; keep everything |
| `forbidden` | 403 | as above (account disabled, or not an administrator) |
| `lineage_unknown` | 409 | pause; explain in Synchronization settings; keep everything (§11.6) |
| `lineage_mismatch` | 409 | run recovery (§6.11) |
| `dependency_missing` | 409 | send the named facts or secrets first; nothing was consumed |
| `installation_conflict`, `installation_superseded` | 409 | take a new transport installation (§6.10) |
| `account_changed` | 409 | the web tab reloads |
| `setup_complete`, `last_admin`, `username_taken`, `import_exists`, `account_not_empty`, `backup_running` | 409 | explain |
| `export_busy` | 409 | another export of the account is building (`export`, §11.7): wait until it is no longer building, then ask again |
| `view_expired`, `cursor_expired` | 410 | restart the snapshot or view from the beginning; apply nothing staged |
| `export_expired` | 410 | the export's file is gone (§11.7): explain; export again |
| `payload_too_large` | 413 | reframe (§6.5); never discard a logical action |
| `unsupported_media_type` | 415 | client bug |
| `version_unsupported` | 426 | pause the affected direction; say which side needs updating |
| `history_expired` | 410 | protocol 2: reconnect and merge by itself (§17.9) |
| `rate_limited` | 429 | retry after `retry_after` |
| `server_busy` | 429, 503 | retry after `retry_after` (an import or rebuild holds the account, or capacity is full) |
| `backup_failed` | 503 | explain: an admin backup that ran out of time; nothing was published |
| `insufficient_space` | 507 | explain: the server's disk lacks the free space an import or a backup needs; nothing was written |
| `invalid_request` | 400 | a client bug: log it, retry later, never drop the operation |
| `password_incorrect` | 400 | a wrong current password when changing it or saving the recovery key |
| `passphrase_invalid`, `passphrase_weak` | 400 | a recovery key's passphrase that is not valid text, or too weak (§11.1) |
| `not_found` | 404 | |
| `method_not_allowed` | 405 | |

### 10.4 Push outcomes

| Outcome | Meaning |
| --- | --- |
| `applied` | applied; its effect is at its commit |
| `superseded` | recorded, but a concurrent fact won by the rules |
| `not_applied` | recorded, not applied by rule, with a reason |
| `rejected` | invalid; recorded with a reason; its slot still advanced |
| `duplicate` | a transport status carrying the original, unchanged receipt; never a receipt outcome |
| `op_id_conflict` | a slot consumed by a known `op_id` with different content; no receipt |

---

## 11. Backup, restore and import

### 11.1 Keys and the key bundle

The server's receipt keys live in `receipt.keys` and its sealing key in `secrets.key`, both in the data directory (mode 0600), never in the database or a backup. Key ID `k1`; version 1 never rotates keys, so one key export restores every backup. **Protocol 2:** a third key, `credential.key`, lives in the data directory too, and is in neither a backup nor the key bundle, so a restore onto a new data directory starts with a new one (§17.15).

`nottennapod-server keys export --data-dir D --out FILE [--passphrase-file F]` writes the **key bundle** `{format: "nottennapod-keys", version: 1, server_id, created_at, kdf: {alg: "argon2id", m, t, p, salt}, nonce, ciphertext}`: the canonical JSON `{server_id, receipt_keys: [{key_id, key}], secrets_key}` sealed with AES-256-GCM under the passphrase's Argon2id key, the canonical header as additional data. `keys install` puts lost keys back from a bundle that belongs to this server and verifies its database. The service page warns until an export exists; a restore records the bundle it opened as one.

**Save recovery key** (the web client's name for the bundle) works while the server runs, for an administrator's web session:

- `POST /v1/admin/keys {password, passphrase}` → `{export_id, file_name: "nottennapod-recovery-key-<UTC yyyyMMdd>.json", bundle, created_at}`, where `bundle` is the bundle file's text, as `keys export` writes it. In order: a body that is not valid UTF-8 or escapes an unpaired UTF-16 surrogate is `400 passphrase_invalid`, so decoding never changes the passphrase (valid escapes, surrogate pairs included, are kept; nothing is trimmed or normalized); a passphrase of fewer than 12 or more than 1024 code points, only whitespace, or equal to the password is `400 passphrase_weak`; at most 10 sealings an hour for the whole server (`429 rate_limited` with `retry_after`, before any Argon2 work); one at a time (`503 server_busy`); the password of the caller's own login (by account ID), checked with the sign-in limiter (§5.5; a wrong one is `400 password_incorrect` and counts as a failed sign-in; a refused password does not use a sealing); sealing outside any transaction; and a final transaction that re-validates the session and the login's credentials version before the bundle is released (`401`/`403`, or `password_incorrect` after a password change).
- Sealing is not saving: nothing is recorded. The export waits in memory for an hour (a restart forgets it). `POST /v1/admin/keys/{export_id}/saved {}`, sent once the person confirms the file is saved, records the export at its `created_at` (never moving the record backwards) and answers `{keys_exported_at}`; a repeat answers the same. An unknown, expired or another account's export is `404 not_found`.
- No bundle, password or passphrase is stored or written to the server's logs; failures are logged with a fixed message.

### 11.2 Backups

- A backup is one consistent read transaction of the whole database: `VACUUM INTO` a private temporary file outside the write lock; the backup marker written into the copy; the copy reopened read-only and checked (`integrity_check`, `foreign_key_check`, the exact schema of its recorded migrations, no object of its own); then compressed and signed, read back as a restore reads it (the MAC first, then the decoder, which must return the checked copy's exact bytes), fsync, rename to `nottennapod-<UTC yyyyMMdd-HHmmss>-<n>.db.gz`, fsync the directory. A crash leaves only temporaries (`.nottennapod-backup-*`), which the next backup into the folder removes before it checks the free space.
- **Compressed and signed (version 2, `.db.gz`)**: the file is two gzip members. The first is the database (deflate, an empty header: no name, comment, extra field or time). The second is empty, and its comment is the trailer: `1f 8b 08 10 00000000 00 ff <JSON> <8 lowercase hex: the JSON's length> "NTPBMAC2" 00 03 00 00000000 00000000`. The JSON (2 to 4096 bytes of printable ASCII, nothing after it, no other field) is `{format: "nottennapod-backup-mac", version: 2, server_id, key_id, size, compression: "gzip", database_size, database_sha256, mac}`: `size` is the first member's bytes (the file's size less the trailer), `database_size` (1 to 2⁴²) and `database_sha256` (lowercase hex) the database's. The backup MAC key of both versions is `HMAC-SHA256(receipt_key, UTF-8("nottennapod backup MAC key"))`, `receipt_key` being the receipt key `key_id` names, and `mac` is its 32-byte MAC in padded standard base64 (RFC 4648 §4), an exception to §3.2's lowercase hex, which sync receipts and decisions keep. The MAC is HMAC-SHA256 under that key over `"nottennapod-backup-mac\0" "2\0" server_id "\0" key_id "\0" size "\0" "gzip\0" database_size "\0" database_sha256 "\0"` followed by the first member's bytes, so every field a reader uses is authenticated. `gunzip -c` returns exactly the database. A reader uses nothing but the fixed framing before the MAC verifies, and decodes only after: the member must end exactly at `size`, its CRC must hold, and its output must be exactly `database_size` bytes with that SHA-256, all before SQLite opens anything. Servers before this version refuse `.db.gz` backups as unsigned.
- **Version 1 (`.db`, written before; still restored)**: the database followed by `<JSON> <JSON length, 4 bytes big-endian> "NTPBMAC1"`, the JSON `{format: "nottennapod-backup-mac", version: 1, server_id, key_id, size, mac}` and `mac` the HMAC-SHA256 under the same backup MAC key over `"nottennapod-backup-mac\0" "1\0" server_id "\0" key_id "\0" size "\0"` followed by the database's `size` bytes, in the same base64. SQLite still opens the file; changing it breaks the MAC. Unsigned files are not restorable.
- **Scheduled**: daily (with jitter); missed days coalesce into one catch-up backup after wake or start; failed attempts back off and do not count. The last **30** verified daily backups are kept, ordered by a durable publication counter, whichever their format (`nottennapod-daily-<counter>-<UTC>.db.gz`, or `.db` before); a daily backup published just before a crash is checked at start with the server's keys (MAC first, then the decoder, on a copy beside it) before it is recorded. On-demand backups (`POST /v1/admin/backup`, or `nottennapod-server backup --data-dir D --out DIR` while stopped) are kept apart and never pruned. A second concurrent backup is `409 backup_running`.
- **Disk safety**, for daily, admin and command-line backups alike: the leftovers of an interrupted backup are removed first; the backup's disk must then have room for a copy of the database plus the headroom (the larger of 1 GiB and twice the database with its write-ahead log), and the data folder's disk the headroom; both disks are checked every second while the backup runs, and each 32 MiB the backup writes while it compresses must leave the headroom; unknown free space refuses the backup. No compression ratio is assumed: incompressible content needs about twice the database, and stops cleanly when it is not there. A backup runs at most 30 minutes, and the compression and MAC passes stop when it is stopped; a stopped or failed backup publishes nothing and never deletes a good one. Too little space for an admin backup is `507 insufficient_space`. While the copy's read is open, everything written meanwhile stays in the write-ahead log, which is cut back afterwards (§14).
- **Protocol 2:** a backup is a folder holding the main file, each library's replay base and a signed manifest binding them; an anchor backup follows every import and Replace (§17.15).
- Backups are not encrypted in version 1: they hold listening data and feed URLs, so they belong on a private or encrypted disk. Only the backup folder may be synced elsewhere, never the data directory, and never with the key bundle's passphrase.

### 11.3 Restore metadata and detection

`restore-state.json` in the data directory (never in a backup, never rolled back) holds the server ID, the epoch high-water mark, the incarnation, every account's log head (log ID, epoch, head seq and digest), the database's file identity, the auth revision, the access-removal journal, an in-progress restore step and the last key export. The heads are written after each commit that moves one (after the database's own sync, before the request that made it is answered; a write that moves no head writes nothing): a crash between the commit and that write leaves the database ahead of the record, never behind it.

At every start, after the lock, `quick_check`, the exact-schema check and migrations, the database counts as **restored** if its incarnation is not the metadata's, it carries a backup marker, it lacks a recorded head (an account it does not have, another log ID, an earlier epoch, a shorter log, or another digest at the recorded seq), its auth revision is below the metadata's, or the metadata is missing although the database had it. A database that holds every recorded head, or later ones on the same chain, lost nothing a device was told, whatever file it is: an identical copy, a moved or copied data folder and a recreated volume are not restores. Metadata written before heads were recorded compares the file identity instead (the database file's inode, and its birth time where the filesystem records one; never its device number), until its first start records them. Another server's database (a different server ID) is refused. Every change that removes access (revocation, sign-out, password change or reset, disable, demotion, deletion, a superseded installation's revocation) raises the auth revision in two phases, so a rollback across it is always detected, and its first phase journals what it removed: one credential, an installation's credentials (of one kind, for a browser's handoffs), or every credential of the account (password change or reset, disable, demotion, deletion). The journal keeps the latest 256 entries; it covers every revision above its start, and revisions below the oldest entry it dropped are no longer covered.

The **transition** (for a detected restore, a restore procedure, or lost-timeline evidence in recovery): compute `E = max(high-water mark, highest epoch) + 1` and persist it first; then in one transaction move every account to epoch `E` (head seq and digest unchanged), delete the credentials an access removal may have been lost for, delete snapshot views and transport scratch state, fail unfinished imports (`interrupted_by_restore`) and release their reservations, clear the backup marker and write a new incarnation. Device tokens and web sessions follow §17.15's rule: they stay when the database's auth revision is the metadata's (no access removal can be lost); otherwise, when the journal reaches back to that revision, its entries above it are applied and recorded, and when there is no metadata from before (it was lost, or a restore onto a new folder made it), the journal does not reach back to that revision or an entry removed every credential, every device token and web session is deleted (and journaled so) after a new `credential.key` is written. Credentials issued after the backup are re-established at their first use. Devices whose token stays meet `409 lineage_mismatch` and recover once; the others sign in again (same installation and nonce resume it) and recover once. **Protocol 2:** the transition also records the lost span as running time, opens a recovery per account and keeps the restore checkpoint (§17.15, §17.14).

### 11.4 Restore procedure

`nottennapod-server restore --data-dir D --from BACKUP --keys BUNDLE` with the server stopped. Each step is recorded before its effects, so a crash resumes it. A refusal in steps 1–2 changes nothing (beyond removing an earlier run's unrecorded staged files, below); a new data directory (missing or empty) is left as it was until they pass, so it is still new afterwards (a compressed backup is checked in temporaries there, `.nottennapod-restore-*`, removed on every path, and at the next restore or start after a crash). Before anything is recorded, the staged copy (`nottennapod.db.restoring.src`) is made from the very file verified and checked against the verified bytes: a backup changed or replaced since is refused the same way, and the run does not read it again (a resumed run copies it again and refuses it if it changed or is missing):

1. verify the backup's MAC with the bundle, then its integrity, schema and server ID (a compressed backup: in an exclusive copy whose digest is the one taken first, authenticated before it is decoded into a second temporary);
2. verify that every sealed secret opens and every receipt, superseded receipt and decision MAC verifies, that facts and decisions are stored with the positions they were signed with, and that every log is a contiguous canonical chain;
3. stage the copy (a compressed one authenticated again with the data directory's keys, then decoded; a version 1 one renamed and its MAC checked and cut off), check its sealed values and signed objects again, and migrate it;
4. run the transition, carrying each account's login (username, password hash, credentials version, administrator flag, disabled state) and its credentials (§17.15) from the pre-restore database when it is readable and belongs to this server; accounts deleted after the backup come back disabled (a username clash gets `-restored`);
5. keep the old database as `nottennapod.db.pre-restore-<UTC>` and swap the staged file in;
6. report the epoch, the accounts restored, those created after the backup (not restorable from it), those returned disabled, the logins carried, and whether devices and browsers stay signed in (§11.3).

**Protocol 2:** a backup folder is restored as a set, checked against its manifest and installed atomically (§17.15).

**Free space**: a restore's own writes never take the data folder's last 1 GiB. Before it verifies anything, it removes the staged files of an earlier run that stopped before recording itself (as a start does); then it is refused, changing nothing, unless the whole restore fits, counted from the backup's own authenticated sizes (not today's database): its copy, its database, and what SQLite writes while it updates the database. A staged database at the current schema needs only room for the transition (64 MiB); an older one is migrated, and a migration that rebuilds a table (0024 rebuilds every stored feed response) writes the new pages into the write-ahead log and again into the file at the checkpoint while the old pages stay allocated, so it is allowed two and a half times the database plus 64 MiB. Every copy and decoding asks before each 32 MiB (never for more than the bytes still to come), and each SQLite step is checked before it starts. Another program taking disk space meanwhile cannot be prevented, by a restore or by any other writer (pushes included): the restore detects it late, by a watch every 50 ms while SQLite runs, at its next copy or decoding check, and by a check after SQLite's checkpoint, and by then SQLite may have written into the reserve. It then stops, removes what it wrote, keeps the database it would replace (and its record, once the restore is recorded), and finishes when run again, or at the next start, once space is freed. The peak is the backup's copy plus its database, or its database plus the update's writes, whichever is larger.

### 11.5 Library import

An existing library reaches the server only by the web client importing one file into an **empty** account: an Android database backup in the reference release's format (NotTennaPod-iOS exports the same) or an OPML file. Phones never upload their library. An empty account has no facts and no reserved or published import (logins and installations do not count).

| Request | Effect |
| --- | --- |
| `POST /v1/import {kind: "android_db" \| "opml", fingerprint, size, file_name}` | reserve in one transaction (`size` 1 byte to 2 GiB, `file_name` 1 to 1,024 bytes); the same fingerprint returns the existing import; otherwise `409 import_exists` or `409 account_not_empty` |
| `PUT /v1/import/{id}/chunks/{n}` | JSON `{data: base64}`, at most 4 MiB decoded, `n` from 0 to 2047; durable and idempotent (a chunk sent again replaces it) |
| `POST /v1/import/{id}/finish` | checks size and SHA-256 fingerprint, then `processing`; a replace (§17.16) also needs `{confirm: <username>}`, else `400 invalid_request` |
| `GET /v1/import` → `{import: <import> \| null}` (the account's import), `GET /v1/import/{id}` → `<import>` | the import `{import_id, kind, fingerprint, size, file_name, status, reason?, created_at, updated_at, result?}`: status (`uploading`, `processing`, `published`, `failed`), the failure's reason, and the result `{imported: {podcasts, episodes, queue, favorites, history, inbox}, skipped: [{reason, title}], ambiguous, merged, not_carried?, export_table?}` (`not_carried` and `export_table`, Android backups only: below) |
| `GET /v1/import/{id}/progress` | the only progress: the import without its result, for polling, with while `uploading`, `received: {chunks: [[n, length]…], bytes}` (the chunks held, by index, read with the status under the import's lock); while `processing`, `processing: {phase: reading \| importing \| finishing \| backing_up \| publishing, done, total}` (the last two a replace's, §17.16) (podcasts while importing) or `null` when not known (waiting, or resumed after a restart; never zero); once `published`, `refresh: {status, total, attempted, succeeded, failed, until}` (below; counts only with `running`, `done` and `expired`) |
| `POST /v1/import/{id}/cancel` | an `uploading` import becomes `failed` with reason `cancelled`, its chunks are deleted and the account is released (the same file can be reserved again, as a new import); a `failed` one is answered as it is; `processing` or `published`: `409 import_not_uploading` |

- **Decisions**: `import.manifest` (one per import), `import.podcast` (one per podcast: it creates the podcast and generation with the subscription, policy and credentials) and `import.episode` (episode state and baselines). Their IDs are UUIDv5s of the import ID and source IDs, so a resumed import reproduces them. They are signed and recoverable like any decision; a recovered manifest restores the import's row.
- **Accepted files**: an SQLite header and `integrity_check`; `user_version` 1 to 3110000 (newer is refused as made by a newer AntennaPod); columns read by name; older versions upgraded with a port of Android's `DBUpgrader` on a private copy.
- **Mapping**: feed URL → podcast (feeds whose URLs normalize the same become one podcast, the lowest source ID creating it); `Feeds.state` 0, 1, 2 → subscribed, preview, archived (a preview is imported only if one of its rows holds user state, else skipped as `unused_preview`); `keep_updated`; `new_episodes_action` GLOBAL, INBOX, NOTHING, QUEUE → `global`, `inbox`, `nothing`, `queue`; `username`/`password` → a sealed secret approving the feed URL's origin; feed and item metadata → catalog records with no base and the import time as fetch time (the first server fetch replaces them, whole: an episode the feed still lists takes the feed's chapters, or none); an item's stored chapters (`SimpleChapters`, when its `has_simple_chapters` is set: in `id` order, as Android loads them; no rows, or an unset flag, is none) → its metadata's chapters (the backup's rows are applied in publication-date order, undated last, then by source item ID; rows that are one episode take the first row's metadata, with the chapters of the first row that has stored chapters, so a stored list is never dropped for a row without one; between two different stored lists the earlier row's wins); `FeedItems.read` 1, 0, −1 → played, unplayed, unplayed in the Inbox (an import's NEW is state, not a release: no ledger entries or notifications; the first explicit interaction takes it out); `position`; `duration` → measured-duration evidence; `played_duration` → a statistics baseline per media row; `last_played_time` → the baseline's last played; `playback_completion_date` > 0 → a history entry; `Queue` → membership in global queue order (one replay step, §7.6); `Favorites`. Device-only columns and downloads are not imported (§1.4); local-folder feeds (`antennapod_local:`) are skipped and listed. The result's `not_carried` names what a person would miss: `podcasts: [{title, url, source_feed_id, settings: [name…]}]`, per imported feed in feed-ID order (`url` is its address without userinfo, telling same-titled feeds apart), the per-podcast settings that differ from Android's defaults as its cursors read them (`custom_title`, `tags`, `playback_speed`, `skip_silence`, `skip_intro`, `skip_ending`, `volume_adaptation`, `episode_notification`, `auto_delete`, `auto_download`, `auto_download_filter`, `episode_list_filter`, `sort_order`), and `episode_auto_download_off`, the imported episodes not played with a row whose `FeedItems.auto_download` is not set (with an applied export table, the episode's own row: its unit rows are the export's). It is part of the manifest's result. Global policies the backup does not hold start at defaults. Source dates are kept exactly.
- **Episode identity** under the new podcast ID (§3.3); reused GUIDs within a feed follow §9.7 with the rows as evidence; a row with neither GUID nor enclosure gets a persisted `e0:` ID and is listed as ambiguous. Several rows mapping to one episode become one episode: state from the most recently played row; favorites and queue membership the union; queue position the earliest row's; the state row is the episode's baseline, and every other row stays a separate **statistics unit** with its own played time, last played, history and duration, as Android counts it.
- **A NotTennaPod export's table** (§11.7, "The export table"): a backup that carries one which still describes its rows exactly is imported as that export's library: its episode rows are the episodes (each with its unit rows), registered with the table's occurrence, the episode ID derived from its `k` and `v` (an `e0:` episode gets a new persisted `e0:` ID, listed as ambiguous when it has neither GUID nor enclosure); a GUID several of its episodes share is disputed, its releases those episodes, each with its registered date and enclosure (§9.7); an episode's metadata is its episode row's (its stored chapters, an empty list when the flag is set without rows), with `pub_date` absent when `never_dated`, `media` absent when the table says the row holds no media, the media's duration the table's `media_duration`, and a measured duration whenever the table has one, zero included. State, baselines, units, favourites and queue come from the rows as above. The result's `export_table` is `{status: "applied"}`; a table that does not verify is `{status: "ignored", reason}` (`unsupported_version`, `invalid`, `rows_changed`), and the file is then imported exactly as one without it. A file without the table has no `export_table`.
- **Baselines** belong to their import decision, so a later reset or history cut covers them exactly; a retry creates nothing new.
- **First population**: an imported generation with items counts as populated, so the first server fetch files only releases newer than the newest imported date; generations without items and every OPML generation stay unpopulated (their first fetch files nothing).
- **OPML**: each `outline` with an `xmlUrl` (nested outlines followed, duplicates once) becomes a subscribed podcast with no episodes.
- **Atomicity**: the import is staged in a private staging database chained from the account's head, outside the main writer; readers and refresh workers never see it. Publication is one transaction that re-checks the account is still empty and reserved, copies an explicit list of library tables, and advances the head. While an import is reserved, sync writes into the account answer `server_busy`. A crash at any step resumes; no partial library is ever visible and no baseline is duplicated. Processing has 30 minutes a try and at most 3 tries, counted across crashes and failures (a server's orderly stop does not count one); a third failed or interrupted try fails the import, and the account is left empty and released, as after any failure. An unreadable file fails the import and releases the reservation; the uploaded file (which may hold credentials) is deleted at publication or failure. Import IDs and fingerprints are kept permanently.
- **Progress**: a poll costs the same whatever the library or the report holds; the report is read once from `GET /v1/import/{id}`. A client continues an upload only if every held chunk has the length its own chunking gives that index; otherwise it cancels and reserves again (chunk boundaries are the client's). `refresh` counts exactly the podcasts the server's schedule fetches at publication (scheduled or awaiting first population), listed from the staged library the publication copies, before it commits; later changes (a first population, keep-updated turned off, an unsubscription) never change the set. `attempted` once one fetch of a podcast ended after publication, `succeeded` once one succeeded, `failed` = attempted − succeeded. `status` is `running`, `done` (every podcast attempted), `expired` (`until`, an hour after publication, passed first: what was not attempted is left to the schedule, never reported as refreshed) or `unavailable` (no counts are given: the counts are kept in memory and not rebuilt after a server restart, or the podcasts could not be listed). Attempts are counted until `until`, an hour after publication; the counts, and with them `refresh` (`done` or `expired` in the second hour), are kept until they are forgotten two hours after publication (at the next poll, publication or periodic sweep). `unavailable` is reported only until `until`; then `refresh` is absent.
- **Order**: export the phone's library, import it on the web, then sign the phones in (first attachment adopts the imported library, §15.4). Changes made on a phone after its export stay in its standalone library.
- **Protocol 2:** Replace library imports into a non-empty account as a new lineage (§17.16).

### 11.6 A server lost without a backup

If an account's log is gone and no backup exists, phones receive `lineage_unknown`: sync pauses with an explanation; nothing local changes. Restoring the server's own backup is the recovery path. Otherwise a person may start a **new lineage** by exporting one phone's server library as a database backup and importing it into the empty account; this is not recovery, and nothing from the old lineage is replayed. Every phone keeps its old server library and unsent changes (inactive, never discarded) and attaches to the new lineage as a first attachment, reusing its downloads; changes missing from the chosen export do not reach it, and no screen claims full recovery.

### 11.7 Library export

A web session exports the account's library as an Android AntennaPod 3.12.1 database backup or as OPML, with no phone. The server writes the file; the web client asks for it, waits for it and downloads it. An export is read-only: it writes no fact, decision or commit. NotTennaPod-iOS's own export of a server library follows the same mapping and passes the same vectors ([CONTRACT.md](CONTRACT.md#export-vectors)); the independent reference is `contract/reference/export_android.py`.

| Request | Effect |
| --- | --- |
| `POST /v1/export {kind: "android_db" \| "opml", utc_offset_minutes?}` | starts the account's export, or answers the one building for the same request when its snapshot covers this request (below): `{export}`. A build of another request, or one whose snapshot does not provably cover this request, answers `409 export_busy {export, retry_after}` naming the building job. A third concurrent build on the server answers `503 server_busy` with `retry_after` |
| `GET /v1/export/{id}` | `{export}`: `{export_id, kind, utc_offset_minutes, status: building \| ready \| failed, reason?, message?, size?, file_name, created_at, expires_at?}`; the web client polls it as it polls an import's progress |
| `GET /v1/export/{id}/file` | the finished file: `Content-Type: application/x-sqlite3` or `text/x-opml`, `Content-Disposition: attachment; filename="<file_name>"`, `Cache-Control: no-store`, an `ETag`, Range requests (`If-Range` included); `410 export_expired` once expired or replaced; `404` while it is building or after it failed |

- **Who**: a web session bound to a web installation of the account (§5.7); device tokens are refused (a phone exports its own library). Every request re-validates the credential, its installation and the account in its own transaction. `{id}` is a random UUID, never trusted for authorization: an unknown export or another account's (an administrator's included) is `404 not_found`. The `POST` needs `Content-Type: application/json` and a matching `Origin` (§5.4). `utc_offset_minutes` is an integer from −840 to 840 (the browser's `-new Date().getTimezoneOffset()`), 0 when absent; anything else is `400 invalid_request`.
- **File names** are the phone's, dated `yyyy-MM-dd` at the export's start in that fixed offset: `NotTennaPodBackup-<date>.db` and `nottennapod-feeds-<date>.opml`. The offset also gives OPML's `dateCreated`, so both match what a phone in the same zone writes.
- **One build per account, and freshness.** A build opens one read transaction (it never takes the writer; pushes, pulls, refreshes and imports go on) and records, under the job registry's lock, the account head (`log_id`, `epoch`, `seq`, §6) read inside it as the job's snapshot head. A `POST` reads the account's head in a read transaction of its own, begun after the request arrived, and reuses a building job only when its `kind` and `utc_offset_minutes` match and its snapshot head is recorded and equal to that head: then no commit, so nothing the requester saw acknowledged, lies after the snapshot. Any other building job (another request, a newer head, an epoch changed by a restore, no snapshot head yet) answers `409 export_busy`; the web client waits for that job to end and asks again, which starts a fresh build. The web client sends the `POST` only once every slot its journal held at the press is acknowledged (§15.6), so a new build's snapshot holds every change the person made in that browser. Changes a phone has not pushed cannot be in the file.
- **Ready files**: at most one per account and kind; a newer one of the same kind replaces the older at its publication. A ready file expires **one hour after it became ready**, absolutely (reads do not renew it); a download that already opened the file finishes, and any later request, a Range resume included, answers `410 export_expired`. Files are also deleted at account deletion and at a restore transition (§11.3), open downloads finishing the same way. An expired or replaced export still answers its status (`ready`, its `expires_at` then the time its file went) and a failed one its failure, for an hour; then it is `404`.
- **Builds** run in the server's lifetime, at most two at once across the server, each for at most 30 minutes, and stop at shutdown or the account's deletion. The file is written under a temporary name in the data directory's private `exports/` folder (0700, files 0600) and renamed at publication; a failed or stopped build publishes nothing and removes its file. A start removes every file in `exports/`: a restart forgets every export.
- **Fencing**: the job registry holds a server-wide restore generation and one per account; a build takes both when it starts. A restore transition bumps the first and account deletion the second, each then deleting the jobs and files it covers under the registry's lock. Publication (the rename and `status: ready`) happens under that lock only while both generations still match, otherwise the build deletes its file and its job is gone (`404`). Opening a ready file for a download, expiry and replacement also run under the lock, so a download already open finishes and nothing opens a file after its cleanup. Ordinary writes are not fenced: a build stays on its snapshot.
- **Free space**: before a build, room for the database's size plus the backups' headroom (§11.2); checked again every 32 MiB written. Too little fails the job with `reason: insufficient_space`.
- **Failures** set `status: failed`, a `reason` and a `message` the web client shows in Android's "Export error" dialog: `insufficient_space`; `credentials_unavailable` (a database export whose podcast credentials do not unseal: it fails rather than write a backup that breaks that subscription on restore; OPML, which carries no credentials, still works); `unit_after_episode` (a statistics unit last played after its episode, below); `invalid_xml_character` (OPML: a value holding a character XML cannot carry); `missing_source` (OPML: a subscribed podcast without a feed address); `timeout`, `stopped` and `internal`.
- **Memory and limits**: the `POST` and the status answer at once; the file streams with a write deadline renewed before each write, as media does, and resumes with Range until it expires. A build holds an index of the exported episodes (about 100 bytes each) and one page of records at a time: a page takes the next episodes in export order while it holds fewer than 1,000 and their record bytes (the UTF-8 bytes of every record value it reads) stay within 16 MiB, and always takes at least one, so an episode larger than that is a page alone. Its memory is therefore bounded by the page target or the largest stored episode, whichever is larger, plus one episode's decoding, the index and the SQLite caches (8 MiB for the file's connection). No episode is refused for its size: each was bounded when it was stored (§9.2's 64 MiB of a feed's text, the framed-fact bound of §6.13).
- **Logging**: one line per job: the account ID, kind, counts, bytes, the largest episode's record bytes, duration and outcome; never titles, URLs, file contents or credentials.

**What is exported.** Podcasts whose `subscription.state` is `subscribed`, `archived` or `not_subscribed`, as the read API shows them (`removed` and `merged` ones are not). Episodes: every stored episode of those podcasts, registered, with an `identity` record whose `podcast_id` is an exported podcast, and not `merged_into` another; their live records (closed generations' records are tombstoned, §4). The export reads only these records, each podcast's creation rank (the causal rank of its creating node), the catalog items' publication dates and insertion order, and the secrets the `credentials` records name; never facts, sessions, receipts or provenance.

**IDs.** `Feeds.id` is 1…P in (creation rank, podcast ID) order. Episodes are numbered in (catalog insertion order, episode ID) order across the library, the episodes outside the catalog (listening placeholders) after every catalogued one, by episode ID; only the relative order matters. In that order each episode takes the next block of `FeedItems` IDs, counting from 1: first one per statistics unit, in unit-ID order, then its own row. So the episodes' rows keep their relative order whatever units they have (Android breaks its lists' ties by these IDs), and an episode's row has a higher ID than its units', which keeps it the state row on a re-import (§11.5). The IDs are prefix sums over the unit counts. Every `FeedMedia` row has its item's ID. `SimpleChapters.id` is 1… in (item ID, list index) order; `Queue.id` 0…n−1 in queue order; `Favorites.id` 1…n in insertion order.

**The file.** The exact 3.12.1 fresh-install DDL in `onCreate` order (as `contract/reference/import_android.py` holds it, checked against the libraries AntennaPod 3.12.1 made), then the export table's (below), `android_metadata` holding `en_US`, page size 4096, UTF-8, `journal_mode` DELETE, every row in one transaction, `user_version` 3110000; then `integrity_check` and the version check, as Android's `DatabaseExporter` checks. `DownloadLog` is empty (the log is device-only, §4.4).

`Feeds`, one row per exported podcast. "Default" is what a fresh Android subscription writes for a setting the server never has (§4.4):

| Column | Value |
| --- | --- |
| `id` | as above |
| `title` | `metadata.title`; NULL without metadata |
| `custom_title`, `file_url`, `last_update`, `feed_identifier`, `sort_order` | NULL (Android falls back to the download URL for the feed identifier and makes one unconditional fetch) |
| `download_url` | `identity.refresh_url` (never with userinfo: credentials are in the secret) |
| `downloaded` (Android's last refresh attempt) | `refresh_status.last_attempt` when it is an integer; else the export's start time |
| `link`, `description`, `language`, `author`, `image_url`, `type` | the `metadata` members of the same names |
| `payment_link` | `metadata.funding` as Android's `FeedFunding.getPaymentLinksAsString`: each entry's `url`, U+001F, its `content`, the entries joined by U+001E, an absent or null member written as the text `null`; NULL when the list is empty or absent |
| `auto_download` | 1 (default: global) |
| `username`, `password` | the secret `credentials.secret_id` names, unsealed; NULL without a `credentials` record. A secret that does not unseal fails a database export (`credentials_unavailable`) |
| `include_filter`, `exclude_filter`, `minimal_duration_filter`, `hide`, `tags` | `''`, `''`, −1, `''`, `#root` (defaults) |
| `keep_updated` | 0 when `policy.keep_updated` is false, else 1 (also without a policy) |
| `is_paged`, `next_page_link` | 1 when `metadata.paged` is true, else 0; `metadata.next_page_url` |
| `last_update_failed` | 1 when `refresh_status.error` is not null, else 0 |
| `auto_delete_action`, `feed_playback_speed`, `feed_skip_silence`, `feed_volume_adaption`, `feed_skip_intro`, `feed_skip_ending`, `episode_notification` | 0, −1.0, 1, 0, 0, 0, 0 (defaults) |
| `state` | `subscribed` 0, `not_subscribed` 1, `archived` 2 |
| `new_episodes_action` | `policy.new_episodes_action`: `global` 0 (also without a policy), `inbox` 1, `nothing` 2, `queue` 3 |

An episode **has media** when, with a `metadata` record, `metadata.media` is an object whose `url` is a non-empty string; without a `metadata` record, when its `identity.occurrence.enclosure_url` is non-empty (then the media has that URL, size 0, no MIME type and no duration). A metadata record without media is no media: it never makes a media row by itself. Its media row's **address** is the media's URL; without media, the enclosure the episode was registered with (`identity.occurrence.enclosure_url`, the feed's own address, which Android also keeps on its media row when a later refresh drops the enclosure); NULL only when no enclosure is known. Its **date** is `metadata.pub_date` when it has a metadata record with an integer date, else its catalog item's publication date (the feed's date, or the first observation's time, §9.4), else `identity.occurrence.publication_time`, else **0**: an undated, uncatalogued placeholder exports 0, never the export time, so exporting twice never changes an episode's date. Its **duration** (R-duration) is `measured_duration.duration_ms` whenever that record exists, zero included, else the media's duration, else 0, clamped to Android's 32-bit range; this is §8.8's duration. Integer columns marked "clamped" take values beyond the signed 32-bit range as its bound.

`FeedItems`, one row per episode and one per statistics unit:

| Column | Episode row | Unit row |
| --- | --- | --- |
| `title` | `metadata.title`; without a metadata record `identity.occurrence.title` | the episode's |
| `pubDate` | the date above | the episode's |
| `read` | `play_state`: `new` −1, `played` 1, else (also without the record) 0 | 1 when the unit's `played` is true, else 0 |
| `link` | `metadata.link` | the episode's |
| `description`, `payment_link`, `image_url`, `podcastindex_chapter_url`, `social_interact_url` | `metadata.description` (in full), `payment_link`, `image_url`, `chapter_url`, `social_interact_url` | the episode's |
| `media` | NULL (a legacy column) | NULL |
| `feed` | its podcast's `Feeds.id` | the same |
| `has_simple_chapters` | 1 when `metadata.chapters` is a list, even empty, else 0 | 0 (the chapters are the episode row's) |
| `item_identifier` | `identity.occurrence.guid` (stored trimmed, §3.4); NULL when absent or empty | the episode's |
| `auto_download` | 1 | 0 |
| `podcastindex_transcript_url`, `podcastindex_transcript_type` | `metadata.transcript_url` and `transcript_type` when the URL is a non-empty string, else both NULL (Android keeps a transcript only with its URL) | the episode's |

A unit row carries its episode's metadata, address and date, so Android shows it as the episode's and an import that reads only the rows, which takes an episode's metadata from the first of its rows in publication-date order (§11.5), gets the episode's whichever row that is. What Android's rows cannot hold (which rows are one episode, the occurrence each episode was registered with, a date or media its metadata does not have, a measured duration beside the media's) is in the export table.

`FeedMedia` (R-media): an episode has a media row when it has media **or** retained listening state: `position.position` > 0, `played_time.played_ms` > 0, `last_played.time` > 0, a `history` record with a time, a `measured_duration` record (any value) or a `statistics_units` record with at least one unit. Play state, favourite and queue membership need none (they are in `FeedItems`, `Favorites` and `Queue`). A row without media has no MIME type and size 0, and the registered enclosure as its address when the episode has one, else none: the row Android itself held, which it imports back (§11.5 takes its state). Every unit has a media row.

| Column | Episode | Unit |
| --- | --- | --- |
| `duration` | R-duration | the unit's `duration_ms`, clamped |
| `file_url` | NULL | NULL |
| `download_url` | the address above | the episode's |
| `mime_type` | the media's MIME type; NULL without media | the episode's |
| `downloaded`, `has_embedded_picture` | 0 (no file of the server's is on the Android device) | 0 |
| `position` | `position.position`, clamped | the unit's `position`, clamped |
| `filesize` | the media's size (a decimal string, §9.4; another value counts as 0); 0 without media | the episode's |
| `playback_completion_date` | `history.time`, else 0 | the unit's `history`, else 0 |
| `feeditem` | the episode's item ID | the unit's item ID |
| `played_duration` | `played_time.played_ms`, clamped | the unit's `played_ms`, clamped |
| `last_played_time` | `last_played.time`, else 0 | the unit's `last_played`, else 0 |

A `statistics_units` record is `{generation_id, units: [{id, played_ms, last_played, history, duration_ms, played, position}]}` (§11.5). An export in which a unit was last played later than its episode is refused (`unit_after_episode`): that file would make the unit the state row on a re-import. The fold never produces one (units come only from an import whose state row was played last, and later listening only raises the episode's time), so this is a guard; it logs the episode ID, never a value.

- **Queue**: the read API's queue (§12): every exported episode whose `queue_membership.in_queue` is true and whose `queue_position.key` is a valid key, in (key, episode ID) order; rows `(id, feeditem, feed)`.
- **Favorites**: every exported episode whose `favorite.on` is true, by (`Feeds.id`, item ID). Units are never favourites.
- **SimpleChapters**: `metadata.chapters` in list order: `title`, `start` (a decimal string in the record, as an integer), `feeditem`, `link`, `image_url`.
- Not in the file, as on Android: the account's queue and discovery policies (Android keeps them in its preferences, not its database), downloads, the download log and every other device-only setting, which take the defaults above; custom titles take the feed's title; local folders are absent.
- The statistics Android computes from the file (`played_duration`, `last_played_time`, `playback_completion_date`, `duration`, `read`, `position`) are exactly the record values §8.8 uses, so Android's statistics and counters equal the read API's, except values beyond 32 bits, which the file clamps.

**The export table** `ntp_export` holds what a server re-import needs beyond Android's rows; Android 3.12.1 keeps a table it does not know and ignores it (its database import copies the file whole, `DatabaseExporter.importBackup`, and no query reads it). Its DDL, after the 3.12.1 DDL:

```
CREATE TABLE ntp_export (id INTEGER PRIMARY KEY,role TEXT NOT NULL,version INTEGER,episode INTEGER,feed INTEGER,feed_url TEXT,pub_date INTEGER,media_id INTEGER,download_url TEXT,filesize INTEGER,mime_type TEXT,duration INTEGER,e0 INTEGER,k TEXT,v TEXT,guid TEXT,enclosure_url TEXT,title TEXT,publication_time INTEGER,never_dated INTEGER,media INTEGER,media_duration INTEGER,measured_duration INTEGER)
```

Row `id` 0 is the header: `role` `format`, `version` 1, every other column NULL. Then one row per `FeedItems` row, with its ID, in ID order; columns a row does not use are NULL:

| Column | Episode row | Unit row |
| --- | --- | --- |
| `role`, `episode` | `episode`, NULL | `unit`, the `FeedItems.id` of its episode's row |
| `feed`, `feed_url`, `pub_date` | the row's `FeedItems.feed`, that `Feeds` row's `download_url` and the row's `pubDate` | the same |
| `media_id`, `download_url`, `filesize`, `mime_type`, `duration` | its `FeedMedia` row's `id` and those columns; all NULL without one | the same |
| `e0` | 1 when the episode's ID is a persisted `e0:` ID, else 0 (derived from `k` and `v`, §3.3) | NULL |
| `k`, `v`, `guid`, `enclosure_url`, `title`, `publication_time` | `identity.occurrence`'s members (NULL when absent) | NULL |
| `never_dated` | 1 when the row's date is its catalog item's because its metadata has none (the roles sidecar's mark, below), else 0 | NULL |
| `media` | 1 when the episode has media (above), so its media row holds it; else 0 | NULL |
| `media_duration` | the media's duration (`metadata.media.duration`, unclamped; NULL without media or without a duration) | NULL |
| `measured_duration` | `measured_duration.duration_ms` whenever that record exists, zero included (a value that is not an integer as 0), unclamped; else NULL | NULL |

An import applies the table (§11.5) only when it verifies, which every export does until the file is changed: the header and every column are present and `version` is 1 (another version is `unsupported_version`); the header's other columns are NULL and so is every other row's `version`; no `id` appears twice; every row's role is `episode` or `unit`, a unit's `episode` names an episode row of the same feed, a unit row has a `media_id` and its episode columns are NULL, an episode row's `e0`, `never_dated` and `media` are 0 or 1, its `k` is an episode kind or `none` and `v` a text (with `e0` 0, a kind and a non-empty `v`), every value of the storage class its column declares, `media_duration` NULL when `media` is 0, and no two episodes of one podcast derive one ID (else `invalid`); and the table describes the rows (else `rows_changed`): its rows are exactly the file's `FeedItems` rows and its `media_id`s exactly the file's `FeedMedia` rows; each row's feed, its feed's `download_url`, its date and its media row (each item's lowest-ID one, as the import reads it) equal the table's, NULL equal to NULL; each row's `item_identifier` is its episode's `guid` (NULL when absent or empty); and each episode row with a media row holds what the mapping writes from its values: `duration` R-duration of `measured_duration` and `media_duration`, clamped; with `media` 1 a non-empty address; with `media` 0 the registered enclosure (NULL without one), size 0 and no MIME type; and the rows' state is still what the table's episodes rest on: each episode row is its episode's state row as §11.5 picks it among the episode row and its units (the greatest `last_played_time`, NULL as 0, then the highest ID; the export gives an episode's row a higher ID than its units'), and no unit row has chapters (`has_simple_chapters` 0 and no `SimpleChapters` row). A refresh, a download or a deletion on Android changes these rows, so a table Android kept in a later backup of its own is ignored, and the import reads that backup as Android's. Listening on Android changes only state columns, which the import reads from the rows in either case, except that a unit row Android plays after its episode's row becomes the state row: then the table is ignored too, and the import's ordinary rules keep each row's duration in Android's statistics. Every other column the import reads from the rows (play state, position, played and last-played time, history, favourites, the queue, an episode row's metadata and chapters) it reads the same way whether or not it applies the table.

**OPML** is the phone's document:

```
<?xml version="1.0" encoding="UTF-8" standalone="no"?>
<opml version="2.0">
  <head>
    <title>NotTennaPod Subscriptions</title>
    <dateCreated>28 Nov 26 20:30:00 +0000</dateCreated>
  </head>
  <body>
    <outline text="Title" title="Title" type="rss" xmlUrl="https://example.com/feed.xml" htmlUrl="https://example.com/" />
  </body>
</opml>
```

- Lines end with a line feed, with no line break after `</opml>`; a library without subscribed podcasts writes `  <body />`. `dateCreated` is Android's `dd MMM yy HH:mm:ss Z` (English month abbreviations, the offset as `+hhmm` or `-hhmm`) at the export's start in the request's offset.
- Subscribed podcasts only, ordered by `metadata.title` as SQLite's `NOCASE` compares it (ASCII letters folded, then UTF-8 bytes; a NULL title, also without metadata, first), then `Feeds.id`, as Android's `ORDER BY title COLLATE NOCASE`.
- Each outline: `text` and `title` the title, or the feed address when the title is NULL or empty (Android's `getHumanReadableIdentifier`: Android never has a subscribed feed without a title, a server library does); `type` only when `metadata.type` is not null; `xmlUrl` the `refresh_url`; `htmlUrl` only when `metadata.link` is not null.
- Attribute values escape `&` `<` `>` `"` as `&amp;` `&lt;` `&gt;` `&quot;` and tab, line feed and carriage return as `&#9;` `&#10;` `&#13;`; any other character XML 1.0 cannot carry fails the export (`invalid_xml_character`).
- With Android the match is semantic: Android's serializer writes its declaration with single quotes (`<?xml version='1.0' encoding='UTF-8' standalone='no' ?>`) and may quote an attribute holding `"` with apostrophes; both read the same. Between the server and the phone it is byte for byte.

**Known limitations.**
- An episode its feed never dated is exported by each exporter with the date it first saw the episode: the server with its catalog item's first-observation time, the phone with the date it projected. The two exports may differ in that one field for those rows. Each exporter's roles sidecar marks them `never_dated` (the server every episode whose date is its catalog item's because its metadata has no date; a unit takes its episode's mark), and the tests comparing the two exporters ignore exactly the marked rows' dates (`never-dated`, [CONTRACT.md](CONTRACT.md#the-roles-sidecar)). An undated listening placeholder outside the catalog is 0 in both.
- What the server never knows takes Android's defaults: per-device and per-podcast settings, downloads (every episode "not downloaded") and the "stopped from downloading automatically" flag (1).
- A server round trip of an Android file (import, then export) loses nothing the import kept, but it is not the identical file: IDs are dense, an episode made of several rows takes its first row's metadata (§11.5), and a measured duration of 0 is not imported.
- An export imported again (its export table applied) gives back every episode as its own episode, with its registered occurrence, metadata (its address, date and media's duration included), measured duration (zero included), state, units, favourite and queue place, and exports as the same file, except for what changes nothing a person sees: IDs, generations and queue keys are new (the import applies one podcast at a time, so where the catalog's order interleaved podcasts' episodes, the second export numbers each podcast's episodes together, and episodes of different podcasts with equal dates may then tie in the other order in Android's lists); a listening placeholder gains a metadata record and a catalog item from its row; values beyond 32 bits come back clamped; what the file does not carry (a transcript type without its URL, a media object without an address, a size that is not a decimal number, refresh state and so `Feeds.downloaded` and `last_update_failed`) and what the import leaves out (§11.5: an unused preview).
- A file whose table no longer verifies (Android changed its rows) or lost it is imported by §11.5's rules alone, as any Android backup: a disputed GUID's later release whose rows hold the first release's address becomes one episode with it, an episode's metadata is its first row's by date (with a unit's duration when that row is a unit's) and a measured zero is not kept.

---

## 12. The read API

The web client keeps no replica: it reads server-computed views and writes facts like any client. Every read endpoint takes a web session bound to its installation, except `GET /v1/diagnostics`, which takes any web session (§5.7); device tokens are refused. Every view response (all of the endpoints below but `frontier`, `preview` and `diagnostics`) carries `head`: `{cursor, log_id, epoch, seq}`, where `cursor` is the view's digest-bearing cursor (§3.7), which a push names, and the other members are its parts. Responses carry no frontier. A fact the browser writes depends on the `provenance` of the records it acts on (§4) and on its author's previous fact (§15.2); a cut depends on the whole frontier at the head of the view it was taken on, read with `GET /v1/read/frontier?cursor=<the view's cursor>`, so its cuts and "observed" lists are exact.

| Endpoint | View |
| --- | --- |
| `GET /v1/read/summary` | navigation counters (queue, Inbox), account policies, the account's installations, import status, and optional `latest_listening: {episode_id, last_played}` (§8.7, milliseconds), omitted without a positive listening time |
| `GET /v1/read/subscriptions` | subscribed and archived podcasts in Android's order, with counters and `refresh_status` |
| `GET /v1/read/podcasts/{id}` | a podcast's records (credentials shown only as set, with the username) and its statistics card |
| `GET /v1/read/podcasts/{id}/episodes?filter=&sort=` | its episodes with Android's feed filters and sort orders |
| `GET /v1/read/episodes?filter=&sort=` | Android's Episodes screen |
| `GET /v1/read/episodes/{id}` | one episode: metadata (raw show notes), every state record, its podcast |
| `GET /v1/read/queue`, `/inbox`, `/favorites`, `/history` | those lists, in Android's order |
| `GET /v1/read/statistics?from=&to=&include_marked=` | per podcast and per month (§8.8) |
| `GET /v1/read/home?seed=&inbox_sort=&include_marked=` | Android Home's sections (continue listening, new, a seeded random sample, classics) |
| `GET /v1/read/frontier?cursor=` | `{cursor, frontier}`: the sorted causal-node IDs at that cursor's head, for a cut; a cursor of another lineage or epoch, or ahead of the account's head, is `410 view_expired` |
| `POST /v1/read/preview` | feed discovery and a preview of a podcast by URL (§9.8); bounded per account. The preview lists at most 500 of the feed's items, with `item_count` the feed's whole count. `podcast_id` names the account's podcast at the address; when that podcast is removed, `observed` (`{podcast_id, generation_id, state: "removed"}`, its subscription record) is the observation an explicit re-subscribe sends to open a fresh generation (§7.2) |
| `GET /v1/diagnostics` | the account's devices, recent rejections, recoveries, imports and refresh errors (an administrator may name another account); credentials and userinfo redacted; URLs cut to `scheme://host[:port]/…` |

- Filters, sort orders and Home sections follow the reference release exactly. Views read published records only.
- A list view is fixed at one head on its first request and paged with a token bound to that view and its query; a token may name any offset of the view. A view expires (`410 view_expired`) after 10 minutes idle, when its account has more than 64 views (the least recently read first), at once when the account's log lineage or library generation changes (a restore, an import's publication, a rebuild), once its version of the account's library is no longer kept (the server keeps the newest version, the one before it, and the versions of the two most recently read other views read in the last 10 minutes, so a list held open survives the commits a playing phone makes; reading a view's page renews its lease, so a client that holds a view open, such as a selection, reads it at least once within every 10 minutes, and about once a minute keeps it ahead of other windows' views), or when the server drops the account's library after finding it wrong, or no longer holds the account's library: every page is checked against the account's current lineage and generation, and a page made while they changed is not served. The client then loads the list again. A screen's view includes the counters it shows, so one screen is one head. A client applies a response only if its head is at or after the one the screen shows.
- A list answers `{head, view, total, items, next_page_token}`: `total` rows in the view, `items` the page, `view` the list's own fields, `next_page_token` `null` on the last page. `limit` is 1 to 500 rows (default 100); `page_token` reads the view's next page (or any page a token names) with the same query.
- A list's first request may name a window instead of the first page (the episode lists, the podcasts' lists and the queue): `anchor` (an episode ID), `anchor_index` (an index, used when the anchor is no longer a stored episode) and `before` (0 to 200 rows before the anchor). The window starts `before` rows ahead of the place the anchor has in the list (where it would be, if the list does not show it), or ahead of `anchor_index` clamped to the list's length when the anchor has no place: an episode no longer stored, or, in the queue, one not queued. Its response adds `offset` (the index of its first item), `prev_page_token` (the page before it, `null` at the start) and `start_page_token`.
- Home's Surprise: for each subscribed podcast, the eligible episode (new or unplayed, with media, published in the last 712 days, never played or played in the last hour) with the highest score (u − v) mod 2⁶⁴, where u is SplitMix64 of the episode ID's FNV-1a hash and v is SplitMix64 of the seed, ties to the lowest catalog rank; then the first 8 of those by (u₂ − v₂) mod 2⁶⁴ descending, u₂ hashing "surprise order", a 0xff byte and the ID the same way and v₂ = SplitMix64(seed XOR 0x5eed5eed5eed5eed). A seed always gives the same sample of a library; another seed reshuffles it.
- Every read re-checks the caller inside its read transaction.

**Serving the app.** `/` and the app's static paths serve the embedded build of NotTennaPod-Web (`Cache-Control: no-cache` for `index.html`, immutable caching for hashed assets; text files of at least 1 KiB gzip-compressed as JSON responses are); an unknown app path serves `index.html`; unknown `/v1/` paths are JSON 404. Headers: `Content-Security-Policy: default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' https: data:; media-src 'self' https: blob:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'`, `Referrer-Policy: no-referrer`, `X-Content-Type-Options: nosniff`.

**Web client rules** (also §15.6): one transport installation per browser profile and one author per tab load; `install_seq` and `author_seq` allocated inside the IndexedDB transaction that appends the pending-write journal entry; an action is done only once its journal entry is committed, and retired only when a view of the same lineage at or past its receipt's commit has been shown; player ownership by a fenced lease in IndexedDB (renewed every 2 s, lapsing after 10 s), while every tab's saves are journaled and exported whatever the lease; before a cut, every unexported save of the account's journal is exported and the cut depends on them; show notes sanitized with an allowlist (DOMPurify: text formatting, `https`/`mailto` links, `https` images; no scripts, styles, forms, frames, SVG or MathML, same-origin or credential URLs); a completion threshold of 30 s.

---

## 13. The media relay

The browser plays an episode directly when its enclosure is `https:`, its podcast has no credentials and the browser decodes its format. Otherwise, and after a direct-playback error, it plays through the server's **relay**: account- and episode-scoped, never an arbitrary-URL proxy. Phones always fetch directly.

| Endpoint | Purpose |
| --- | --- |
| `GET /v1/media/types` | the capability strings the player asks `canPlayType` about, and the output profiles |
| `POST /v1/media/{episode_id}/play` | the descriptor: `{capabilities, start_ms, direct_failed?, force?}` → `{mode, url, token, type, profile, offset_ms, duration_ms, seekable, representation, reason, message, error}`. `capabilities` maps each MIME type the player asked about to its `canPlayType` answer (`""`, `"maybe"` or `"probably"`; at most 128); `start_ms` is ≥ 0; `force` is absent or `"compat"` |
| `GET`, `HEAD /v1/media/s/{token}` | the media (the session cookie authenticates it); a compatibility token takes `?start_ms=` |
| `GET /v1/media/s/{token}/status` | the out-of-band outcome: `{state: streaming \| complete \| failed, stream_id, error}` |
| `GET /v1/media/{episode_id}/image`, `/chapters`, `/transcript`; `GET /v1/media/podcasts/{id}/image` | artwork, chapters and transcripts under the same discipline |
| `GET /v1/admin/media`, `POST /v1/admin/media/verify` | the conversion check (administrators) |

- **Selection**: `direct` when the browser plays the source type, the URL is `https:`, the podcast has no credentials, neither `direct_failed` nor `force` is set, and direct playback of the source has not failed for the account in the last 24 hours; else, without `force`, `relay` when the browser plays the type; else `compat` (a remux or transcode); else `unsupported` (`no_ffmpeg`, `unknown_format`, `no_profile`, `too_large`, with `reason` and `message`). `force: "compat"` skips both direct playback and the relay (a seek beyond what a non-seekable relay buffered). A direct candidate whose declared type (the enclosure's type, else its extension's) the browser plays is answered `direct` at once, without fetching anything. Otherwise the server pins the representation, and the source type is the probe's (`ffprobe` on the first bytes), else the response's `Content-Type`, else the declared type; with none, the browser's answer is not asked and the type is given as `audio/mpeg`.
- **Failures**: a publisher's or the network's failure while the representation is pinned is still `200`, with `{mode: "failed", error: {error, label, message, code?, retry_after?}}` (`error` is one of the error codes below, `label` Android's download-error label, `message` its wording, `code` the publisher's HTTP status for the `http_status` label, `retry_after` in seconds); only a busy server is an HTTP error (`server_busy`). A `direct_failed` request is remembered for the account's source for 24 hours (in memory, at most 1,000 sources); the web client remembers the episodes whose direct playback failed for as long, and asks for them with `direct_failed`, so a server restart does not make it try them again.
- **Scope**: the episode must be in a subscribed, archived or kept podcast of the account; anything else is `404 not_found`, as an unknown episode. The enclosure is the canonical `metadata.media.url`, else the first occurrence's enclosure.
- **Fetching** follows §9.3: destination rules on every hop, its redirect rules, credentials only to approved origins, never the NotTennaPod cookie or token, and its 16 KiB URL bound, the enclosure's URL and every redirect's included. The bound is a compatibility decision: a publisher's media URL longer than 16 KiB (a long signed URL) is not relayed; it fails as `I/O`, or as the redirect's `http status`. Direct playback, which the browser fetches, is not affected.
- **Ranges are exact and never mixed**: a strong representation (strong `ETag`) from a host with ranges gets exact `206`, `416` and `HEAD`; a representation is bound to the resource its redirects lead to (without volatile signature, expiry and tracking parameters); a change of representation answers `412 media_changed`, never spliced bytes; weak or range-less representations are served one whole upstream response per request with `Accept-Ranges: none`. A representation that needs backward access (no index within the probe budget on a range-less host, a content coding, an unknown length) is spooled to a private file (at most 1 GiB, 2 per server) and served with real ranges.
- **Compatibility** (`compat`): ffmpeg and ffprobe (6 or later, with `aac` and `libopus`) are an optional runtime dependency. A conversion is a stream from a requested media time; the player maps displayed position = `offset_ms` + element time, so positions, saves and contributions stay on the original timeline. ffmpeg reads only from the server's own loopback reader (a per-conversion capability path, never on a command line), never a publisher URL. Profiles: `aac`, `mp3`, `mp4-aac`, `webm-opus`. A run is complete only when ffmpeg exits cleanly with no decode error and reaches the original duration within 2 s.
- **Responses** are only `audio/*` or `video/*` (images `image/*`, never SVG; chapters JSON; transcripts JSON or text), with `X-Content-Type-Options: nosniff`, `Content-Disposition: inline`, `Content-Security-Policy: sandbox; default-src 'none'`, `Cross-Origin-Resource-Policy: same-origin`, and only safe upstream headers.
- **Limits**: 4 streams per account (`429 server_busy`); 2 conversions per server (`503 server_busy`); an account's new conversion replaces its previous one; first byte within 30 s; streaming stops when the browser disconnects. Artwork is at most 10 MiB, chapters and transcripts 5 MiB.
- **Media tokens** are held in memory and bound to the account, the session that asked, the episode, its source and the pinned representation: another session's token is unknown. A token ends after 12 idle hours, when the account holds more than 32 (the least recently used goes), and at a server restart; the player then asks for a new descriptor.
- **Errors** say whose fault they are: `media_unauthorized`, `media_not_found`, `media_refused`, `media_unavailable`, `media_changed`, `server_busy`, each with Android's download-error wording; the status call (which waits up to 2 s for a finishing stream) reports them to the player.

---

## 14. Service operation

- **Storage**: one SQLite database (`nottennapod.db`, WAL, `synchronous=FULL`, `fullfsync`, `foreign_keys`, `trusted_schema=OFF`) per data directory, created 0600; one writer connection (`BEGIN IMMEDIATE`) and a reader pool; an exclusive lock (`server.lock`) so only one process uses a data directory. Every start syncs the data directory and its ancestors. Migrations are numbered, checksummed and applied at start in one transaction; a failure leaves the previous schema and the server refuses to start; a database newer than the binary is refused. Every account-owned table keys on `account_id` with composite foreign keys, so the database refuses cross-account references. Logical text is never truncated; long values are indexed by hash. Operation, session, proposal and import IDs are indexed permanently.
- **Write-ahead log**: SQLite reuses the log once a checkpoint has copied it into the database; whenever it restarts, the file is cut back to 64 MiB (`journal_size_limit`). After an import's publication, a rebuild and a backup's copy, a passive checkpoint on a connection of its own copies what it can of the log into the database. It runs only once the account is no longer busy, so a push meanwhile is never answered `server_busy` because of it; it never takes the writer's lock and never waits for a reader or another checkpoint, so it competes with pushes only for disk I/O; a failure only logs. The peak is not capped: the log still grows to the largest transaction (an import's publication writes about the whole library) or to everything written while a long read (a backup, a phone's snapshot) is open, and is cut back at the first write after the log is all in the database and no read still uses it.
- **Shutdown** at any instant never corrupts data: anything not committed was not acknowledged and is resent.
- **Time**: the server clock is used only for normalization and scheduling. Schedulers check what is due against the wall clock every minute, so work missed during sleep runs soon after waking, spread with jitter; persisted deadlines further ahead than one interval (a quiet podcast's own, §9.6) plus jitter are recomputed after a clock jump.
- **Listening**: plain HTTP only on loopback or a verified Tailscale address (`--allow-insecure-listen` otherwise); HTTPS with `--tls-cert`/`--tls-key` (reloaded on `SIGHUP`; the key must be private to the server's user); the documented default is loopback behind `tailscale serve` with `--public-url`. Host names as §5.6.
- **Files at rest** belong to the server's user, are private (0700/0600, ACL entries removed), are real files and folders on a trusted path, and are never followed through planted symlinks or hard links. The server logs to its standard error, which the container image's console (`docker logs`) shows; the log never holds credentials. The console counts as the terminal: the server prints the setup code there at each start until setup completes.
- **The service page** (`GET /v1/admin/service`, an administrator's web session) shows the version, uptime, data directory, database size and schema version, the last and next backup and whether the keys were exported (`keys_exported_at`; until then the warning `keys_not_exported`, and the web client offers Save recovery key), the copies never deleted automatically, also with daily backups off (`manual_backups` and `pre_restore`, each `{count, bytes}`: on-demand backups in the backup folder, and the databases restores kept in the data folder with their log files; `backups.used_bytes` is the daily ones), the refresh scheduler, the listen address and HTTPS, and the operating instructions. Everything shown is sanitized. The web client takes an on-demand backup from it ("Back up now").
- **The read model** builds each account's library once and shares it between requests: after a commit, the next read applies only what changed. The libraries of the accounts with an installation seen in the last 30 days are built in the background after a start, after those accounts' queue replays (§7.6), and an account's library, with its list views, is dropped after 10 minutes without reads or to make room: at most 8 accounts hold a library at once, counting an account whose library was dropped while one of its responses is still being made (a read of a ninth account waits for one to end). Memory: an account holds one library in steady state (about 180 MB for 100 podcasts and 50,000 episodes, about 360 MB at 100,000), its later versions sharing what did not change. What it holds beyond that depends on how much changed between the versions it keeps. After small changes (playback, a few episodes) its worst state (two leased lists, two responses being made on older versions, the version before the published one, and a verified build whose comparison is a full build) measured about 2 libraries. After broad changes (a whole library marked played, then back) versions share little: two leased lists alone hold about 4 libraries, and the worst state about 8, its structural bound (the published, previous and two leased versions, two responses' versions, a build and its comparison). For one power user's account of 50,000 episodes that is about 180 MB steady, about 360 MB at a peak after small changes, about 720 MB with two lists held across broad changes, and at most about 1.4 GB. A household's worst case is that times the accounts holding a library (at most 8): eight such accounts at once, at most about 11.5 GB. The first change applied to each account's library after a start is checked against a full build; `POST /v1/admin/read-model/verify {}` (an administrator's web session) checks every library held now the same way and answers `{accounts: {<account_id>: "ok" | "mismatch"}}`. A library found wrong is dropped and built again in full; its list views expire, and its next changes are each checked again. A read that finds no library to serve after several attempts (the account's library dropped or failing again and again), or that is not admitted in time (an account's reads made at once are limited, which bounds the memory they hold), answers `503 server_busy`.
- **Witness**: `make acceptance-witness DATA=<dir>` checks a copy of a stopped server's data directory (integrity, archive and sealed values authenticated with its own keys, every account's digest chain and the rebuild invariant) without writing to it.
- **Protocol 2**: at its first start on an earlier schema the server writes the pre-migration backup before any migration (§17.1); the daily job runs the backup, the base advance and compaction, in that order (§17.4, §17.13); long work runs as jobs and received requests run to their end (§17.20); the service page adds the history, compaction, recovery-floor and recovery lines of OPERATIONS; the witness checks the refold and base invariants (§17.17).

Operating instructions are in `docs/OPERATIONS.md`.

---

## 15. Client obligations

### 15.1 Contract

- Pass every case in `contract/vectors/`, including the rule vectors for the projections the client computes locally.
- Integer milliseconds for every time; canonical JSON for hashes; strict base64url.

### 15.2 Recording

- Every change and its outbox fact are one local transaction, through one place in the data layer that emits facts; changes applied from received records go through a path that emits nothing.
- **Every fact depends on its author's previous fact**, so the known frontier stays about one fact per author.
- Effects that depend on device settings are resolved on the device and sent explicitly (§7.1). Undo is a compensating fact with explicit prior values.
- **No credentials in any string**: strip userinfo from every URL and text value before creating a fact; credentials travel only as secrets (§5.8) with `approved_origins` (the feed URL's origin, any origin a discovery reported for a `401`, and those the person approves).
- Every episode reference is a full `EpisodeRef` with occurrence evidence. A subscribe carries `observed` unless the podcast is unknown to the device.
- Cuts export unexported saves first and depend on the whole known frontier; a cut made while a snapshot stages observes the live base plus the overlay. A history restore depends on the removal it undoes.
- `invalid_request` and `dependency_missing` never drop a fact; facts too large for one request are framed.
- Local-folder podcasts never produce facts. A preview produces facts only once registered; a subscription made while the server is unreachable is a durable pending request that completes when the server is reachable, the podcast behaving as a preview meanwhile; registration waits never block unrelated facts or local preview playback, and dependent facts are materialized once the resolution is known, each with the time the person acted and depending on the resolution. A waiting fact recorded in the same action as facts that are not waiting (one queue command naming episodes of both) also depends on all of them, so the action replays as the device executed it.

### 15.3 Playback

- Sessions, claims, checkpoints, ends, finalizations and leaves as §8; save identities on every export; the restart export; claims owed durably; the pending transition stored with the current-episode preference.
- Never seek, pause or replace the playing episode because of sync; adopt remote positions only as §8.6.

### 15.4 Accounts, libraries and copies

- Server mode uses a separate local library per account; switching never touches either library. A phone has one server account: signing in to another account or lineage keeps the earlier server library inactive with its unsent operations until the person removes it. Each library has its own installation ID, outbox and cursor.
- **First attachment** stages a new library from an `attach` snapshot without touching the current one, adopts the account's library whatever it holds (never uploading its own), states that plainly, links verified downloaded files from any retained library (reference-counted, with player pins), and activates only when nothing is playing from the current library.
- Disconnecting returns to the standalone library and keeps the server library and its outbox; reconnecting the same account resumes it. "Export database" in server mode exports the active server library.
- Keep the instance nonce out of backups; run local copy detection at launch (§6.10); handle transport conflicts; persist framing transaction IDs; register a new transport installation before its first push.
- After a restore: `401` means "Sign in again" (keep everything); `lineage_mismatch` runs recovery (§6.11); a later commit carrying a fact you hold with a different receipt replaces yours; keep every decision with its MAC (they are recovery evidence).
- **Protocol 2:** key server libraries by `(account_id, log_id)`; keep evidence and prune as §17.18; the obligations of §17.21.

### 15.5 Receiving and displaying

- Stage pulls and snapshots, verify them, fetch referenced secrets, and switch atomically (§6.8); keep placeholders; apply merges and mappings without interrupting playback.
- Derive episode IDs with `identity_rules`; keep distinct observed occurrences of a reused GUID locally; never merge or split identities.
- Parse with the reference release's rules and pass the shared feed vectors; send observations and proposals as §9.4–§9.5; file locally at once and converge on the admission; run auto-download and notifications from the ledger (§9.9).
- Remote unsubscriptions delete the podcast's episode state and downloaded files after the current playback of that podcast ends; nothing else is deleted because of received records.
- Show the last full synchronization in Synchronization settings. A full exchange reached and applied the head with nothing unsent. Allow 15 minutes for changes in flight. A stop requiring action is shown and announced at once. After an actual failure or wait, warn once when both a day has passed since the last full synchronization and 15 minutes have passed since that first failure. Without a full sync, count a day from the first failure. Sleep alone is no failure. Keep a bounded, shareable local sync log without passwords or tokens.
- Sync work runs in bounded chunks at low priority and never starves audio or the interface.

### 15.6 Web client

- Online only: if the server is unreachable it says so and does nothing else.
- Every change is a fact pushed through the durable IndexedDB journal; a browser close before acknowledgement never reports success; a reload loses nothing and pushes the journal first.
- Facts depend on the provenance of the records they act on, and cuts on the frontier at their view's head (§12); `X-NotTennaPod-Account` on every request; responses applied only if their account and head still match.
- After a restore, entries holding an old-lineage receipt are uploaded with it, others pushed under the successor; an entry waiting on a dependency the browser lacks waits with an explanation and is never dropped.
- The rules of §12 for tabs, the lease, cuts and show notes.
- **Export** (§11.7): before its `POST /v1/export` the web client establishes a barrier. It flushes the playing tab's save and every unexported save of the account's journal, reads its installation's highest journaled slot (`mark`), pushes at once, and waits until the installation's contiguous acknowledged prefix reaches `mark`, reading the durable journal (woken by a notification sent after an acknowledgement or a stored part commits, by an installation change seen in another tab, and every 5 seconds). A refused action counts once the server answered it. It fails at once, sending no `POST`, when, while the prefix is below `mark`, the installation is no longer the one read (a changed `install_id`, a pending successor) or is paused, an entry up to `mark` waits on a dependency, a push of this tab begun after the read was unsendable or refused as invalid, or the session ended or the account changed; and it fails when 2 minutes pass without progress (the prefix advancing, or a framed part newly stored for a slot up to `mark`), except that this tab's push attempt in flight at that moment may run to its own deadline. Later saves never extend the barrier. On `409 export_busy` the client waits until the named job is no longer building and asks again, without a new barrier. It shows Android's "Please wait…" while it waits, downloads the ready file through the browser, and shows "Export error" with the job's `message` on a failure.

### 15.7 Light phones

A phone app that is built into another podcast app may keep that app's own records and work from the state the server computes, instead of replaying the log. Android does. It speaks protocol 2 only, and every obligation of this document holds for it, except that:

- **Recording** (§15.2): the change and a durable entry of what the person did are one local transaction. The facts are made from those entries later, in their order, with the time the person acted and what the phone had shown by then. A fact's ID is fixed with its entry, so making it again gives the same fact ID.
- **Refreshing** (§9.1): while the server answers, its fetches are enough. A pull-to-refresh asks it to refresh (§9.6), and a scheduled refresh only pulls. The phone reads the feeds itself when the server doesn't answer within seconds or reports an error for them, and always for what the server doesn't know.
- **Observations and proposals** (§9.4, §9.5, §15.5): it sends none. What it finds and files by itself is provisional and only on this phone until the server speaks of the episode; then the server's filing holds, except where the person has already acted.
- **Unsent changes** hide the server's value of the same field until a commit that includes them is shown, instead of being folded over it.
- **What it keeps** (§17.18, §17.21): the evidence since the recovery floor, but neither cut answers nor the record keys of commits. It never computes coverage and takes the server's state as it is.
- **After a restore or a long absence** (§17.14, §17.9): it gives back what the server lacks and then takes a whole `state` snapshot, of which it applies only the differences. It names no fork chain and asks for no inventory preview.

---

## 16. Acceptance scenarios

Every implementation must pass these end-to-end scenarios; each checks something a person would notice. Shared conformance data (identity, parser, statistics and rule vectors) is in `contract/vectors/`.

| # | Scenario |
| --- | --- |
| 1 | With the server stopped for three days, a phone plays, streams, refreshes, files, auto-downloads, marks, reorders and favorites; after it returns every device converges and nothing is lost |
| 1a | Two weeks offline, two phones each offline at times (refresh, discover, listen, mark, favorite, reset a position, queue edits, a statistics reset; one episode started on P, played further on C, resumed on P): after both reconnect in either order and are paused, every device shows one state: P's position, the queue in the replay's order, each new episode filed once, downloads and notifications once per eligible phone, statistics equal to the listening less the reset |
| 2 | The server restarts mid-push; the phone retries; nothing is applied twice or lost |
| 3 | A phone launched with the server unreachable and its sign-in expired opens at once and everything local works |
| 4 | A subscription made during an outage completes when the server returns; its preview listening carries over |
| 4a | A phone subscribes during an outage, listens to an episode and queues it; meanwhile another device subscribes to the same feed, resets that episode and removes it from the queue. Once both have exchanged, every device shows the reset position and the episode out of the queue; when the phone's actions were the later ones, the phone's stand |
| 5 | Two phones offline listen to one episode; once both reconnect and are paused, the position is the one where play was pressed last; statistics count both |
| 5a | A starts Monday and pauses; B plays Tuesday to 60%; A resumes Wednesday to 30%: every device resumes at 30%; statistics count one session each |
| 6 | A browser tab left on an old session keeps sending checkpoints; the phone's newer listening is never rewound |
| 6a | A browser's answer that renewed its session or registered its successor arrives late, after a newer session cookie (a handoff, another tab's repeated registration, signing out and in) or after signing out (also when a successor's first use overlaps the sign-out): the browser is signed in with the newer session, or stays signed out. Copied browser profiles are excluded (§5.4) |
| 7 | An episode paused 10 s from the end on A is replayed from the start on B; A then starts another episode; it is not marked played |
| 8 | A removes an episode from the queue while offline B moves it: it is out |
| 8a | A pauses at minute 10; B continues to 30; A adopts 30 and resumes to 45: every device resumes at 45; statistics count 10→30 on B and 30→45 on A only |
| 8b | B takes over from A's paused session before A's lazy finalization in the deterministic order, without observing it, in both delivery orders: unplayed at B's position and queued |
| 8c | Two offline phones each reset statistics after listening: neither's listening before its own reset counts |
| 8d | Start, rewind before the session's start, switch: the same played time as Android |
| 9 | A clears the queue while offline B adds an episode: B's episode remains |
| 9a | Adds, moves and sorts on two phones that cannot see each other give, in every arrival order and request split, the order one device would have made: X back Monday and Y back Tuesday give …, X, Y (front: Y, X, …); an add of an already queued episode is ignored |
| 10 | A unsubscribes while offline B listens to one of its episodes: the podcast is gone everywhere; B's listening is recorded, not applied |
| 11 | "Remove all from Inbox" on A does not dismiss an episode filed concurrently by B |
| 12 | A favorite added on A and removed on offline B converge to the later action |
| 13 | Undo of a mark played restores the previous state and position everywhere |
| 14 | Two phones and the server discover one new episode while disconnected: filed once, as the first admission says; explicit actions survive |
| 15 | A podcast whose action is "queue" files new episodes at the account's enqueue location, once |
| 16 | Subscribing never files existing episodes; an older episode added later (backfill) is not filed |
| 17 | A bulletin feed reusing `/latest.mp3` with new GUIDs and the same title makes a new episode each time; a hosting move changing every GUID but keeping titles and dates keeps listening state |
| 17a | "Enqueue downloaded" off never queues; backfill never auto-downloads or notifies; an item that gains audio later is filed once |
| 17b | A phone that reaches a feed the server cannot corrects a title for every device |
| 18 | A publisher changes all GUIDs: episodes merge only where the rule holds; state is kept |
| 19 | A feed moves with a permanent redirect: same podcast ID, aliases and state; no duplicate |
| 20 | The server is restored from a week-old backup while three devices hold newer changes, one only received by another: after recovery everything converges and nothing is lost |
| 21 | The server is replaced by an empty one with no backup: no phone is emptied; sync pauses with an explanation; importing phone A's export starts a new lineage; A attaches without re-downloading; B keeps its old library and attaches as a first attachment; nothing counts twice; no screen claims full recovery |
| 22 | A phone backup restored onto a new phone: both run; the copy takes a new installation; nothing is lost or applied twice |
| 23 | First attachment to a non-empty account adopts the server's library, reuses downloads and leaves the standalone library unchanged; disconnecting returns to it |
| 24 | Importing an Android backup, and the same library exported by NotTennaPod-iOS, into an empty account reproduces subscriptions, policies, credentials, play states, positions, queue, favorites, Inbox, history and statistics (Android's numbers); the same file again returns the same import; a different import is refused; OPML imports subscriptions only |
| 25 | A client without the queue capability plays an episode: the queue stays as it was (a start without a bundle states that the episode is queued, §7.6); completing a queued episode removes it |
| 26 | A newer app sends an operation the server does not know: sync pauses it without losing it; it applies after the server is upgraded |
| 27 | Two accounts on one server never see each other's data, also through shared feed URLs |
| 28 | For each action of AntennaPod's workflow (play, pause near the end, skip with and without "Keep skipped", menu and swipe mark played, mark unplayed, reset position, remove from Inbox, download with "Enqueue downloaded", archive, unsubscribe, clear history, reset statistics) every other device shows what Android shows on the device where it happened |
| 29 | Catch up a many-week backlog while playing, seeking, downloading and editing the queue; bounded staging; crash between every step; cursor and overlay stay consistent |
| 30 | Restore before a manual played mark later hidden by a stale completion; recover from a phone that only received it; the mark survives |
| 31 | Finish normally, then replay without marking unplayed: played remains; a takeover or explicit reset ordered before a lazy completion suppresses it in both network orders |
| 32 | Restore before remove and Undo, a multi-field mark, a first admission, a podcast creation, an occurrence correction and a merge; recover from two replicas in both orders with crashes between frames: every effect and barrier survives exactly once |
| 33 | Copy an actively listening library after checkpoint 5; both continue past checkpoint 6 at different positions: the copy forks before writing (and with the server-side fallback); the shared prefix counts once and both continuations count |
| 34 | Two offline phones meet two reused-GUID releases before the dispute is known: each release keeps its own state and files; a removed survivor merged with a live source rejects late closed-generation facts without suppressing the live source |
| 35 | Concurrent sorted adds of B and C between A and Z converge A, B, C, Z (also for a server discovery); metadata alone never reorders; thousands of nested keys stay strictly inside their gaps and distinct |
| 36 | Reset at contribution 20, rewind to 10, reset again, advance to 15: 5; independent cuts union in every order; imported baselines reset and never come back on retry |
| 37 | Listen 0→10, restart, rewind to 5 and save: total 10; pause near the end, relaunch, start another episode: lazy finalization completes once; adopting a remote position adds no listening or history |
| 38 | A 200-episode first population and old backfill make no notifications or downloads; a proven no-media→media transition qualifies once; an unseen release in a recovery snapshot drives the ledger once, a first-attachment snapshot does not; queuing an old episode still triggers queue auto-download |
| 39 | Import a large backup with a crash before and after each part and publication: no partial library, no duplicated baseline, local-folder feeds listed, concurrent imports cannot combine |
| 40 | Serve an HTTP-only and an authenticated enclosure through the HTTPS web app; seek by range; reconnect after a partial response; no credentials reach another origin or account; unsupported formats use the compatibility path on the same timeline; malicious show notes cannot run scripts or send credentialed requests |
| 41 | A remote unsubscribe during playback: audio continues from its pinned file; state hides at once; cleanup after release; a library switch during playback keeps checkpoints in the originating library |
| 42 | Missing dependencies, unknown versions, an oversize bulk command, a rejected operation and a copied transport counter never drop unrelated facts; framing and recovery resume without gaps or repeated effects |
| 43 | A exits paused at 10; B reaches 30; A relaunches with and without pulling first: passive restoration emits nothing; the shared position stays 30; A's deliberate resume adopts 30 |
| 44 | A phone signs in while its standalone player plays 10→40 and completes: the server library activates only after playback stops; the session stays standalone; deleting one library's reused download keeps the other's file |
| 45 | P's URL changed to Q's alias, and P and Q racing for one unowned URL: an explicit, logged conflict; both identities survive; no merge and no playback interruption |
| 46 | A hosting move `(G1, U1)`→`(G2, U2)` with matching title and exact date keeps identity; competing candidates or missing titles or dates do not merge; one GUID and date at two signed URLs with 20- and 23-minute durations stays one episode; different enclosures with dates more than 7 days apart are distinct releases; missing dates or duration-only differences never split |

Run reducers after each prefix as well as after the whole exchange; vary arrival order, duplicate delivery, transport identity, crash points and restore points; keep the original decision receipts when comparing permutations (a different first admission may legitimately choose a different filing).

---

## 17. Protocol version 2: bounded history

Protocol 1 keeps every fact, decision, receipt and commit for the life of the account, on the server and on every phone. Protocol 2 keeps what every reader of history can still read, in a compact form, and deletes only what nothing can read again. The server keeps a 30-day detailed window, a compact form for life, the signed evidence a restore can need (at most 90 days), and a replay base that keeps restores exact without old bodies. Phones keep their current state, their unsent changes and the recent evidence. A device that comes back after any absence, outage or restore merges its changes by itself, exactly; the person is asked nothing. Replace library swaps an account's library for an imported file while keeping the login.

Sync recovers by itself from every state normal use produces: the server stopped for minutes or weeks, restarted, updated, moved to another disk or restored; the network down; a device offline for weeks, on a slow link, suspended, updated or playing audio, or swiped away (it resumes when it is next opened, §17.20). Recovery runs in the background, resumes after any interruption and costs what changed, never the library's size. A server whose data is intact, copied or moved is never treated as restored (§17.15). A request the server has received always completes, and a client never gives up on a server that is working (§17.20). A person is asked only when something genuinely needs them: a sign-in after an access-removing change could have been rolled back (§17.15), an app too old for the account (§17.1), and the deliberate actions Use the server's library (§17.9) and Replace library (§17.16).

This section is the whole of protocol 2. Where it changes a rule of §1–§16, that section says so in a "Protocol 2" line and this section decides. Everything it does not change holds in both versions.

### 17.1 Versions, the account gate and rollout

- **Versions.** A protocol-2 client sends `NotTennaPod-Protocol: 2`; `GET /v1/info` answers `protocol: {min: 1, max: 2}`. The client uses the highest common version on every request (§10.2). A protocol-2 server serves protocol 1 unchanged to every account until that account's first compaction starts.
- **Declared version.** The server records on each installation the highest protocol version its authenticated requests have carried (`installations.protocol`). A successor installation starts from its own requests.
- **The account gate.** An account's first compaction (§17.17) starts only when every installation of the account seen in the last 30 days (`last_seen_at`) has declared protocol 2. Installations not seen for 30 days do not count, so an abandoned device never holds the account back. The service page names what holds it: "Waiting for: iPad (app 1.4) to update".
- **An account is compacted** from the moment its first compaction's run record is written. From then on:
  - a protocol-1 request to the account answers `426 version_unsupported`: the old app pauses sync with "This app needs updating" and keeps everything; after updating it reconnects (§17.9);
  - a protocol-1 snapshot, the protocol-1 snapshot modes and their full archive are no longer served (§17.11).
- **Before an account is compacted**, a protocol-2 request is answered by the protocol-1 rules, with these additions only: pulls and snapshots that reach the head issue `sync_stamp` (§17.8), pull pages carry the seals of the commits that have one (§17.12), records carry their change positions and delta snapshots are served (§17.11), Replace library is available (§17.16), a push's consent is honoured (`stale: discard`, Use the server's library; `merge` has nothing to merge before a horizon, §17.7), and the server-side rules of §17.15 (restore detection by content, credentials across a restore) and §17.20 (requests that complete, work that resumes) apply. Responses carry no `recovery_floor`, so phones prune nothing, and no request is checked for absence (§17.9).
- **Rollout order.** Clients first: iOS and web releases speak protocols 1 and 2. Against a protocol-1 server a client behaves exactly as protocol 1 defines and keeps its whole archive. Then the server, speaking both. Then each account's first compaction, when its gate opens.

**Rollback.** Two backups serve two different rollbacks, and each is read by a known binary:

| Backup | Written by | Format | Read by | Rolls back |
| --- | --- | --- | --- | --- |
| **Pre-migration backup**, `<backup-dir>/pre-migration/nottennapod-<UTC>-<n>.db.gz` | the protocol-2 server, at its first start on a database of an earlier schema, after the lock, `quick_check` and the exact-schema check and **before any migration changes the schema or a row** | one file in §11.2's version 2 format, of the database at its earlier schema (a database with replay bases, a protocol-2 release's, is backed up as a backup folder, §17.15, the only form that restores it); never pruned | the last release before protocol 2 (it reads version 2 backups of its own schema), and the protocol-2 server (which migrates it and, having every body and no base, rebuilds as §17.14's fallback) | the whole server to the release before protocol 2 |
| **First-compaction backup** (§17.17 step 1) | the protocol-2 server, per account, before its first compaction | a protocol-2 backup folder (§17.15) with full history and no base | the protocol-2 server only (a folder, and a newer schema) | an account to its uncompacted state, on the protocol-2 server, with compaction turned off (`--compaction off`, OPERATIONS) |

- A failed pre-migration backup (`insufficient_space` or any failure) stops the start before anything changes, with the reason in the log; the earlier release still runs the data directory.
- Protocol 2 adds no field to `restore-state.json` beyond protocol 1's: everything else it records lives in the database or in files the earlier release ignores (`bases/`, `checkpoints/`). The earlier release must be one that reads the file as the protocol-2 server leaves it: the file-identity form with the birth time, and the per-account heads of content-based restore detection (§11.3, §17.15), which protocol 1 records too.
- Restoring the pre-migration backup with the earlier release is a restore (§11.4): devices recover from their evidence by the protocol-1 rules. That brings everything back only while every phone still holds its evidence back to that backup's head, which holds until an account's recovery floor passes the backup's head (phones prune only at the floor, §17.18). The service page says, per account, "Going back to the previous release brings everything back" or "… brings back everything except changes before <date> that only phones held, and later changes that build on them" (a device's later change names its earlier one, so it cannot rejoin without it: `dependency_missing`).
- After going back, the earlier release leaves `bases/` and `checkpoints/` in place; a later protocol-2 start removes every base and checkpoint the main file does not record (§17.15).

### 17.2 The guarantee

§1.3.3 reads, for a compacted account:

> **Nothing a person did is lost.** Every accepted fact's effect is kept for the life of the account. Its signed evidence is kept on the server and on every synchronized device for as long as a retained backup could need it (at most 90 days). Compaction never changes a published value. A change that reaches the server after its 30-day window is merged by itself, exactly as if it had arrived in time; it is discarded only when the person chooses Use the server's library. Unsent changes never expire. A restored or replaced server never empties or rolls back a phone. Recovery can restore only facts that survive in a backup or on at least one replica; no screen may claim full recovery when facts were destroyed.

**Invariant:** compaction never publishes, changes or tombstones a record. A record's `provenance` may name compacted nodes; they stay valid node IDs for the life of the account.

### 17.3 What the server keeps

**The principle.** Keep every input that any fold, admission check, validator, deriver or receipt can read, in a compact encoding; delete only what nothing can read again. A reader whose input is not in the compact form either runs only while the body exists (its guard is named below) or the body is not deleted.

| Store | Contents | Kept |
| --- | --- | --- |
| **Compact form** | every `facts` and `decisions` row with its metadata columns (type and type version, outcome, reason, `frontier` of a rejected fact, content hash, receipt position `(epoch, seq, index)`, publication and node-publication positions, `decision_type`, `subject`, normalized time) and `receipt_hash`; the body columns (`fact`, `receipt`, `decision`) are NULL; `fact_authors`, `author_positions`, `author_lineage`; `causal_nodes`, `node_order` and `causal_edges` (integer pairs); every `contributions` row, losslessly re-encoded (§17.4); `listening_*`, `session_*`, `queue_steps` (self-contained), `queue_events`, `queue_entries`; compact transport slots; superseded-receipt metadata; no-media evidence; cut answers; the server running record | for the life of the library |
| **Whole bodies, for life** | decisions of the identity types (`podcast.resolution`, `podcast.alias`, `podcast.moved`, `podcast.merge`, `episode.merge`, `episode.guid_change`, `episode.occurrence_mapping`), `import.manifest`, and the register facts (`podcast.subscribe`, `podcast.register_preview`) with their receipts: few (about one per subscription), and read whole | for the life of the library |
| **Evidence store** | fact bodies with their receipts, decision bodies, superseded receipt bodies, commit seals with their member lists | while the publication position is after F (§17.6) |
| **Commit index** | the header `(seq, epoch, commit_time, digest)` of each log commit compaction deletes below the log floor | from the smaller of F and the last commit at least 90 days old (§17.6) |
| **Log** | `log_commits` | commit time at or after the log floor (§17.6) |
| **Replay base** | the replay's derived state at F (§17.13), in its own file per library | for the life of the library; moved forward daily |
| **Current state** | `records`, `episodes`, `podcasts`, `generations`, the identity tables, `catalog_items`, `feed_responses`, `refresh_schedule`, `causal_frontier`, `queue_keys`, views, installations | unchanged |
| **Change positions** | `record_changes(entity, id, field_group, seq)`: for each record key written or removed after the change-position start, the commit that last did; `account_logs.changes_from`, the head at which the account's change positions began (§17.11) | for the life of the library (a removed key's row may go once its `seq` is before the smaller of F and the log floor, where no delta starts) |
| **Recovery state** | `joined_anyway`: the entries the last derivation's end pass joined although their causal past never completed, with what each waits for (a podcast, a generation or an entry); `derivations(account, mark, steps, since, joined)`: a derivation pending and its commit's body for its held entries, with the held entries themselves (§17.14); each joined recovery entry's `join_seq`, the order uploads joined the archive in (§17.14) | `joined_anyway` is a function of the archive and the derived state, read again by every derivation and at start (the held-back index); `derivations` until the derivation that takes the last change in publishes; `join_seq` for the life of the entry |
| **Deleted** | bodies whose publication position is at or before F, once extracted and checked; log commits below the log floor; `push_parts` of consumed or abandoned assemblies; slot bodies (the compact slot row stays) | — |

**Exact forms:**

- **`receipt_hash`**: lowercase hex of the first 16 bytes of `SHA-256(UTF-8(JCS(receipt)))`, the receipt as signed (with `key_id` and `mac`). It answers the byte comparison of a re-uploaded receipt at the same position.
- **Superseded-receipt metadata**: `superseded_receipts(op, epoch, seq, index, receipt_hash, admitted, normalized_time)`. `admitted = (outcome != "rejected")` of that row's receipt and `normalized_time` are written when the row is inserted and never change. `nodeByReceipts` (used by receipt replacement, `KeepReceipt` and the inventory's availability) and `ProvisionallyAdmitted` (the replay's nodes without effects) read these columns, never the body.
- **Rejected facts** keep their `frontier` column: the sorted resolved causal-node IDs, exactly as stored in protocol 1. Every use reads each member's current rank at use (§6.4, §6.9), so renumbering never leaves anything stale. Receipt frontiers of dependents, account-frontier updates and fork validation are unchanged.
- **Compact slot row** `(install, install_seq, op, content_hash, result)`: the transport slot as protocol 1 stores it, whose receipt is the fact's own; `op_id_conflict` slots are kept as they are.
- **No-media evidence** `(observation node, original episode_id)`: one row for every item a `catalog.observe` fact or a `catalog.refresh` part observed without media. With the kept contribution, the node's type and outcome from its metadata row and `MergeRoot`, it gives every answer the body paths of the gained-media check give (§9.5), after merges and releases too.
- **Queue steps** are self-contained before their bodies go: before compaction deletes a step's body, its resolving decision's or one of an import's decisions, it writes what the loader reads of it (its form): places, runs, members, keys with position IDs, `writes`, `refused`, `closed`, the permutation, `observed`, the receipt's `sort_values`, the resolver decision's result, and an import step's podcast and episode counts and queued episodes. The step loader reads the bodies while they exist and the forms once they are gone, and compaction checks, for each step, that the loader's output from the form equals its output from the bodies. A form is written once the step's receipt can no longer be replaced (its position is at or before F), so it never goes stale; a step whose resolving decision changes drops that decision's form. The forms live in the main file's steps; a derivation from the replay base keeps them on the steps it loads, and the base's own replay reads them from the main file's step of the same node (the resolver's only for the same resolving decision). Episode references stay unmapped, as in protocol 1; the replay maps them (§7.6).
- **Contributions** are canonical JSON with UUID references reduced to dictionary keys. Every field is kept, `Imported.Rows` and the statistics units included. Each row has an `encoding` byte (0: protocol-1 JSON, 1: compact); readers decode either, so re-encoding one row is atomic on its own. Catalog observation values are stored once each in `catalog_values(hash, deflated value)` (`compress/flate`, raw deflate). **The compact form** is the effect's canonical JSON with two kinds of token substituted outside strings, where canonical JSON never has `#` or `$`: a string whose content is a UUID (36 characters, lowercase hexadecimal in groups 8-4-4-4-12), as a value or a member name, is written `#` and its dictionary key in decimal; the value of a member named `observed` that is an object is written `$` and its hash (lowercase hex of the first 16 bytes of the SHA-256 of the value's canonical JSON), the value being stored under that hash. Decoding substitutes them back, so `decode(encode(e)) == e` byte for byte in canonical JSON; compaction checks it for each row before it stores one (`compact_encoding` vectors).
- **The ID dictionary.** Account, node, author and scope references are stored as integer keys through a per-account dictionary (`id_keys`). It is a storage format only: the protocol still speaks UUIDs. The compact contributions use it from the first daily run. Causal edges keep their node IDs: re-keying them would save a few MB at 100,000 episodes and change every reader of the edges.
- **Register facts** keep their body for life: every admission of a resolution of theirs reads the payload (the step that creates a generation), a provisional one a recovery joins after its effective one included (§6.11), long after F.
- **Entries in `base_waiting`** (§17.13) keep their bodies: compaction skips them.
- **The commit index** answers, below the log floor, whether a commit is on the account's chain: the replay base's position F (§17.13) and the heads of the backups inside the restore guarantee (§17.6) are checked against the log, or against the index where the log no longer has the commit. A backup inside the guarantee recorded a head at or after the last commit at least 90 days old, so the index covers every one; it holds about one header per commit of those 90 days.

**What still reads bodies, and only while they exist:** the import's own `Progress`, `Summarize` and `ApplyImportManifest` (they run while the import's bodies are in the evidence store and filter to their own `import_id`); migration 0010's `placeArchivedFacts` and any migration check that reads bodies (they run before the first compaction; a later migration that needs bodies must say so and is refused on a compacted account); diagnostics (a body at or before F shows "expired").

**A rebuild or derivation never reads a deleted body.** Reading a NULL body fails the derivation and changes nothing (§17.14).

**Live bytes and file size** are reported separately: live bytes are `(page_count − freelist_count) × page_size`. Deleted bodies free pages that SQLite reuses, so the file stops growing until its free space is used up; a backup is the live size at once, because it is written with `VACUUM INTO` (§11.2). The one-time `compact-file` command (OPERATIONS) shrinks the file itself.

### 17.4 Compaction

Compaction runs once a day per account, in the daily job, after the backup and the base advance (§17.13), never at the same time as either. Its steps are recorded in `compaction_runs {account, horizon, phase, cursor}` and each is idempotent, so a crash resumes at the cursor.

0. **Gate.** Skip the account while it is not past its account gate (§17.1), while a recovery is open or a derivation is pending (§17.14), or while an import or Replace holds it. Every batch re-checks the gate in the same transaction as its deletion.
1. **Open.** Publish the new **horizon** `T = now − 30 days`, the late gate of §17.7, and persist the run record. Nothing else changes in this transaction.
2. **Evidence.** For the nodes whose publication position is at or before F as the replay base has reached it (the smaller of the positions the main file and the base file record, §17.13), oldest first, in transactions of at most **2,000 rows written or deleted and 4 MiB written** (a deleted body is one row, whatever its size):
   1. re-encode the node's contributions; materialize its queue step if it predates self-contained steps; write its no-media evidence, `receipt_hash` and superseded metadata;
   2. **check each row**: the decoded compact contribution equals the original; the materialized step's loader output equals the loader's output from the bodies; the no-media rows equal what the body paths find; the superseded metadata equals its receipt's outcome and normalized time;
   3. only then NULL the bodies and delete the slot body.

   Identity-type decisions, `import.manifest`, register facts and `base_waiting` entries are skipped. A mismatch keeps that node's bodies, logs a diagnostic and counts it; the service page shows "History kept: 30 days, except 3 changes kept in full; see the log".
3. **Large nodes.** A node whose work fits the budget is done in one transaction. A larger one (the largest is an `import.podcast` decision with its episodes: about 100k contribution rows at 100k episodes in one podcast) is done in steps, none over the budget. Every row a node writes counts (its re-encoded contributions, the dictionary keys and stored values they add, its forms and no-media rows), and the transaction that finds a node too large, from its body's size, its contributions or, failing those, the rows it actually wrote, records `node_compaction(node, state = "encoding")` in place of compacting it: the decision is made once and kept, and each step continues from the state the previous one recorded:
   1. `encoding`: re-encode its contributions in batches (each row is atomic on its own); then write and check its forms in one transaction and set `state = "extracting"`;
   2. `extracting`: extract its rows in batches from `rows` on; each batch extends `node_compaction(rows, hash)` with a running count and a hash over the rows in canonical order; readers read extracted rows only when the node's state is `compacted`, and the body until then;
   3. verify outside the writer: a read transaction compares the rows as stored with the body's (count and hash) and records a certificate `(state = "verified", body_content_hash, rows, hash)` when they equal the running ones;
   4. switch, in a short write transaction: check that the certificate equals `node_compaction`'s count and hash, that the body's content hash is unchanged and that the gate still holds; set `state = "compacted"` and NULL the body. That writes one state row and one body column, whatever the node's size.

   A failed check sets `state = "dropping"`: the node's rows are deleted in batches, the last of which removes its state, keeps its body and counts it as kept. A crash at any point leaves the body in use and the partial rows unread; the run resumes the node from its state.

   An import's summary (§17.3) is read from the import's decisions in a read transaction, outside the writer, before its first decision is compacted; that transaction checks that the account's import decisions are those the summary was read from, writes it and checks the manifest's step loads the same from it. A summary larger than the byte budget is not written, and the import's decisions keep their bodies.
4. **Log.** Delete `log_commits` below the log floor, oldest first, in batches; each batch records `(floor_seq, floor_digest)` as the commit after the last one it deleted and that one's digest, so after every batch the kept log starts at the recorded floor (a stop between batches leaves a log startup accepts, and the next run goes on). Each batch writes the header of each deleted commit at or after the smaller of F and the last commit at least 90 days old into the commit index in the same transaction. Delete commit-index rows before that commit, and seals before the smaller of F and the log floor.
5. **Sample.** Refold up to one budget's worth of scopes that step 2 touched (whole scopes of at most 2,000 rows, smallest first) and compare them with the records. Mismatches are counted and reported. This catches decoder faults in aggregate; the row checks are the correctness argument.
6. **Report** on the service page: "History kept: 30 days. Last compaction: <date>, <n> changes folded, <m> MB freed."

- **It refolds nothing and changes no record.** Every fold reads decoded contributions, which step 2's check proves unchanged; every other reader reads metadata, edges, kept bodies or extracted rows, each checked against the body it replaces.
- **Concurrency.** Writes are serialized server-wide (§6.2) and a node's extraction and body deletion share a transaction (or, for a large node, the switch is the only visible change), so a push or upload sees either the body or the checked compact form, never neither. A push waits at most one batch.
- **Cost.** Proportional to the nodes crossing F that day (about 200 for a household) and the commits crossing the log floor, plus a bounded sample. Nothing reads a scope's history.
- **No fold or queue checkpoints.** Each fold refolds its scope from its rows, as in protocol 1; the queue warm-up replays the kept step log. A scope refolds over thin rows. One episode played for years (a hot episode) is not made faster by protocol 2 and not made slower.

A compacted contribution decodes to the identical effect (§7.1 holds unchanged).

### 17.5 The log floor and the horizon

- The **log floor** is the first commit whose commit time is at or after now − 30 days. A pull pages only from the floor. The account's compaction state keeps `(floor_seq, floor_digest)` (the digest of commit `floor_seq − 1`), so a cursor at or above `floor_seq − 1` still verifies; a cursor below it is answered `410 history_expired {reason: "floor"}` (§17.9) once the lineage checks pass (§6.3: an `acked_install_seq` above the installation's consumed watermark is `409 lineage_mismatch` first, wherever the cursor is), except on a push carrying `stale`, which is never checked for absence. Its cursor's log ID and epoch are checked and its seq against the head; commit 0's digest is fixed and always compared; below the floor the digest is compared with the commit index (§17.3) when the cursor is at or after the smaller of F and `floor_seq`, and not compared before that, where no digest is kept. The epoch tells apart a restore the server detected (a restore transition always starts a new epoch, §11.3) but not a rollback outside the restore tool (§17.14), which keeps the epoch; only the digest does.
- The **horizon** is the latest `T` a compaction run published (§17.4 step 1). Below it a fact is late (§17.7).

### 17.6 The recovery floor F

- **F** is a receipt-order position `(epoch, seq)`, ordered as the replay orders entries (`epoch`, `seq`, `index`, `id`), and always a commit boundary. It is computed at each base advance:
  - the head position of the oldest retained verified scheduled daily backup (§11.2) whose time is within the last 90 days and whose recorded head lies on the account's current chain;
  - if there is none, the last commit with commit time at or before now − 90 days;
  - without any backup, the last commit at or before now − 30 days;
  - never later than the log floor, and never earlier than the F the replay base already holds: F only moves forward.
- "Verified" means §11.2's checks passed and the backup recorded its per-account heads (§17.15).
- Whether a backup's head, or the base's F, lies on the account's current chain is checked against the log or, below the log floor, the commit index (§17.3), which keeps every commit from the smaller of F and the last commit at least 90 days old: a compacted account's F, below the log floor, stays on the chain, and so does every backup inside the guarantee.
- F is at or before the head of every backup inside the restore guarantee (§17.14, "The restore guarantee"): every retained daily within 90 days, and every newer backup.
- **F is frozen** while a recovery of the account is open or a derivation is pending (§17.14): the base does not advance and compaction removes nothing new.
- Evidence is kept and deleted by its node's **publication** position (`pub_epoch`, `pub_seq`), never by normalized time. A late fact accepted today with a normalized time months ago is published today, so its body stays until F passes today's position, its commit stays in the log for 30 days and its seal lists it.
- Responses carry `recovery_floor` (F as `[epoch, seq]`) and `horizon` (§17.10, §17.11). The service page shows F's age.

### 17.7 Late facts, consent and discard (changes §6.4)

- **Late.** A pushed fact whose normalized time (§6.9) is below the published horizon is **late**. Before an account's first compaction there is no horizon, and no fact is late. Without consent it is answered `late`: it consumes nothing and stops processing, like `gap`. The client then pushes it again with `merge` consent by itself (§17.9). A recovery upload is never late: it was accepted once.
- **Consent.** A push may carry `stale: {decision: "merge" | "discard", through_install_seq}`. It applies to the push's operations with `install_seq ≤ through_install_seq`. A client names the last slot the push itself carries, and a push carrying consent carries only operations that consent covers, so the consent covers exactly what the person or the reconnection consented to; later operations push without it or with their own. Clients send `merge` by themselves whenever a reconnection or a `late` answer calls for it (§17.9); `discard` only when the person chooses Use the server's library.
- **Merge.** A late fact under `merge` consent is admitted and placed by the unchanged incremental order (§6.9, `insertRank` over node rows and edges, all kept). Its contributions join the kept rows of its scopes, which refold from all their rows. So **every** fold, the catalog included, gives the result it would have given had the fact arrived in time. Receipts of late facts report `applied`, `superseded` or `not_applied` by that fold.
- **Discard precedence.** Under `discard` consent, the first matching row decides each operation:

| Situation | Result | Discarded? |
| --- | --- | --- |
| `install_seq < next` (slot already consumed, compacted or not) | the slot's original result (below) | no: an accepted fact is never rewritten |
| known `op_id`, same content (accepted through another transport) | `duplicate` | no |
| known `op_id`, different content | `op_id_conflict` | no |
| `install_seq ≤ through_install_seq`, new | `accepted`, receipt `rejected` with reason `discarded`, consuming its slot | yes |
| `install_seq > through_install_seq` | normal processing (a late one needs new consent) | no |

  A discarded fact is an archived rejected fact; its frontier is its resolved dependencies, so later facts that depend on it, as author predecessor or otherwise, are admitted. A rebuild's replay of the archive rejects it again by its receipt (reason `discarded`), with the same frontier.
- **Consumed slots.** A consumed slot answers its original result from the compact slot row: `duplicate` with the receipt while the body is in the evidence store, otherwise `duplicate` with `receipt_expired: true`; different content still answers `installation_conflict`. A known `op_id` through another transport answers the same way. A client retires an entry answered `receipt_expired` once its cursor is at or past the server's log floor.
- **No stamp on a push** (§17.8).

### 17.8 The sync stamp, last synchronized and the running record

**The stamp.**
- `sync_stamp = {account_id, log_id, head_seq, time, key_id, mac}`: `time` is the server's clock in milliseconds; `mac` is lowercase hex of `HMAC-SHA256(stamp_key, UTF-8(JCS(stamp without mac)))`, with `stamp_key = HMAC-SHA256(receipt_key[key_id], UTF-8("nottennapod sync stamp"))`.
- It is issued **only** on the last page of a pull that reaches the head, on the last page of a `state` snapshot, and, for the web, on every read-API response at the current head (§12), `GET /v1/read/frontier` included. **Never on a push**: a push proves transport activity, not that the remote state was pulled.
- It travels as a top-level `sync_stamp` member of the pull page or read-API response, and inside the `{floor}` item of a `state` snapshot. It is issued only to protocol-2 requests.
- A library stores a stamp only when it locally commits that pull or activates that snapshot. The web keeps its installation's stamp in IndexedDB.
- It binds `log_id`: after a Replace, old stamps belong to another lineage, and the first attachment applies. It does not bind the epoch (a restore keeps stamps meaningful; recovery has its own rules) nor the installation: a copy carries its library's stamp, which states the copy's knowledge, and a successor transport presents it unchanged.
- A stamp whose MAC fails, or that names another account or log, counts as absent.

**Last synchronized.** The server stores the latest stamp it issued to each installation, `(head, time)`. When that installation (or its same-nonce successor) next presents a cursor at or after that head, on the same `log_id` and epoch, it sets `installations.last_synced_at` to the stamp's time. Pushes, pulls and capability snapshots name their cursor; the web's pushes and `GET /v1/read/frontier` name their view's cursor. A response that was lost therefore never counts. A phone commits a snapshot's activation before it presents that snapshot's cursor. `last_seen_at` stays "any credential use" (§5.3).

**Device status.** In `GET /v1/installations` and the installations of `GET /v1/read/summary`, a live installation optionally carries `sync_status`. It is absent for devices that have used only protocol 1, where the client shows only the last contact time. For protocol 2 it is null before the first issued stamp. Otherwise `sent_at` is that latest stamp's time in milliseconds and `at_head` says whether its log, epoch and sequence match the account head in this read. The caller's own status also includes the current `head: {log_id, epoch, seq}` for comparison with its applied cursor. This describes what the server sent, even on a last pull before sleep. It proves neither receipt nor the absence of unsent changes. Only `last_synced_at` records acknowledgement. Older servers omit the field.

**The server's running record.**
- At start and every 5 minutes, the server extends the current interval of `server_alive(start, end)` to now; when now − end is more than 15 minutes it starts a new interval instead, so a suspended VM or host counts as down.
- Downtime between two times is the part of that span covered by no interval.
- **Nothing else writes it.** Successful, rejected, interrupted and absent requests, the absence check's own refusals and idle accounts leave it unchanged. A server that runs but is unreachable (the network or Tailscale down) is running: that is the device's absence.
- A restore rolls `server_alive` back with the database; the restore transition then writes an interval `[the backup's time, the restore's time]` (§17.15). The record of that span was lost, so it counts as **running**.
- A clock that jumps forward makes a gap, which only changes how the Synchronization log describes an absence. A device's clock plays no part.
- The record decides only the words of the reconnection's log line (§17.9): every absence merges.

**Away time** of a stamp = (now − stamp `time`) − downtime(stamp `time`, now).

### 17.9 Absence and reconnection (changes §6.3)

**Always merge.** A device that comes back after any absence or server outage merges by itself: it sends what it has not sent, with `merge` consent, and takes what changed on the server. Late merges are exact (§17.7), so where the same thing changed on both sides the later change wins, as it would have had the device never been away. Nothing is asked and nothing waits for the app to be open. Discarding a device's unsent changes is only ever the person's deliberate choice (Use the server's library, below).

**Checked requests** on a compacted account: a push without `stale`, a pull without `reconnect`, and an `upgrade` snapshot. Each carries `sync_stamp` (the library's latest). **Never checked:** `GET /v1/info`, sign-in and tokens, installation and successor requests, the `state` snapshot, a push carrying `stale`, a pull carrying `reconnect: true`, recovery (start, snapshot, inventory, upload, finish, and the catch-up pulls of an open `recovery_id`), events and the read API.

After the lineage checks (§6.3), a checked request gets **`410 history_expired`** `{reason, last_synced_at, days, away_days, unavailable_days, floor_time, floor_seq, window_days, install_watermark}` when:
- its stamp is older than 30 calendar days: `reason: "away"` if its away time is more than 30 days, otherwise `reason: "outage"`;
- otherwise, its cursor is below the log floor (`seq < floor_seq − 1`): `reason: "floor"`.

A checked request without a stamp proceeds when its cursor is at or above the log floor, and its pull issues the first stamp; that covers libraries from before the upgrade. `history_expired` is a new code: `cursor_expired` keeps meaning "restart the page". `install_watermark` is the installation's consumed watermark. `days` is the whole days since the presented stamp's `time`, `unavailable_days` the whole days of the server's downtime in that span and `away_days` the whole days of its away time; all three are `null` when no stamp counted (a `floor` answer without one). `last_synced_at` is the installation's (§17.8), `null` before its first acknowledgement; `floor_time` is the log floor's commit time. The answer tells the client how to reconnect and what to write in its log; it never asks the person anything.

**Unsent changes** are the outbox and pending registrations, after the client exports unexported saves (§8.2) and retires the entries at or below `install_watermark`.

**Reconnecting** (the same steps on every client, after any `history_expired`, in the background, each step resumable, §17.20):
1. Retire outbox entries at or below `install_watermark`.
2. **Push the unsent changes** with `stale: {decision: "merge", through_install_seq: <the last slot the push carries>}`, in batches (§17.20). Until step 4's fresh stamp, every push carries this consent for what it carries; after it, changes push normally and a `late` answer is handled as below.
3. **Take what changed**, costing what changed:
   - the cursor is still served (`cursor.seq ≥ floor_seq − 1`): pull from the cursor with `reconnect: true`; a cursor at the head pulls nothing but the stamp and floor;
   - the cursor is below the log floor but at or after both F and the account's change-position start, on the current chain (the server checks its digest against the commit index, §17.3): a `state` snapshot with `since: cursor`, which carries only the records changed after it (§17.11);
   - otherwise (the cursor is before F or before the change-position start, or not on the current chain): a full `state` snapshot, paged and fetched in the background (§17.11, §17.20).
4. The last page issues a fresh stamp, so the device is not asked again; it applies it as any pull or snapshot, while audio plays (§17.20).

**A `late` push answer** on a device that is otherwise syncing (a change made offline long ago, a clock far behind): the client pushes the same operations again, in the same slots, with `stale: {decision: "merge", through_install_seq: <the last slot the push carries>}` at once.

**The Synchronization log** records every reconnection and late merge, computed from the server's answers:
- `away`, nothing unsent: "Reconnected after 45 days away; nothing was waiting to be sent."
- `away` or `floor`, unsent changes: "Reconnected after 45 days away; 23 changes made on this iPhone were merged. Where the same thing changed on both, the later change won."
- `outage`: "The server was unavailable for 38 of the 41 days since this iPhone last synchronized; its 23 changes were merged."
- `outage`, nothing unsent: "The server was unavailable for 38 of the 41 days since this iPhone last synchronized; nothing was waiting to be sent."
- a `late` answer: "1 change older than 30 days was merged."

The status line shows the ordinary synchronization status; a reconnection is not an error.

So only the days the server was running count against a device's away time, and only in the log's words: absent 70 days with 30 down is "40 days away"; absent 50 days with 25 down is an outage.

**Use the server's library** (Settings → Synchronization, beside Force full synchronization, on iOS; the same in the web's Settings): a deliberate action that discards this device's unsent changes and shows the server's library. It is available while there are unsent changes and shown disabled, with "Nothing waiting to be sent", otherwise. AntennaPod has no such setting, so it follows AntennaPod's dialog conventions.
- **The confirmation** lists the unsent changes, computed locally, grouped and counted, at most 5 names per group:

  > **Discard 23 changes?**
  > These changes on this iPhone haven't reached the server. They'll be discarded and this iPhone will show the server's library.
  > Subscriptions: subscribed to *A*; unsubscribed from *B*
  > Favourites: 3 added, 1 removed
  > Queue: 4 added, 2 removed, reordered
  > Played and positions: 12 episodes
  > Listening time: 4 h 10 min
  > History and statistics: history cleared
  >
  > **[Cancel]** **[Discard]**
- **It does:** (1) push the outbox up to the tip at confirmation with `stale: {decision: "discard", through_install_seq}`, each push naming the last slot it carries (precedence in §17.7); (2) take what changed as reconnecting does (step 3); (3) keep in the Synchronization log, for 30 days, the list of discarded changes and a **state difference report** ("After switching, 12 episodes and 1 subscription differ from what this iPhone showed").
- Changes made after the confirmation push normally.

The web, with an empty journal, reads the current views after any absence; with journal entries it pushes them as step 2 does. Its Synchronization log records the reconnect.

### 17.10 Pull (changes §6.6)

- The request gains `sync_stamp?`, `pruned_through?` (`[epoch, seq]`: the recovery floor the client last applied) and `reconnect?` (`true` after a `history_expired`, §17.9: the pull is not checked for absence; a cursor below the log floor still answers `410 history_expired {reason: "floor"}`).
- Pages start at the log floor at the earliest.
- After each commit a page carries `{seal: {…, members}}` (§17.12).
- After each accepted cut a page serves, it carries `{cut_coverage}` (§17.12, "Cut coverage").
- The last page of a pull that reaches the head carries `sync_stamp` and `floor: {recovery_floor, horizon}`.
- A catch-up pull of an open `recovery_id` whose device's derivation is pending or running answers at once `503 server_busy {retry_after, derivation: {state: "pending" | "running", done, total}}`; the client keeps its current base until the derivation has published, so the person keeps seeing their own changes (§17.14). A catch-up is a protocol-2 pull or `state` snapshot of an installation whose recovery (§6.11) is open (not finished) and joined entries; while the account has a derivation pending or running it is answered so (`done` and `total` count the archive entries the running derivation's replay has placed and has to place). The request names no `recovery_id`: the installation's open recovery is the server's.

### 17.11 The `state` snapshot (changes §6.7)

On a compacted account every snapshot except a recovery `prefix` answer is a **`state`** snapshot: `attach`, reconnection (§17.9), `recovery`, and `upgrade` (restricted to its field groups' records). The protocol-1 modes, which carry every fact and decision, are served only to uncompacted accounts.

**The request.** A reconnection asks `POST /v1/snapshot {mode: "state", install_id, acked_install_seq, since?, keys?}`; on a compacted account `attach` and `upgrade` are served in this form too (`upgrade` restricted to its field groups' records). Before an account is compacted a protocol-2 client asks `state` for a delta; `attach` and `upgrade` are then served as protocol 1 serves them (§17.1).

**Full or delta.** The request may carry `since: {epoch, seq, digest}` and `keys: [{entity, id, field_group}…]` (at most 20,000).
- **A delta** is served when `since` is a commit of the current chain that the server can verify (in the log, or in the commit index at or after F), `since` is at or after the account's change-position start (below), and every key is well formed. It carries:
  1. for every key whose change position is after `since` and every listed key, `{record}` when the server has the record and `{record_removed: {entity, id, field_group}}` when it has none;
  2. `{frontier}` pages over the server's whole `causal_frontier` and the account's `{queue_key}` items, as a full snapshot carries them (both are bounded by the authors and the queue, never by the library);
  3. the evidence published after the later of `since` and F (item 4 below);
  4. `{floor}`.

  Applied over the device's records at `since`, it gives exactly the full snapshot's records: a record not changed after `since` has the value the device holds at `since`, and the device lists every key its own copy changed after `since` that the server's chain did not (§17.14, "The fork"). The device replaces its causal frontier and queue keys with the delta's, so nothing its next facts depend on names a node of a timeline the server no longer holds.
- **A full snapshot** otherwise (a first attachment, a cursor before F, before the change-position start or off the chain, more than 20,000 keys, a library the device has never synchronized). Its items, in this order:
  1. `{record}`, by `(entity, id, field_group)`;
  2. `{frontier: [node IDs]}` pages of at most `max_frontier_page` (4,096) IDs, over the server's `causal_frontier`;
  3. `{queue_key}`;
  4. **the evidence after F**: `{accepted: {fact, receipt}}`, rejected entries and `{decision}` by publication position, each commit's `{seal: {…, members}}`, and a `{cut_coverage}` after every accepted cut among them;
  5. `{floor: {recovery_floor, horizon, sync_stamp}}`.

The manifest digest covers every item. A device that attaches or reconnects by either form is a complete recovery source from that moment: a delta brings the evidence the device lacked, a full snapshot all of it.

**Every page says its form.** Every page of a `state` snapshot carries `delta: true` (a delta from the request's `since`) or `delta: false` (a full snapshot, also when the request named a `since` the server could not serve as a delta). A device reads it from the first page and applies the snapshot as that form: a full snapshot replaces its records, a delta changes them; it refuses a `state` snapshot whose pages lack it.

**What a snapshot leaves the device for a later fork.** A commit can be named as a fork (§17.14) only when the device holds the record keys of every step it applied after that commit, so that it can list everything its copy changed since. The device keeps a **fork floor** for this (§17.18), and the chain names no commit below it:
- each **pulled** commit records the keys it carried at its own seq;
- a **delta** from `since` to head `S` records every key it carried (records and removals) at `S`. Those keys cover every commit in `(since, S]` (a superset for a commit inside the span, which only adds records the server sends anyway), so the fork floor stays where it was;
- a **full** snapshot at head `S` replaces the records wholesale: the device clears `ntp_commit_keys` and its fork floor becomes `S`. Its seals of earlier commits stay as recovery evidence, never as fork candidates.

**Change positions.** Every commit that writes or removes a record sets its key's change position to the commit's seq (`record_changes`). Derivation publications (§17.14) and imports do the same; compaction writes no record and changes no position. Positions are the log's, not the records': a rebuild or a replay base derives the records and never their positions. The protocol-2 server's migration records each account's head as its **change-position start** (`account_logs.changes_from`, §17.17); a key with no position last changed at or before it. A removal before the start has no position, so a delta needs `since` at or after it; a delta from the start itself carries what changed after it, as any delta does: a device at the start holds every record as it was then.

**Materialized as a job, fetched in the background.** A snapshot's view is materialized by a server job, never inside a request (§17.20).
- **A protocol-2 request** starts or joins the job for `(installation, mode, since, keys digest, field_groups)` and waits up to 250 ms. If the view is ready, the server returns the first page with `200`. Otherwise it returns `202 {building: {done, total}, retry_after}`. Repeating the request joins the same job.
- **A protocol-1 request** (an uncompacted account, §17.1) never gets `202`, which protocol-1 clients don't know. It starts or joins the same job and waits for it up to 20 s; a view ready by then answers its first page, otherwise the answer is `503 server_busy {retry_after}`, which protocol-1 clients already repeat, and the repeat joins the job.
- Pages are compressed (`Content-Encoding: gzip` when the client accepts it), position-based and retry-safe as in §6.7, and a view lasts 24 hours after its last page request. The client stages each page durably as it arrives and resumes from the last staged page after any interruption (§17.20); `410 view_expired` restarts the snapshot.

**In a recovery** (§17.14):
- the recovery snapshot request's first answer (`prefix`, the fork, or that a full snapshot is needed) is computed without materializing any view; a view job starts only when the device asks for pages (a request without `limit: 1`). The web, which keeps no replica, never asks for pages;
- a delta or full snapshot requested by a recovering device (an installation whose recovery is open and joined entries; the request names no `recovery_id`, §17.10) while the account's derivation is pending or running (§17.14) answers at once `503 server_busy {retry_after, derivation: {state, done, total}}`, as its catch-up pulls do (§17.10), and starts no job. A device switches its base only at a head at or after its derivation's publication, so it never shows a state without its own recovered changes.

### 17.12 Seals and cut coverage

**Seals.** Every commit has a signed seal:

`{account_id, log_id, epoch, seq, time, digest, prev_digest, members_digest, member_count, key_id, mac}`

- `members` lists the commit's `accepted` and `decisions` entries (those first committed there, including recovered entries re-committed with their original positions and replaced receipts) as `{kind: "fact" | "decision", id, version}`, sorted by `(kind, id)`. `version` is lowercase hex of the first 16 bytes of SHA-256 of the canonical receipt (a fact; the same value as `receipt_hash`) or of the canonical decision. A commit with no entries (slots only) has `members: []`.
- `members_digest` = lowercase hex of `SHA-256(UTF-8(JCS(members)))`; `member_count` its length.
- `digest` is the commit's digest `d(seq)` (§3.7) and `prev_digest` the previous commit's; for the first commit after a restore transition, the restored head's digest. `time` is the commit time.
- `mac` = lowercase hex of `HMAC-SHA256(seal_key, UTF-8(JCS(seal without mac)))`, `seal_key = HMAC-SHA256(receipt_key[key_id], UTF-8("nottennapod commit seal"))`.
- A protocol-2 server writes each commit's seal in the commit's transaction; the first compaction writes the seals of the earlier commits after F (§17.17). Seals are kept in the evidence store from the smaller of F and the log floor on. Pull pages and `state` snapshots carry `{seal: {…, members}}` items; a seal is not part of the commit and not in its digest.

**Cut coverage.** A phone prunes old history (§17.18), so it needs exact answers for the cuts whose effect it derives: `history.remove`, `history.clear` and `statistics.reset`.

- **A removal** covers exactly its `Covered` list: the candidates of its episode at admission that are in its causal past. The fold applies that list and nothing else; a later merge, release or split moves the removal's contribution with its list but never changes its members. With each removal it serves, the server sends `{cut_coverage: {cut, covered: [{node, time}…]}}`: the whole list, from the removal's contribution, with times from the listening index. Nothing is sent again when placement changes. A removal that applied nowhere (`not_applied`: its episode unknown or its generation closed) covers nothing; it has no contribution and is served no answer, exactly as a cut that was never accepted.
- **A clear or a reset**: at admission the server records `cut_uncovered(cut, node)` for every candidate the cut does not cover (a by-product of the coverage walk; normally empty or a few concurrent entries), kept for the life of the cut's node. Serving the cut, it sends `{cut_coverage: {cut, through: [epoch, seq], uncovered: [node…]}}`:
  - `through` = the greater of the request's `pruned_through` and the `recovery_floor` the response carries (a snapshot: the floor; neither: `[1, 0]`); a pull's page counts the floor only when it carries it (the last page, at the head);
  - `uncovered` = the cut's `cut_uncovered` nodes published at or before `through`, plus the domain nodes published after the cut and at or before `through` (none unless the cut is older than `through`).
- A pull page carries a commit's answers after its seal, one per accepted cut it published, by the cut's ID; a `state` snapshot carries each right after its cut's `{accepted}` item.
- Cost: one indexed read per served cut. The answer belongs to the cut, not to the device that pushed it: a copy or a successor pushing the same cut is answered `duplicate`, and every phone gets the same answer.

### 17.13 The replay base at F

A recovery replays the archive in receipt order. Protocol 2 keeps a checkpoint of that replay at F, so a recovery replays only the entries after F, whose bodies are all kept.

**What it holds.** The state that the recovery-mode replay has after running every entry with receipt position at or before F, before its end-of-archive steps (the "joined anyway" pass for entries whose causal past never completes, `refoldAll`, the queue's publication and `RestoreSaved`):

| Part | Contents |
| --- | --- |
| derived tables | the tables a rebuild clears and refills, and `records`, as the replay leaves them at F (F is a commit boundary; commits are flushed at their ends) |
| `base_waiting` | the entries at or before F that the replay still holds for their causal past, in order; empty except after a recovery with incomplete evidence |
| `base_reads` | the read set: for each entry at or before F, every archive read of an entry after F, with the value it saw (below) |
| `base_consumed` | the decisions after F that entries at or before F have already made effective, with each decision's position |
| `base_position` | `(account_id, log_id, F)` |
| `base_advance` | `(from, to, state)` while an advance runs |

It holds no archive rows (the replay reads them from the main file), no feed responses and no refresh schedules (`RestoreSaved` takes those from the main file at the end).

**Where it lives.** One SQLite file per library, `bases/<account_id>/<log_id>.db` in the data directory, with the main schema's derived tables (a store like the staging copy), private like every file at rest (§14). The main file records the base's position per library (`base_position`) and the read set the floor guard checks, which compaction reads.

**Readiness.** In recovery mode an entry runs once every dependency is ready, and waits until then (§6.11). An entry's **dependencies**, here and in the read set and the guards, are its `dependencies` together with its `previous_op_id` when it names one, exactly the set a push checks; §6.1 requires the first to include the second, but the replay never relies on that, so an archived fact that omits it still waits for its predecessor. A dependency is ready when it is a derived node, or when it is an archived rejected fact **whose receipt position the replay has reached** (the replay has run it, holding its chain position) and whose frontier is derived. An admitted dependency is ready once derived, and so is a rejected fact that a superseded receipt admitted (a node without effects, §6.11): it is ready only once it is a node. So an entry never runs before its dependency's receipt, whatever that receipt's outcome. In a live archive every rejected dependency's receipt precedes its dependents (a push names only nodes and archived rejected facts), so the rule changes nothing there; it decides only where a recovery left a dependency's receipt later than its dependent, and then only until the dependency's original receipt arrives and replaces it. Every replay the server runs uses this rule, on compacted and uncompacted accounts alike, so an uncompacted twin's full rebuild uses it too.

**What a prefix entry can read after F.** An entry at or before F (the prefix) can read archive state whose receipt or rank is after F (the suffix) in these ways only:
1. **A dependency it waits for.** A waiting prefix entry reads that a dependency is absent or not yet reached. Whatever later happens to that dependency after F moves the entry only within the suffix: in the continued base and in the full replay alike it runs at the same later position. A prefix entry that runs has read only dependencies whose receipts are at or before its own position, which is prefix state.
2. **A registration's resolution or alias.** The smallest-ranked `podcast.resolution` or `podcast.alias` of a subject is taken wherever it is: they apply whenever they were made. Reading "there is none" is a read too (the subscription then contributes nothing). Every other decision is made again only in its fact's own commit, so an entry reads it only when it ranks at or before that commit (prefix state); one ranked later never changes what the entry does, and is no read.
3. **Consuming a decision.** Making a suffix decision effective marks it consumed; when the replay reaches that decision's own position it skips it.
4. **Competitor order**, only through case 2.

The fact's own receipt and superseded receipts are prefix state; derived state read from the store is replay output and lives in the base.

**The read set.** While the replay runs a prefix entry (at the first build and at each advance), the archive accessors that serve cases 1–3 record a row whenever what they read lies after the target F:

| Kind | Key | Value |
| --- | --- | --- |
| `dep` | the dependency's op ID | `absent` or `not_reached`, for a waiting entry (case 1; no guard reads it, and it is dropped when its reader runs) |
| `subject` | `(decision_type, subject)` of a `podcast.resolution` or `podcast.alias` | the effective decision's ID and a hash of its row, or `none` |
| `consumed` | decision ID | goes to `base_consumed` with its position |

The rows are recorded by the accessors that read, never drawn up by hand. **Every archive read the replay makes goes through a recording accessor**, including those of handlers and deferred refolds (`frontier` and `accept` in the pusher, the provisional-resolution admission, admission ranking); a read outside them fails the base build. In ordinary use the read set is empty: a live push names only dependencies the server already holds, and a live fact's decisions are made in its own commit. Rows appear only after a recovery joined a fact at its original position while its dependency or resolution sat later: a few rows per such change, about 100 B each.

**Moving the base forward** (daily, after the backup, before compaction):
1. Run only when no recovery of the account is open and no derivation is pending; the transaction that records each new position re-checks this, and that the main file still records this advance and the base it moved from and that F_new lies on the account's chain. Otherwise it records nothing and the base file is removed. (While an advance runs no recovery opens and no upload is queued or joined; an import, which replaces the library, is what can meet this.)
2. Compute F_new (§17.6). **F never moves to or past the commit at which an entry ran reading that a registration's resolution does not exist** (`none`): the advance stops at the chain's last commit before it. The end of a later recovery request would resolve that registration provisionally, a first decision where `none` was read; held after F, the registration runs in the suffix of every derivation and its resolution is suffix state. In ordinary use this never holds: a live registration is resolved in its own commit, every recovery request ends with the provisional resolutions, and F is frozen while a recovery is open. A registration that waits reads no `none` (without a resolution it is ready), so the base holds no `none` row of a resolution. A registration reads its alias only once it has a resolution, and no end step makes an alias for a resolved registration (the provisional resolution makes both, for a registration that has neither): a `created` registration recovered with its resolution but without its alias keeps reading `none` in every replay, so F moves past it, and its `none` row stays in the read set, where guard (c) refuses its original alias arriving later.
3. Continue the replay on the base file over the entries with receipt position in (F, F_new], in receipt order, rechecking `base_waiting` after each, exactly as the full replay does. Load only those entries; look up their competing decisions, superseded receipts and accepting installations by key, never the whole archive. Record their reads beyond F_new.
4. Drop each `base_reads` row whose target now lies at or before F_new (the floor guard protects it from then on), and each `base_consumed` row whose decision position the advance has passed (it reached and skipped it). Keep every other row: an `absent` or `not_reached` row until its reader runs, never because its reader is old.
5. Write the new rows and `base_position` in the base file in one transaction per batch (at most the compaction budget), under the `base_advance` row. Only after the base file commits F_new does the main file's `base_position` move.

- **Crash safety.** A crash leaves either the old position in both files (resumed or redone) or the new position in the base file with the old one in the main file; startup then completes the main file's step, because the advance is deterministic. A base file at the position the main file records is kept only with the same library, namespace and commit digest, on the account's chain; anything else is removed and the account derives from its whole archive. A derivation checks that the attached file is the base the main file records. Compaction never removes a body beyond the smaller of the two positions.
- **Cost:** one day's entries (about 200 for a household, about 400 at 100k episodes), with the writes their pushes made; never the library's size.
- An account **without a base** (one from before protocol 2, a new library, or one a Replace made) gets its first at the next daily step, built at F by the full replay's own code, as an advance from the empty base (§17.17 step 4's scan first). Every account has one, whether or not its gate is open (§17.1): the base changes no answer a protocol-1 client gets, and the restore checkpoint needs one (§17.15, `settled`).

**The floor guard.** On a compacted account (§17.1: from its first compaction's run record), whose history at or before F is gone, a recovery join (an upload entry, a superseded receipt or a replaced receipt) is refused, for that entry, with `before_floor` when it would:
- **(a)** add an entry (a fact's receipt, or a decision's rank) at or before F;
- **(b)** replace the receipt of a fact whose current receipt is at or before F, or add a superseded receipt to such a fact (this covers every change to a dependency a running prefix entry read: an earlier admission replacing a rejection, a different rejection frontier, a provisional promotion);
- **(c)** change a recorded `subject` read: a decision of that type and subject that would rank before the recorded one, a replacement of the recorded one, or a first decision where `none` was recorded. It applies even when every receipt involved is after F and the reader already ran.

A dependency that a waiting entry needs is never refused: joined after F, admitted or rejected, it lets the entry run at the same position in the continued base and the full replay (readiness, above).

The answer carries `reason: "floor"` (a, b) or `reason: "prefix_read"` (c), for the Synchronization log; clients treat both alike. A refused entry changes nothing: the archive and every later derivation equal those of a twin that never received it, and it is no evidence of a lost timeline (§6.11: no restore transition runs for it). The guard reads the archive's metadata only (positions, outcomes, content hashes), so it answers per entry whether or not the bodies at or before F are kept; a receipt at the archived position is `known` without comparing a body compaction removed. The rest of the upload is joined or refused entry by entry by the same rules. Live pushes never meet a guard: a live receipt is at the head, after F, and a waiting entry whose dependency a live push archives (a rejection, a discard) runs at that receipt's position in the continued base and in the full replay alike.

**Why the base is exact.** At the build and at each advance the base is derived by the full replay's own code over the same entries in the same order. Everything a prefix entry read is prefix state (guards a and b fix it), derived state (held in the base), a dependency it still waits for (readiness makes any later change to it a suffix event in both replays) or a recorded subject read (guard c fixes it). So continuing from the base replays the suffix with the same waiting list, the same consumed marks and the same effective decisions, then runs the same end steps: it equals the full replay of the current archive. An end step's decision (a provisional resolution, a unification merge) is made at the request's commit, after every recorded target, and the base holds no `none` read: no end step changes what a prefix entry read, so the base stays.

**Inputs from outside the archive.** A replay honours each archived receipt's capability outcome and does not re-run capability checks, so a later change to an installation's declaration does not alter it. Every other input the replay reads from outside the archive (author and transport provenance, the namespace, import inputs, runtime choices) must be shown not to change for prefix entries; a mutable one is a stop condition that needs a design rule.

### 17.14 Recovery in protocol 2 (changes §6.11)

§6.11 holds, with these changes. A recovering device runs every step in the background and resumes each from its last answered batch or staged page (§17.20); the person keeps using the library and the player throughout, and sees their own changes until the derivation has published.

| Step | Protocol 2 |
| --- | --- |
| start | as §6.11; the device keeps its token (§17.15, "Credentials across a restore") |
| snapshot | `POST /v1/snapshot {mode: "recovery", …, chain, limit: 1}`: answers `prefix` at the cursor or at the fork, else that a full `state` snapshot is needed, without building any view (below, "The fork"; §17.11) |
| inventory | every batch, answered per entry (below) |
| upload | every `need` entry, its seals and superseded receipts; the last request carries `final: true` |
| catch up | after the device's derivation has published: a delta `state` snapshot from the fork (when the answer named one) or a full `state` snapshot (when it named none), then pulls to the head; switch the base |
| finish | once the uploads and the catch-up are done; then merge what could not rejoin (below, "Merging after a restore") |

The device's outbox entries that never got a receipt are pushed by ordinary sync under the successor once the catch-up has switched the base; the recovery does not wait for them, and the status line says "Restoring synchronization" only while the steps above run.

**The fork.** The recovery snapshot request carries `chain: [{seq, digest}…]`: the device's own commits from its retained seals: its cursor, then, for k = 0, 1, 2, …, the latest commit it holds at or below the cursor's seq − 2^k, and last the earliest commit it holds at or after its fork floor (§17.11, §17.18); at most 64. It holds no seal at or before the last recovery floor it applied (§17.18), so every commit it holds has a listed commit at or before it: a restored backup's head anywhere in its window finds a fork. A commit below the fork floor is never listed, even when the device holds its seal: the device can't name what its copy changed after it. The server answers:
- `{prefix: true, cursor, head, install_watermark}` when the cursor commit is on the current chain, as §6.11 does;
- `{prefix: true, fork: {epoch, seq, digest}, head, install_watermark}` when another listed commit is on the current chain at or after F: the latest such. The device's records at its cursor differ from the server's at the fork only in the keys its own commits after the fork carried, which it keeps (§17.18). It inventories only its evidence published after the fork, and catches up with a delta `state` snapshot `{since: fork, keys: <those keys>}` (§17.11): records the server changed after the fork, plus its keys, never the whole library;
- otherwise (no listed commit on the chain at or after F, or more than 20,000 keys) `{prefix: false, head}`: the device inventories its evidence after F and catches up with a full `state` snapshot, fetched in the background once its derivation has published.

**Applying the fork delta.** The delta replaces what the device holds after the fork: its records change by the delta's items; its causal frontier and queue keys become the delta's (§17.11); its archived entries, `ntp_nodes` rows, seals and commit keys published after the fork are replaced by the delta's evidence and keys. An entry it held after the fork that the delta does not carry (a lost-timeline change that could not rejoin) leaves the live archive for the recovery's local evidence ("Merging after a restore", below), so nothing the device writes next depends on a node the server no longer holds.

For an up-to-date phone after the restore of a recent backup, the fork is the backup's head or close to it, and the catch-up costs the records changed since it.

**Inventory** lists the device's evidence after the later of F and the fork: a few thousand entries for a household's 30-day window, within the bounds. Each entry is answered `have`, `need`, `conflict` or **`before_floor`** with `reason: "floor"` (the server lacks it and could not join it at its place, §17.13; a protocol-1 request is answered `need` there, and its upload `before_floor`). Answers are per entry in every batch, open recovery or closed: a device sends every batch, however earlier batches were answered, and uploads every `need` entry, so evidence after F in a later batch is never skipped.

**Inventory preview** (read-only): `POST /v1/sync/recovery/inventory {preview: true, entries}`, with or without a `recovery_id`, also after the recovery has closed and when none exists. It joins nothing. Each entry is answered with two independent parts, so no answer hides another:
- `archive`: `unknown` (the server holds no entry with that ID), `admitted` or `rejected` (it holds the fact with the same content hash, and that is its current receipt's outcome; for a decision, `held`), or `conflict` (it holds another content under that ID);
- `before_floor: true | false` (with `reason: "floor" | "prefix_read"` when true): whether a recovery upload of the entry would be refused by the floor guard. An inventory entry names no decision's subject, so the preview and the inventory answer guards (a) and (b) only (`reason: "floor"`); a decision refused by guard (c) is answered `before_floor` with `reason: "prefix_read"` by its upload.

The answer is `{results: [{kind, id, archive, before_floor, reason?}…]}`, one result per entry in the request's order, `kind` and `id` as the entry names them.

Within the inventory's limits (2,000 entries; 64 KiB for phones). A device uses it to know, before it sends anything, what each change will become (below, "Merging after a restore") and to list what can't be recovered.

**Upload** gains two entry kinds and one answer:
- `{seal: {…, members}}`: the MAC verified, the members as §17.12 lists them (each a fact or a decision, sorted by `(kind, id, version)`, none repeated, `member_count` of them) and hashed to `members_digest`; answered `joined`, `known` or `invalid_receipt` (`invalid` when malformed), its result's `kind` `"seal"` and `id` its `digest`. Stored in the evidence store.
- `{superseded: receipt}`, a superseded receipt version the device holds (its result's `kind` `"superseded"`, `id` the receipt's `op_id`): the receipt MAC is verified (`invalid_receipt`, also for a receipt of another content than the archived fact's); its fact must be archived (`dependency_missing` naming the op otherwise, joined once the fact is); the floor guard applies (`before_floor`, guard (b) for a fact whose current receipt is at or before F); the same version already held is `known`; otherwise `joined`. A joined superseded receipt is kept in `superseded_receipts` with its `admitted` and `normalized_time` (§17.3) for every archived fact, whatever its current receipt's outcome, so a seal that lists either version of the fact verifies (§17.12, "Seals: what recovery proves"). It changes derived state, and so marks the account for derivation, only when it changes what `ProvisionallyAdmitted` reads (an admitted superseded receipt of a fact whose current receipt is rejected); otherwise it only completes seal membership.
- The answer **`before_floor {reason: "floor" | "prefix_read"}`** for an entry the floor guard refuses.

Seals and superseded receipts need no inventory. An upload request may carry `final: true`: this device has nothing more to upload. A protocol-2 upload is answered once its joins have committed (its `head` the account's then); its derivation publishes after it, and the device's catch-up waits for that (§17.10).

**One derivation for every device.** Uploads are joined into the archive at once, each joined entry taking the account's next `join_seq`; their answers (`joined`, `known`, `replaced`, `dependency_missing`, `invalid_receipt`, `invalid`, `conflict`, `part_stored`, `before_floor`) depend on the archive only. Derivation is a server job per account, never per device (§17.20):
- **It starts** at once when an upload carrying `final: true`, or a `finish`, arrives from any device, and takes every entry joined until then by every device (its **mark**: the `join_seq` it takes entries up to). After 60 s without another upload from a device that has joined entries and sent neither (a device that went away), it starts anyway. Otherwise nothing waits for a timer.
- **One runs at a time per account.** An upload that arrives while one runs and would join something is answered `server_busy` at once with `retry_after` (the derivation of a day's changes takes seconds) and is joined when the device sends it again after the derivation has ended, so the running derivation never sees it; an upload that joins nothing is answered as usual. When it ends, the next starts as soon as every device that joined entries after the mark has sent `final: true` or `finish` (or 60 s after such a device's last upload), and takes all of them. So any number of devices recovering together cost at most two derivations, and a device that returns later one more. A request that joins nothing (a repeat, an incomplete framed part, an inventory, a preview, `finish`) is answered at once.
- **A device's derivation** is the first one whose mark reaches the device's last joined entry: *pending* until it starts, *running* until it publishes. A device that joined nothing has none, and its catch-up is answered at once.
- Pushes are never refused because of a derivation: they commit as usual and the derivation takes them in as catch-up (below). Other devices' pulls are served as usual. The recovering device's catch-up pulls answer at once with the derivation's progress (§17.10).
- A server restart resumes it from its last checkpoint.
- The end-of-request steps of §6.11 (resolving subscribes still without an effective resolution, unifying identities, publishing the queue) run at the end of each derivation. A protocol-2 `finish` therefore marks no derivation of its own: it starts the one pending, if any.
- The entries its end pass joins although their causal past never completed are recorded in `joined_anyway`. A later push (or upload) that archives a dependency of one of them starts one derivation at once (after the running one, if any), so that entry then runs at its place (readiness, §17.13).

**Derivation** is the staged rebuild (§6.11, "An upload's derivation"), started from the latest exact checkpoint before every entry it has to place, and costing what changed after that checkpoint. It is the one derivation of every account whose derivation is staged: one with a replay base, a compacted one, and one whose archive is large or concentrated (§6.11's staging threshold). What it derives for comes from a recovery's joins, an end step's provisional resolution, or a push that archives, creates or opens what a `joined_anyway` entry waits for; each records the account in `derivations` in the transaction that commits it, and the derivation that publishes after the last such change removes the row. A restart derives every account that has one. A recovery's joins are decided at once (their answers depend on the archive and what is held only) and **held**: kept beside the archive, in the pending derivation's own rows (the facts as the publication leaves them, the decisions, the receipts they keep), where only the joining of later uploads and the derivation's replay read them; no pull, snapshot, read, push or causal frontier sees them. The commit of the derivation that takes them in moves them into the archive, with the records they change and the end steps' decisions: one upload is one commit, as when the account derives in place. The end steps (an upload's, or `finish`'s on such an account) are the derivation's own: its end pass makes the provisional resolutions in the staging file, ranked at the publication's commit (whose revision only the publication knows), and when it makes any, the derivation runs again from its checkpoint with them, so their registrations' dependents derive at their own places; its publication signs them at its own revision as its commit's first decisions, archives them with the joins and runs the unification once, at the head it publishes on. A moved head is caught up as in any derivation, its bounded final attempt included; each attempt's end pass makes only the further resolutions its catch-up needs. A resolution stands only while what it resolved is unchanged: when the catch-up holds a decision on the same feed, registration or podcast (another device's live subscribe to the same feed, or reopening the same podcast), the resolutions are made again at the new head (a final attempt releases the writer first), as the full replay places them. The resolutions, their dependents' records, the merges and the joins are that one commit. A push of a fact that is held waits (`server_busy` with `retry_after`) until its derivation publishes, and then finds it archived. A pending derivation always finishes on its own: it runs on the server's lifetime, never a request's, and one that fails is tried again in the background, each wait twice the last (up to a minute), until it publishes or cannot go ahead.

**A derivation that cannot go ahead.** A compacted account without a usable replay base (its file is missing, or not on the chain) cannot place anything in its history: its bodies at or before F are gone. Its recovery uploads are then answered as if F were at the head: every entry `before_floor` with `reason: "floor"`, joining nothing, so nothing is pending and nothing is retried; the device merges its own changes by itself as late arrivals at the head ("Merging after a restore", below), and the service page reports the missing base. A derivation that fails after its joins committed (it would read a deleted body, a fault the derivation's own assertion catches) changes nothing derived, stays pending, and is tried again in the background until it publishes (and at start); the upload is answered with its joins all the same, so the device goes on.

*Where it starts:*
- **The restore checkpoint** (the normal case after a restore). The restore transition keeps a read-only copy of the restored main file as it left it, `checkpoints/<epoch>.db` (§17.15), with the manifest's per-account heads beside it: a copy-on-write clone where the file system supports one (btrfs, XFS and APFS do), otherwise one copy, made once per restore.
  - **h_B** is the account's head as the backup's manifest records it (for a detected restore or a lost-timeline evidence transition, which have no manifest, the database's own head), before the transition: `(epoch_B, head_seq_B)`, compared in receipt order. It is never the account's position after the transition, `(E, head_seq_B)`: that orders after every receipt the lost server issued at `epoch_B`, so every restore would take the base.
  - The checkpoint is an exact replay checkpoint at h_B for an account whose library the manifest marks **settled** (§17.15): no recovery of the account was open and no derivation was pending or running; its base's `base_waiting`, `base_reads` and `base_consumed` were empty; no derivation had published after the base's F; and `joined_anyway` was empty. Then every entry at or before h_B was admitted live, or lies at or before F with nothing read beyond it, and no joined entry was waiting for a derivation. So nothing at or before h_B reads anything after h_B, and the main file at h_B equals the replay's state at h_B followed by end steps that change nothing.
  - A derivation starts there only while the account's own recovery from that restore is open (F is frozen then, so F is at or before h_B and every body after h_B is kept), and when every entry it joins, every receipt it replaces and every superseded receipt it adds is after h_B in receipt order, and no superseded receipt it adds belongs to a fact whose receipt is at or before h_B (what a fact's receipts admit is read at the fact's own position, whatever the superseded receipt's). A receipt the lost server issued after the backup, `(epoch_B, s, i)` with `s > head_seq_B`, is after it, and so is everything committed since the transition. It replays only (h_B, H].
- **The replay base at F** otherwise (an unsettled library, or lost evidence reaching at or before h_B, as after a second restore during an open recovery), when nothing the derivation joins changes what the base holds: no joined entry, receipt or superseded receipt at or before F (or of a fact there), and no joined decision on a subject the base recorded as read. On a compacted account the floor guard refused every such join; an account not yet compacted keeps its whole history and refuses nothing, and a join that reaches the base starts the derivation from the archive's start instead. It replays (F, H].
- **A backup without a base** (taken before protocol 2) is restored with the protocol-1 full rebuild from empty: it holds every body. This is the one recovery whose cost is the library's.

Either checkpoint is staged as a clone of its file where the file system supports one (otherwise a copy, reported on the service page as "Restore copies: full copies; recovery is slower on this file system"). The replay loads its state by key from the checkpoint's tables and its saved waiting list and consumed marks, never by reading the whole archive.

*Steps:*
1. **Replay to the staged head H** from the checkpoint, over the entries after it, in receipt order. The replay records every scope it writes (its **dirty set**). Then save a **pre-end checkpoint**: the staging store committed at H, with the replay's whole state beside it (the waiting list, consumed marks, effective-decision map, deferred work, `done` flags and the dirty set; the decision oracle is refreshed from it on restore).
2. **End pass in a savepoint**, over the dirty set only: the "joined anyway" pass; a refold of every dirty scope (never `refoldAll`); the queue's publication (an account has one queue, published whole from its replay); `RestoreSaved`. Each scope's result (its records; for a queue, its publication) is written as it is computed to the derivation's **output file**, `staging/<derivation>-out.db`, through its own connection and in its own transactions, so it lies outside the staging file's savepoint; the list of entries the joined-anyway pass joined is written beside them. Publication then writes into the main file exactly the rows the derivation changed, from the output file, compares only the dirty scopes' records (`RecordChanges`) and commits them as one commit. A scope outside the dirty set holds in the checkpoint exactly what the main file holds, so this equals the full end pass. Every row of the account is compared, outside the writer, from one read snapshot of the main file at the attempt's head (a recovery's joins sort before entries the main file derived since the checkpoint, whose effects may then change where the replay writes nothing, so no smaller set is exact); each row is written only where it differs from the main file's. Rows keep their relative order, which several readers depend on (identity evidence, a catalog item's insertion rank, causal dependents): a row the derivation added goes after every row the main file keeps, and the rows after it in the derivation's order are written again after it, except the run of them the main file already holds in that order. A queue step keeps the self-contained form the main file's step holds (§17.3).
3. **If the head moved** (H → H′: a background catalog push, a queue materialization, a live push): roll the staging file back to the savepoint (the output file keeps every result), restore the replay's state from step 1, replay (H, H′] as ordinary replay continuation (new evidence can make waiting entries ready, and recovered competitors still order by rank), recording the scopes it writes, save the new checkpoint, and run the end pass again. It refolds and republishes a scope exactly when (i) the replay of (H, H′] wrote it, (ii) this attempt's joined-anyway pass joins a different set of entries touching it than the previous attempt's, or (iii) it is a queue and (H, H′] changed an identity or generation mapping. Every other scope keeps its result in the output file, which is exact because an end-pass result is a function of its scope's inputs and none of them changed. Results are kept per owner of the records they publish: an episode's scopes (one per generation) publish that episode's records as its live generation shows them, so they are refolded, or kept, together. Publication writes every scope of either attempt from the output file. Nothing is appended after an end pass.
4. **Bounded final attempt.** After three moved-head attempts, the next takes the writer for its catch-up and publication: at most 2,000 rows and 4 MiB of bodies replayed, and the end pass of the scopes they touch. It compares only what can have changed since the attempt before it, whose plan it keeps: the rows that plan writes, the rows that attempt's end pass and its own catch-up and end pass wrote (other than results kept from an earlier attempt), and the rows the main file wrote since that attempt's comparison began, which the writer notes from then until the final attempt and never otherwise (when that note is gone, as after a restart of the writer's connection, it compares every row). The tables whose rows' order readers depend on are compared whole. Pushes meanwhile wait for the writer as for any write (§17.20) and are never refused because of it; the account's refresher and queue materialization wait. A commit over the budget (an import) is first replayed in an attempt that does not hold the writer.

**Budgets at 100,000 episodes** (permanent tests; a limit changes only by measurement):

| Work | Limit |
| --- | --- |
| The restore transition's checkpoint, with clones | 2 s (a copy is measured and reported) |
| A derivation from the restore checkpoint: a restore of the latest daily, one day of lost changes (about 400 entries) from one phone, clone, replay, end pass and publication | 30 s |
| A derivation from the base at F with 30 days of entries after F (about 12,000) | 10 min, as a background job; nothing waits for it |
| The writer held by a final attempt | 7.5 s |
| Any one request of a recovering device | answered within 1 s of the server reading it, except a push or upload's own bounded work (§17.20) |

A derivation that would read a deleted body fails, changes nothing, keeps the recovery open with its bodies and base, and the service page reports it.

**Seals: what recovery proves.** After a restore to backup B, each recovering device uploads its seals with their members, its entries and the superseded receipt versions it holds.
- **One commit.** The server verifies each seal's MAC and that its members hash to `members_digest`. A member `(kind, id, version)` is **held** when the server holds a fact whose current or superseded receipt has hash `version`, or a decision whose canonical body has hash `version`.
- **Lost seals** are the verified seals that are not commits of the restored server's own log (another digest at that position, or a position its log lacks).
- **The target T** is the lost seal of this restore's lost timeline (the account's current library, an epoch at or after h_B's) with the greatest `(epoch, seq)`: epochs only rise on a server (§11.3), so T's epoch is the latest timeline any returned device knew. A seal an earlier recovery uploaded (an earlier epoch) is never the target; it shows as an older branch, and without a seal of this restore's timeline nothing is traced. Two verified lost seals at the same `(epoch, seq)` with different digests (a rollback outside the restore tool) make the target ambiguous: nothing past their common ancestor is certified, and the report says so. The ancestor is found by following the other seal's `prev_digest`s back to the target chain; when they lead to the restored log or break, nothing past the fork is certified.
- **The target chain.** From T, follow `prev_digest` backwards, each step to the verified seal or the backup's own commit at `seq − 1` whose digest equals it. The first commit of the backup's log reached is the **fork f**. If the chain does not reach the backup's log (a missing link), nothing on it is certified; its entries are still joined.
- **Completeness** runs forward along the chain from f: a step is complete when its seal verifies, links and has every member held (a slot-only commit once it verifies and links). The **proved-complete position** is the end of the unbroken complete run from f.
- **Older branches** (lost seals not on the target chain) are grouped into their own chains, reported separately and never certify anything; their entries are joined, subject to the guard.
- The checker is a function of the seals and entries held: it runs again after every derivation and at every `finish`, so arrival order never changes the final report. No seal proves that nothing came after the last one presented.

**The report.** A protocol-2 `finish` answers the session's summary (§6.11) with `report` (absent for an account never restored), and every recovering device shows it as its state difference report and keeps it in the Synchronization log. Times are Unix milliseconds:
- `backup_time`: when the restored backup was taken (its manifest's `taken_at`, recorded by the restore); for a restore detected without a backup record, the commit time of the restored head: "The server was restored from a backup of <date>."
- `proved: {epoch, seq, time} | null`: "Everything up to <time> was recovered."
- `missing_after: {time, count}`: "<count> changes made after <time> could not be recovered."
- `unseen_after: time`: "Changes made after <time> on devices that have not yet reconnected may still be recovered when they do."
- `start_unproved: time`: "Changes from the server's last period (from <time>) were recovered, but where that period began can't be proved, so this report can't say they are all here."
- `ambiguous: true` when two lost timelines share a position: nothing past their common ancestor is certified.
- `older_branches: [{from, to, recovered}]`: "An earlier period, <from>–<to>, that the server later went back on: <recovered> changes recovered."
- `rolled_back_in_backup: {from, to}` when f is before the backup's head: "This backup also contains changes from <from> to <to> that the server later went back on."
- `lost_other_devices: count`: "<count> changes made on other devices could not be recovered."
- On the phone, in the Synchronization log: "The server was restored from a backup of <date>. Everything up to <time> was recovered. These differ from what this iPhone showed: …". A recovery that met `invalid_receipt`, `conflict`, `dependency_missing` or `before_floor` says "Some changes could not be recovered" and lists them, and the status line shows the note of "Merging after a restore".

**Closure.** A restore transition, or a lost-timeline evidence transition, opens a recovery for each account. It stays open for **30 days of server running time** (§17.8). While it is open, F is frozen. It closes:
- after 30 running days, once no derivation is pending (accepted evidence is derived before F moves);
- or when the owner ends it on the service page, at any time (`POST /v1/admin/recovery/end {account_id}`, an administrator's web session).

The server checks for recoveries that have run their time at start and every 5 minutes, with the running record, whether or not daily backups run. The restore checkpoint goes when the last recovery closes, by time or by the owner. A device's own recovery session (§6.11) never keeps a recovery open: one it never finished (a reinstalled or wiped phone) freezes nothing.

A completeness proof never ends it. When the proof covers the target chain the service page offers: "Everything the returned devices knew about is back. End recovery now?" The proof covers what returned devices knew; it cannot show that a device still away holds nothing later. After closure F moves again, and lost evidence keeps joining at its original place as long as it changes nothing at or before F and nothing a prefix entry read; what can't join is merged as below.

**Merging after a restore.** A restore never stops sync to ask anything. A device whose lost-timeline changes and unsent changes can't all rejoin at their place merges them by itself, the same way after any restore, with or without `before_floor` answers, open recovery or closed. It classifies each of its own unsent and lost changes with the inventory preview, then:

| `archive` | `before_floor` | What merging does | Counted as |
| --- | --- | --- | --- |
| `unknown` | false | uploaded by the recovery and joined at its original place | recovered |
| `unknown` | true | pushed as a late change with `merge` consent: the same fact (ID and content) in a new slot of the successor installation, although it holds an old-lineage receipt; the re-sent changes take their slots before those of the outbox entries still unsent, which may depend on them and are numbered after them; admitted at the head with exact values, times and statistics; where it competes with a change made since, the later arrival wins | sent again |
| `admitted` | either | nothing: the server holds it | — |
| `rejected` | either | **can't be recovered**: pushing it again is answered `duplicate` with its existing rejection, which the ID rule never changes | lost |
| `conflict` | either | nothing is sent; listed with the evidence fault | lost |

- An inventory or upload answer `before_floor` is merged as the preview's `unknown` with `before_floor: true`: the change is sent again as a late change.
- **The outcome** is computed from the actual upload and push answers, never from the preview, and kept in the Synchronization log: "The server was restored from a backup of 27 November. Everything up to 09:12 was recovered. 12 changes were sent again. 3 earlier actions couldn't be recovered, because the server had already refused them: Mark as played — "Episode title" (12 Mar) …". No message says all changes came back while any action couldn't be.
- **The status line** then shows a short note that blocks nothing: "3 changes couldn't be recovered". Tapping it opens that log entry; it goes once the person has seen it.
- Actions that can't be recovered **count as losses** in the outcome and in the recovery report, even when this device made them.
- **Local evidence.** The device keeps each such action's archive entry (type, item, value, time) in its evidence store for as long as that store's recovery window lasts, so an older backup restored later can still use it; its summary stays in the Synchronization log until the person clears it. On the web, the journal keeps it.
- **No silent re-authoring.** A device never sends the person's intent again as a new action with a new ID.
- Use the server's library (§17.9) stays available while unsent changes remain; after a restore its confirmation also lists, apart, the actions that can't be recovered either way.

**What a person loses when a device returns late:** its own changes the server never saw, none (they are merged; an edit made meanwhile can win); its own original actions the server already refused, not recovered (listed in the log with the status-line note, counted, kept on the device); other devices' changes that only it held, lost when they can't rejoin at their place (counted in the report and the log).

**The restore guarantee.** Restoring a verified backup B recovers every change the server had accepted when it was lost, and the report proves it, when all of these hold:
1. **B is recent enough:** its head is at or after the F in force when the server was lost (every retained daily within 90 days, and any newer on-demand or anchor backup).
2. **A surviving device holds each change:** every node published after B's head was received by at least one device that still exists and recovers while its changes are still after F: at least 30 days of server running time, usually until B is 90 days old. Changes made only in a browser whose journal had retired them, and changes a lost device never pushed, are not recoverable, as in protocol 1.
3. **Those devices kept their storage** and prune only on a server floor after applying it.
4. **No import came after B.** Otherwise everything except that import and what depends on it is recovered; the restore tool warns first (§17.15).
5. **Nothing failed verification**; failures are listed.
6. **B carries its base file** (every protocol-2 backup does, including one taken during an open recovery).

Inside the guarantee every lost change rejoins at its original place and guards (a)–(c) never fire. Backups failing for more than 60 days make F the 90-day cap, and restoring the old daily then proves completeness only from the cap ("Changes between <B's time> and <cap time> may be missing"); an on-demand backup older than F is treated the same way.

**Documented limitations.**
1. Evidence from a timeline that left the current history before F (the lost server had itself restored a backup older than the floor, or was rolled back outside the restore tool, such as a VM snapshot) is not joined at its original place; nor is evidence that would change what an earlier recovered change relied on. A device's own such changes are merged as new arrivals at the head; other devices' are counted as lost.
2. An original action the server already refused can't be recovered.
3. When no returned device holds the start of the lost server's latest period, the report says it can't prove that period complete.
4. A device returning after its changes have aged past the oldest kept backup gets them back only as new arrivals, and an edit made meanwhile can win.
5. One episode played for years still makes its history slow to recompute (unchanged).

### 17.15 Backup and restore (changes §11.2–§11.4)

**A backup is a folder** `nottennapod-<UTC yyyyMMdd-HHmmss>-<n>/` (dailies `nottennapod-daily-<counter>-<UTC>/`) holding:
- `main.db.gz`: the main file, written and signed exactly as §11.2's version 2 backup;
- `base-<account_id>-<log_id>.db.gz`: each library's base file, written and signed the same way, taken in the same daily run;
- `manifest.json`: `{format: "nottennapod-backup-manifest", version: 1, server_id, key_id, kind: "daily" | "on_demand" | "anchor" | "pre_replace" | "first_compaction", created_at, main: {file, size, sha256}, libraries: [{account_id, log_id, epoch, head_seq, head_digest, base_position: [epoch, seq] | null, base: {file, size, sha256} | null, settled: true | false}], mac}`, sorted by `account_id`; `mac` in padded standard base64 of HMAC-SHA256 under the backup MAC key (§11.2) over `"nottennapod-backup-manifest\0"` followed by `UTF-8(JCS(manifest without mac))`.

- **Every account is listed**, compacted or not. An account that has no base yet (before its first daily step) has `base_position: null` and `base: null`, and keeps its `head_seq` and `head_digest`; it is restored with every body, like a backup from before protocol 2.
- **`settled`** is true when, in the backup's read transaction, no recovery of the account was open and no derivation was pending or running, the library's base had empty `base_waiting`, `base_reads` and `base_consumed`, no derivation had published after the base's F, and `joined_anyway` was empty: then the restored main file is an exact replay checkpoint at the backup's head (§17.14, "Where it starts"). An account without a base is never settled.
- **Verification** (§11.2's checks, and at restore) fails unless the manifest's MAC verifies, every file matches its size and SHA-256, and each base file's own `base_position` equals its manifest entry's.
- **Per-account heads.** `libraries[].{log_id, epoch, head_seq, head_digest}` are the account's head in the backup's read transaction. Each backup's head is at or after its own bases' positions.
- **An on-demand backup during a base advance** waits for the advance's current batch and records the pair's matching position.
- **Retention** is unchanged (§11.2): the last 30 verified dailies, counted as folders; on-demand, anchor, pre-replace and first-compaction backups are never pruned, and neither is the pre-migration backup (§17.1). Disk safety counts every file of the folder.
- A backup written before protocol 2 (one `.db.gz` or `.db` file) still restores; it has every body and no base.

**Anchor backups.** After every import and every Replace publication the server takes an **anchor backup**: on-demand, `kind: "anchor"`, verified like a daily. Its failure is shown on the service page and retried with the daily schedule.

**Import evidence and the anchor.** An import's decisions are evidence after F until F passes them, and F is the head of the oldest verified daily on the current chain (§17.6): so until a verified backup holds the import, a `state` snapshot carries its decisions with the rest of the evidence after F, and devices that pulled the import keep them. An anchor that fails or is still unverified holds nothing back by itself; it is retried with the daily schedule. A backup taken during an import's publication is fenced before it, so it does not contain the import. A backup older than an import does not bring that import back; the restore tool says so before it runs: "This backup is older than the import of 28 November; restoring it does not bring that import back, and listening that depends on it can't be recovered. Newer backups: …". Facts that depend on the missing import answer `dependency_missing` and are listed.

**Restore** (§11.4) takes a backup folder (or a pre-protocol-2 file):
- it checks the manifest, then verifies every file as §11.4's steps 1–3 do;
- it installs the main file and every base file **atomically**: each is staged beside the live one (the bases in their own folder) and fsynced, and the swap that renames them into place is recorded first in `restore-state.json` (the restore's `swap` step, its marker); a start that finds it recorded completes the whole set before it opens anything, and never runs on a mixed set;
- **a backup from before protocol 2**, or a library whose manifest entry has no base, installs no base: in the same marked set, every existing base file of the libraries it restores is moved out, into `bases.pre-restore-<UTC>/` beside the kept database (§11.4 step 5), so no stale base is ever read. At every start, a base file whose library the main file records no `base_position` for, or another position than the file's own (once any marked set is completed), is moved there too, and so is a restore checkpoint whose epoch is not the latest transition's;
- the transition (§11.3) also writes a running interval `[backup's created_at, now]` into `server_alive` (§17.8), opens a recovery for every account (§17.14), and keeps the **restore checkpoint** `checkpoints/<epoch>.db`: a read-only clone (a copy where the file system has no clones) of the main file as the transition left it, before any new commit, with the manifest's per-account heads and `settled` beside it (`checkpoints/<epoch>.json`; h_B of §17.14). A detected restore or a lost-timeline evidence transition has no manifest: the transition writes the database's own heads, and `settled` as it evaluates the manifest's condition on that database, before it changes any epoch. It is kept only when at least one library was settled (no derivation could start from it otherwise). It is deleted once every account's recovery has closed, and a later transition deletes it when it keeps its own. A lost-timeline evidence transition, which happens while the server runs, keeps none: its derivations start from the base;
- the free-space check counts every file of the folder, the checkpoint at its full size when the file system has no clones, and, then, one derivation's staging copy of the checkpoint or base as well.

A server whose backups have failed adds to its warning: "A restore would lose changes made before <date> on devices."

**Restore detection by content (changes §11.3).** Only a database that may hold older content than the server served is a restore; an intact, copied or moved database never is. A protocol-1 server applies the same rule.
- **The record.** `restore-state.json` holds each account's head `(log_id, epoch, head_seq, head_digest)`. A write transaction that commits a new head has its head recorded before its request is answered: the file is rewritten by atomic rename and fsync, and writes that commit together share one rewrite. That is one small file write per committing request, a few a minute for a household. A crash between the commit and the record leaves the database ahead of it, which is safe.
- **At start**, an account is **intact** when its log holds the recorded `head_seq` with the recorded digest, in the recorded `log_id` and epoch (its head may be later). When every recorded account is intact and none of §11.3's other signs is present (another incarnation, the backup marker, an auth revision below the record, an access-removing change that may have been rolled back, missing metadata), the start is not a restore, whatever the file's identity: an identical copy, a data folder moved or copied to another disk, a recreated volume. The new file identity is then recorded.
- **A rollback** is an account whose recorded head is missing, or holds another digest, or whose `log_id` or epoch differs, or that the database lacks: that start is a restore, also when the file identity is unchanged (an older copy written in place over the live file).
- **What it can't see:** state that no commit records (a sign-in's credential, stored push parts). Nothing a person did is lost: a credential is re-established at its first use (below), and parts are sent again.

**Credentials across a restore (changes §11.3).** A restore keeps phones and browsers signed in unless an access-removing change could have been rolled back. Devices then meet `lineage_mismatch` and recover by themselves, with no sign-in.

- **Credentials a restore can check.** A protocol-2 server issues device tokens and web sessions as `ntp2_<claims>.<mac>`. `claims` is base64url (no padding) of `UTF-8(JCS({v: 1, kind: "device" | "web", account_id, install_id, nonce_sha256, credentials_version, auth_revision, issued_at, expires_at, key_id, random}))`:
  - `install_id` and `nonce_sha256` (lowercase hex SHA-256 of the installation's instance nonce) name the installation the credential is bound to;
  - `credentials_version` is the login's; `auth_revision` is the server's auth revision when it was issued (§11.3);
  - `expires_at` is `issued_at` plus the web session lifetime (30 days) for a web session, `null` for a device token, which never expires;
  - `random` is 32 random bytes in base64url.

  `mac` is base64url of `HMAC-SHA256(credential_key, "nottennapod credential\0" ‖ claims)`, `credential_key = HMAC-SHA256(receipt_key[key_id], "nottennapod credential\0" ‖ credential.key)`, where `credential.key` is the 32 random bytes of the file of that name in the data directory (mode 0600). Receipt keys live outside the database and every backup (§11.1), so no restore loses or rolls them back. `credential.key` lives outside the database, every backup **and the key bundle**: it stays with the data directory, so a restore in place or a moved data folder keeps every credential checkable, and a restore onto a new data directory has none of it, so no credential issued before that restore can verify, whatever its claims say. A start that finds no `credential.key` writes a new one (atomic rename and fsync) before it issues anything; from then on only the credentials the database holds work, and a credential it does not hold answers `401`. Protocol 1 ignores the file. The server stores the SHA-256 of the whole token, as for `ntp1_` tokens; clients treat both forms as opaque. A web session's cookie keeps its §5.2 name and attributes, and its row's expiry is still renewed on use as §5.2 says; the claims' `expires_at` never changes.
- **A browser's session is bound to its installation.** Sign-in issues an unbound web session (`install_id` and `nonce_sha256` `null`), which serves only installation registration. When the browser registers or resumes its installation (`POST /v1/installations`), the server binds that session to the installation in place and, in the same transaction, issues a session whose claims name the installation, setting its cookie (§5.2) in that response while clearing the first one's. The first session stays valid, bound to the installation, until the installation's sign-out, revocation or re-registration ends it with the installation's other sessions, so the requests the browser's other tabs sent with it before the answer reached them still work. Replace library's publication ends the confirming browser's sessions instead, with cause `rebind` (§17.16): that browser is signed out with the rest. Every later request presents the bound cookie, so a browser's session can be re-established with its installation like a device token. A protocol-1 web client sees only a new cookie value, which its browser keeps.
- **Ended credentials.** Every deletion of a credential, for any reason (sign-out, revocation of its installation, a password change or reset, Replace library, a re-registration that replaces an installation's earlier credentials, account deletion), records its hash in `ended_credentials(token_hash, account_id, kind, install_id, expires_at, ended_at, cause)` in the same transaction (the server stores only hashes, so `ntp1_` deletions are recorded too; they are never re-established); `cause` is `replace:<import_id>` for those Replace's publication ends, `rebind` for the sessions of the browser that confirmed the replace, which its publication ends too, and otherwise names the change (`sign_out`, `revoke`, `password`, `reregister`, `account_deleted`). An installation's revocation records its cause the same way. Replace's publication records the `ntp1_` tokens it ends as well, so its undo can put them back; no other `ntp1_` deletion needs a row, because an `ntp1_` token is never re-established. A web session's row is dropped once its `expires_at` has passed (re-establishment refuses it from then on anyway); a device token's row is kept for the life of the account. An expiry needs no row: a lapsed web session is refused by its claims.
- **At the transition** let `R` be the highest auth revision `restore-state.json` records, committed or pending, and `r_B` the restored database's:
  - **The restore command with the pre-restore database readable and of this server** (§11.4 step 4): beside each account's login it carries the account's device tokens, web sessions, `ended_credentials`, and each installation's revocation and supersession state. That database already reflects every removal, so nobody signs in again. An installation created after the backup is carried as an identity only (ID, nonce hash, kind, `created_from`, revocation); its transport state is the restored one, so its next push meets `lineage_mismatch` and it recovers as every device does. **Undoing Replace library** (the backup `B_pre` is the account's `pre_replace` backup and the pre-restore database's library for the account is the one that Replace published) is that carry, plus one step for that account, taken only when the pre-restore database holds the account active and its login's `credentials_version` equal to `B_pre`'s (no password change or reset, disable or deletion since the Replace):
    - it puts back into `auth_tokens` each of `B_pre`'s device tokens and web sessions whose hash the pre-restore database's `ended_credentials` holds with that Replace's `cause`, except a web session whose row or claims have expired, and drops those `ended_credentials` rows; a credential ended for any other cause (`rebind` included, so the confirming browser's sessions stay ended), before or after the Replace, stays ended;
    - it clears the revocations with that Replace's cause; a revocation for any other cause, and every supersession, is carried as it is.

    Devices that never switched then still hold credentials the database holds, and keep working on the restored library; devices that signed in to the new one keep the credential they got and hand their library over to it (§17.16). When the condition does not hold, the undo is the plain carry: every credential from before the change stays ended, and the devices that held one sign in with the current password.
  - **Otherwise** (a detected restore: a VM snapshot, an older file put back) **when `r_B = R`**: no access-removing change came after the backup. Every credential the restored database holds stays, except web sessions whose row has expired, which the transition deletes.
  - **When `r_B < R` and the access-removal journal covers `r_B`** (its start at or below `r_B`) and none of its entries above `r_B` removed every credential: the access-removing changes the restore rolled back are known, and only they are undone again. The journal's entries above `r_B` are applied (§11.3): the credentials each removed are deleted and recorded in `ended_credentials` with the change's cause, and so are the credentials each entry lists as ended that the restored database never held (issued after the backup, then removed); a revoked installation is revoked again; an entry that removed a whole account's access (a password change or reset, a disable, a demotion, a deletion) raises that account's own credential floor (`credential_floors`) to its revision. `credential.key` stays: every other credential stays or is re-established at its first use, so only the devices and browsers those changes signed out sign in again.
  - **When the journal does not cover `r_B`, an entry above `r_B` removed every credential, or there is no `restore-state.json`** (a restore onto a new data directory, or the file lost): an access-removing change may have been rolled back that nothing records. Every credential the restored database holds is deleted; those devices sign in again. This is the one case in which a restore asks anything of a person. Before it deletes them, the transition writes a new `credential.key` (atomic rename and fsync), so no credential issued before it can be re-established. Without `restore-state.json` the server can't know the highest revision any credential carried (one issued after the backup may claim more than `r_B`), so the floor alone can't refuse it; the new key does, also when `restore-state.json` alone was lost and the old `credential.key` is still there.
  - **The auth revision after it.** When the transition keeps or carries credentials it sets the database's auth revision to `max(r_B, R)` and records `credential_floor = max(r_B, R)`; when it deletes them, it sets the revision to `max(r_B, R) + 1`, recorded in two phases as §11.3 does, and records `credential_floor = max(r_B, R) + 1`; when it applies the journal, it sets the revision to `max(r_B, R) + 1` in two phases and records `credential_floor = r_B`, which every credential issued since the backup claims at least (the removals among them are refused by their ended rows, revocations and account floors). The floor is in the database (`server_meta`) with the transition's time. So the next start finds the database at or above the record and detects nothing, and a credential issued afterwards carries a revision at or above the floor, while one issued before a deleting transition is below it (and, with the new `credential.key`, does not verify either).
  - **Credentials versions** are never changed by a transition in protocol 2 (protocol 1 raises every one). The restore command carries each carried login's version with its password hash, as the pre-restore database holds them; a login it does not carry keeps the backup's. A version then changes only with its login's password, so a credential kept or re-established after a restore still matches its login, and one issued after a password change the restore rolled back never does. Protocol 1's raise stopped a sign-in that had verified a password before the restore from completing after it; a restore runs while the server is stopped, so no sign-in is in flight.
- **Re-establishment.** An `ntp2_` credential the database does not hold is re-established at its first use, in the request's own transaction, when all of these hold: its MAC verifies; for a web session, now is before its claims' `expires_at`; `claims.auth_revision` is at or above `credential_floor` and its account's floor (no access-removing change came between its issue and the last transition) and at or below the database's auth revision (a credential claiming a revision the database never reached is not this database's); its hash is not in `ended_credentials`; its account exists and is active with the claimed `credentials_version`; and its installation is either absent or holds the same nonce hash and is neither revoked nor superseded. It does not depend on a transition: a credential whose row an undetected rollback lost (a copy taken just after a sign-in) is re-established the same way. Re-establishment inserts the credential's row, bound to its installation, with a web session's row expiring at its claims' `expires_at`, and, for an absent installation, the installation's identity (ID, account, nonce hash, kind, transport at zero), as a sign-in that registers it would; the device's next registration of that installation with the nonce whose hash it holds completes it (its nonce, platform, name, version and capabilities). Anything else answers `401` as an unknown credential does. A device or browser never has to do anything for it: it presents its credential as always.
- **What stays safe, and why:**
  - *No removed access comes back.* When the server can't prove a credential's revocation state, the credential is not re-established; the person signs in. Every access-removing change raises the auth revision in two phases, recorded in `restore-state.json`, which no restore rolls back (§11.3). A credential kept or re-established was issued at or after the last such change before the transition (`r_B = R`, or its claim `≥ credential_floor`), or every change after the backup is in the journal the transition applied; one deleted since, for whatever reason, is in `ended_credentials` or belongs to a revoked installation, an account whose floor is above its claim, or a changed login. Where nothing is recorded (no `restore-state.json`), the new `credential.key` refuses every earlier credential, whatever revision it claims. The undo of a Replace puts back only what that Replace itself ended, and only while the login is unchanged. A changed password, a disabled or deleted account and a revoked installation are each checked against the current database at every request (§5.7); a held `ntp2_` credential whose claims' `credentials_version` differs from its login's answers `401` too, so no row put back by any path outlives a password change.
  - *No expired session comes back.* A web session's lifetime is in its signed claims, and a kept row is checked as it always is. Expiry is checked rather than counted as an access-removing change: browsers lapse whenever they go unused for 30 days, and raising the auth revision for each would make every later restore delete every credential (`r_B < R`) for a change that removed nobody's live access. The cost of the bound: a browser whose session was issued after the backup, more than 30 days before the restore, and renewed since, signs in again; with daily backups that needs a restore of a backup older than 30 days.
  - *No credential can be made up.* The MAC key is outside the database and the backups; only this server's data directory can issue `ntp2_` credentials.
  - *Copies stay apart.* The nonce hash binds a credential to its installation; a copy still takes a new installation (§6.10), and re-establishment never joins two nonces.
  - *Unchanged:* tokens from before protocol 2 (`ntp1_`) are kept only by the restore command (with the undo of a Replace) and by a detected restore with `r_B = R`; one issued after the backup by an earlier server answers `401`, and that device signs in again.

### 17.16 Replace library

Replace library swaps an account's library for an imported Android database backup or OPML file, keeping the login, and signs the devices out so they adopt the new library.

**On the web** (Settings → Import, "Replace library…"):
1. Pick the file. The confirmation shows what is deleted ("Every podcast, episode state, the queue, favourites, history and statistics on the server"), what is kept ("Your username and password"), what happens to devices ("Phones and browsers, this one included, will be signed out; when they sign in again they switch to the new library. Changes a phone hasn't sent yet stay on that phone and are listed there"), and each installation's `last_synced_at` ("iPad — last synchronized 41 days ago"). The person types their username, as account deletion asks (§5.1).
2. Upload and processing run as an import does (§11.5). The current library stays live and syncing.
3. **Publication, behind a write fence:**
   1. **Fence** (one transaction): the import's phase becomes `backing_up` and the account's head is recorded on it as `H_pre`. From then on every commit into the account (push, recovery upload and finish, import, rebuild, refresh and other server commits, a derivation's publication) answers `503 server_busy` with `retry_after: 30`, and a base advance or compaction waits to start (an advance already under way finishes; the backup waits for it); reads continue.
   2. **Pre-replace backup** (`kind: "pre_replace"`) through the guarded runner (§11.2 disk checks), into the backup folder. The fence holds, so its account head is exactly `H_pre`: the exact undo cut. Its folder's name is recorded on the import (`pre_replace_backup`) and the phase becomes `publishing`. `insufficient_space` or any other failure fails the import (`reason: insufficient_space: …` or `backup_failed: …`), which clears the fence and changes nothing.
   3. **Publish** (one transaction): delete the account's library, history and lineage state (devices' transport, recoveries, compaction state, the replay base's state, derivations; the base file is set aside at the next start); keep the account row, logins, auth revision, installations (revoked with `cause: replace:<import_id>`; their rows stay, their transport reset) and import rows; give the account the import's **new `log_id`** (chosen when it was reserved) at seq 0 and the same epoch, keeping the namespace; copy the staged library; end the confirming browser's sessions with `cause: rebind` (§17.15), so an undo never puts them back, and every other device token and web session with `cause: replace:<import_id>`, recording them in `ended_credentials`; raise the auth revision and the view generation; mark the import published, which clears the fence. The new library's base starts empty at its first commit. The confirming browser is signed out with the rest: publication runs after the upload's requests are answered, so no response could carry it a new cookie; it signs in and registers a new web installation for the new library as every other browser does.
   4. A crash or stop between the steps resumes at the next start from the import's recorded phase (`backing_up` takes the backup again, `publishing` publishes); the fence holds meanwhile. A start that cannot resume the import (its file gone, a restore since) fails it, which clears the fence.
4. After publication the server takes the anchor backup (§17.15). Devices that sign in before it is verified get the import's decisions in their snapshot.

**API.**
- `POST /v1/import {…, replace: true}` reserves into a non-empty account; without `replace` a non-empty account is still `409 account_not_empty`. The import's value then carries `replace: true` and, once taken, `pre_replace_backup` (the backup folder's name, which undoes it).
- A replace is always a new import with a new `import_id`, even when the fingerprint matches an earlier import of the account: the fingerprint check that returns the existing import applies within the current lineage, and a retry of the same pending replace returns that replace. New import IDs give new UUIDv5 decision IDs, so re-importing the same file never collides with the old lineage.
- `POST /v1/import/{id}/finish {confirm: <username>}`: the account's username exactly, else `400 invalid_request` and the upload stays.
- The device sign-in response (§5.3) gains `library: {log_id, created_at, replaced_at?}`, and so does a protocol-2 `409 lineage_unknown`, so a device that is still signed in learns which library the account now has.

**On a phone.**
- The next request answers `401`, so the phone shows "Sign in again" (§10.3); pushes held by the fence end the same way, and their changes stay in the earlier library.
- After signing in, `library.log_id` differs and `replaced_at` is set: the phone runs a **first attachment** (§15.4). Local server libraries are keyed by `(account_id, log_id)`; the namespace is unchanged by a replace, so it does not tell libraries apart.
- The attach screen says: "The library on the server was replaced on 28 November. This iPhone now shows the new library." If the earlier library has unsent changes, it lists them, grouped as Use the server's library lists them (§17.9): "These changes made on this iPhone weren't sent before the library was replaced. They're kept in the earlier library on this iPhone." with **[Export earlier library]** and **[Remove earlier library]** (which confirms first). Nothing is sent to the new lineage and nothing is dropped without confirmation.
- Old app versions reach the same path through `401` and `lineage_unknown` (§11.6). Browsers are signed out and then show the new library.

**Undo** is restoring the pre-replace backup with the restore command (§17.15). The restore recognizes it as the undo when the backup's kind is `pre_replace` and its head of the account is the recorded `H_pre` of the replace that published the account's current library, and says so before it runs. Restore is server-wide: on a server with several accounts the others are rolled back too and recover from their devices, so the confirmation says so. After undo the account's `log_id` is the old one again at a new epoch. The restore puts back the credentials the Replace's own publication ended and clears its revocations, while the login is unchanged (§17.15, "Undoing Replace library"), so nobody signs in:
- **A phone that never switched** (it made no request between the Replace and the undo) still holds its old credential, bound to its old installation `I_old`; the restore put that credential's row back and cleared `I_old`'s revocation. It meets `lineage_mismatch` on its active old library and recovers (§17.14). A phone that met the Replace's `401` and has not signed in since dropped its credential then; it signs in, gets the old `library`, which is its active one, and recovers.
- **A password change or reset, a disable or a deletion between the Replace and the undo** leaves every credential issued before it ended: the restore puts nothing back, and the phones and browsers that held them sign in with the current password (a phone that switched does steps 1–3 below with the installation it registers).
- **A phone that had signed in to the new library** holds the post-replace credential, bound to the installation `I_new` it registered then; the restore carried `I_new` as an identity. Its next request names the new `log_id` and meets `409 lineage_unknown` with the old `library` (§17.16, API). It then hands the old library over to `I_new`:
  1. it finds its inactive library for `(account, old log_id)` and reactivates exactly that library; the post-replace library becomes inactive with its unsent changes, and is listed;
  2. the reactivated library takes `I_new` as its installation, because the phone no longer holds a credential for `I_old` (it dropped it at the replace's `401`): it starts recovery as §6.11 does, whose successor request is made for `I_new`, and renumbers its outstanding envelopes onto the successor as §6.10's transport switch does (fact IDs, authors, order, dependencies and framing unchanged; it keeps its author);
  3. recovery then finds the cursor on the restored chain (the pre-replace backup's head is the fence's `H_pre`, and the fence answered every later push `server_busy`), so it is a `prefix` recovery with nothing to upload, and the outbox (the changes the fence or the replace caught) is pushed under the successor.
- **A phone whose post-replace credential the restore can't keep** (a detected restore with `r_B < R`, or a restore onto a new data directory) signs in, gets the old `library`, and does steps 1–3 with the installation it registers.
- Changes the server accepted in the new lineage are not in the backup; they stay in the phones' inactive post-replace libraries and can be exported. Inactive libraries never prune, so undo works however long after the replace.

### 17.17 Migration: the first compaction

The server's own migration comes first: at its first start on an earlier schema the protocol-2 server writes the pre-migration backup before any schema change (§17.1), then runs its migrations, which add the protocol-2 tables and columns, record each account's head as its change-position start (`account_logs.changes_from`, §17.11), fill the superseded receipts' `admitted` and `normalized_time` from their bodies, and compact nothing. The migrations' transaction records the pre-migration backup and each account's head in it, for the service page's rollback line (§17.1). Nothing later changes a change position except a commit that writes or removes the record; compaction never does.

The daily step after the next daily backup builds every account's first replay base at F (§17.13). When an account's gate opens (§17.1), its first compaction runs these steps in the daily job, before its first daily run of §17.4:
1. **The check.** The account is derived from its new base to its head, staged, as any derivation from the base is (§17.14): the scratch copy of the base advanced to the head, compared with every live row of the account. It publishes the derived rows that differ only when no record differs, which fills in the derived rows the protocol-1 server never wrote: a clear's or a reset's uncovered candidates (`cut_uncovered`, from the coverage walk the replay runs over the kept edges; a removal's list already exists). A record that would differ holds the first compaction: nothing is removed, the derived rows stay as they are, the service page's history says so and the log names the tables that differ; the next daily job checks again. It runs outside the writer: a push commits meanwhile, and the derivation continues over it.
2. **The first-compaction backup** (`kind: "first_compaction"`): a backup folder with full history (never pruned). It rolls the account back to its uncompacted state on the protocol-2 server (§17.1, "Rollback"). It comes after the check, so a check that holds the account leaves no copy behind; nothing before it changes a record or removes anything.
3. **The seals** of every commit after F that has none (from the kept commits and their entries), as each commit's own transaction writes them now.
4. **The daily run of §17.4**, whose record makes the account compacted (§17.1). Its per-node checks are the first compaction's full comparison for everything it removes: every queue step it materializes is checked against the loader's output from the bodies, every contribution it re-encodes against `decode(encode(e)) == e`, its no-media evidence and receipt hashes against the body paths, its superseded metadata against the receipt; a node whose check fails keeps its body. A step's form is written only once nothing can replace its receipt (at or before F), so nothing after F is materialized ahead of time.

Each step resumes from what the last left, so a stop anywhere loses nothing: the check runs again, the backup is taken again until the run's record exists, seals are written where they are missing, and the run resumes at its cursor. F starts where the daily step put the base: the oldest retained verified daily within 90 days, clamped to the log floor (§17.6).

**Rebuild and the witness** on a compacted account: the operator's `Rebuild`, recovery and the witness replay from the base (§17.13). The witness's rebuild invariant becomes two: every scope's refold from its kept rows equals its records, and the base advanced to the head equals the records. Full-history rebuild equivalence stays in the tests, through uncompacted twins.

**The file shrink.** `nottennapod-server compact-file --data-dir D`, run while the server is stopped: `VACUUM INTO` a new file, verify it as a backup is verified, then swap it in. It needs free space equal to the live size, raises every account's view generation, and never runs automatically.

### 17.18 What a phone keeps (changes §6.8 and §15.4)

Per server library, a protocol-2 phone keeps:
- records, the outbox, drafts, registrations and owed claims;
- the evidence published after the last recovery floor it applied: every author's facts with receipts, every decision with its MAC, the superseded receipt versions it was sent or replaced (a later commit carrying a fact it holds with another receipt replaces its copy, and the replaced receipt is kept as superseded evidence while its publication is after the floor), and the seals with their members;
- `ntp_nodes` rows (node ID and knowledge clock only) for pruned nodes, so a dependency's presence is still known;
- `archive_history` rows and `archive_edges` for the nodes it has not pruned;
- cut answers: `ntp_cut_answers(cut, through)` and `ntp_cut_uncovered(cut, node)` for clears and resets, and `ntp_removal_covered(removal, node, time)` for removals, each kept as long as the cut's own archive entry;
- for each commit published after the last recovery floor it applied and at or after its **fork floor**, the record keys it carried (`ntp_commit_keys(seq, entity, id, field_group)`): a pulled commit's at its own seq, a delta snapshot's at the delta's head (§17.11), so that after a restore it can name what its own copy changed after the fork (§17.14, "The fork"); pruned with the commit's seal. The fork floor is the library's cursor when it first ran under protocol 2 (earlier commits have no recorded keys) or the head of the latest full snapshot it activated, whichever is later;
- the latest `sync_stamp` and the last `horizon`;
- the durable progress of every step in flight (§17.20).

**Pruning.** The phone deletes a node's archive entry, edges and history row only when all of these hold:
1. its publication position is at or before the floor of a pull it has **already applied** (apply first, then prune);
2. its knowledge clock is below the clock at which the oldest outbox entry was authored;
3. no outbox entry names it (such as the removal a pending restore undoes).

It never prunes an inactive library, never during its own recovery, and never against a protocol-1 server. Before pruning, for each retained accepted clear or reset, it walks each node it is about to prune in that cut's domain (all still retained, so the walk is exact), adds those the cut does not cover to `ntp_cut_uncovered`, raises `through` to the floor, and only then deletes the nodes. It does so at every pruning, also when `through` already reached the floor: a node condition 2 or 3 held back at an earlier pruning goes at a later one with the same floor. Removals need no such step.

**Coverage on the phone:**
- **A removal C** hides X exactly when X is in C's covered list and C currently applies to X's episode, for retained and pruned X alike.
- **A clear or reset C** covers a retained X by a walk over retained nodes (no path between retained nodes passes through a pruned one) and a pruned X exactly when X is not in `ntp_cut_uncovered(C)`.
- **A pending restore of removal R** takes its candidates from R's covered list and tests each against every other accepted cut by these rules.
- **An accepted statistics reset** walks the session's own exports from the newest; a pruned export is covered exactly when it is not in the reset's `uncovered`. When a `cut_coverage` item arrives for a reset already applied, or a session's exports change, the phone recomputes the reset's accepted cut for the affected sessions from scratch.
- Pending marks, activity and cuts follow the clock rule, as in protocol 1.

So the phone follows the server's fold in every case, including after merges, releases and splits. For a library of a few tens of thousands of episodes (estimates): the first pruning removes most of the archive once (about 48 MB); the evidence window is about 10 MB (about 30 MB at the 90-day cap, about 58 MB for about 30 days after pulling an import); pruned `ntp_nodes` rows are about 40 B each.

**The web** keeps no replica. Its journal keeps receipts until retirement and is its only recovery evidence; it stores its stamp, and it derives no coverage.

### 17.19 Bounds, errors and statuses

New in `GET /v1/info`'s `bounds`: `history_window_days: 30`, `recovery_open_running_days: 30`, `max_frontier_page: 4096`, `max_snapshot_keys: 20000`, `push_wait_seconds: 20`, `request_encodings: ["gzip"]` (a protocol-2 sync body may be compressed; `max_request_bytes` bounds it decompressed, §17.20). Sync responses carry `recovery_floor` and `horizon` as above.

| Code or status | Where | Client behaviour |
| --- | --- | --- |
| `history_expired` (410) `{reason: "away" \| "outage" \| "floor", …}` | checked requests (§17.9) | reconnect (§17.9); log it |
| `version_unsupported` (426) | a protocol-1 request to a compacted account | "This app needs updating"; keep everything |
| push status `late` | §17.7 | push the same operations again with `merge` consent; log it |
| receipt reason `discarded` | §17.7 | none: the person chose it |
| `duplicate` with `receipt_expired: true` | §17.7 | retire once the cursor is at or past the log floor |
| inventory and upload answer `before_floor {reason}` | §17.13, §17.14 | merge as "Merging after a restore" says; list losses |
| preview answers `archive` and `before_floor` | §17.14 | classify before sending |
| `202 {building, retry_after}` | a protocol-2 snapshot whose view is being materialized (§17.11); never to a protocol-1 request | repeat the same request after `retry_after` |
| `server_busy` (503) `{retry_after, …}` | a Replace fence; a push of an installation whose previous push still runs; a push or recovery request whose own work passes 20 s; a protocol-1 snapshot whose view is not ready in 20 s; a recovering device's catch-up pull or snapshot while its derivation is pending or running, with `derivation` progress (§17.10, §17.11, §17.14, §17.16, §17.20) | retry after `retry_after`; never a failure, never a longer back-off; halve the batch only when it came after the 20 s wait |

### 17.20 Work that completes and resumes

**On the server.**
- **A received request runs to its end.** A push, a recovery inventory, upload or `finish`, a snapshot request and a Use the server's library push, once the server has read its body in full, run to their end even when the client disconnects; only the server's own shutdown interrupts them, and that rolls back as a crash does. A retry is answered from what the first attempt did: `duplicate` with the stored receipts, `known`, or the snapshot's job.
- **Every sync write answers within 20 s.** A push or recovery request whose own work is still running 20 s after the server read its body answers `503 server_busy` with `retry_after` between 10 and 30 s while that work completes detached; its repeat is answered from the stored result, never by doing the work again. Protocol 1 does the same.
- **One push at a time per installation.** A push that arrives while the same installation's previous push still runs waits up to 20 s, then answers `503 server_busy` with `retry_after` between 10 and 30 s. Nothing is admitted twice; other installations are not refused, and wait for the writer as any write does.
- **Authentication never waits for the writer.** A request's bookkeeping writes (`last_seen_at`, a web session's renewal) are made in its own write or skipped while the writer is busy, never in a write of their own ahead of the body, so the 20 s bounds hold from the moment a request arrives.
- **Long work is a job, never a request.** Snapshot view materialization, derivations, the base advance, compaction, the first base build, the first-compaction backup and Replace publication run as server jobs, recorded and resumed after a restart; the pre-migration backup runs at start, before the server serves anything (§17.1). A protocol-2 snapshot request returns `202 {building}` if the job is still running after 250 ms (§17.11). Requests that meet other long jobs return `server_busy` with `retry_after` and progress at once. No request holds a connection open while long work runs.
- **Bounded request work.** A push's derivation is bounded by its facts and the entities they touch, never by the library: a push of one 500-episode mark-played action, or of 10 session checkpoints, costs the same server time within 1.5× at 2,000, 20,000 and 100,000 episodes. A recovery request joins at most its 500 entries.
- **Compressed request bodies.** A protocol-2 push, inventory or upload may carry `Content-Encoding: gzip`. `max_request_bytes` bounds the decompressed body: the server stops inflating at the bound and answers `413 payload_too_large`, so no body expands without limit.

**On every client.**
- **A slow answer is not a failure.** The client waits at least 60 s for an answer to a sync request (three times the server's push wait), and longer for a request whose body is still being sent. A timeout is logged as "No answer in time", not "Server unreachable"; the client then repeats the same request (the same `install_seq`s, the same entries) after a short fixed wait, without growing its back-off. `server_busy` with `retry_after` waits exactly that long.
- **Batches that adapt.**
  - After a timeout, or a `server_busy` that came only after the server's 20 s wait (the push's own work was slow), the next push or recovery batch is half the size, down to one operation or entry, and grows again by doubling after quick, clean exchanges. A `server_busy` answered at once (a fence, a catch-up during a derivation) waits `retry_after` and changes no size. A batch of one that still times out waits as a `server_busy` does before it is repeated, never in a tight loop.
  - **A small first request.** The first push after a launch, after a pause (a sign-in, a version pause, a network wait), after a `401` or `409`, and at a recovery's start carries at most 64 KiB and 10 operations; batches grow from there.
  - **No large upload blind.** A body over 64 KiB (a push, an inventory or an upload) is sent only after a request of the same run of the app has been authenticated and lineage-checked by this server, so a large body is never sent into a `401` or `409`. The small first request, or a pull, makes that check.
- **Durable progress.** Every step in flight is recorded in the library's own database, committed with the step's result: the recovery ID and successor installation; the snapshot's request and view token, each staged page as it arrives and the next page token; the inventory and upload position (the last batch answered) and whether `final` was sent; the merge consent's `through_install_seq`; the fork and its keys. After the app is suspended, swiped away, relaunched or updated, or the phone restarts, the work resumes from the last committed page or batch, never from the start. An update that can't read a staged step's state restarts that step only.
- **Pull pages are applied as they arrive.** Each page's complete commits are verified against the digest chain and archived, with the cursor, before the next page is requested, so an interrupted pull keeps what it downloaded and resumes from its cursor. Snapshot pages are staged and resumed (§17.11).
- **In the background.**
  - Sync runs in the foreground, while audio plays, and in the background tasks the platform grants (on iOS app refresh and processing tasks); each unit of work (a page, a batch) fits one background window. Nothing requires the app to stay open or on a settings page.
  - **Background transfers.** On iOS, recovery uploads and push batches over 64 KiB requested while the app is in the background are background `URLSession` transfers (uploads from a staged file), which continue while the app is suspended. Snapshot pages need none: a delta is small (about 15 KB gzipped for a week's changes), and a full snapshot's pages are staged and resumed in the next window (§17.11). An upload's answer is read from the finished task, or, if that was lost, by repeating the same request, which the server answers from what it stored. A staged upload file is excluded from backups, protected at rest as the library is, and deleted as soon as its answer is recorded, so one holding feed credentials (`secrets`) never outlives its task.
  - **The next task first.** The app submits its next background task requests before it starts a background unit of work, and again before it reports a task complete and in a task's expiration handler, so remaining work is always scheduled; remaining long work (a recovery, a pull cut off with more pages) asks for a processing task.
  - **Waiting out `retry_after`.** Inside a granted processing task, a `server_busy` whose `retry_after` fits the time left is waited out within the task, and the work continues.
  - **Low Data Mode and mobile data.** On a constrained network (Low Data Mode), or on mobile data the person has not allowed sync to use, bulk work (a full snapshot, large uploads) waits while small exchanges continue. The status line says why, as it does for any network wait, naming Low Data Mode when that is the cause; the bulk work is not retried on every trigger and resumes when the network changes.
  - **After an update.** A pause for `426 version_unsupported` is checked again with `GET /v1/info` at the first launch after an app update, whenever the server becomes reachable again and at least once a day; sync resumes by itself when the versions match.
  - **Swiped away.** On iOS an app the person swipes away from the app switcher gets no background tasks and no background transfers until it is opened again. Its work resumes from its durable progress at that launch.
- **While audio plays.** Within one library (pulls, reconnection, a delta or `state` snapshot's activation, recovery's switch, an upgrade, Use the server's library), changes apply while audio plays, by §6.8's bounded cutovers, without seeking, pausing or replacing the playing audio. A switch never replaces the playing episode's own rows underfoot (its position, played state and the playing session): it applies everything around them and applies those at the next pause or when the episode ends. A full `state` snapshot of a large library (more than 5,000 records) is applied at the next pause or when the episode ends, because reprojecting it shares the processor with the player; a delta, and a smaller full snapshot, apply while audio plays. Nothing else waits for playback to stop. The one wait that remains is a change of library: a first attachment from another library (standalone, another account, a replaced library or its undo) stages in the background while audio plays and activates only when nothing is playing from the current library (§15.4, Scenario 44), because activating it replaces the player's library, queue and playing episode, which belong to the other library.
- **Status.** "Restoring synchronization" shows only while recovery steps run (§17.14), and never hides what holds sync back (a refused or too-large change, a network wait, a sign-in); waiting for `retry_after` shows the ordinary status with "Waiting for the server".

### 17.21 Client obligations in protocol 2

- Speak protocols 1 and 2; against a protocol-1 server keep the whole archive and prune nothing.
- Present `sync_stamp` on checked requests; store a stamp only with the pull or snapshot that carried it; carry it in copies and successors unchanged.
- Follow §17.9 exactly: after any absence, outage or `late` answer, merge by itself and take only what changed; log it; never ask; offer Use the server's library only as the deliberate action in Settings; the same rule on every client.
- Prune only as §17.18 allows; keep superseded receipt versions, seals, each retained commit's record keys and a delta's keys at its head, and the fork floor; derive coverage only from the server's answers and retained nodes.
- In recovery, send the chain (never below the fork floor), inventory every batch, upload seals and superseded receipts, mark the last upload `final`, catch up from the fork with a delta when the server names one, replacing the frontier, queue keys and evidence after the fork with the delta's, switch the base only after its derivation has published, classify with the inventory preview, merge what can't rejoin, never re-author a refused action under a new ID, keep refused actions' local evidence, report outcomes from the answers in the log and the status-line note.
- Present the credential it holds after a restore; sign in only when it answers `401` (§17.15).
- Follow §17.20: wait for slow answers, repeat requests unchanged, adapt batches (halve after a slow answer, a small first request, no large body before the server has authenticated and lineage-checked this run), apply pull pages as they arrive, record progress durably, work in the background (background transfers, the next task submitted first, `retry_after` waited out, Low Data Mode named, a version pause checked again after updates) and while audio plays.
- Key local server libraries by `(account_id, log_id)`; on a replaced library, attach as a first attachment and keep the earlier library inactive with its unsent changes.

### 17.22 Acceptance scenarios for protocol 2

| # | Scenario |
| --- | --- |
| P1 | A compacted account's records, Android export and statistics are equal to an uncompacted twin's after imports, resets, identity routing, late merges and discards |
| P2 | A phone away 31 days of server running time with unsent changes merges them by itself, in the background; the Synchronization log says it reconnected and what was merged; nothing asks the person; Use the server's library in Settings, chosen deliberately, confirms with the list, discards them and keeps the list and the state difference report |
| P3 | A phone away 45 days with nothing to send reconnects silently; one whose server was stopped 38 of 41 days merges and logs the outage; a browser edit on a quiet account during a phone's absence is merged with the phone's changes, the later change winning; a phone whose cursor is still served pulls only the commits it missed, never a snapshot |
| P4 | A restore of the oldest retained daily, with the newest changes held only by a phone that returns on day 20, recovers everything and the report proves it |
| P5 | A restore whose lost server had itself been restored from an older backup certifies the latest timeline and reports the older branch |
| P6 | A phone that made an action the server had already refused, after a restore: it merges by itself; the log lists that action as not recovered and the status line shows the note; the outcome counts it; its local evidence is kept; nothing says all changes came back |
| P7 | Replace library with a phone holding unsent changes: the phone signs in, adopts the new library and lists the earlier changes with Export and Remove; undo by restoring the pre-replace backup reactivates the exact old library and sends its outbox, with no sign-in on the phone that switched or on one that never did; with a password change between the Replace and the undo, every device signed in before the change signs in with the new password, the phone that never switched included |
| P8 | A recovery stays open for 30 running days; the service page offers to end it once everything returned is back, and only the owner's click ends it early |
| P9 | A restore of yesterday's daily: every phone and browser stays signed in, recovers in the background with the screen locked and audio playing, downloads only what changed, and the server's derivation stays within its budgets at 100k episodes |
| P10 | A restore after a device was revoked: the revoked device stays out; devices whose credentials were issued after the revocation stay signed in; a browser whose session expired before the restore signs in; a device revoked after the backup stays out on every restore path, a restore onto a new data directory included |
| P11 | The server's data folder is moved to another disk, or replaced by an identical copy: it is not a restore; no device recovers, signs in or downloads anything more than usual |
| P12 | Three phones and a browser recover together after a restore, one with a large backlog on a slow cellular link, the app sent to the background: the server runs at most two derivations; no phone sends a large body before the server has checked it; every request is answered within the client's wait; each finishes without the app being opened again |
