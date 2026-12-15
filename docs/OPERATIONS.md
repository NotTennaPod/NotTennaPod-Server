# Operations

How to run NotTennaPod-Server for a household: in Docker ([Running in Docker](#running-in-docker)), reached over Tailscale, with daily backups. The rules behind each step are in [PROTOCOL.md](PROTOCOL.md) §11 and §14. The sections before it describe the server itself, which the image runs; the binary also runs directly, for development and the clients' test harnesses.

## First start

In Docker, see [The setup code](#the-setup-code). Run directly, the browser app comes from NotTennaPod-Web; without it the server shows only a placeholder page. With NotTennaPod-Web cloned next to this checkout and Node 24 or later installed ([README](../README.md#development)):

```sh
(cd ../NotTennaPod-Web && npm ci && npm run build && npm run install-into-server)
make build
.work/bin/nottennapod-server --data-dir <data-dir>
```

On first start the server logs a setup code and writes it to `setup-code` in its data directory. Open the server in a browser, enter the code and create the first administrator. The server then deletes the file, and the web app offers to save the recovery key (see [Keys](#keys)).

Without `--data-dir` the server uses `~/Library/Application Support/NotTennaPod-Server` on macOS and `$XDG_DATA_HOME/nottennapod-server` (or `~/.local/share/nottennapod-server`) on Linux. Only one server may use a data directory at a time.

## Reaching the server

The server listens on `127.0.0.1:8080` by default. Plain HTTP is allowed only on loopback or on this machine's verified Tailscale address; anything else needs HTTPS or `--allow-insecure-listen`.

The recommended setup is loopback behind Tailscale's HTTPS:

```sh
tailscale serve --bg http://127.0.0.1:8080
nottennapod-server --public-url https://<machine>.<tailnet>.ts.net …
```

`tailscale serve status` shows the setup and `tailscale serve --https=443 off` removes it. Alternatively serve HTTPS directly with `--tls-cert` and `--tls-key` (the key must be readable only by the server's user; send `SIGHUP` to reload a renewed certificate).

The server answers only known host names: loopback, the listen address, this machine's Tailscale names, `--public-url`'s host, and names added with `--allow-host NAME` (repeatable), for example a LAN name.

## Memory

The server keeps each recently read account's library in memory, at most 8 accounts at once. Plan for about 180 MB per 50,000 episodes in steady state, and peaks of up to eight times that per account holding a library after broad changes, such as marking a whole library played: about 1.4 GB for one account of 50,000 episodes ([PROTOCOL §14](PROTOCOL.md), the read model).

## Keys

The server's receipt keys and sealing key live in the data directory, never in a backup. A backup cannot be put back without them, so save them once as a **recovery key**, a file protected by a passphrase, and keep the file and its passphrase somewhere other than the backups.

The web app offers this right after setup, and an administrator can do it at any time: Settings, Server, **Save recovery key**. It asks for the account's password and a passphrase (at least 12 characters), and the browser downloads `nottennapod-recovery-key-<date>.json`. Move the file out of the downloads folder, then confirm with **I have saved the file**; the warning goes away only then.

The same file can be written with the command line, which stops the server while it runs ([Commands](#commands)):

```sh
docker exec -it nottennapod nottennapod-server keys export --out /config/export/<keys-file>
```

Version 1 never rotates keys, so one recovery key serves every backup. `keys install` puts lost keys back from it, and `restore --keys` takes it, whichever way it was saved. The service page and the start log warn until a recovery key has been saved (or a restore opened one).

## Backups

- The server backs itself up daily (`--backup-time`, default 03:30 local time, or `off`) into `<backup-dir>/daily` and keeps the last 30 verified backups (folders `nottennapod-daily-<n>-<time>/`; older `.db.gz` and `.db` files count toward the 30 too and go first). A day missed while the machine slept is caught up once after waking.
- A backup is a folder, `nottennapod-<time>-<n>/`: the database compressed and signed (`main.db.gz`), each library's replay base beside it once it has one, and `manifest.json` ([Backups in protocol 2](#backups-in-protocol-2)). `gunzip -c <backup>/main.db.gz > copy.db` gives the database itself, for inspection; a restore takes the whole folder. Single-file backups from earlier versions (`.db.gz`, `.db`) restore too. A release that reads only single-file backups cannot restore a folder, so roll back ([Updating and rolling back](#updating-and-rolling-back)) only with a backup it reads (the pre-migration backup).
- `--backup-dir` defaults to `<data-dir>/backups`. Point it at a folder another program copies off the machine (an external disk, a synced folder) to survive losing the machine; never sync the data directory itself, which holds the keys.
- An administrator can take a backup at any time from the web client's service page ("Back up now"); the command `nottennapod-server backup --data-dir D --out DIR` does the same while the server is stopped. These on-demand backups are never deleted automatically, and the service page shows how many there are and their size; delete them yourself when you no longer need them.
- Backups are not encrypted: they hold listening data and feed URLs, so keep them on a private or encrypted disk.
- Disk space: beside the database, SQLite keeps a write-ahead log (`nottennapod.db-wal`). It grows temporarily during a large write (an import writes about the whole library) and while a backup is copied, and is cut back to at most 64 MiB afterwards, at the next change. Every backup, daily, on-demand or from the command, starts only with room for a copy of the database plus the larger of 1 GiB and twice the database with its log, keeps that much free while it compresses, and stops cleanly (keeping the older backups) when space runs short or it takes more than 30 minutes. While it runs it needs about the database once more plus the compressed backup.

## Restoring

```sh
docker exec -it nottennapod nottennapod-server restore --from /config/backups/daily/<backup> --keys /config/export/<keys-file>
```

The command stops the server, restores, and starts it again ([Commands](#commands)); onto a new machine, restore before the first start ([Restoring onto an empty `/config`](#restoring-onto-an-empty-config)).

The restore verifies the backup's signature and every key first and changes nothing if anything fails. It keeps the previous database as `nottennapod.db.pre-restore-<time>`, carries current logins forward, and reports what it restored. Afterwards phones and browsers stay signed in, except those signed out since the backup was made (a revoked device, a changed or reset password, a disabled, demoted or deleted account); onto a new machine, or from a backup older than the server's record of sign-outs (its latest 256), every one signs in again. Each phone then recovers what the backup lacked; nothing on the phones is lost. Accounts created after the backup are not in it.

The kept databases (`nottennapod.db.pre-restore-*`, with any `-wal` and `-shm` beside them) and the replay bases a restore replaced (`bases.pre-restore-*`, a folder beside the database it kept; a start that finds a base that no longer fits the database sets it aside the same way) stay in the data folder and are never deleted automatically; the restore's report names them, and the service page shows how many there are and their size. Delete them yourself, with the server stopped, once the restored library is as you want it.

Free space: a restore's own writes always leave 1 GiB free in the data folder. Before it changes anything it checks that the whole restore fits, from the backup's own sizes: a copy of the backup, its database, and, for a backup taken before an update, room for the database to be updated, up to two and a half times its size more. At its peak it uses the larger of the backup plus its database, and the database plus the update. Without that room it refuses and changes nothing. Nothing can stop another program from filling the disk meanwhile (that holds for the running server too); the restore notices within moments, stops, keeps the current database, removes what it wrote, and finishes when you run it again (or start the server) after freeing space. A restore that was interrupted before it started leaves a staged copy beside the database; the next restore or start removes it.

## History, compaction and recovery (protocol 2)

From protocol 2 on ([PROTOCOL §17](PROTOCOL.md#17-protocol-version-2-bounded-history)) the server stops keeping every change forever. It keeps the last 30 days in detail, a compact summary of everything for life, the signed evidence a restore can need (up to 90 days back), and a second copy of each library's derived state, the **replay base**, which keeps restores exact without old history. Phones keep their current state, their unsent changes and about 10 MB of recent evidence.

Sync looks after itself. After the server was stopped, restarted, updated or restored, after the network or Tailscale was down, or after a phone was away for weeks, every phone and browser catches up by itself in the background, even with the screen locked and audio playing, downloading only what changed. Nobody needs to keep an app open or press anything.

### When it starts

Nothing changes until every phone and browser of an account that was seen in the last 30 days runs an app that speaks protocol 2. Update the apps first, then the server. At its first start the new server backs up the database exactly as the previous release left it, before changing anything, into `backups/pre-migration/` (kept, never deleted automatically); that backup is how you go back ([Updating and rolling back](#updating-and-rolling-back)). Without room for it the server does not start and says so; the previous release still runs the data folder. The service page says what each account waits for ("Waiting for: iPad (app 1.4) to update"). A device not seen for 30 days does not hold an account back; when it comes back with an old app it shows "This app needs updating" and keeps everything until it is updated.

After the first daily backup on the new server, every account gets its replay base, built in the background: about as long as a full rebuild (tens of minutes for a library of tens of thousands of episodes), while the server keeps working and backups go on. Once an account's devices all speak protocol 2, its first compaction checks the base against the live library, takes a backup with the whole history (kept, never deleted automatically), and only then removes anything. If the check finds a difference, nothing is removed and the service page's history says so; the log names what differs, and the next day's job checks again.

### What the service page shows

- **History kept: 30 days.** Last compaction: the date, how many changes were folded and how many MB were freed. "except 3 changes kept in full; see the log" means a check found a difference and kept those changes whole; nothing was lost.
- **Recovery floor:** how far back a restore can bring everything back, as an age (normally about 30 days, at most 90).
- **Database:** live bytes and file size separately. Removed history frees space inside the file, which SQLite reuses, so the file stops growing but does not shrink by itself.
- **Backups:** as before, plus an **anchor backup** after every import and Replace library; if one fails it is shown here and tried again with the daily backups.
- **Recovery** after a restore: which accounts are recovering, how many days of server running time remain, and when everything the returned devices knew about is back, the button **End recovery now**. If the data folder's file system can't make copy-on-write copies (btrfs, XFS and APFS can), it says "Restore copies: full copies; recovery is slower on this file system".
- **Going back to the previous release:** per account, "brings everything back", or, once the account's recovery floor has passed the pre-migration backup, "brings back everything except changes before <date> that only phones held, and later changes that build on them".

### The daily job

Each day the server takes the daily backup, moves each library's replay base forward to the new recovery floor, and then compacts: it re-encodes the day's old changes compactly, checks each one against the original, and only then removes the original. It refolds nothing and changes nothing anyone sees. It works in small steps, so a phone's push waits at most a moment. Nothing is removed while a recovery is open.

Estimates for a library of a few tens of thousands of episodes (to be measured): about 0.65 GB on disk after the first compaction and `compact-file`, where protocol 1 needs about 850 MB, growing about 30–35 MB a year instead of 0.5–0.8 GB; backups about 0.65 GB. At 100,000 episodes: about 2 GB instead of 3.2 GB.

### Shrinking the file once

After the first compaction, the file can be shrunk to its live size, once, while the server is stopped:

```sh
docker exec -it nottennapod nottennapod-server compact-file
```

It copies the live data into a new file, checks it as a backup is checked and swaps it in. It needs free space equal to the live size. Browsers reload their lists afterwards. It never runs by itself, and skipping it loses nothing: the file just keeps its free space for later growth.

### Backups in protocol 2

A backup is a folder: the database (`main.db.gz`), one replay base per library (`base-<account>-<library>.db.gz`) and a signed `manifest.json` that ties them together. Copy and keep the whole folder; a restore refuses a folder whose files do not match their manifest. The last 30 daily folders are kept, as before. Backups taken before protocol 2 (one file) still restore.

### Restoring and recovery

The restore command is unchanged ([Restoring](#restoring)); give it the backup folder. It checks the manifest and puts every file back together, so the server never starts on a mismatched set.

Afterwards phones and browsers stay signed in and recover what the backup lacked by themselves, in the background; each phone's Synchronization log has the report: "Everything up to <time> was recovered", and what could not be, and if something could not be, its status line shows a short note. A sign-out, a revoked device, a password change or a disabled or deleted account after the backup is applied again: only the devices and browsers it signed out sign in again (for an account-wide change, that account's). Everyone signs in again only when the server can't tell what was removed after the backup: `restore-state.json` is gone, or its record of removals doesn't reach back that far (it keeps the latest 256), or you restored onto an empty `/config`. Staying signed in rests on `credential.key` in the data folder, which is in neither a backup nor the key bundle: a restore onto an empty `/config` can't tell which sign-ins were removed after the backup, so every phone and browser signs in once. A browser left unused for 30 days signs in again, as it would anyway. With the restore command on the same machine, the current logins are carried over and nobody signs in again.

A server that starts on its own data, unchanged, is never treated as restored, even when the files are copies: moving the data folder to another disk, copying it back from a file-level copy taken while the server was stopped, or recreating the volume from such a copy changes nothing for the devices. A copy older than what the server last served is a restore, and devices recover as above. A recovery stays open for **30 days of server running time**, so a phone left in a drawer can still bring its changes back. Days the server was stopped do not count. While it is open, nothing old is removed. When every device that has come back has returned everything it knew, the service page offers **End recovery now**; it never ends early by itself, because a device still away may hold more. After it ends, late devices can still return changes that change nothing older than the recovery floor; anything else they hold is merged as new changes.

The work is sized to what changed: restoring yesterday's backup costs about a day's changes, not the library. The server keeps a copy of the restored database (a copy-on-write copy where the file system has them) while the recovery is open, to start from.

A restore brings back everything the server had accepted, when the backup is a verified one from the last 90 days, a device that received each change comes back within those 30 running days with its storage intact, no import came after the backup, and nothing failed verification. The restore tool warns before restoring a backup older than an import.

### A device away for a long time

A phone or browser that comes back after any time away, or after a long server outage, merges by itself: it sends the changes it made meanwhile and takes what changed on the server; where the same thing changed on both, the later change wins. It asks nothing, and downloads only what it missed. Its Synchronization log says how long it was away and what it merged. To throw away a device's unsent changes instead, use **Use the server's library** in its Settings → Synchronization, which lists them and asks first.

### Replace library

Settings → Import → **Replace library…** in the web app replaces the account's library with an Android backup or OPML file and keeps the login. It takes a backup first (a pre-replace backup in the backup folder, named on the import, never deleted automatically); while it is taken, sync waits a few seconds. To undo, restore it: the restore command says it undoes the replacement. Phones and browsers, the one that replaced it included, are signed out; after signing in again they show the new library, and a phone lists the changes it had not sent, with Export and Remove. Undoing it with the restore command signs nobody in: phones that never switched carry on with the old library, and phones that had switched go back to it by themselves and send what they had not sent. If the password was changed or reset between the replace and the undo, every phone and browser signed in before that change signs in again with the new password. On a server with several accounts, undoing by restore rolls back every account, and their devices recover.

## Library exports

A web session can export its account's library as an AntennaPod database backup or as OPML (Settings, Backup & restore; [PROTOCOL §11.7](PROTOCOL.md)). The server writes the file into `<data-dir>/exports` (private, 0700/0600) and keeps it for an hour after it is ready, or until a newer export of the same kind replaces it; every start empties the folder.

- **Disk:** a database export is about the size of the library's show notes and chapters: roughly 60 to 130 MB for 26,000 episodes, up to about 0.5 GB at 100,000. A build starts only with room for the database's size plus the backups' headroom (the larger of 1 GiB and twice the database), checks again every 32 MiB it writes, and stops cleanly when space runs short. At most two builds run at once across the server, and each account keeps at most one ready file of each kind, so the folder holds at most the files of the accounts that exported in the last hour.
- **Credentials:** like Android's backup, a database export holds the feeds' user names and passwords in plain text, as the person's own browser can already read them. The file sits only in the private folder and goes after the hour.
- **Sync goes on:** a build reads one snapshot of the library and never takes the writer, so pushes, pulls, refreshes and imports are not held up. What is written meanwhile stays in the write-ahead log until the build ends (about a minute at 100,000 episodes).
- **Memory:** a build holds an index of the exported episodes (about 100 bytes each) and one page of records (at most 16 MiB, or the largest single episode when that is larger). At 100,000 episodes two builds at once measured about 190 MB of live memory above the read model; with Go's default garbage collection the process grows by up to about 600 MB more meanwhile. Allow for it beside the read model ([Memory](#memory)), or set `GOMEMLIMIT` for the container.
- The server logs one line per export: the account, the kind, counts, sizes, the time it took and its outcome; never titles, addresses or credentials.

## Updating

An update replaces the image: take a backup first, then start the new image ([Updating and rolling back](#updating-and-rolling-back)).

## Browser media

The web client plays most episodes directly. Episodes in formats a browser cannot play (chiefly Ogg in Safari) are converted with ffmpeg and ffprobe 6 or later, with the `aac` and `libopus` encoders: `brew install ffmpeg` on macOS, the distribution's `ffmpeg` package on Linux. The server finds them on `PATH` or through `--ffmpeg` and `--ffprobe`, and checks every conversion at start (`GET /v1/admin/media`). Without them, such episodes are reported as unsupported.

FFmpeg 8.0.x (for example Ubuntu 26.04's 8.0.1) logs a spurious Opus parser error at the end of every WebM Opus file ([FFmpeg #20954](https://code.ffmpeg.org/ffmpeg/ffmpeg/issues/20954), fixed in 8.1), so the check leaves WebM Opus out and reports conversion as degraded. Check that the service page shows the media check as `ready`; if it does not, install FFmpeg 8.1 or later. The container image's build fails unless its ffmpeg is `ready`.

## Checking a data directory

`make acceptance-witness DATA=<dir>` checks a copy of a stopped server's data directory without writing to it: database integrity, the archive and sealed values authenticated with the directory's own keys, every account's log digest chain and the rebuild invariant. A database written by a server whose fetches did not yet list every identity evidence row they recorded (a repeated item, for example) holds rows a rebuild cannot derive; the witness leaves only those out and reports how many per account, and fails on any other difference.

## Running in Docker

The container image runs the same server under [s6-overlay](https://github.com/just-containers/s6-overlay) on LinuxServer.io's Alpine base, with ffmpeg included, for `linux/amd64` and `linux/arm64`. `make docker` builds it ([README](../README.md#development)). Everything that changes lives in `/config`; the container itself is disposable.

**Building.** `make docker` runs BuildKit in a container of its own, the `ntp-utc` builder (Docker's `docker-container` driver with `TZ=UTC`, created on first use and kept for its cache; `DOCKER_BUILDER=` names another). Every timestamp in the image, its configuration, history and build provenance, is therefore in UTC whatever the build machine's time zone; Docker's default builder and settings are not changed. Publish only images built this way. `docker buildx rm ntp-utc` removes the builder and its cache.

### Quick start: the host's Tailscale

The default deployment keeps the server on the host's loopback, with host networking, and lets the host's own `tailscale serve` provide HTTPS. It needs a Linux host with Tailscale, and MagicDNS and HTTPS certificates enabled in the tailnet. Edit [`docker-compose.yml`](../docker-compose.yml) (`PUID` and `PGID` of the user who owns `./config`, `TZ`, `PUBLIC_URL`), then:

```sh
docker compose up -d
sudo tailscale serve --bg http://127.0.0.1:8080
docker logs nottennapod        # the setup code
```

Open `https://<machine>.<tailnet>.ts.net` and enter the setup code. The server needs nothing from Tailscale inside the container: loopback is always allowed, and `PUBLIC_URL` names the host browsers use.

- If HTTPS port 443 is taken on the host, use another: `sudo tailscale serve --bg --https=<port> http://127.0.0.1:8080` and `PUBLIC_URL=https://<machine>.<tailnet>.ts.net:<port>`.
- If local port 8080 is taken, set `LISTEN_ADDRESS=127.0.0.1:<port>` and point Serve at that port.
- `tailscale serve status` shows the setup and `sudo tailscale serve --https=<port> off` removes it. Changing Serve needs root or the host's Tailscale operator user.

With Docker's bridge network instead, the default `LISTEN_ADDRESS=127.0.0.1:8080` is unreachable from outside the container, and `-p 8080:8080` serves nothing; the start log says so. Use host networking, or one of the [other setups](#other-networking).

### The setup code

On a new `/config` the server prints the setup code to the container's console, which `docker logs nottennapod` shows; the console counts as the terminal, not as a log ([PROTOCOL](PROTOCOL.md) §5.1). Until setup completes the code is also in `/config/data/setup-code`:

```sh
docker exec nottennapod cat /config/data/setup-code
```

Save the recovery key right after setup: the web app offers it, and it stays in Settings ([Keys](#keys); the command is in [Commands](#commands)). The service page warns until you do.

### `/config`

| Path | Contents |
| --- | --- |
| `/config/data` | the server's data directory: the database, the keys, imports, library exports, the media spool and snapshot views; private (0700/0600) |
| `/config/backups` | daily backups (`daily/`, the last 30) and backups taken from the service page |
| `/config/export` | key bundles from `keys export`, offline backups, and the files you bring in for `restore` |
| `/config/tls` | optional: `cert.pem` and `key.pem` (0600) for the server's own HTTPS |

- `/config` must be a local folder, not NFS or SMB: the server relies on file locks and SQLite's WAL.
- At every start the container gives `/config/data`, `/config/backups` and `/config/export` to `PUID`:`PGID`, takes group and other write access away from `/config`, makes the server's folders 0700, and logs what it changed. If it cannot, for example on a read-only mount, the container stops with the reason.
- **Backing up the host:** copy `/config/backups` and `/config/export`. Never copy `/config/data` while the container runs: it holds a live database and the raw keys. The supported backup is `backups/` together with the exported key bundle, which you keep somewhere else.
- `BACKUP_DIR` can point at another volume, for example `-v /mnt/usb/nottennapod:/backups` with `BACKUP_DIR=/backups`. The container fixes its ownership in the same way.
- Logs go to the console (`docker logs`); there is no log folder.

### Parameters

| Parameter | Default | Function |
| --- | --- | --- |
| `-e PUID=1000` `-e PGID=1000` | 911 | the user and group that own `/config` and run the server |
| `-e TZ=Etc/UTC` | UTC | local time for `BACKUP_TIME` and the logs |
| `-e UMASK=022` | 022 | only helper files; the server's own files are always private |
| `-e PUBLIC_URL=https://…` | — | the origin browsers use (`--public-url`); required behind `tailscale serve` or a proxy |
| `-e ALLOW_HOSTS=a,b` | — | more host names to answer (`--allow-host` each), such as a LAN name |
| `-e LISTEN_ADDRESS=` | `127.0.0.1:8080` | the address inside the container (`--listen`) |
| `-e ALLOW_INSECURE_LISTEN=true` | false | allow plain HTTP on an address other than loopback (`--allow-insecure-listen`) |
| `-e TLS_CERT=` `-e TLS_KEY=` | — | serve HTTPS directly (`--tls-cert`, `--tls-key`) |
| `-e BACKUP_TIME=` | `03:30` | the daily backup's local time (±15 min), or `off` |
| `-e BACKUP_DIR=` | `/config/backups` | backups on another volume |
| `-e COMPACTION=off` | on | stop compacting history (`--compaction off`); nothing is removed while off, and the service page says so |
| `-e REFRESH_INTERVAL=` | `1h` | how often each podcast is refreshed; one whose episodes have not changed for 30 days every 6 hours, for 90 days every 24 hours, or at this interval if it is longer; every interval varies by ±10 % |
| `-e DOCKER_MODS=` `-e FILE__<VAR>=` | — | LinuxServer.io [docker mods](https://docs.linuxserver.io/general/container-customization/) and variables read from files |
| `--network host` | — | the default setup: the server on the host's loopback, behind the host's `tailscale serve` |
| `-p 8080` | — | only with bridge networking and a non-loopback `LISTEN_ADDRESS` |
| `-v /config` | — | everything that changes |

The data directory is always `/config/data`. The development options, Tailscale detection and the ffmpeg paths are not exposed: ffmpeg is on `PATH`.

### Commands

`nottennapod-server` inside the container runs the server's commands. For `backup`, `keys export`, `keys install`, `restore` and `compact-file` it takes a maintenance lock (a second such command is refused at once), stops the server, runs the command as the server's user with `--data-dir /config/data`, and then starts the server again, whatever the command's outcome. A server an administrator had stopped (`s6-svc -d`) stays stopped, and the command says so.

```sh
docker logs nottennapod                                    # the version, the setup code, warnings
docker exec nottennapod cat /config/data/setup-code       # the code again, until setup completes
# Recovery key: once, from the web app's Settings (Save recovery key), or with the command,
# then copy the file off the machine and delete it here
docker exec -it nottennapod nottennapod-server keys export --out /config/export/<keys-file>
# Backup: from the web client's service page (no downtime), or offline:
docker exec nottennapod nottennapod-server backup --out /config/export
# Restore in place (the server is stopped and started again):
docker exec -it nottennapod nottennapod-server restore --from /config/backups/daily/<backup> --keys /config/export/<keys-file>
docker exec -it nottennapod nottennapod-server keys install --keys /config/export/<keys-file>
# Protocol 2, once after the first compaction: shrink the database file to its live size
docker exec -it nottennapod nottennapod-server compact-file
```

- The passphrase is typed at the prompt, so use `-it`. Scripts can give `--passphrase-file /config/export/<file>` instead: make it mode 0600 and delete it afterwards.
- Files copied into `export/` from the host must be readable by `PUID`.
- A renewed certificate is reloaded with `docker exec nottennapod s6-svc -h /run/service/svc-nottennapod`.

### Restoring onto an empty `/config`

A new `/config` that has been started once holds a new server with its own keys, and a backup of another server can no longer be restored there. On a new machine, restore **before the first start**, with a one-off container:

```sh
docker run --rm -it --user <PUID>:<PGID> --entrypoint nottennapod-server -v <host-config-dir>:/config \
  nottennapod-server:<tag> restore --from /config/export/<backup> --keys /config/export/<keys-file>
docker compose up -d
```

Put the backup and the key bundle in `<host-config-dir>/export` first, owned by `PUID`. The server then starts with the restored library and no setup code.

### Moving a data directory into Docker

A data directory of the server run directly moves into the container as it is. The copy needs no backup or key bundle. The server checks the database's content, not its file: a copy that holds everything the server committed is not a restore, so phones and browsers stay signed in and nothing recovers. (A data directory last run by a release from before this check is compared by its file once, and the move is then treated as a restore: every account moves to a new epoch and each phone runs its recovery once. Nothing is lost.)

1. Stop the server.
2. Copy the stopped data directory to `<host-config-dir>/data` (`cp -a`, no links).
3. Start the container; it fixes the ownership.

Keep the old data directory until the phones have synced with the container.

### Updating and rolling back

The new image runs the migrations at start; an older image refuses a migrated database. The first protocol-2 image backs up the database before its migrations, into `/config/backups/pre-migration/`. A migration that fails leaves the database as it was, and the server does not start. Migration 0031 refuses, before the database's schema or rows change, a database holding a server-resolved queue add (`queue.resolved_add`, which earlier servers made only for a client without the queue capability, and no NotTennaPod client is one; PROTOCOL §7.6). The previous image still runs such a database; a restore that would make one live is refused before it records anything, or, when an earlier image recorded it, before any of its remaining steps, so the earlier image can still finish it.

1. Before updating, take a backup from the service page and note the current tag.
2. Pull or build the new image, then `docker compose up -d`. The service page shows the new version.

To go back, stop the deployment first (`docker compose down`), run the old tag in a one-off container with `restore --from <that backup> --keys <keys-file>`, as above, and start the old tag. Keep the key bundle and its passphrase at hand. A release that keeps sign-ins across a restore signs in again only the devices signed out since the backup; an earlier release, which does not, signs every device and browser out. Every phone sends what the backup lacked.

An older release refuses the fields of `/config/data/restore-state.json` it does not know once this release has started (`restore-state.json is damaged: json: unknown field "heads"`), for a restore as for a start. Before running such a release, with the server stopped:

1. Remove `heads` and `auth_journal` from `/config/data/restore-state.json` (and, inside `restore` if a restore is unfinished, `new_metadata` and `report.sign_ins_kept`). For a release that does not know the birth time either (`unknown field "birth"`), also remove `db_file.birth`.
2. For a release that does not know the birth time, if the host may have restarted since this release last started, also set `db_file.dev` to the database file's current device number (`stat -c %d /config/data/nottennapod.db`, in the container). Otherwise the older release, which compares the device number, takes the database for a restored one and signs every device out.
3. Keep the file owned by `PUID`:`PGID`, mode 0600: edit it in the container as that user, or run `chown <PUID>:<PGID>` and `chmod 600` on it after editing it on the host. The server refuses a file that belongs to another user.

Going back from protocol 2 to the release before it uses the pre-migration backup (`/config/backups/pre-migration/<file>.db.gz`): the previous release reads it, and not the backup folders protocol 2 writes. Go back only to the last release before protocol 2 (an older one can't read the server's `restore-state.json`). The service page says whether going back still brings everything back ([What the service page shows](#what-the-service-page-shows)). The previous release leaves the protocol-2 folders `data/bases/` and `data/checkpoints/` alone; a later protocol-2 start sets them aside itself.

To undo only an account's first compaction and stay on protocol 2, restore its first-compaction backup (a backup folder of kind `first_compaction`) and start the server with `-e COMPACTION=off` until the cause is known.

### Stopping

The server finishes its work before it exits: HTTP requests, feed fetches (up to 2 minutes), imports and backups. Give it time: the compose example sets `stop_grace_period: 2m`; with `docker run`, use `--stop-timeout 120`. A forced stop does not corrupt anything, but it cuts work short.

### Other networking

The server allows plain HTTP only on loopback. Each setup below sets `PUBLIC_URL`, which gives the browser origin, Secure cookies and an allowed host name.

**A. A Tailscale sidecar**, for a host without Tailscale or a separate tailnet machine. The server shares the sidecar's network and stays on loopback; the sidecar's Serve configuration, [`docker/tailscale/serve.json`](../docker/tailscale/serve.json), gives it HTTPS:

```yaml
services:
  tailscale:
    image: tailscale/tailscale:latest
    hostname: nottennapod
    environment:
      - TS_AUTHKEY=${TS_AUTHKEY}          # from .env
      - TS_STATE_DIR=/var/lib/tailscale
      - TS_SERVE_CONFIG=/serve/serve.json
    volumes:
      - ./tailscale:/var/lib/tailscale
      - ./docker/tailscale:/serve:ro     # the folder, not the file
    restart: unless-stopped
  nottennapod:
    image: nottennapod-server:local
    network_mode: service:tailscale
    environment:
      - PUID=1000
      - PGID=1000
      - PUBLIC_URL=https://nottennapod.<tailnet>.ts.net
    volumes:
      - ./config:/config
    stop_grace_period: 2m
    restart: unless-stopped
```

It uses Tailscale's userspace networking. If Serve does not work in that mode, use kernel mode: `TS_USERSPACE=false`, `devices: [/dev/net/tun]` and `cap_add: [net_admin]`.

**C. The server's own HTTPS**, with a certificate from `tailscale cert` or a LAN certificate authority:

```sh
docker run -d --name nottennapod -p 8443:8443 -v <host-config-dir>:/config \
  -e PUID=1000 -e PGID=1000 -e LISTEN_ADDRESS=0.0.0.0:8443 \
  -e TLS_CERT=/config/tls/cert.pem -e TLS_KEY=/config/tls/key.pem \
  -e PUBLIC_URL=https://<name>:8443 --stop-timeout 120 nottennapod-server:<tag>
```

The key must belong to `PUID` with mode 0600. After renewing the certificate, reload it with `s6-svc -h` ([Commands](#commands)). Other names clients use go in `ALLOW_HOSTS`.

**D. A reverse proxy (opt-in, plain HTTP inside Docker).** Caddy, Traefik or SWAG on a user-defined network forwards to the server with `LISTEN_ADDRESS=0.0.0.0:8080`, `ALLOW_INSECURE_LISTEN=true` and `PUBLIC_URL=https://<name>`, with no `-p` (or `-p 127.0.0.1:8080:8080` for a proxy on the host). The server logs a warning and shows it on the service page: any container on that network can read the traffic, passwords included. The server ignores `X-Forwarded-For`, so per-address sign-in limits apply to the proxy's address (per-username limits still apply). As a last resort, the same settings without a proxy and with `ALLOW_HOSTS=<lan name>` serve plain HTTP to the LAN, with the same warning.

### Advanced: non-root and read-only containers

Both are supported, as in LinuxServer.io images ([non-root](https://docs.linuxserver.io/misc/non-root/), [read-only](https://docs.linuxserver.io/misc/read-only/)): `user: <uid>:<gid>` in the compose file, or `read_only: true` with `tmpfs: [/run:exec]`. The container then skips its `PUID`/`PGID` handling and ownership fixes, so `/config` must already belong to the user the server runs as (`<uid>`, or 911 in read-only mode). The server refuses anything else and says why.
