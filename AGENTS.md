# NotTennaPod Server: agent instructions

## The goal

The self-hosted server for NotTennaPod. It keeps one person's library in sync across NotTennaPod phones and the web client, serves the web client, refreshes feeds, and handles backups and imports. Phones stay fully usable without it. Out of scope: what [PROTOCOL §1.4](docs/PROTOCOL.md#14-what-is-synced) never syncs (app and playback settings, downloads, local-folder podcasts and other device-only state).

It is one of four NotTennaPod repositories, checked out side by side: NotTennaPod-iOS, the iOS app, whose tests pin this server's commit; NotTennaPod-Web, the browser client, which this server embeds from `internal/webui/dist`; and NotTennaPod-Android, upstream AntennaPod plus test-only exporters that produce the Android reference results in the contract vectors.

[`docs/PROTOCOL.md`](docs/PROTOCOL.md) and the contract vectors ([`contract/`](docs/CONTRACT.md)) define its behaviour. It preserves AntennaPod's meaning (Inbox, played, queue, statistics), and parses feeds as the reference AntennaPod release does. The target is AntennaPod's latest tagged release. The parser, import and views are currently built around AntennaPod 3.12.1; when a new release comes out, compare it with what they were built around and update the code, the contract vectors and the tests. Integration acceptance with the real clients ([PROTOCOL §16](docs/PROTOCOL.md#16-acceptance-scenarios)) is under way; its scenarios are the completion criteria. [ARCHITECTURE](docs/ARCHITECTURE.md) describes the code and [OPERATIONS](docs/OPERATIONS.md) how to run it.

## The pillars

These are of the utmost importance, in every change:
- The code is elegant and simple, with low technical debt: as simple as it can be while doing what it needs to do, and no simpler. Prefer the simple solution to the complex one. Build each rule once, in the code that owns it, and extend what exists instead of adding a second path. Refactor when a fix needs it.
- Fix the problems that matter, at their cause, and move on. Don't chase edge cases that don't matter, and don't build complex patchworks of code or patches on patches.
- Delicate things still require rigor. Anything that could lose or change a person's data, such as sync, backups, restores, migrations, imports and exports, gets careful design and tests that prove it. Rigor still means one clear design, never a patchwork of guards.
- Never spin in endless rounds of review and fixes on anything, delicate work included. Fix what matters, verify it once, and move on.

## Rules that matter

- Never lose or change a user's data: not in sync, a restore, an import, an upgrade or a crash.
- The contract vectors are the executable definition. Change the code and the vectors together, and keep `docs/PROTOCOL.md` saying the same thing. The phones carry byte-checked copies of the vectors.
- Accounts are isolated: no request, view or backup ever reaches another account's data. Credentials and secrets never appear in logs, errors or facts.
- Stay compatible with older clients: a client that lacks a newer capability or operation version keeps working ([PROTOCOL §10](docs/PROTOCOL.md#10-capabilities-errors-and-versioning)).
- Migrations are checksummed into existing databases: add a new one, never edit an applied one.

## How to build and test

Use Go 1.26 or later and Python 3. See [TESTING](docs/TESTING.md) for the selections and shared-machine runner.

```sh
make change                  # compare the working tree with HEAD
make change SINCE=<base>     # include commits since the base, plus local changes
make core                    # independent contract and fixed data-safety checks
make release SINCE=<ref>     # checks affected since the last shipped release
```

See a new regression fail before the fix. Run the change check on the tree to be merged. It builds, checks formatting and vets, then checks the touched packages and races their concurrent tests at [change sizes](docs/TESTING.md#what-a-change-runs). Data and shared rules add the core. Sync and read-model changes add short histories. Docker inputs run `make docker`. At merge repeat only overlapping or conflicted areas. Release follows Go imports through the clients of each changed package, including test binaries, and runs the deeper checks. Check the consuming web and iOS suites when APIs, pins or vectors change.

After a late failure fix its cause, replay the failed test with the printed `make rerun` command and run the fix's change check. A pass alone does not explain a failure under load. Run `medium`, `full`, `long` and whole-package race sweeps only on request, never on a schedule.

A test checks behaviour that matters (data, accounts, the protocol and its vectors, Android's formats and meaning, what the clients show, performance a household notices), never comments, formatting, source bytes, private names, internal call order or log text. When a test fails because it checks the wrong thing, narrow it to its real obligation or remove it; never change the product to satisfy it.

## Before every push

Work happens on branches. Before pushing, make sure everything wanted is merged into `main`. Push only `main`: never another branch, `--all`, `--mirror` or tags.

Always run the privacy scan first, before every push without exception, however small. Scan everything that will be pushed (the tracked files, and the metadata of every commit being pushed) for personally identifiable information or anything else that shouldn't go to GitHub:

- personal names, usernames and email addresses; the commit author and committer must be the project identity;
- home directories and absolute local paths, machine and host names, IP addresses, device and Simulator identifiers, and Apple team IDs;
- keys, tokens, passwords, certificates and signing profiles; documented public keys, such as AntennaPod's Podcast Index pair, are the exception;
- time zones and locale: commit dates must be in UTC, and no local time-zone names, offsets or locale may appear in files, fixtures or logs;
- personal data: real podcast libraries, OPML, databases, listening history and screenshots;
- metadata hidden in binary files, such as EXIF or GPS in images and tags in audio;
- internal notes, mentions of AI tools or review process, logs, build outputs, caches and other artifacts.

Fix anything found before pushing.
