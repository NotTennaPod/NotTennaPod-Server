# NotTennaPod Server

The cross-platform server for NotTennaPod's account sync and browser client. Its
behaviour is defined by the [protocol](docs/PROTOCOL.md) and the executable
[contract vectors](docs/CONTRACT.md). Phones remain independently usable when the
server is unavailable.

**AntennaPod version.** The target is AntennaPod's latest tagged release. The parser, import and views are currently built around AntennaPod 3.12.1 and are updated as new releases come out; version numbers in the code, tests and test data record what each part was built and checked against.

**Status:** in development. Implemented: the HTTP process foundation, the
executable wire contract ([`contract/`](docs/CONTRACT.md)), durable storage,
setup, accounts, sign-in and installations, sync, feed refresh and discovery,
backups, restore and imports, the read API and browser client, the browser media
relay, the service page and the container image. Integration acceptance with the real clients
([PROTOCOL §16](docs/PROTOCOL.md#16-acceptance-scenarios)) is under way. On first start the server logs a setup code (also in `setup-code` in
its data directory) that the first administrator enters to set it up.

## Stack

Go, standard-library HTTP, and SQLite. A household runs the server as a Docker
image for `linux/arm64` and `linux/amd64` ([Running in Docker](docs/OPERATIONS.md#running-in-docker));
the binary also runs directly on macOS and Linux, for development and the clients'
test harnesses. The language and
protocol are independent of the phone platforms. [ARCHITECTURE](docs/ARCHITECTURE.md) describes the code layout and
[OPERATIONS](docs/OPERATIONS.md) how to run the server for a household.

## Development

Install a supported stable Go release (minimum Go 1.26; from https://go.dev/dl/ or
`brew install go`) and Python 3 for the contract checks. The server is tested with
Go 1.27.1. A server that a browser can set up also needs Node 24 or later and npm
(from https://nodejs.org/ or `brew install node`; see the web client below). From
this directory:

```sh
make short
make build
.work/bin/nottennapod-server -listen 127.0.0.1:8080 -data-dir .work/data
curl --fail http://127.0.0.1:8080/healthz
make cross-build
```

**Web client.** `make build` embeds the browser app from `internal/webui/dist`; on a
fresh checkout there is none, and the browser shows a placeholder page instead of
setup and sign-in. Clone NotTennaPod-Web next to this checkout (as
`../NotTennaPod-Web`), install it and build again:

```sh
cd ../NotTennaPod-Web
npm ci
npm run check                # type check, unit tests, build
npm run install-into-server  # copies dist/ into ../NotTennaPod-Server/internal/webui/dist
cd ../NotTennaPod-Server
make build
```

The installed files are ignored, so the checkout stays clean. Install again and
rebuild after updating NotTennaPod-Web.

Ctrl-C or SIGTERM shuts down the process. Build products belong in `.work/`.
Without `-data-dir` the server keeps its database in `~/Library/Application
Support/NotTennaPod-Server` on macOS and `$XDG_DATA_HOME/nottennapod-server` (or
`~/.local/share/nottennapod-server`) on Linux; only one server may use a data
directory at a time.

**Browser media.** The media relay needs nothing extra. Episodes in a format a
browser cannot play (chiefly Ogg in Safari) are converted with ffmpeg and ffprobe
6 or later, with the `aac` and `libopus` encoders: `brew install ffmpeg` on macOS,
the distribution's `ffmpeg` package on Linux (`apt install ffmpeg` on Debian and
Ubuntu). The server finds them on `PATH`, or through `--ffmpeg PATH` and
`--ffprobe PATH`, and checks every conversion at start (`GET /v1/admin/media`).
Without them the relay still works and such episodes are reported as unsupported.
`make media-acceptance` runs the conversion tests, which fail rather than skip
when ffmpeg is missing.

**Docker image.** `make docker` builds the container image with Docker's buildx
for this machine's platform and loads it as `nottennapod-server:<version>`,
`:<version>-<YYYYMMDD>` and `:local` (the tag the compose example uses);
`DOCKER_PLATFORM=linux/amd64,linux/arm64` builds both, and `IMAGE=` changes the
name. The web client comes from the NotTennaPod-Web commit pinned in the
`Dockerfile` (`WEB_COMMIT`, bumped in a Server commit after the pairing is tested).
While that repository is private, export a read-only token for it, which `make
docker` passes to BuildKit as the `GIT_AUTH_TOKEN` build secret, scoped to
github.com and never written to a file, an image or the build cache:

```sh
GIT_AUTH_TOKEN=$(gh auth token) make docker   # or a fine-grained, read-only token
```

Without it the build fails with "could not read Username". `make docker
WEB_SRC=../NotTennaPod-Web` builds from a local checkout instead and marks the
version `+web-local`; with `RELEASE=1` it refuses unless that checkout is exactly
`WEB_COMMIT` with no local changes, and `RELEASE=1` also refuses a dirty Server
checkout. The build fails unless the image's ffmpeg passes the server's media
self-check (`TestVerifyMatrix`: every source format converts to every profile) on
each platform it builds. It builds in its own BuildKit container, the `ntp-utc`
builder with `TZ=UTC`, created on first use and kept for its cache, so the image's
timestamps are UTC; Docker's default builder is not touched. How to run the image is in
[OPERATIONS](docs/OPERATIONS.md#running-in-docker).

`make acceptance-witness DATA=<dir>` is the server's acceptance witness: on a copy
of a stopped server's data directory (which it never writes) it checks the
database's integrity, authenticates the archive and the sealed values with the
directory's own keys as a restore does, verifies every account's log digest chain
and runs the rebuild invariant, and names the account and the first divergence of
anything that fails. `make short`, `make medium` and `make full` never run it.

`GO=/absolute/path/to/go make short` selects a local toolchain. `make cross-build`
builds the binary for the platforms the image runs, `linux/arm64` and `linux/amd64`;
release readiness also requires runtime tests on Linux.
The external Go modules the server uses directly are the pure-Go SQLite driver
`modernc.org/sqlite`, `golang.org/x/crypto` (Argon2) and `golang.org/x/text` (feed
encodings).

[TESTING](docs/TESTING.md) gives the tests a change runs (the tests of what it touches and of every consumer) and the three wider runs, made only when asked: `make short` (the fundamentals, at most 20 minutes), `make medium` (everything at its default size, about 2 hours) and `make full` (everything, with the long race run and the long and power-user sizes, as before a release).

## Completion

The [acceptance scenarios](docs/PROTOCOL.md#16-acceptance-scenarios) remain the
completion criteria; a passing health check does not satisfy them.

## Licence

GNU GPL v3.0; see [LICENSE](LICENSE), matching the NotTennaPod app. Not affiliated
with AntennaPod. Any future source adaptations must retain their attribution.
