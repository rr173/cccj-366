# Shared Read-Only HTTP Cache

A streaming, multi-process HTTP cache built with **Python + FastAPI +
SQLite + local cache files**, fronting an independent origin server.

Clients issue plain `GET` requests to fixed paths; the cache partitions by
language, coalesces concurrent misses, streams large bodies without loading
them into memory, validates `Content-Length`, and survives process crashes.

## Components

```
cacheproxy/          the shared cache web service
  config.py          environment settings
  storage.py         on-disk layout: blobs, spools, flocks, reader refs
  database.py        SQLite metadata (single durable connection per process)
  coordinator.py     single-flight, cross-process flock, fetch fan-out
  streams.py         byte streaming from blobs and in-flight spools
  app.py             FastAPI routes (cache + admin)
  http_utils.py      Accept-Language normalization, Vary/max-age parsing
origin_server/       independent, fault-injectable origin used for testing
tests/               end-to-end tests over real uvicorn TCP processes
run_origin.sh        start the origin
run_proxy.sh         start one cache process (set PROXY_PORT per process)
```

## On-disk layout (`CACHE_DIR`)

* `blobs/<id>` — immutable, fully validated response bodies. A body is only
  moved here after the download's byte count equals `Content-Length`.
* `tmp/<fetch>.spool` — a growing download. Publication hard-links it into
  `blobs/`, so a reader that already opened the spool keeps a valid inode.
* `tmp/coord-<hash>.lock` — an `flock` named deterministically from the
  request key (path, language, conditional flag). All processes contending
  for the same representation block on the same lock.
* `tmp/<fetch>.{meta.json,done,fail}` — cross-process coordination markers.
* `refs/<blob>/<pid>.<uuid>.ref` — per-process reader references; a blob with
  a live ref is never garbage collected.

## Correctness guarantees

* **Single flight.** Same path + language + conditional state maps to one
  deterministic lock, so concurrent misses share one origin fetch. Late
  joiners read the same spool from byte zero.
* **Language isolation.** Each `Accept-Language` primary tag is its own
  partition; a Vary switch to a language-independent (`*`) representation
  never mixes two in-flight language responses into one object.
* **Only complete 200s are cached.** A truncated download fails every joined
  client and leaves no reusable half-file; a later fetch starts fresh and is
  never stitched onto the failed one.
* **Revalidation.** A stale entry triggers one conditional request with the
  old ETag. `304` refreshes freshness and keeps the old bytes; `200` installs
  a new representation. Readers already streaming the old blob finish on it.
* **No stale fallback.** If the origin is unreachable on a stale entry, the
  proxy answers `502` rather than serving expired content.
* **Purge safety.** An admin purge bumps a generation; an in-flight fetch that
  loses the race is detached and never republished. Readers in progress keep
  their blob via reader refs and complete.
* **Crash recovery.** Startup sweeps orphaned temp files and stale locks while
  preserving blobs and any fetch still held by a live process. SQLite uses
  rollback-journal durability with `synchronous=FULL`.

## Running

```bash
pip install -r requirements.txt
./run_origin.sh                      # origin on :9001
PROXY_PORT=8080 ./run_proxy.sh       # cache process A
PROXY_PORT=8081 ./run_proxy.sh       # cache process B, same CACHE_DIR
curl http://127.0.0.1:8080/cache/foo
curl -XPOST http://127.0.0.1:8080/admin/purge/foo
```

## Tests

```bash
python -m pytest -q
```

The suite spawns real uvicorn processes and uses real HTTP/1.1 sockets with
streaming httpx clients on threads, covering coalescing, first-subscriber
disconnect, late joiners from byte zero, slow readers, mid-transfer aborts,
304/200 revalidation, language partitioning, purge/fetch races, multi-process
sharing, SIGKILL recovery and orphan-temp cleanup.

# Offline release channel

A second, independent channel on the same FastAPI service lets an operator
stage a complete, verified file set *while the origin is still reachable* and
then install it entirely from local storage after the origin is disconnected.
Ordinary cache requests (`/cache/...`) and purges keep working unchanged and
never touch release data.

Everything for the channel lives under `CACHE_DIR/release/` (its own SQLite
database, blob store, locks and reader refs). It has an independent body
budget configured with `RELEASE_BODY_LIMIT_BYTES`; ordinary cache bodies and
all metadata are excluded from that budget.

## Data model and guarantees

* A **release** is one publish request: a `release_id`, an
  `expected_current` version (null for the first release) and a manifest.
  Each manifest entry gives a logical file name (unique within the manifest),
  its origin path, expected size and SHA-256. Several entries may share one
  SHA-256; identical bodies are stored and charged once.
* A release only goes **live** when every body has been downloaded, its byte
  count equals the manifest size and its SHA-256 matches, and the current
  version still equals `expected_current`. The cut-over is one SQLite
  transaction under a global cross-process flock. A fetch failure, checksum
  mismatch, insufficient capacity or a version that changed mid-way fails the
  request without modifying the live version.
* A `release_id` is bound to exactly one request payload. Re-sending an
  already successful request returns the original result forever (even after
  newer versions went live); a failed request can be retried with the same
  payload once its preconditions hold.
* An **install session** pins one version sequence and returns that
  version's manifest plus a session id. New sessions see the new version
  after a cut-over; old sessions keep reading the old version. Closing a
  session or letting `RELEASE_SESSION_TTL_SECONDS` elapse rejects new pickups
  immediately, while a download already in flight completes (every stream
  holds a per-blob reader ref). Install pickups never contact the origin and
  are unaffected by purges, origin file replacement or a single web process
  restart.
* **Quota.** Published bodies, bodies pinned by open sessions or running
  downloads, and bodies being prepared all count; each distinct SHA-256 once.
  An unfinished preparation is reserved at its full manifest size before any
  download starts, and a global flock means two processes can never be
  promised the same free bytes. After a superseded version loses every
  session/download dependency, its exclusive bodies are deleted and the
  budget released.
* **Crash recovery.** Locks are kernel `flock`s released automatically by a
  SIGKILL. Startup and periodic sweeps delete orphaned spools and
  reservations of dead owners, prune dead reader refs, and garbage collect
  unreferenced bodies. Committed versions and live sessions survive.

## HTTP API

| Method & path | Purpose |
| --- | --- |
| `POST /release/publish` | Prepare and (if fully valid) atomically publish a release. |
| `POST /release/sessions` | Open an install session pinned to the current version. |
| `POST /release/sessions/{id}/close` | Close a session; new pickups are then refused. |
| `GET  /release/sessions/{id}/files/{name}` | Pick up one manifest file (supports `Range`). |
| `GET  /release/quota` | Inspect the body budget (`limit`, `used`, `available`). |

### Publish

```bash
curl -sS -XPOST http://127.0.0.1:8080/release/publish -H 'Content-Type: application/json' -d '{
  "release_id": "R1",
  "expected_current": null,
  "files": [
    {"name": "README.md", "origin_path": "/dist/v1/README.md",
     "size": 20020, "sha256": "9f2c…"},
    {"name": "blob.bin", "origin_path": "/dist/v1/blob.bin",
     "size": 120000, "sha256": "1a7e…"}
  ]
}'
# -> {"release_id":"R1","seq":1,"replayed":false, ...}
```

Status codes: `200` published (or replayed), `409` version precondition /
release-id conflict, `422` malformed manifest, `502` a body could not be
fetched or failed validation, `507` the body budget cannot cover the
reservation. A second release uses `"expected_current": 1`.

### Install (works with the origin disconnected)

```bash
sid=$(curl -sS -XPOST http://127.0.0.1:8080/release/sessions | tee /tmp/s.json \
        | python3 -c 'import json,sys;print(json.load(sys.stdin)["session_id"])')

# any number of requests, large files via Range / chunked reads
curl -sS http://127.0.0.1:8080/release/sessions/$sid/files/blob.bin \
     -H 'Range: bytes=0-65535' -o part1
curl -sS http://127.0.0.1:8080/release/sessions/$sid/files/blob.bin \
     -H 'Range: bytes=65536-' -o part2

curl -sS -XPOST http://127.0.0.1:8080/release/sessions/$sid/close
```

A runnable, self-contained walkthrough (staging, two releases, resumable
download, idempotent replay, offline verification and quota reclamation) is in
`examples/release_channel_demo.py`:

```bash
python3 examples/release_channel_demo.py
```

### Release settings

| Environment variable | Default | Meaning |
| --- | --- | --- |
| `RELEASE_BODY_LIMIT_BYTES` | `1073741824` | Independent budget for release bodies. |
| `RELEASE_SESSION_TTL_SECONDS` | `3600` | Install session lifetime, refreshed on each pickup. |
| `RELEASE_SWEEP_INTERVAL_SECONDS` | `10` | Expiry / orphan-reclamation / GC interval. |
| `RELEASE_CHUNK_SIZE` | `65536` | Streaming chunk size for preparation and pickups. |

### On-disk layout (`CACHE_DIR/release`)

```
meta.db                release metadata + quota ledger (rollback journal)
blobs/<sha256>         immutable validated bodies (deduped by content hash)
spools/<sha256>.spool  fully validated body before it is hard-linked in
spools/<sha256>.part   owner marker for an in-progress preparation
locks/global.lock      serializes reservations, cut-overs and GC
locks/rel-<id>.lock    one writer per release id (idempotency)
locks/sha-<hash>.lock  one preparation per distinct body
refs/<sha256>/*.ref    per-blob reader refs (block GC during a download)
refs/dl/*.ref          per-process in-flight download markers
```
