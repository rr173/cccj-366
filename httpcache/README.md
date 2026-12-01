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
  egress.py          shared egress scheduler (one link budget, all processes)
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

# Batched deployment plans

The deployment channel (`/deploy/...`) rolls the **version that is live at
plan creation** out to a fleet in ordered batches: the machine room proves
the build on a small first batch, then lets the same version flow to the
remaining devices. It reuses the release channel's storage, body budget and
egress class; ordinary cache traffic and ordinary install sessions are
unaffected.

## Concepts and guarantees

* A **plan** names an ordered list of device batches, a concurrency limit
  (`max_concurrent`) and a download-permit duration
  (`download_permit_seconds`). It pins the release version live at creation:
  a later publish never changes what the plan's devices install, even if no
  download permit was issued before the switch. A device id may appear in
  exactly one batch. One plan runs at a time; a plan id is never reused.
* A device **claims** its job with a unique `request_id` and receives a
  `job_id`, the download deadline and the pinned manifest. Re-sending the
  same `request_id` (to any web process of the deployment) returns the
  original job and its *current* state — this is how a device recovers from
  lost responses, dead web processes and restarts. After the download
  permit expires, the device re-claims with a **new** `request_id` and gets
  a new job id.
* A claimed (**leased**) job occupies one concurrency slot until its
  download deadline; then the slot frees automatically. File pickups are
  served from local release storage only (the origin may be disconnected),
  support `Range` for resumable downloads, and are paced by the shared
  release-class egress budget (one scheduling slot per job).
* Before the deadline, the device downloads every file and then requests
  the **install permit**; only then may it modify itself. The grant is
  recorded before the response is sent, so re-requesting it always returns
  the original decision. A permitted job holds its slot until the device
  reports success or failure — however long that takes. No new pickups are
  served once the permit is granted.
* The next batch opens only when **every** device of the current batch
  reported success. The first **failure** stops the plan: no new claims,
  pickups or permits; leased jobs are aborted, already-permitted devices
  may still report. When the last permitted job reports, the plan is
  settled (`failed`) and a new plan may be created. When the final batch
  completes, the plan is `succeeded`.
* Results are idempotent per job: re-reporting the recorded outcome returns
  the original decision even after the plan ended; a contradicting outcome
  is rejected with `409`. Late requests on expired/aborted jobs (pickups,
  permit requests, result reports) are rejected with `410` and neither
  occupy slots nor advance batches.
* While a plan is active, every body of its pinned version is retained and
  charged against the release body budget (identical content once). When
  the plan finishes, the retention is dropped: downloads already in flight
  read to completion on their reader refs, and bodies with no remaining
  dependency are garbage collected, releasing the budget.

## HTTP API

| Method & path | Purpose |
| --- | --- |
| `POST /deploy/plans` | Create a plan pinned to the live version. |
| `GET  /deploy/plans` | List plans (id, state, current batch, stop reason). |
| `GET  /deploy/plans/{plan_id}` | Target version, current batch, per-device progress, stop reason. |
| `POST /deploy/plans/{plan_id}/claims` | Device claims its current-batch job (`device_id` + `request_id`). |
| `GET  /deploy/jobs/{job_id}/files/{name}` | Download a manifest file (supports `Range`). |
| `POST /deploy/jobs/{job_id}/install-permit` | Request the install permit before the download deadline. |
| `POST /deploy/jobs/{job_id}/result` | Report `{"outcome": "success"\|"failure"}` for a permitted job. |

### Create a plan

```bash
curl -sS -XPOST http://127.0.0.1:8080/deploy/plans -H 'Content-Type: application/json' -d '{
  "plan_id": "plan-2026-01",
  "batches": [["dev-01", "dev-02"], ["dev-03", "dev-04", "dev-05"]],
  "max_concurrent": 2,
  "download_permit_seconds": 600
}'
# 201 -> {"plan_id":"plan-2026-01","seq":3,"state":"active","current_batch":0,
#         "devices":[{"device_id":"dev-01","batch_index":0,"status":"pending",...},...], ...}
```

Status codes: `201` created; `409` plan id already used / another plan still
active or settling / no live release version; `422` malformed payload
(includes a device appearing in more than one batch).

### Device flow (works with the origin disconnected)

```bash
# 1. claim (idempotent on request_id; 201 new job, 200 replayed)
curl -sS -XPOST http://127.0.0.1:8080/deploy/plans/plan-2026-01/claims \
  -H 'Content-Type: application/json' \
  -d '{"device_id": "dev-01", "request_id": "dev-01-claim-0001"}'
# -> {"job_id":"9f...","state":"leased","download_deadline":...,"manifest":[...]}

# 2. download every manifest file before the deadline; Range resumes
curl -sS http://127.0.0.1:8080/deploy/jobs/9f.../files/app.bin \
     -H 'Range: bytes=0-1048575' -o part1

# 3. request the install permit once all files are staged
curl -sS -XPOST http://127.0.0.1:8080/deploy/jobs/9f.../install-permit
# -> {"state":"permitted","install_permit":"granted",...}

# 4. install locally, then report
curl -sS -XPOST http://127.0.0.1:8080/deploy/jobs/9f.../result \
  -H 'Content-Type: application/json' -d '{"outcome":"success"}'
```

Claim status codes: `201` new job, `200` idempotent replay (check `state` —
`expired` means re-claim with a new `request_id`), `403` device not in the
plan, `404` unknown plan, `409` plan not active / wrong batch / device busy
or already done, `429` concurrency limit reached (retry later).

Permit/result status codes: `200` granted/recorded (idempotent replays
included), `404` unknown job, `410` the job expired or was aborted (late
request), `409` result reported without a permit or contradicting the
recorded outcome, `422` invalid outcome.

### Operator queries

```bash
curl -sS http://127.0.0.1:8080/deploy/plans/plan-2026-01
# {"seq":3,"state":"active","current_batch":0,"active_slots":2,
#  "stop_reason":null,
#  "devices":[{"device_id":"dev-01","status":"permitted","job":{...}},...]}
```

`state` is `active` (issuing jobs), `stopping` (a failure was reported;
already-permitted devices may still report), `failed` (settled) or
`succeeded`. `stop_reason` names the device/job and detail of the first
failure. Per-device `status` is `pending`, `leased`, `permitted`,
`succeeded`, `failed`, `expired` or `aborted`.

`tests/test_deploy.py` exercises the whole feature over real processes,
including the two required demonstrations: two web processes sharing one
directory recovering the same install job (claim replay, permit recovery,
SIGKILL and full restart), and a release switch followed by an install
failure (later batches refused while an in-flight download completes).

# Shared egress scheduling

The cache channel and the offline install channel usually share one
physical egress link. During a mass rollout, install downloads would
otherwise starve day-to-day cache traffic. The shared egress scheduler
meters the response body bytes that **all** web processes hand to the HTTP
transport, so that both classes get a guaranteed share while the link is
busy and each can use the full link while the other has nothing to send.

It is off by default; with it disabled the service behaves exactly as
before (no scheduling state is even created on disk).

```bash
export EGRESS_LIMIT_ENABLED=1
export EGRESS_PERIOD_SECONDS=1.0          # accounting period
export EGRESS_PERIOD_BYTES=8388608        # link budget: 8 MiB of body/period
export EGRESS_RELEASE_SHARE=0.7           # 70% reserved for installs, 30% cache
PROXY_PORT=8080 ./run_proxy.sh            # every process uses the same values
PROXY_PORT=8081 ./run_proxy.sh
```

| Environment variable | Default | Meaning |
| --- | --- | --- |
| `EGRESS_LIMIT_ENABLED` | `0` | Master switch. Off (or a non-positive budget) means original behaviour. |
| `EGRESS_PERIOD_SECONDS` | `1.0` | Accounting period. All processes derive the same period from the wall clock; unused budget never carries over. |
| `EGRESS_PERIOD_BYTES` | `0` | Maximum body bytes handed to the HTTP transport per period, summed over both classes and all web processes. |
| `EGRESS_RELEASE_SHARE` | `0.5` | Fraction of the period budget guaranteed to install downloads; the cache gets the remainder. |

Semantics:

* **Charging.** Each response is charged the exact length of every body
  chunk as it is handed to the HTTP transport: cache hits, bodies still
  being fetched (each response of a coalesced fetch is charged
  separately), and install-session Range bodies. Origin-fetch traffic and
  response headers are free. Charged bytes are never refunded within the
  period, even if the client disconnects mid-chunk.
* **Shares and borrowing.** While both classes have sendable body, each is
  limited to its configured share. A class may exceed its share only while
  the other shows no demand; a class whose demand arrives (or returns)
  recovers its full share by the next period at the latest.
* **Scheduling slots.** The cache schedules per download response;
  installs schedule per session, so one session's concurrent pickups -
  even across processes - share a single slot. Slots are served in turn
  (no queue jumping), every response of a session rotates through the
  session's slot, and clients waiting on the origin or stuck on a network
  write hold no slot and block nobody.
* **Progress.** Grants split at quota boundaries, so the configured
  shares and the period budget hold exactly; a class that would otherwise
  get nothing in a period still moves one whole chunk (the overshoot is
  charged), so every download keeps moving even with a tiny share or a
  huge chunk. The limiter never truncates a body and never trips the
  cache's slow-reader eviction.
* **Failures.** A disconnected client or a SIGKILLed process loses its
  slots immediately (dead pids are dropped on sight, stale slots are
  reaped at the next period rollover at the latest); the other processes
  stream on with the existing transport-failure semantics.

Scheduler state lives in `CACHE_DIR/egress/` (`state.json` mutated under
an `flock`, like the rest of the cross-process coordination). Inspect it
from any web process:

```bash
curl -s http://127.0.0.1:8080/admin/egress
# {"enabled": true, "period_bytes": 8388608, "allotment": {...},
#  "period": ..., "spent": {"cache": ..., "release": ...},
#  "queues": {...}, "history": [...last finalized periods...]}
```

`tests/test_egress_limit.py` exercises the whole feature end to end over
two web processes: the per-period total, share borrowing and recovery,
per-session fairness with concurrent cross-process pickups, and continued
downloads after one process is killed.

