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
