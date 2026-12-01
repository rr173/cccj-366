"""FastAPI application: shared read-only HTTP cache proxy.

Request flow for ``GET /cache/...``:

1. Partition by the normalized Accept-Language key.
2. A fresh 200 entry streams the immutable blob; a fresh 404 entry answers
   404 straight from metadata.
3. A stale entry triggers exactly one conditional revalidation (If-None-
   Match with the old ETag); concurrent visitors coalesce onto the same
   fetch. 304 refreshes the old representation's freshness and keeps serving
   its bytes; 200 installs a brand-new representation.
4. With no entry at all, one origin fetch serves all concurrent misses.

Stale content is never served as a fallback: origin failure yields 502.
"""
from __future__ import annotations

import asyncio
import uuid

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse

from .config import Settings
from .coordinator import (
    Coordinator,
    FetchAborted,
    FetchError,
    FetchSettled,
    Handle,
)
from .database import Database, Entry
from .deploy import DeployManager
from .deploy_routes import router as deploy_router
from .egress import EgressScheduler
from .http_utils import normalize_lang_key
from .release import ReleaseManager
from .release_routes import router as release_router
from .storage import Storage
from .streams import stream_blob, stream_handle

CACHE_PREFIX = "/cache/"



def _entry_headers(entry: Entry) -> dict[str, str]:
    headers: dict[str, str] = {}
    if entry.etag:
        headers["ETag"] = entry.etag
    if entry.content_type:
        headers["Content-Type"] = entry.content_type
    if entry.cache_control:
        headers["Cache-Control"] = entry.cache_control
    if entry.vary:
        headers["Vary"] = entry.vary
    if entry.size is not None:
        headers["Content-Length"] = str(entry.size)
    headers["X-Cache"] = "HIT"
    return headers


def _fetch_headers(handle: Handle, length: int | None) -> dict[str, str]:
    m = handle.meta
    headers: dict[str, str] = {}
    if m.etag:
        headers["ETag"] = m.etag
    if m.content_type:
        headers["Content-Type"] = m.content_type
    if m.cache_control:
        headers["Cache-Control"] = m.cache_control
    if m.vary:
        headers["Vary"] = m.vary
    # Deliberately omit Content-Length while streaming a coalesced fetch:
    # if the origin drops midway we must be free to signal a transport
    # failure instead of having promised a length we cannot deliver.
    if length is not None:
        headers["Content-Length"] = str(length)
    headers["X-Cache"] = "MISS"
    return headers


class CacheState:
    def __init__(self) -> None:
        self.settings = Settings.from_env()
        self.storage = Storage(self.settings.cache_dir)
        self.database = Database(self.storage.db_path())
        self.client = httpx.AsyncClient(
            timeout=httpx.Timeout(self.settings.origin_timeout),
            follow_redirects=False,
        )
        self.coordinator = Coordinator(
            self.settings, self.storage, self.database, self.client
        )
        # Shared egress scheduler: one link budget for every web process
        # serving this cache directory. Disabled means zero overhead and
        # the original streaming behaviour.
        self.scheduler = EgressScheduler(self.settings)
        # Offline release channel: separate storage namespace, separate DB,
        # its own body budget. Ordinary cache paths never touch it.
        self.release_manager = ReleaseManager(self.settings, self.scheduler)
        # Batched deployment plans on top of the release channel: same
        # storage/DB namespace, same body budget, same egress class.
        self.deploy_manager = DeployManager(self.settings, self.scheduler)


state = CacheState()
app = FastAPI(title="Shared HTTP Cache Proxy")
app.state.release_manager = state.release_manager
app.state.deploy_manager = state.deploy_manager
app.include_router(release_router)
app.include_router(deploy_router)


def _cache_stream(inner):
    """Pace a cache-class body stream against the shared egress budget.

    Every download response gets its own scheduling slot. With the limiter
    disabled the original stream is returned untouched.
    """
    if not state.scheduler.enabled:
        return inner
    return state.scheduler.throttled_stream(
        "cache", f"cache-{uuid.uuid4().hex}", inner
    )


@app.on_event("startup")
async def _startup() -> None:
    await state.coordinator.start()
    await state.release_manager.start()
    await state.deploy_manager.start()


@app.on_event("shutdown")
async def _shutdown() -> None:
    await state.coordinator.stop()
    await state.release_manager.stop()
    await state.deploy_manager.stop()
    await state.client.aclose()


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


def _origin_path(request_path: str) -> str:
    # /cache/foo/bar -> /foo/bar (the origin speaks resource paths directly)
    if not request_path.startswith(CACHE_PREFIX):
        return request_path
    return "/" + request_path[len(CACHE_PREFIX):]


@app.get("/cache/{resource:path}")
async def cached_get(resource: str, request: Request) -> Response:
    req_path = "/" + resource
    lang_header = request.headers.get("Accept-Language")
    lang_key = normalize_lang_key(lang_header)

    entry = await state.database.lookup(req_path, lang_key)

    # ------------------------------------------------------------- fresh hit
    if entry is not None and entry.fresh:
        if entry.status == 404:
            return Response(
                status_code=404,
                headers=_entry_headers(entry) | {"X-Cache": "HIT-404"},
            )
        if entry.status == 200 and entry.blob_id and entry.size is not None:
            return StreamingResponse(
                _cache_stream(
                    stream_blob(
                        state.storage, entry.blob_id, entry.size
                    )
                ),
                status_code=200,
                headers=_entry_headers(entry),
            )

    # --------------------------------------------- stale: conditional refresh
    conditional_etag: str | None = None
    if entry is not None and entry.status == 200 and entry.etag:
        conditional_etag = entry.etag

    try:
        handle = await state.coordinator.acquire(
            path=req_path,
            lang_key=lang_key,
            conditional_etag=conditional_etag,
        )
    except FetchSettled:
        # Another process published the representation while we were
        # coordinating. Re-evaluate: the fresh entry now serves as a hit.
        return await cached_get(resource, request)
    except FetchError as exc:
        # No stale body fallback is ever used; origin trouble is a 502.
        return JSONResponse(
            status_code=502,
            content={"error": "origin unavailable", "detail": str(exc)},
        )

    try:
        return await _build_response(handle, entry, lang_key, req_path)
    except FetchError as exc:
        await state.coordinator.release(handle)
        return JSONResponse(
            status_code=502,
            content={"error": "origin fetch failed", "detail": str(exc)},
        )


async def _build_response(
    handle: Handle,
    stale_entry: Entry | None,
    lang_key: str,
    req_path: str,
) -> Response:
    m = handle.meta
    await m.headers_ready.wait()

    # A coalesced conditional revalidation answered 304: keep the old bytes.
    if handle.not_modified or m.status == 304:
        await state.coordinator.release(handle)
        refreshed = await state.database.lookup(req_path, lang_key)
        if refreshed is None or refreshed.status != 200:
            raise FetchAborted("304 without a usable stored representation")
        assert refreshed.blob_id and refreshed.size is not None
        return StreamingResponse(
            _cache_stream(
                stream_blob(state.storage, refreshed.blob_id, refreshed.size)
            ),
            status_code=200,
            headers=_entry_headers(refreshed) | {"X-Cache": "REFRESH-304"},
        )

    if m.status == 404:
        # The tombstone is committed by the coordinator; new requests must
        # not receive the old body anymore.
        await state.coordinator.release(handle)
        return Response(
            status_code=404,
            headers=_fetch_headers(handle, None) | {"X-Cache": "MISS-404"},
        )

    if m.status != 200:
        await state.coordinator.release(handle)
        raise FetchAborted(f"unsupported origin status {m.status}")

    # 200 from a coalesced fetch (pure miss or revalidation replacement).
    if handle.kind == "local":
        local = handle.fetch
        if local.completed and local.published_entry is not None:
            # Joined after publication: serve the immutable blob directly.
            await state.coordinator.release(handle)
            pub = local.published_entry
            return StreamingResponse(
                _cache_stream(
                    stream_blob(state.storage, pub.blob_id, pub.size or 0)
                ),
                status_code=200,
                headers=_entry_headers(pub),
            )

    # The origin advertised Content-Length (a precondition for caching the
    # representation), so forward it. If the origin drops mid-transfer the
    # stream generator raises and the connection closes short of the framed
    # length, which HTTP clients report as a transport failure rather than
    # a successful response.
    known_length: int | None = handle.meta.content_length
    headers = _fetch_headers(handle, known_length)
    return StreamingResponse(
        _guarded_stream(handle),
        status_code=200,
        headers=headers,
    )


async def _guarded_stream(handle: Handle):
    """Wrap the handle stream so coordinator refs are always released.

    Raising inside this generator after headers are sent makes Starlette
    terminate the HTTP response (chunked framing has no promised length),
    which the client observes as a truncated/failed transfer - exactly the
    required transport failure for an interrupted origin download.
    """
    inner = stream_handle(handle)
    if state.scheduler.enabled:
        # The limiter paces this subscriber; scheduler-induced lag must not
        # trip the fetch's slow-reader eviction.
        if handle.kind == "local" and handle.subscriber is not None:
            handle.subscriber.egress_throttled = True
        inner = state.scheduler.throttled_stream(
            "cache", f"cache-{uuid.uuid4().hex}", inner
        )
    try:
        async for chunk in inner:
            yield chunk
    finally:
        await state.coordinator.release(handle)


# --------------------------------------------------------------- admin API
@app.get("/admin/egress")
async def egress() -> Response:
    """Shared egress scheduler state (same for every web process)."""
    snapshot = await asyncio.to_thread(state.scheduler.snapshot)
    return JSONResponse(status_code=200, content=snapshot)


@app.post("/admin/purge/{resource:path}")
async def purge(resource: str) -> Response:
    req_path = "/" + resource
    gen = await state.coordinator.purge_path(req_path)
    return JSONResponse(
        status_code=200,
        content={"purged": req_path, "purge_gen": gen},
    )


@app.get("/admin/entries/{resource:path}")
async def entries(resource: str) -> Response:
    """Inspection helper used by the test suite."""
    req_path = "/" + resource
    rows = await state.database.list_blob_rows()
    return JSONResponse(
        status_code=200,
        content={
            "path": req_path,
            "blob_rows": [
                {"blob_id": b, "rows": n, "active": a} for b, n, a in rows
            ],
        },
    )
