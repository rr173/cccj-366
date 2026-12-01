"""Independent origin server used by the shared cache proxy.

It is a deliberately small FastAPI application whose behaviour can be
reconfigured at runtime through a small control API so that tests can
exercise ETag/304 handling, Vary switches, slow streaming, mid-transfer
aborts and hard connection failures.

Resource model (in-memory, per process):

* every resource has one or more *representations* keyed by language;
* each representation has an etag, body bytes, content type and max-age;
* ``Vary: Accept-Language`` is emitted while the resource is language
  specific, and removed once the resource is switched to a single global
  representation (matching the required Vary-transition scenario).
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse


@dataclass
class Representation:
    etag: str
    body: bytes
    content_type: str = "application/octet-stream"
    max_age: int = 30


@dataclass
class Resource:
    # language key ("*" for language-independent) -> representation
    reps: dict[str, Representation] = field(default_factory=dict)
    vary_on_language: bool = True
    # Fault injection knobs.
    slow_delay: float = 0.0          # pause before the first body byte
    chunk_pause: float = 0.0         # pause between body chunks
    fail_after_bytes: int | None = None  # abort mid-transfer after N bytes
    fail_connect: bool = False       # refuse to serve anything at all
    hit_count: int = 0


RESOURCES: dict[str, Resource] = {}
# Count of GET requests per path, including those that answer 404, so tests
# can prove whether a cache actually went back to the origin.
GET_HITS: dict[str, int] = {}
CONTROL_LOCK = asyncio.Lock()
CHUNK = 8192

# Test-only streaming gate. A release test can arm a one-shot barrier on a
# path so the next origin GET blocks (after its first chunk) until the test
# releases it. Releasing makes the gate one-shot: later GETs on the same path
# stream normally, which lets a release be retried after a process crash.
# The gate is inert unless armed.
STREAM_GATE: dict[str, asyncio.Event] = {}


def _gate(path: str) -> asyncio.Event | None:
    return STREAM_GATE.get(path)


app = FastAPI(title="Cache Origin Server")


@app.post("/control/gate-arm/{resource:path}")
async def control_gate_arm(resource: str) -> JSONResponse:
    """Arm a one-shot streaming barrier on this path."""
    path = "/" + resource
    STREAM_GATE[path] = asyncio.Event()
    return JSONResponse({"status": "armed", "path": path})


@app.post("/control/gate-release/{resource:path}")
async def control_gate_release(resource: str) -> JSONResponse:
    """Release the blocked GET and make the barrier one-shot."""
    path = "/" + resource
    event = STREAM_GATE.pop(path, None)
    if event is not None:
        event.set()
    return JSONResponse({"status": "released", "path": path})


def _resource(path: str) -> Resource | None:
    return RESOURCES.get(path)


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


# ----------------------------------------------------------------- control
@app.post("/control/reset")
async def control_reset() -> dict[str, str]:
    RESOURCES.clear()
    GET_HITS.clear()
    # Release any armed barriers so a blocked stream never leaks into the
    # next test or delays process shutdown.
    for event in STREAM_GATE.values():
        event.set()
    STREAM_GATE.clear()
    return {"status": "reset"}


@app.put("/control/resource/{resource:path}")
async def control_upsert(resource: str, request: Request) -> JSONResponse:
    """Create/replace a resource representation.

    JSON body fields:
      lang, etag, body (utf-8 text), content_type, max_age,
      vary_on_language, slow_delay, chunk_pause,
      fail_after_bytes, fail_connect
    """
    payload = await request.json()
    path = "/" + resource
    async with CONTROL_LOCK:
        res = RESOURCES.setdefault(path, Resource())
        lang = payload.get("lang", "*")
        body = payload.get("body", "").encode("utf-8")
        if "body_b64" in payload:
            import base64

            body = base64.b64decode(payload["body_b64"])
        res.reps[lang] = Representation(
            etag=payload["etag"],
            body=body,
            content_type=payload.get("content_type", "application/octet-stream"),
            max_age=int(payload.get("max_age", 30)),
        )
        if "vary_on_language" in payload:
            res.vary_on_language = bool(payload["vary_on_language"])
        # Every (re)configuration starts from a clean, non-faulty resource;
        # fault flags are then applied only if explicitly requested.
        res.slow_delay = 0.0
        res.chunk_pause = 0.0
        res.fail_after_bytes = None
        res.fail_connect = False
        for flag in (
            "slow_delay",
            "chunk_pause",
            "fail_after_bytes",
            "fail_connect",
        ):
            if flag in payload:
                setattr(res, flag, payload[flag])
    return JSONResponse({"status": "stored", "path": path})


@app.post("/control/fault/{resource:path}")
async def control_fault(resource: str, request: Request) -> JSONResponse:
    payload = await request.json()
    path = "/" + resource
    res = RESOURCES.get(path)
    if res is None:
        return JSONResponse({"error": "unknown resource"}, status_code=404)
    async with CONTROL_LOCK:
        for key, value in payload.items():
            setattr(res, key, value)
    return JSONResponse({"status": "ok"})


@app.get("/control/hits/{resource:path}")
async def control_hits(resource: str) -> JSONResponse:
    path = "/" + resource
    return JSONResponse({"hits": GET_HITS.get(path, 0)})


# ----------------------------------------------------------------- serving
def _pick_lang(request: Request, res: Resource) -> str:
    header = request.headers.get("Accept-Language", "")
    primary = "*"
    for part in header.split(","):
        tag = part.split(";", 1)[0].strip()
        if tag:
            primary = tag.split("-", 1)[0].lower()
            break
    if primary in res.reps:
        return primary
    if "*" in res.reps:
        return "*"
    # Fall back to any available representation.
    return next(iter(res.reps))


@app.get("/{resource:path}")
async def origin_get(resource: str, request: Request) -> Response:
    path = "/" + resource
    if path.startswith("/control/"):
        return JSONResponse({"error": "not found"}, status_code=404)
    async with CONTROL_LOCK:
        GET_HITS[path] = GET_HITS.get(path, 0) + 1
    res = RESOURCES.get(path)
    if res is None:
        return Response(
            status_code=404,
            headers={"Cache-Control": "max-age=5", "Vary": "Accept-Language"},
        )
    async with CONTROL_LOCK:
        if res.fail_connect:
            # Simulate an origin that accepts the connection but cannot
            # serve the resource: answer with a gateway-level error. The
            # proxy only supports 200/304/404 and must surface this as a
            # failure, never fall back to stale bytes.
            return JSONResponse(
                {"error": "origin fault injected"}, status_code=502
            )
        res.hit_count += 1
        lang = _pick_lang(request, res) if res.vary_on_language else "*"
        if "*" not in res.reps and lang not in res.reps:
            lang = next(iter(res.reps))
        rep = res.reps.get(lang) or next(iter(res.reps.values()))
        slow_delay = res.slow_delay
        chunk_pause = res.chunk_pause
        fail_after = res.fail_after_bytes
        vary_on_language = res.vary_on_language

    if rep is None:
        return Response(status_code=404)

    conditional = request.headers.get("If-None-Match")
    headers = {
        "ETag": rep.etag,
        "Cache-Control": f"max-age={rep.max_age}",
        "Content-Type": rep.content_type,
    }
    if vary_on_language:
        headers["Vary"] = "Accept-Language"

    if conditional is not None and conditional == rep.etag:
        return Response(status_code=304, headers=headers)

    body = rep.body
    # Content-Length is always advertised: an injected abort then produces
    # a real under-delivery that the proxy's length validation must reject.
    headers["Content-Length"] = str(len(body))

    if slow_delay or chunk_pause or fail_after is not None or _gate(path):

        async def _faulty_stream():
            if slow_delay:
                await asyncio.sleep(slow_delay)
            gate = _gate(path)
            sent = 0
            for i in range(0, len(body), CHUNK):
                if fail_after is not None and sent >= fail_after:
                    # Drop the connection before the promised length is sent.
                    raise ConnectionError(
                        "injected origin abort after "
                        f"{sent} bytes"
                    )
                piece = body[i : i + CHUNK]
                yield piece
                sent += len(piece)
                # Block after the first chunk once a test barrier is armed.
                # Headers and the first bytes are already delivered, so the
                # release channel's preparation is unambiguously in flight.
                if gate is not None and sent >= CHUNK:
                    await gate.wait()
                if chunk_pause:
                    await asyncio.sleep(chunk_pause)

        return StreamingResponse(_faulty_stream(), headers=headers)

    return Response(content=body, headers=headers, status_code=200)
