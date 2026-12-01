"""HTTP routes for the offline release channel.

Mounted under ``/release`` on the same FastAPI application that serves the
ordinary cache. None of these routes ever contacts the origin during an
install: preparation is the only phase that fetches, and it runs while a
publish request is in progress. Pickups stream immutable local blobs.
"""
from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, StreamingResponse

from .release import PublishError, ReleaseManager, _file_dict

router = APIRouter(prefix="/release", tags=["release"])


def _error(exc: PublishError) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status,
        content={"error": str(exc)},
    )


async def _json_body(request: Request) -> dict:
    try:
        payload = await request.json()
    except Exception as exc:  # noqa: BLE001
        raise PublishError(f"invalid JSON body: {exc}", status=400) from exc
    if not isinstance(payload, dict):
        raise PublishError("request body must be a JSON object", status=400)
    return payload


@router.post("/publish")
async def publish(request: Request) -> JSONResponse:
    try:
        payload = await _json_body(request)
        manager: ReleaseManager = request.app.state.release_manager
        result = await manager.publish(
            release_id=payload.get("release_id", ""),
            expected_current=payload.get("expected_current"),
            raw_files=payload.get("files", []),
        )
    except PublishError as exc:
        return _error(exc)
    return JSONResponse(
        status_code=200,
        content={
            "release_id": result.release_id,
            "seq": result.seq,
            "published_at": result.published_at,
            "replayed": result.replayed,
            "files": [_file_dict(f) for f in result.files],
        },
    )


@router.post("/sessions")
async def open_session(request: Request) -> JSONResponse:
    manager: ReleaseManager = request.app.state.release_manager
    try:
        info = await manager.open_session()
    except PublishError as exc:
        return _error(exc)
    return JSONResponse(status_code=201, content=info)


@router.post("/sessions/{session_id}/close")
async def close_session(session_id: str, request: Request) -> JSONResponse:
    manager: ReleaseManager = request.app.state.release_manager
    found = await manager.close_session(session_id)
    if not found:
        return JSONResponse(
            status_code=404, content={"error": "unknown install session"}
        )
    return JSONResponse(
        status_code=200,
        content={"session_id": session_id, "state": "closed"},
    )


@router.get(
    "/sessions/{session_id}/files/{name:path}", response_model=None
)
async def pickup(
    session_id: str, name: str, request: Request
):
    manager: ReleaseManager = request.app.state.release_manager
    try:
        spec, seq, start, end = await manager.pickup(
            session_id, name, request.headers.get("range")
        )
    except PublishError as exc:
        return _error(exc)

    span = end - start + 1
    headers = {
        "Content-Length": str(span),
        "Content-Type": "application/octet-stream",
        "ETag": f'"{spec.sha256}"',
        "X-Release-Seq": str(seq),
        "Accept-Ranges": "bytes",
    }
    status = 200
    if request.headers.get("range"):
        status = 206
        headers["Content-Range"] = (
            f"bytes {start}-{end}/{spec.size}"
        )
    return StreamingResponse(
        manager.stream_blob(spec, start, end, session_id=session_id),
        status_code=status,
        headers=headers,
    )


@router.get("/quota")
async def quota(request: Request) -> JSONResponse:
    manager: ReleaseManager = request.app.state.release_manager
    return JSONResponse(status_code=200, content=manager.quota())
