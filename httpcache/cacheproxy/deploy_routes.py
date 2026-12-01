"""HTTP routes for batched deployment plans.

Mounted under ``/deploy`` on the same FastAPI application that serves the
ordinary cache and the offline release channel. None of these routes ever
contacts the origin: job pickups stream immutable local release blobs.
"""
from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, StreamingResponse

from .deploy import DeployError, DeployManager

router = APIRouter(prefix="/deploy", tags=["deploy"])


def _error(exc: DeployError) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status,
        content={"error": str(exc)},
    )


async def _json_body(request: Request) -> dict:
    try:
        payload = await request.json()
    except Exception as exc:  # noqa: BLE001
        raise DeployError(f"invalid JSON body: {exc}", status=400) from exc
    if not isinstance(payload, dict):
        raise DeployError("request body must be a JSON object", status=400)
    return payload


def _manager(request: Request) -> DeployManager:
    return request.app.state.deploy_manager


@router.post("/plans", status_code=201)
async def create_plan(request: Request) -> JSONResponse:
    try:
        payload = await _json_body(request)
        detail = await _manager(request).create_plan(payload)
    except DeployError as exc:
        return _error(exc)
    return JSONResponse(status_code=201, content=detail)


@router.get("/plans")
async def list_plans(request: Request) -> JSONResponse:
    plans = await _manager(request).list_plans()
    return JSONResponse(status_code=200, content={"plans": plans})


@router.get("/plans/{plan_id}")
async def get_plan(plan_id: str, request: Request) -> JSONResponse:
    try:
        detail = await _manager(request).get_plan(plan_id)
    except DeployError as exc:
        return _error(exc)
    return JSONResponse(status_code=200, content=detail)


@router.post("/plans/{plan_id}/claims")
async def claim(plan_id: str, request: Request) -> JSONResponse:
    try:
        payload = await _json_body(request)
        response, status = await _manager(request).claim(plan_id, payload)
    except DeployError as exc:
        return _error(exc)
    return JSONResponse(status_code=status, content=response)


@router.get("/jobs/{job_id}/files/{name:path}", response_model=None)
async def pickup(job_id: str, name: str, request: Request):
    manager = _manager(request)
    try:
        spec, seq, start, end = await manager.resolve_pickup(
            job_id, name, request.headers.get("range")
        )
    except DeployError as exc:
        return _error(exc)

    span = end - start + 1
    headers = {
        "Content-Length": str(span),
        "Content-Type": "application/octet-stream",
        "ETag": f'"{spec.sha256}"',
        "X-Release-Seq": str(seq),
        "X-Deploy-Job": job_id,
        "Accept-Ranges": "bytes",
    }
    status = 200
    if request.headers.get("range"):
        status = 206
        headers["Content-Range"] = f"bytes {start}-{end}/{spec.size}"
    return StreamingResponse(
        manager.stream_blob(spec, start, end, job_id),
        status_code=status,
        headers=headers,
    )


@router.post("/jobs/{job_id}/install-permit")
async def install_permit(job_id: str, request: Request) -> JSONResponse:
    try:
        response = await _manager(request).install_permit(job_id)
    except DeployError as exc:
        return _error(exc)
    return JSONResponse(status_code=200, content=response)


@router.post("/jobs/{job_id}/result")
async def report_result(job_id: str, request: Request) -> JSONResponse:
    try:
        payload = await _json_body(request)
        response = await _manager(request).report_result(job_id, payload)
    except DeployError as exc:
        return _error(exc)
    return JSONResponse(status_code=200, content=response)
