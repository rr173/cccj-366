"""Batched deployment plans on top of the offline release channel.

An operator creates a **plan** naming an ordered list of device batches, a
concurrency limit and a download-permit duration. The plan pins the release
version that is live at creation time: every device of the plan installs
exactly that version, even if a newer release goes live before a single
download permit was handed out. Only one plan runs at a time; a new plan can
be created once the previous one succeeded, or stopped and fully settled.

Device/job lifecycle (all state lives in the shared release SQLite database,
so any web process serving the same ``CACHE_DIR`` can continue any job):

* **claim** — a device presents its device id plus a unique request id and
  receives a job id, the download deadline and the pinned manifest. The
  request id is the idempotency key: re-sending it (to any process) returns
  the original job and its current state; after the download permit expired,
  the device re-claims with a *new* request id and gets a new job.
* **leased** — the job holds one concurrency slot until its download
  deadline. Pickups are served from local release storage only (the origin
  is never contacted) and support ``Range`` for resumable downloads.
* **permitted** — before the deadline the device explicitly requests an
  install permit. The grant is recorded before the response is sent, so a
  lost response, an expired download deadline or a process restart never
  loses the job: re-claiming with the original request id (or re-requesting
  the permit) returns the recorded grant. A permitted job holds its slot
  until the device reports success or failure. No new pickups are served
  once the permit is granted.
* **expired** — a leased job whose download deadline passed. The slot is
  released and late requests on the job (pickups, permit requests, result
  reports) are rejected without touching slots or batches.
* **aborted** — the plan stopped (some device reported a failure) while the
  job was still leased. Same rejection behaviour as expired.

Batching rules:

* The next batch only opens once every device of the current batch reported
  success. The first failure stops the plan immediately: no new claims,
  pickups or permits; already permitted devices may still report. When the
  last permitted job reports, the plan is settled (``failed``) and a new
  plan may be created. When the final batch completes, the plan is
  ``succeeded``.
* Result reports are idempotent per job: re-sending the recorded outcome
  returns the original decision even after the plan ended; a contradicting
  outcome is rejected.

Body retention and quota:

* While the plan is active, a ``plan`` body ref pins every body of the
  pinned version (charged once per distinct SHA-256 against the release
  budget, like every other ref kind). When the plan leaves the active state
  the refs are dropped; bodies still being streamed survive on their reader
  refs until the download completes, and the rest is garbage collected,
  releasing the budget.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import time
import uuid

from .config import Settings
from .egress import EgressScheduler
from .release import RELEASE_ID_RE, _file_dict, _parse_range
from .release import _stream_release_blob
from .release_db import (
    DeployJobRow,
    DeployPlanRow,
    FileSpec,
    ReleaseDatabase,
)
from .release_storage import ReleaseStorage

ACTIVE_JOB_STATES = ("leased", "permitted")
TERMINAL_JOB_STATES = ("succeeded", "failed", "expired", "aborted")


class DeployError(RuntimeError):
    """A rejected deploy request; carries the HTTP status to answer with."""

    def __init__(self, message: str, *, status: int = 409) -> None:
        super().__init__(message)
        self.status = status


def _validate_token(value: object, field: str) -> str:
    """Device ids and request ids: short printable strings, JSON-carried."""
    if (
        not isinstance(value, str)
        or not 1 <= len(value) <= 128
        or any(ord(c) < 32 or ord(c) == 127 for c in value)
    ):
        raise DeployError(
            f"{field} must be 1-128 printable characters", status=422
        )
    return value


def _validate_plan_payload(
    payload: dict,
) -> tuple[str, list[list[str]], int, float]:
    plan_id = payload.get("plan_id")
    if not isinstance(plan_id, str) or not RELEASE_ID_RE.fullmatch(plan_id):
        raise DeployError(
            "plan_id must be 1-128 chars of [A-Za-z0-9_-], starting with a "
            "letter or digit",
            status=422,
        )
    raw_batches = payload.get("batches")
    if not isinstance(raw_batches, list) or not raw_batches:
        raise DeployError(
            "batches must be a non-empty list of device-id lists", status=422
        )
    batches: list[list[str]] = []
    seen: dict[str, int] = {}
    for index, batch in enumerate(raw_batches):
        if not isinstance(batch, list) or not batch:
            raise DeployError(
                f"batch {index} must be a non-empty list of device ids",
                status=422,
            )
        devices: list[str] = []
        for raw_device in batch:
            device = _validate_token(raw_device, "device id")
            if device in seen:
                raise DeployError(
                    f"device {device!r} appears in more than one batch "
                    f"(batches {seen[device]} and {index})",
                    status=422,
                )
            seen[device] = index
            devices.append(device)
        batches.append(devices)
    max_concurrent = payload.get("max_concurrent")
    if (
        not isinstance(max_concurrent, int)
        or isinstance(max_concurrent, bool)
        or max_concurrent < 1
    ):
        raise DeployError(
            "max_concurrent must be a positive integer", status=422
        )
    permit_seconds = payload.get("download_permit_seconds")
    if (
        not isinstance(permit_seconds, (int, float))
        or isinstance(permit_seconds, bool)
        or permit_seconds <= 0
    ):
        raise DeployError(
            "download_permit_seconds must be a positive number", status=422
        )
    return plan_id, batches, max_concurrent, float(permit_seconds)


def _find_batch(batches: list[list[str]], device_id: str) -> int | None:
    for index, batch in enumerate(batches):
        if device_id in batch:
            return index
    return None


def _job_dict(job: DeployJobRow) -> dict:
    return {
        "job_id": job.job_id,
        "request_id": job.request_id,
        "device_id": job.device_id,
        "batch_index": job.batch_index,
        "state": job.state,
        "download_deadline": job.download_deadline,
        "outcome": job.outcome,
        "outcome_detail": job.outcome_detail,
        "created_at": job.created_at,
        "updated_at": job.updated_at,
        "permitted_at": job.permitted_at,
        "finished_at": job.finished_at,
    }


class DeployManager:
    def __init__(
        self, settings: Settings, scheduler: EgressScheduler | None = None
    ) -> None:
        self.settings = settings
        self.storage = ReleaseStorage(settings.cache_dir)
        self.db = ReleaseDatabase(self.storage.db_path())
        self.scheduler = (
            scheduler if scheduler is not None else EgressScheduler.disabled()
        )
        # Process-level serialization; cross-process serialization is the
        # storage global flock. Every blocking call runs in a worker thread.
        self._lock = asyncio.Lock()
        self._sweeper: asyncio.Task | None = None

    # ------------------------------------------------------------- lifecycle
    async def start(self) -> None:
        await asyncio.to_thread(self._maintenance)
        self._sweeper = asyncio.create_task(self._periodic_sweep())

    async def stop(self) -> None:
        if self._sweeper is not None:
            self._sweeper.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._sweeper
        await asyncio.to_thread(self.db.close)

    async def _periodic_sweep(self) -> None:
        while True:
            await asyncio.sleep(self.settings.release_sweep_interval)
            with contextlib.suppress(Exception):
                await asyncio.to_thread(self._maintenance)

    def _maintenance(self) -> None:
        """Expire leased jobs past their deadline (slot release)."""
        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                self.db.expire_due_deploy_jobs(time.time())
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise

    # ================================================================ plans
    async def create_plan(self, payload: dict) -> dict:
        plan_id, batches, max_concurrent, permit_seconds = (
            _validate_plan_payload(payload)
        )
        async with self._lock:
            return await asyncio.to_thread(
                self._create_plan_locked,
                plan_id,
                batches,
                max_concurrent,
                permit_seconds,
            )

    def _create_plan_locked(
        self,
        plan_id: str,
        batches: list[list[str]],
        max_concurrent: int,
        permit_seconds: float,
    ) -> dict:
        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                if self.db.get_deploy_plan(plan_id) is not None:
                    raise DeployError(
                        f"plan_id {plan_id!r} has already been used; plan "
                        "ids are never reused",
                        status=409,
                    )
                running = self.db.running_deploy_plan_id()
                if running is not None:
                    raise DeployError(
                        f"plan {running!r} is still active or settling; a "
                        "new plan can only be created once it finished",
                        status=409,
                    )
                current = self.db.current_version()
                if current is None:
                    raise DeployError(
                        "no release version is live; publish a release "
                        "before creating a deployment plan",
                        status=409,
                    )
                seq = int(current["seq"])
                now = time.time()
                self.db.insert_deploy_plan(
                    plan_id,
                    seq,
                    json.dumps(batches),
                    max_concurrent,
                    permit_seconds,
                    now,
                )
                # Retain the whole pinned version while the plan can issue
                # or accept pickups. Identical bodies are charged once.
                distinct: dict[str, int] = {}
                for spec in self.db.manifest_for_version(seq):
                    distinct.setdefault(spec.sha256, spec.size)
                for sha, size in distinct.items():
                    self.db.add_body_ref(sha, "plan", plan_id, size)
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise
        return self._get_plan_locked(plan_id)

    async def get_plan(self, plan_id: str) -> dict:
        async with self._lock:
            return await asyncio.to_thread(self._get_plan_locked, plan_id)

    def _get_plan_locked(self, plan_id: str) -> dict:
        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                self.db.expire_due_deploy_jobs(time.time())
                plan = self.db.get_deploy_plan(plan_id)
                if plan is None:
                    raise DeployError(
                        "unknown deployment plan", status=404
                    )
                detail = self._plan_detail(plan)
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise
        return detail

    async def list_plans(self) -> list[dict]:
        async with self._lock:
            return await asyncio.to_thread(self._list_plans_locked)

    def _list_plans_locked(self) -> list[dict]:
        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                self.db.expire_due_deploy_jobs(time.time())
                plans = self.db.list_deploy_plans()
                result = [self._plan_summary(p) for p in plans]
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise
        return result

    @staticmethod
    def _plan_summary(plan: DeployPlanRow) -> dict:
        return {
            "plan_id": plan.plan_id,
            "seq": plan.seq,
            "state": plan.state,
            "stop_reason": plan.stop_reason,
            "current_batch": plan.current_batch,
            "batch_count": len(json.loads(plan.batches_json)),
            "created_at": plan.created_at,
            "finished_at": plan.finished_at,
        }

    def _plan_detail(self, plan: DeployPlanRow) -> dict:
        batches: list[list[str]] = json.loads(plan.batches_json)
        jobs = self.db.jobs_for_plan(plan.plan_id)
        by_device: dict[str, list[DeployJobRow]] = {}
        for job in jobs:
            by_device.setdefault(job.device_id, []).append(job)
        devices = []
        for batch_index, batch in enumerate(batches):
            for device_id in batch:
                device_jobs = by_device.get(device_id, [])
                latest = device_jobs[-1] if device_jobs else None
                devices.append(
                    {
                        "device_id": device_id,
                        "batch_index": batch_index,
                        "status": latest.state if latest else "pending",
                        "job_count": len(device_jobs),
                        "job": _job_dict(latest) if latest else None,
                    }
                )
        active_slots = sum(
            1 for job in jobs if job.state in ACTIVE_JOB_STATES
        )
        return {
            "plan_id": plan.plan_id,
            "seq": plan.seq,
            "state": plan.state,
            "stop_reason": plan.stop_reason,
            "current_batch": plan.current_batch,
            "batch_count": len(batches),
            "batches": batches,
            "max_concurrent": plan.max_concurrent,
            "download_permit_seconds": plan.download_permit_seconds,
            "active_slots": active_slots,
            "devices": devices,
            "created_at": plan.created_at,
            "updated_at": plan.updated_at,
            "finished_at": plan.finished_at,
        }

    # ================================================================ claims
    async def claim(
        self, plan_id: str, payload: dict
    ) -> tuple[dict, int]:
        device_id = _validate_token(payload.get("device_id"), "device_id")
        request_id = _validate_token(payload.get("request_id"), "request_id")
        async with self._lock:
            return await asyncio.to_thread(
                self._claim_locked, plan_id, device_id, request_id
            )

    def _claim_locked(
        self, plan_id: str, device_id: str, request_id: str
    ) -> tuple[dict, int]:
        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                now = time.time()
                self.db.expire_due_deploy_jobs(now)
                plan = self.db.get_deploy_plan(plan_id)
                if plan is None:
                    raise DeployError(
                        "unknown deployment plan", status=404
                    )
                existing = self.db.get_deploy_job_by_request(request_id)
                if existing is not None:
                    # Idempotent replay of a claim: return the original job
                    # and its current state, whatever the plan did since.
                    if (
                        existing.plan_id != plan_id
                        or existing.device_id != device_id
                    ):
                        raise DeployError(
                            "request_id is already bound to a claim for a "
                            "different plan or device",
                            status=409,
                        )
                    response = self._claim_response(
                        plan, existing, replayed=True
                    )
                    self.db.commit()
                    return response, 200
                if plan.state != "active":
                    reason = (
                        f" (stop reason: {plan.stop_reason})"
                        if plan.stop_reason
                        else ""
                    )
                    raise DeployError(
                        f"plan is {plan.state}; not accepting new "
                        f"claims{reason}",
                        status=409,
                    )
                batches: list[list[str]] = json.loads(plan.batches_json)
                device_batch = _find_batch(batches, device_id)
                if device_batch is None:
                    raise DeployError(
                        f"device {device_id!r} is not part of this plan",
                        status=403,
                    )
                if device_batch != plan.current_batch:
                    raise DeployError(
                        f"device {device_id!r} belongs to batch "
                        f"{device_batch}; the plan is currently deploying "
                        f"batch {plan.current_batch}",
                        status=409,
                    )
                if self.db.device_has_success(plan_id, device_id):
                    raise DeployError(
                        f"device {device_id!r} already reported success in "
                        "this plan",
                        status=409,
                    )
                active = self.db.active_deploy_job_for_device(
                    plan_id, device_id
                )
                if active is not None:
                    raise DeployError(
                        f"device {device_id!r} already holds active job "
                        f"{active.job_id}; recover it by re-sending that "
                        "job's request_id",
                        status=409,
                    )
                if (
                    self.db.count_active_deploy_jobs(plan_id)
                    >= plan.max_concurrent
                ):
                    raise DeployError(
                        "concurrent job limit reached; a slot frees when a "
                        "download permit expires or an install result is "
                        "reported",
                        status=429,
                    )
                job_id = uuid.uuid4().hex
                deadline = now + plan.download_permit_seconds
                self.db.insert_deploy_job(
                    job_id,
                    plan_id,
                    device_id,
                    plan.current_batch,
                    request_id,
                    deadline,
                    now,
                )
                job = self.db.get_deploy_job(job_id)
                assert job is not None
                response = self._claim_response(plan, job, replayed=False)
                self.db.commit()
                return response, 201
            except Exception:
                self.db.rollback()
                raise

    def _claim_response(
        self, plan: DeployPlanRow, job: DeployJobRow, *, replayed: bool
    ) -> dict:
        manifest = self.db.manifest_for_version(plan.seq)
        return {
            "job_id": job.job_id,
            "plan_id": plan.plan_id,
            "device_id": job.device_id,
            "request_id": job.request_id,
            "batch_index": job.batch_index,
            "seq": plan.seq,
            "state": job.state,
            "download_deadline": job.download_deadline,
            "manifest": [_file_dict(f) for f in manifest],
            "replayed": replayed,
        }

    # =============================================================== pickups
    async def resolve_pickup(
        self, job_id: str, name: str, range_header: str | None
    ) -> tuple[FileSpec, int, int, int]:
        """Resolve a job pickup to (spec, seq, start, end). Never contacts
        the origin; only a leased job inside its download permit is served."""
        async with self._lock:
            spec, seq = await asyncio.to_thread(
                self._resolve_pickup_locked, job_id, name
            )
        try:
            start, end = _parse_range(range_header, spec.size)
        except Exception as exc:
            raise DeployError(str(exc), status=416) from exc
        return spec, seq, start, end

    def _resolve_pickup_locked(
        self, job_id: str, name: str
    ) -> tuple[FileSpec, int]:
        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                now = time.time()
                self.db.expire_due_deploy_jobs(now)
                job = self.db.get_deploy_job(job_id)
                if job is None:
                    raise DeployError("unknown deploy job", status=404)
                self._require_downloadable(job, now)
                plan = self.db.get_deploy_plan(job.plan_id)
                if plan is None or plan.state != "active":
                    # Defensive: stopping a plan aborts its leased jobs in
                    # the same transaction, so this cannot normally happen.
                    raise DeployError(
                        "the plan is no longer issuing downloads", status=410
                    )
                spec = self.db.lookup_file(plan.seq, name)
                if spec is None:
                    raise DeployError(
                        f"file {name!r} is not in this job's manifest",
                        status=404,
                    )
                if not self.storage.blob_exists(spec.sha256):
                    raise DeployError(
                        "pinned version body is unavailable", status=410
                    )
                seq = plan.seq
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise
        return spec, seq

    @staticmethod
    def _require_downloadable(job: DeployJobRow, now: float) -> None:
        if job.state == "leased":
            return  # expire_due_deploy_jobs already ran inside this txn
        if job.state in ("expired", "aborted"):
            raise DeployError(
                f"job is {job.state}; its download permit is no longer "
                "valid and late requests are rejected",
                status=410,
            )
        if job.state == "permitted":
            raise DeployError(
                "install permit already granted; no further downloads are "
                "served for this job",
                status=409,
            )
        raise DeployError(
            f"job is already settled ({job.state})", status=410
        )

    def stream_blob(
        self, spec: FileSpec, start: int, end: int, job_id: str
    ):
        """Stream the requested span with reader refs held, paced against
        the shared release-class egress budget (one scheduling slot per
        job, like one slot per install session)."""
        inner = _stream_release_blob(self.storage, spec, start, end)
        if self.scheduler.enabled:
            return self.scheduler.throttled_stream(
                "release", f"deploy-{job_id}", inner
            )
        return inner

    # ======================================================== install permit
    async def install_permit(self, job_id: str) -> dict:
        async with self._lock:
            return await asyncio.to_thread(
                self._install_permit_locked, job_id
            )

    def _install_permit_locked(self, job_id: str) -> dict:
        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                now = time.time()
                self.db.expire_due_deploy_jobs(now)
                job = self.db.get_deploy_job(job_id)
                if job is None:
                    raise DeployError("unknown deploy job", status=404)
                if job.state == "leased":
                    plan = self.db.get_deploy_plan(job.plan_id)
                    if plan is None or plan.state != "active":
                        raise DeployError(
                            "the plan stopped; this job can no longer be "
                            "permitted to install",
                            status=410,
                        )
                    self.db.permit_deploy_job(job_id, now)
                    job = self.db.get_deploy_job(job_id)
                    assert job is not None
                    response = self._permit_response(job, replayed=False)
                    self.db.commit()
                    return response
                if job.permitted_at is not None:
                    # The grant is durable: a retried request (lost
                    # response, expired download deadline, restarted
                    # service, settled job or finished plan) always finds
                    # the original decision.
                    response = self._permit_response(job, replayed=True)
                    self.db.commit()
                    return response
                if job.state in ("expired", "aborted"):
                    raise DeployError(
                        f"job is {job.state}; the install permit request is "
                        "late and is rejected",
                        status=410,
                    )
                raise DeployError(  # pragma: no cover - unreachable states
                    f"job is {job.state}; no install permit is issued",
                    status=409,
                )
            except Exception:
                self.db.rollback()
                raise

    @staticmethod
    def _permit_response(job: DeployJobRow, *, replayed: bool) -> dict:
        return {
            "job_id": job.job_id,
            "plan_id": job.plan_id,
            "device_id": job.device_id,
            "state": job.state,
            "install_permit": "granted",
            "permitted_at": job.permitted_at,
            "replayed": replayed,
        }

    # ========================================================== result report
    async def report_result(self, job_id: str, payload: dict) -> dict:
        outcome = payload.get("outcome")
        if outcome not in ("success", "failure"):
            raise DeployError(
                "outcome must be 'success' or 'failure'", status=422
            )
        detail = payload.get("detail")
        if detail is not None and not isinstance(detail, str):
            raise DeployError("detail must be a string", status=422)
        async with self._lock:
            return await asyncio.to_thread(
                self._report_result_locked, job_id, outcome, detail
            )

    def _report_result_locked(
        self, job_id: str, outcome: str, detail: str | None
    ) -> dict:
        refs_dropped = False
        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                now = time.time()
                self.db.expire_due_deploy_jobs(now)
                job = self.db.get_deploy_job(job_id)
                if job is None:
                    raise DeployError("unknown deploy job", status=404)
                if job.state in ("succeeded", "failed"):
                    recorded = (
                        "success"
                        if job.state == "succeeded"
                        else "failure"
                    )
                    if recorded != outcome:
                        raise DeployError(
                            f"job already recorded {recorded!r}; a "
                            "contradicting report is rejected",
                            status=409,
                        )
                    plan = self.db.get_deploy_plan(job.plan_id)
                    response = self._result_response(
                        job, plan, replayed=True
                    )
                    self.db.commit()
                    return response
                if job.state in ("expired", "aborted"):
                    raise DeployError(
                        f"job is {job.state}; a late result report is "
                        "rejected and changes nothing",
                        status=410,
                    )
                if job.state == "leased":
                    raise DeployError(
                        "no install permit was granted for this job; a "
                        "result can only be reported by a permitted device",
                        status=409,
                    )
                # The job is permitted: record the first (deciding) report.
                plan = self.db.get_deploy_plan(job.plan_id)
                assert plan is not None
                final_state = (
                    "succeeded" if outcome == "success" else "failed"
                )
                self.db.finish_deploy_job(
                    job_id, final_state, outcome, detail, now
                )
                if outcome == "failure":
                    refs_dropped = self._stop_plan(plan, job, detail, now)
                else:
                    refs_dropped = self._record_success(plan, job, now)
                plan = self.db.get_deploy_plan(plan.plan_id)
                job = self.db.get_deploy_job(job_id)
                assert plan is not None and job is not None
                response = self._result_response(job, plan, replayed=False)
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise
        if refs_dropped:
            self._gc_locked()
        return response

    def _stop_plan(
        self,
        plan: DeployPlanRow,
        job: DeployJobRow,
        detail: str | None,
        now: float,
    ) -> bool:
        """A permitted device reported failure: stop issuing, then settle
        once every already-permitted job has reported. Returns True when the
        plan's body refs were dropped and GC should run."""
        if plan.state == "active":
            reason = (
                f"device {job.device_id} (job {job.job_id}) reported "
                "install failure"
            )
            if detail:
                reason += f": {detail}"
            self.db.stop_deploy_plan(plan.plan_id, reason, now)
            self.db.abort_leased_deploy_jobs(plan.plan_id, now)
        if (
            plan.state in ("active", "stopping")
            and self.db.count_permitted_deploy_jobs(plan.plan_id) == 0
        ):
            self.db.settle_deploy_plan_failed(plan.plan_id, now)
            self.db.remove_body_refs("plan", plan.plan_id)
            return True
        return False

    def _record_success(
        self, plan: DeployPlanRow, job: DeployJobRow, now: float
    ) -> bool:
        """A permitted device reported success. Advances the batch, or
        finishes the plan; also settles a stopped plan once its last
        permitted job reported. Returns True when body refs were dropped."""
        if plan.state == "active":
            batches: list[list[str]] = json.loads(plan.batches_json)
            done = self.db.succeeded_devices(plan.plan_id)
            if set(batches[plan.current_batch]) <= done:
                if plan.current_batch + 1 < len(batches):
                    self.db.advance_deploy_plan(
                        plan.plan_id, plan.current_batch + 1, now
                    )
                else:
                    self.db.succeed_deploy_plan(plan.plan_id, now)
                    self.db.remove_body_refs("plan", plan.plan_id)
                    return True
        elif plan.state == "stopping":
            if self.db.count_permitted_deploy_jobs(plan.plan_id) == 0:
                self.db.settle_deploy_plan_failed(plan.plan_id, now)
                self.db.remove_body_refs("plan", plan.plan_id)
                return True
        return False

    @staticmethod
    def _result_response(
        job: DeployJobRow, plan: DeployPlanRow | None, *, replayed: bool
    ) -> dict:
        return {
            "job_id": job.job_id,
            "plan_id": job.plan_id,
            "device_id": job.device_id,
            "state": job.state,
            "outcome": job.outcome,
            "plan_state": plan.state if plan is not None else None,
            "plan_stop_reason": (
                plan.stop_reason if plan is not None else None
            ),
            "replayed": replayed,
        }

    # ==================================================================== GC
    def _gc_locked(self) -> None:
        """Reclaim bodies that lost their last dependency."""
        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                self.db.expire_due_sessions(time.time())
                for seq in self.db.garbage_versions():
                    self.db.remove_body_refs("version", str(seq))
                self.db.prune_unreferenced_blobs(self.storage)
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise
