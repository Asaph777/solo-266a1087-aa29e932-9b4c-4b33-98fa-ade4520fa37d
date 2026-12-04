"""FastAPI control-plane for CI loopback port allocation.

Endpoints (see README.md and scripts/log-cursor-demo.sh for executable
examples):

  POST   /jobs/allocate                             take a free, physically-held port
  POST   /jobs/{id}/start                           spawn a test worker on the leased port
  GET    /jobs/{id}                                 current job state (+ retained log tail)
  GET    /jobs/{id}/wait?states=..                  long-poll until one of the states
  POST   /jobs/{id}/release                         stop worker, rebind port, confirm return
  GET    /jobs/{id}/instances/{iid}/logs?cursor=  byte-cursor log pages for one instance
  GET    /jobs/{id}/logs?instance_id=&cursor=      same, instance defaults to current
  GET    /logs/config                               shared log budget / retention stats
  GET    /jobs                                     list all jobs
  GET    /ports                                     port-pool snapshot
  GET    /healthz                                    service liveness

Cursor reads return ``content`` (UTF-8 decoded page text), ``next_cursor``
and a ``lost`` range from one consistent snapshot.  All instances share the
configured total byte budget; oldest collected bytes are evicted first.
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from .config import settings
from .log_store import BadCursor, InstanceLogNotFound, LogPage
from .manager import (
    JobConflict,
    JobManager,
    JobNotFound,
    JobState,
    StartSpec,
    WorkerStartError,
)
from .port_pool import PortExhaustedError, PortPool, PortRebindError


class StartRequest(BaseModel):
    startup_delay: float = Field(0.0, ge=0, description="slow start: seconds before bind")
    fail_before_listen: bool = Field(False, description="worker exits non-zero without binding")
    ignore_sigterm: bool = Field(False, description="worker ignores SIGTERM (tests SIGKILL)")
    sigterm_grace: float = Field(0.0, ge=0, description="linger seconds after SIGTERM")
    no_reuseaddr: bool = Field(False, description="worker listener without SO_REUSEADDR")
    wait: bool = Field(True, description="wait for READY/FAILED before responding")
    wait_timeout: float = Field(30.0, ge=0.1, le=120.0)
    # Deterministic stderr traffic for log-cursor / drain exercises.
    emit_lines: int = Field(0, ge=0, le=100_000, description="number of EMIT_LINE records")
    emit_bytes: int = Field(0, ge=0, le=2_000_000, description="exact EMIT_CHUNK payload bytes")
    emit_chunk_bytes: int = Field(256, ge=1, le=65_536, description="bytes per emitted write")
    emit_no_newline: bool = Field(False, description="write payload without newline separators")
    emit_delay: float = Field(0.0, ge=0, le=10.0, description="delay after each emitted chunk")


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = PortPool(
        host=settings.bind_host,
        ports=list(settings.ports),
        rebind_timeout=settings.release_timeout,
    )
    pool.bind_all()
    app.state.pool = pool
    app.state.manager = JobManager(pool, settings)
    try:
        yield
    finally:
        # Best-effort cleanup of supervised workers on shutdown.
        manager: JobManager = app.state.manager
        for view in manager.list_jobs():
            if view["state"] not in ("RELEASING", "RELEASED"):
                try:
                    await manager.release(str(view["job_id"]))
                except Exception as exc:  # pragma: no cover
                    print(f"[app] cleanup failed for {view['job_id']}: {exc}", flush=True)
        await manager.aclose()
        await pool.aclose()


app = FastAPI(
    title="CI Loopback Port Allocator",
    version="1.0.0",
    description="Allocates physically-held loopback ports and supervises test HTTP workers.",
    lifespan=lifespan,
)


def _manager() -> JobManager:
    return app.state.manager


def _log_page_dict(page: LogPage) -> dict[str, object]:
    """Serialize one atomic cursor page.

    ``content`` is the page bytes decoded as UTF-8 with replacement (worker
    logs are text; cursors stay byte-accurate).  ``content_bytes`` is the raw
    byte count so byte-exact clients/tests can reassemble streams.  Several
    cursor aliases are emitted for CI convenience.
    """
    return {
        "job_id": page.job_id,
        "instance_id": page.instance_id,
        "cursor": page.cursor,
        "next_cursor": page.next_cursor,
        "next_offset": page.next_cursor,
        "content": page.content.decode("utf-8", errors="replace"),
        "content_bytes": len(page.content),
        "read_limit": page.read_limit,
        "retained_from": page.base_offset,
        "retained_to": page.end_offset,
        "lost_bytes": page.lost_bytes,
        "lost": (
            None
            if page.lost_start is None
            else {
                "start": page.lost_start,
                "end": page.lost_end,
                "bytes": page.lost_bytes,
            }
        ),
        "ended": page.ended,
        "eof": page.ended,
        "exit_code": page.exit_code,
    }


def _read_logs_or_4xx(
    job_id: str, instance_id: str, cursor: int, limit: int | None
) -> dict[str, object]:
    try:
        page = _manager().read_logs(job_id, instance_id, cursor=cursor, limit=limit)
    except JobNotFound as exc:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}") from exc
    except InstanceLogNotFound as exc:
        raise HTTPException(
            status_code=404,
            detail=f"no retained logs for job {job_id} instance {instance_id}",
        ) from exc
    except BadCursor as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return _log_page_dict(page)


# --------------------------------------------------------------------- routes
@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/logs/config")
async def logs_config() -> dict[str, object]:
    """Shared log budget and live retention statistics."""
    return _manager().logs.stats()


@app.get("/ports")
async def ports() -> dict[str, object]:
    return {"host": settings.bind_host, "ports": app.state.pool.snapshot()}


@app.post("/jobs/allocate", status_code=201)
async def allocate() -> dict[str, object]:
    try:
        job = await _manager().allocate()
    except PortExhaustedError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    return _manager().public(job)


@app.post("/jobs/{job_id}/start")
async def start(job_id: str, req: StartRequest) -> dict[str, object]:
    manager = _manager()
    spec = StartSpec(
        startup_delay=req.startup_delay,
        fail_before_listen=req.fail_before_listen,
        ignore_sigterm=req.ignore_sigterm,
        sigterm_grace=req.sigterm_grace,
        no_reuseaddr=req.no_reuseaddr,
        emit_lines=req.emit_lines,
        emit_bytes=req.emit_bytes,
        emit_chunk_bytes=req.emit_chunk_bytes,
        emit_no_newline=req.emit_no_newline,
        emit_delay=req.emit_delay,
    )
    try:
        job = await manager.start(job_id, spec)
    except JobNotFound as exc:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}") from exc
    except JobConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except WorkerStartError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    if req.wait:
        try:
            job = await manager.wait_for_state(
                job_id,
                {JobState.READY, JobState.FAILED},
                req.wait_timeout,
            )
        except asyncio.TimeoutError as exc:
            raise HTTPException(status_code=504, detail=str(exc)) from exc
        if job.state is JobState.FAILED:
            raise HTTPException(
                status_code=502,
                detail={"message": "worker failed to become ready", "job": manager.public(job)},
            )
    return manager.public(job)


@app.get("/jobs/{job_id}")
async def get_job(job_id: str) -> dict[str, object]:
    try:
        return _manager().public(_manager().get(job_id))
    except JobNotFound as exc:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}") from exc


@app.get("/jobs/{job_id}/instances/{instance_id}/logs")
async def get_instance_logs(
    job_id: str,
    instance_id: str,
    cursor: int = Query(0, description="byte cursor from a previous next_cursor"),
    offset: int | None = Query(None, description="alias for cursor"),
    limit: int | None = Query(
        None, ge=1, le=1_048_576, description="max raw bytes in this page"
    ),
) -> dict[str, object]:
    """Fetch one consistent page of an instance's stderr by byte cursor."""
    effective_cursor = cursor if offset is None else offset
    return _read_logs_or_4xx(job_id, instance_id, effective_cursor, limit)


@app.get("/jobs/{job_id}/logs")
async def get_job_logs(
    job_id: str,
    instance_id: str | None = Query(
        None, description="instance id; defaults to the job's current instance"
    ),
    cursor: int = Query(0),
    offset: int | None = Query(None, description="alias for cursor"),
    limit: int | None = Query(None, ge=1, le=1_048_576),
) -> dict[str, object]:
    """Cursor logs for a job; ``instance_id`` defaults to the current instance."""
    manager = _manager()
    try:
        job = manager.get(job_id)
    except JobNotFound as exc:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}") from exc
    iid = instance_id or job.instance_id
    if not iid:
        raise HTTPException(
            status_code=404,
            detail=f"job {job_id} has no worker instance yet (call /start first)",
        )
    effective_cursor = cursor if offset is None else offset
    return _read_logs_or_4xx(job_id, iid, effective_cursor, limit)


@app.get("/jobs/{job_id}/wait")
async def wait_job(
    job_id: str,
    states: str = Query(
        "READY,FAILED,RELEASED",
        description="comma-separated target states",
    ),
    timeout: float = Query(30.0, ge=0.1, le=300.0),
) -> dict[str, object]:
    wanted: set[JobState] = set()
    for name in states.split(","):
        name = name.strip().upper()
        if not name:
            continue
        try:
            wanted.add(JobState(name))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=f"unknown state {name}") from exc
    try:
        job = await _manager().wait_for_state(job_id, wanted, timeout)
    except JobNotFound as exc:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}") from exc
    except asyncio.TimeoutError as exc:
        raise HTTPException(status_code=504, detail=str(exc)) from exc
    return _manager().public(job)


@app.post("/jobs/{job_id}/release")
async def release(job_id: str) -> dict[str, object]:
    try:
        job = await _manager().release(job_id)
    except JobNotFound as exc:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}") from exc
    except PortRebindError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    return _manager().public(job)


@app.get("/jobs")
async def list_jobs() -> dict[str, object]:
    return {"jobs": _manager().list_jobs()}
