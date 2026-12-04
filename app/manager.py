"""Job state machine and test-process supervision.

Lifecycle::

    allocate() -> ALLOCATED (port physically held, then handed over)
    start()    -> STARTING  (worker process spawned, /health polled)
                   ├── 200 + matching job/instance -> READY
                   ├── process death / timeout      -> FAILED (port kept)
                   └── start() again on same port   -> STARTING (retry)
    release()  -> RELEASING (polling stopped immediately; late replies are
                             ignored by a state guard on every READY write)
                   -> process stopped -> port re-bound -> RELEASED

A READY reply is accepted *only* for the exact instance created by the most
recent start() call and *only* while the job is in STARTING. Once release has
been accepted, no response — however late — can flip the job back to READY.
"""
from __future__ import annotations

import asyncio
import os
import signal
import sys
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional

from .config import Settings
from .http_client import HealthCheckError, get_json
from .log_store import LogPage, LogStore, READ_CHUNK_SIZE
from .port_pool import PortPool

WORKER_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "test_worker.py")


class JobState(str, Enum):
    ALLOCATED = "ALLOCATED"
    STARTING = "STARTING"
    READY = "READY"
    FAILED = "FAILED"
    RELEASING = "RELEASING"
    RELEASED = "RELEASED"


# States in which a start() call is legal.
_STARTABLE = {JobState.ALLOCATED, JobState.FAILED}


class JobConflict(Exception):
    """Illegal transition for the current job state (HTTP 409)."""


class JobNotFound(Exception):
    """Unknown job id (HTTP 404)."""


class WorkerStartError(Exception):
    """The worker process could not even be spawned (HTTP 500)."""


@dataclass
class StartSpec:
    startup_delay: float = 0.0
    fail_before_listen: bool = False
    ignore_sigterm: bool = False
    sigterm_grace: float = 0.0
    no_reuseaddr: bool = False
    # Deterministic stderr traffic for log-cursor/drain demonstrations.
    emit_lines: int = 0
    emit_bytes: int = 0
    emit_chunk_bytes: int = 256
    emit_no_newline: bool = False
    emit_delay: float = 0.0


@dataclass
class Job:
    job_id: str
    port: int
    state: JobState
    instance_id: Optional[str] = None
    pid: Optional[int] = None
    error: Optional[str] = None
    health: Optional[dict[str, object]] = None
    created_at: float = field(default_factory=time.monotonic)
    # Supervision bookkeeping — only touched inside the manager.
    proc: Optional[asyncio.subprocess.Process] = None
    supervisor_task: Optional[asyncio.Task[None]] = None
    #: Independent stderr chunk collector; never cancelled by release so the
    #: pipe is fully drained and the instance log is marked ended after exit.
    log_task: Optional[asyncio.Task[None]] = None
    changed: asyncio.Event = field(default_factory=asyncio.Event)

    def public(self) -> dict[str, object]:
        # NOTE: worker_stderr_tail / log summary are added by
        # JobManager.public() from the shared byte-cursor LogStore so the tail
        # always reflects exactly the current instance's retained bytes.
        return {
            "job_id": self.job_id,
            "port": self.port,
            "state": self.state.value,
            "instance_id": self.instance_id,
            "pid": self.pid,
            "error": self.error,
            "health": self.health,
        }


class JobManager:
    def __init__(self, pool: PortPool, settings: Settings):
        self._pool = pool
        self._settings = settings
        self._jobs: dict[str, Job] = {}
        # One shared budget across every job/instance; instance records live
        # for the whole process lifetime (only their bytes are evicted).
        self._logs = LogStore(
            total_max_bytes=settings.log_total_max_bytes,
            read_max_bytes=settings.log_read_max_bytes,
            tail_lines=settings.log_tail_lines,
            tail_window_bytes=settings.log_read_max_bytes,
        )

    @property
    def logs(self) -> LogStore:
        return self._logs

    def public(self, job: Job) -> dict[str, object]:
        """Serialize a job with the current instance's retained log tail."""
        view = job.public()
        if job.instance_id is not None:
            view["worker_stderr_tail"] = self._logs.tail_lines(
                job.job_id, job.instance_id
            )
            summary = self._logs.summary(job.job_id, job.instance_id)
            if summary is not None:
                view["log"] = summary
        else:
            view["worker_stderr_tail"] = []
        return view

    def read_logs(
        self,
        job_id: str,
        instance_id: str,
        cursor: int = 0,
        limit: Optional[int] = None,
    ) -> LogPage:
        # Validate the job first so unknown jobs still surface as 404 even
        # when an instance id is supplied.
        self._get(job_id)
        return self._logs.read(job_id, instance_id, cursor=cursor, limit=limit)

    # ------------------------------------------------------------ allocation
    async def allocate(self) -> Job:
        port = await self._pool.acquire()
        job = Job(job_id=uuid.uuid4().hex[:12], port=port, state=JobState.ALLOCATED)
        self._jobs[job.job_id] = job
        print(f"[manager] allocated port {port} to job {job.job_id}", flush=True)
        return job

    # --------------------------------------------------------------- spawning
    async def start(self, job_id: str, spec: StartSpec) -> Job:
        job = self._get(job_id)
        if job.state not in _STARTABLE:
            raise JobConflict(
                f"job {job_id} is {job.state.value}, start requires "
                f"{'/'.join(s.value for s in _STARTABLE)}"
            )

        # Cancel any supervision left from a previous failed attempt. The
        # previous instance's log collector is left alone (it belongs to the
        # old instance id and drains to EOF on its own).
        await self._cancel_supervision(job)
        if job.log_task is not None and not job.log_task.done():
            # Defensive: a retry should only happen from FAILED where the old
            # process is dead and its collector has reached EOF. Bound the
            # wait but never cancel it here.
            await self._await_log_task(job, timeout=2.0)

        instance_id = uuid.uuid4().hex[:12]
        argv = [
            sys.executable,
            "-I",
            WORKER_PATH,
            "--host",
            self._pool.host,
            "--port",
            str(job.port),
            "--job-id",
            job.job_id,
            "--instance-id",
            instance_id,
            "--startup-delay",
            str(spec.startup_delay),
        ]
        for flag, enabled in (
            ("--fail-before-listen", spec.fail_before_listen),
            ("--ignore-sigterm", spec.ignore_sigterm),
            ("--no-reuseaddr", spec.no_reuseaddr),
            ("--emit-no-newline", spec.emit_no_newline),
        ):
            if enabled:
                argv.append(flag)
        if spec.sigterm_grace > 0:
            argv.extend(["--sigterm-grace", str(spec.sigterm_grace)])
        if spec.emit_lines:
            argv.extend(["--emit-lines", str(spec.emit_lines)])
        if spec.emit_bytes:
            argv.extend(["--emit-bytes", str(spec.emit_bytes)])
        if spec.emit_chunk_bytes:
            argv.extend(["--emit-chunk-bytes", str(spec.emit_chunk_bytes)])
        if spec.emit_delay > 0:
            argv.extend(["--emit-delay", str(spec.emit_delay)])

        try:
            proc = await asyncio.create_subprocess_exec(
                *argv,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=True,
            )
        except OSError as exc:
            raise WorkerStartError(f"could not spawn worker: {exc}") from exc

        # The stream record exists before the first byte can arrive; old
        # instance records remain queryable until evicted by the shared cap.
        self._logs.register(job.job_id, instance_id)

        job.instance_id = instance_id
        job.pid = proc.pid
        job.proc = proc
        job.error = None
        job.health = None
        job.state = JobState.STARTING
        job.changed.set()
        print(
            f"[manager] job {job.job_id} starting instance {instance_id} "
            f"pid={proc.pid} on port {job.port}",
            flush=True,
        )

        # The drain task is deliberately independent of supervision and of
        # release: CI log reads never touch the pipe, so slow consumers can
        # neither back-pressure the worker nor delay readiness/port return.
        job.log_task = asyncio.create_task(
            self._drain_logs(job.job_id, instance_id, proc)
        )
        job.supervisor_task = asyncio.create_task(self._supervise(job))
        return job

    # ---------------------------------------------------------- supervision
    async def _supervise(self, job: Job) -> None:
        """Poll /health until the expected instance answers or startup fails."""
        expected_instance = job.instance_id
        deadline = time.monotonic() + self._settings.startup_timeout
        try:
            while time.monotonic() < deadline:
                await asyncio.sleep(self._settings.poll_interval)

                # State guard: release/cancel wins over every late response.
                if job.state is not JobState.STARTING:
                    return
                if job.instance_id != expected_instance:
                    return  # superseded by a retry with a new instance
                if job.proc is None or job.proc.returncode is not None:
                    self._mark_failed(
                        job,
                        f"worker exited (code={job.proc.returncode if job.proc else 'n/a'}) "
                        f"before becoming ready",
                    )
                    return

                try:
                    resp = await get_json(
                        self._pool.host,
                        job.port,
                        "/health",
                        timeout=self._settings.health_timeout,
                    )
                except HealthCheckError:
                    continue  # still starting / port not open yet

                if job.state is not JobState.STARTING or job.instance_id != expected_instance:
                    return
                if resp.status != 200:
                    continue
                body = resp.body
                if (
                    body.get("job_id") == job.job_id
                    and body.get("instance_id") == expected_instance
                ):
                    job.health = body
                    job.state = JobState.READY
                    job.changed.set()
                    print(
                        f"[manager] job {job.job_id} READY: verified instance "
                        f"{expected_instance} on port {job.port}",
                        flush=True,
                    )
                    return
                # An answer from an unexpected process is never accepted.
                print(
                    f"[manager] job {job.job_id} ignoring reply with identity "
                    f"{body.get('job_id')}/{body.get('instance_id')}",
                    flush=True
                )

            if job.state is JobState.STARTING and job.instance_id == expected_instance:
                self._mark_failed(
                    job,
                    f"startup timeout after {self._settings.startup_timeout:.0f}s",
                )
        except asyncio.CancelledError:
            # Release path: stop polling. Any response already in flight will
            # hit the state guard when it returns, so late replies cannot win.
            raise

    async def _drain_logs(
        self, job_id: str, instance_id: str, proc: asyncio.subprocess.Process
    ) -> None:
        """Continuously drain the worker stderr pipe into the shared store.

        Uses fixed-size chunk reads instead of ``readline()``: a worker that
        writes a long run of bytes without any newline still produces pages
        and can never wedge the pipe.  The loop only ends on EOF (``b""``),
        which is delivered *after* all buffered pipe bytes have been returned
        by earlier reads; only then do we ``proc.wait()`` and mark the
        instance log ended.  This coroutine never mutates job state — state
        transitions stay owned by :meth:`_supervise`.
        """
        reader = proc.stderr
        try:
            if reader is None:
                self._logs.finish(job_id, instance_id, proc.returncode)
                return
            while True:
                chunk = await reader.read(READ_CHUNK_SIZE)
                if not chunk:
                    break
                self._logs.append(job_id, instance_id, chunk)
            # EOF: every remaining pipe byte has been appended above.
            await proc.wait()
            self._logs.finish(job_id, instance_id, proc.returncode)
        except asyncio.CancelledError:
            # Only manager shutdown cancels collectors.  Release deliberately
            # does not; re-raise after best-effort marking.
            try:
                self._logs.finish(job_id, instance_id, proc.returncode)
            except Exception:  # pragma: no cover - defensive
                pass
            raise
        except Exception as exc:  # pragma: no cover - diagnostics path
            print(
                f"[manager] log drain failed for job {job_id} "
                f"instance {instance_id}: {exc}",
                flush=True,
            )
            self._logs.finish(job_id, instance_id, proc.returncode)

    def _mark_failed(self, job: Job, reason: str) -> None:
        job.error = reason
        job.state = JobState.FAILED
        job.changed.set()
        print(f"[manager] job {job.job_id} FAILED: {reason}", flush=True)

    # --------------------------------------------------------------- release
    async def release(self, job_id: str) -> Job:
        job = self._get(job_id)
        if job.state in (JobState.RELEASING, JobState.RELEASED):
            # Idempotent: a second call waits for the same outcome.
            return await self.wait_for_state(
                job_id, {JobState.RELEASED}, self._settings.release_timeout + 30
            )

        previous = job.state
        job.state = JobState.RELEASING  # accepted immediately; guards READY
        job.changed.set()
        print(
            f"[manager] release accepted for job {job.job_id} "
            f"(was {previous.value}); late replies now rejected",
            flush=True,
        )

        await self._cancel_supervision(job)
        await self._stop_process(job)
        # Give the independent collector a bounded moment to read the pipe's
        # remaining bytes and mark the instance log ended. This is in-memory
        # work; the bound only guards against a pathological stuck reader and
        # never cancels the collector, so port return is never held hostage.
        await self._await_log_task(job)
        await self._pool.rebind_and_return(job.port)

        job.state = JobState.RELEASED
        job.changed.set()
        print(
            f"[manager] job {job.job_id} RELEASED; port {job.port} "
            f"re-bound and available",
            flush=True,
        )
        return job

    async def _stop_process(self, job: Job) -> None:
        proc = job.proc
        if proc is None:
            return
        if proc.returncode is not None:
            return  # already dead (e.g. fail-before-listen); nothing to kill

        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        try:
            await asyncio.wait_for(proc.wait(), timeout=self._settings.sigterm_grace)
            return
        except asyncio.TimeoutError:
            pass
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        await proc.wait()
        # The stderr StreamReader/transport is closed by the event loop once
        # the child has been reaped; no manual close() exists on StreamReader.

    async def _cancel_supervision(self, job: Job) -> None:
        task = job.supervisor_task
        if task and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        job.supervisor_task = None

    async def _await_log_task(self, job: Job, timeout: Optional[float] = None) -> None:
        """Wait briefly for the stderr collector to reach EOF and finish.

        The task is never cancelled here: draining the pipe must complete so
        the post-exit bytes and the ``ended`` marker are recorded.
        """
        task = job.log_task
        if task is None or task.done():
            return
        bound = self._settings.log_drain_timeout if timeout is None else timeout
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=bound)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            # Still draining in the background; it will finish on EOF and the
            # logs endpoint keeps serving the bytes collected so far.
            pass

    async def aclose(self) -> None:
        """Cancel all remaining supervision/log tasks at process shutdown."""
        for job in list(self._jobs.values()):
            for attr in ("supervisor_task", "log_task"):
                task = getattr(job, attr, None)
                if task is not None and not task.done():
                    task.cancel()
                    try:
                        await task
                    except (asyncio.CancelledError, Exception):  # pragma: no cover
                        pass
                setattr(job, attr, None)

    # ----------------------------------------------------------------- queries
    def _get(self, job_id: str) -> Job:
        job = self._jobs.get(job_id)
        if job is None:
            raise JobNotFound(job_id)
        return job

    def get(self, job_id: str) -> Job:
        return self._get(job_id)

    async def wait_for_state(
        self, job_id: str, any_of: set[JobState], timeout: float
    ) -> Job:
        job = self._get(job_id)
        deadline = asyncio.get_running_loop().time() + timeout
        while job.state not in any_of:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                raise asyncio.TimeoutError(
                    f"job {job_id} still {job.state.value} after {timeout:.1f}s"
                )
            try:
                await asyncio.wait_for(job.changed.wait(), timeout=remaining)
            except asyncio.TimeoutError:
                continue
            job.changed.clear()
        return job

    def list_jobs(self) -> list[dict[str, object]]:
        return [self.public(j) for j in self._jobs.values()]
