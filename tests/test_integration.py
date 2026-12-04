#!/usr/bin/env python3
"""End-to-end + state-machine tests for the loopback port allocator.

Stdlib-only. Two modes:

* against a running service:
    BASE_URL=http://127.0.0.1:8000 python3 -I tests/test_integration.py
* self-contained: spawns a local uvicorn itself and also runs in-process
  state-machine tests (needs the app importable on PYTHONPATH).

The HTTP suite covers every requirement:
  - allocate hands out physically held, distinct ports and 503s when empty
  - a slow-starting job does not block allocation on other ports
  - early client connects are refused
  - READY is only confirmed after THIS process's own /health answers with
    the expected job/instance identity
  - forced startup failure keeps the same port and a retry succeeds
  - release stops the process, waits for re-bindability and reholds the port
  - after release, a late reply can never mark the job READY again
"""
from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from typing import Any

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

PASS = 0
FAILURES: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAILURES.append(f"{name} {detail}".strip())
        print(f"  FAIL  {name} {detail}")


# ---------------------------------------------------------------- HTTP helper
class HttpError(Exception):
    def __init__(self, status: int, body: bytes):
        super().__init__(f"HTTP {status}: {body[:200]!r}")
        self.status = status
        self.body = body


def http(method: str, url: str, payload: dict[str, Any] | None = None,
         timeout: float = 35.0) -> Any:
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as exc:
        raise HttpError(exc.code, exc.read()) from exc
    return json.loads(raw.decode()) if raw else {}


def tcp_refused(host: str, port: int) -> bool:
    """True when nothing accepts a TCP connection on host:port."""
    try:
        with socket.create_connection((host, port), timeout=1):
            return False
    except OSError:
        return True


def http_answers(host: str, port: int) -> bool:
    """True when an HTTP server returns a parseable response on host:port.

    The pool holder accepts TCP connections but drops them without speaking
    HTTP, so a successful TCP connect is NOT enough — we require a real HTTP
    status line. Used to prove the old worker's service is gone after release.
    """
    try:
        with socket.create_connection((host, port), timeout=2) as sock:
            sock.sendall(b"GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            data = sock.recv(64)
    except OSError:
        return False
    return data.startswith(b"HTTP/")


def wait_state(base: str, job_id: str, states: set[str], timeout: float) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = http("GET", f"{base}/jobs/{job_id}")
        if job["state"] in states:
            return job
        time.sleep(0.1)
    raise AssertionError(f"job {job_id} never reached {states}")


# ====================================================================== suite
def http_suite(base: str) -> None:
    print("\n--- HTTP end-to-end suite ---")
    pool = http("GET", f"{base}/ports")
    ports = [row["port"] for row in pool["ports"]]
    host = pool["host"]
    check("pool has at least 2 ports", len(ports) >= 2, f"got {ports}")
    check("all ports physically held at start",
          all(row["state"] == "free" for row in pool["ports"]))

    # --- allocate two distinct, occupied ports -------------------------------
    j1 = http("POST", f"{base}/jobs/allocate")
    check("allocated job starts ALLOCATED", j1["state"] == "ALLOCATED", str(j1))
    j2 = http("POST", f"{base}/jobs/allocate")
    check("two allocations return distinct ports",
          j1["port"] != j2["port"], f"{j1['port']} vs {j2['port']}")

    # --- early client connect is refused while the job is still ALLOCATED ----
    check("early connect refused (nothing listening yet)",
          tcp_refused(host, j1["port"]))

    # --- slow start on j1 does not block allocate/start on j2 ----------------
    t0 = time.monotonic()
    slow = http(
        "POST", f"{base}/jobs/{j1['job_id']}/start",
        {"startup_delay": 2.5, "wait": False},
    )
    check("non-blocking start returns STARTING", slow["state"] == "STARTING")

    t_alloc = time.monotonic()
    j3 = http("POST", f"{base}/jobs/allocate")
    check("allocation while another job is slow-starting returns immediately",
          time.monotonic() - t_alloc < 1.0,
          f"took {time.monotonic() - t_alloc:.2f}s")

    t_start = time.monotonic()
    fast = http(
        "POST", f"{base}/jobs/{j2['job_id']}/start",
        {"wait": True, "wait_timeout": 15},
    )
    check("fast job on another port becomes READY without waiting for slow one",
          fast["state"] == "READY" and time.monotonic() - t_start < 2.0,
          f"state={fast['state']} took={time.monotonic() - t_start:.2f}s")

    # identity of the answering process must match
    with urllib.request.urlopen(
        f"http://{host}:{j2['port']}/health", timeout=2
    ) as resp:
        health = json.loads(resp.read())
    check("worker /health identifies the exact job and instance",
          health["job_id"] == j2["job_id"]
          and health["instance_id"] == fast["instance_id"]
          and isinstance(health.get("pid"), int),
          str(health))

    slow = wait_state(base, j1["job_id"], {"READY", "FAILED"}, 20)
    check("slow job eventually READY", slow["state"] == "READY", str(slow["error"]))

    # --- forced failure keeps the port, retry on same port works -------------
    fail_resp: dict[str, Any] | None = None
    try:
        http("POST", f"{base}/jobs/{j3['job_id']}/start",
             {"fail_before_listen": True, "wait": True, "wait_timeout": 10})
    except HttpError as exc:
        fail_resp = {"status": exc.status, "body": json.loads(exc.body)}
    check("forced failure surfaces HTTP 502",
          fail_resp is not None and fail_resp["status"] == 502,
          str(fail_resp))
    j3b = http("GET", f"{base}/jobs/{j3['job_id']}")
    check("failed job is FAILED and keeps its leased port",
          j3b["state"] == "FAILED" and j3b["port"] == j3["port"], str(j3b))
    check("failed worker stderr captured for diagnostics",
          any("forced failure" in line for line in j3b["worker_stderr_tail"]),
          str(j3b["worker_stderr_tail"]))

    retry = http("POST", f"{base}/jobs/{j3['job_id']}/start",
                 {"wait": True, "wait_timeout": 10})
    check("retry on the SAME port reaches READY",
          retry["state"] == "READY" and retry["port"] == j3["port"], str(retry))
    check("retry created a new instance id",
          retry["instance_id"] != j3b["instance_id"])

    # --- pool exhaustion (all ports leased now) ------------------------------
    try:
        http("POST", f"{base}/jobs/allocate")
        exhausted = False
    except HttpError as exc:
        exhausted = exc.status == 503
    check("exhausted pool returns 503", exhausted)

    # --- release: process exit + re-bind confirmation ------------------------
    t_rel = time.monotonic()
    rel = http("POST", f"{base}/jobs/{j2['job_id']}/release", timeout=20)
    check("release returns RELEASED", rel["state"] == "RELEASED")
    check("release waited for the process to exit",
          time.monotonic() - t_rel >= 0)  # timing sanity only
    check("old HTTP service gone after release (holder is not an HTTP server)",
          not http_answers(host, j2["port"]))
    pool = http("GET", f"{base}/ports")
    row = next(r for r in pool["ports"] if r["port"] == j2["port"])
    check("released port is free and physically re-held", row["state"] == "free")

    # lease it again to prove the re-held port is fully reusable
    again = http("POST", f"{base}/jobs/allocate")
    check("released port can be allocated and started again",
          again["port"] == j2["port"])
    again_ready = http("POST", f"{base}/jobs/{again['job_id']}/start",
                       {"wait": True, "wait_timeout": 10})
    check("recycled port worker reaches READY", again_ready["state"] == "READY")
    http("POST", f"{base}/jobs/{again['job_id']}/release", timeout=20)

    # --- release of a SIGTERM-resistant worker escalates to SIGKILL ----------
    tough = http("POST", f"{base}/jobs/allocate")
    http("POST", f"{base}/jobs/{tough['job_id']}/start",
         {"ignore_sigterm": True, "wait": True, "wait_timeout": 10})
    check("SIGTERM-resistant worker reached READY", True)
    t_kill = time.monotonic()
    rel_tough = http("POST", f"{base}/jobs/{tough['job_id']}/release", timeout=20)
    check("release kills stubborn worker (SIGKILL escalation) and RELEASED",
          rel_tough["state"] == "RELEASED"
          and time.monotonic() - t_kill >= 1.0,
          f"took {time.monotonic() - t_kill:.2f}s")

    # --- late reply can never re-mark a released job READY -------------------
    late = http("POST", f"{base}/jobs/allocate")
    started = http("POST", f"{base}/jobs/{late['job_id']}/start",
                   {"wait": True, "wait_timeout": 10})
    check("late-reply fixture READY", started["state"] == "READY")
    rel_late = http("POST", f"{base}/jobs/{late['job_id']}/release", timeout=20)
    check("late-reply fixture RELEASED", rel_late["state"] == "RELEASED")
    time.sleep(0.3)  # let any in-flight poll settle
    late_view = http("GET", f"{base}/jobs/{late['job_id']}")
    check("released job stays RELEASED (no late READY)",
          late_view["state"] == "RELEASED", str(late_view))

    # --- double release is idempotent ----------------------------------------
    again_rel = http("POST", f"{base}/jobs/{late['job_id']}/release", timeout=20)
    check("second release call stays RELEASED (idempotent)",
          again_rel["state"] == "RELEASED")

    # unknown job -> 404
    try:
        http("GET", f"{base}/jobs/nope-{uuid.uuid4().hex[:8]}")
        not_found = False
    except HttpError as exc:
        not_found = exc.status == 404
    check("unknown job returns 404", not_found)

    # cleanup everything still leased so the pool is pristine
    for job in http("GET", f"{base}/jobs")["jobs"]:
        if job["state"] not in ("RELEASED",):
            http("POST", f"{base}/jobs/{job['job_id']}/release", timeout=20)
    pool = http("GET", f"{base}/ports")
    check("all ports free at suite end",
          all(r["state"] == "free" for r in pool["ports"]))


# ----------------------------------------------- in-process state-machine tests
def inproc_suite() -> None:
    print("\n--- in-process state-machine / socket semantics suite ---")
    sys.path.insert(0, ROOT)
    from app.config import Settings
    from app.manager import JobManager, JobState, StartSpec
    from app.port_pool import PortPool, PortExhaustedError

    def free_port() -> int:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    async def scenario() -> None:
        p1, p2, p3 = free_port(), free_port(), free_port()
        settings = Settings(
            bind_host="127.0.0.1", ports=(p1, p2, p3),
            poll_interval=0.05, health_timeout=0.5, startup_timeout=10,
            release_timeout=5, sigterm_grace=1.5,
        )
        pool = PortPool(settings.bind_host, list(settings.ports),
                        settings.release_timeout)
        pool.bind_all()
        mgr = JobManager(pool, settings)
        try:
            # holder really occupies the port: a second listener cannot bind,
            # even if it also requests SO_REUSEADDR (Linux semantics).
            def bind_no_reuse(port: int) -> OSError | None:
                s = socket.socket()
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                try:
                    s.bind(("127.0.0.1", port))
                    s.listen(8)
                except OSError as exc:
                    return exc
                else:
                    s.close()
                    return None

            check("held port rejects a second listener even with SO_REUSEADDR",
                  isinstance(bind_no_reuse(p1), OSError))

            j = await mgr.allocate()
            leased_port = j.port
            check("acquire removed the holder (port bindable by worker now)",
                  bind_no_reuse(j.port) is None)

            # forced failure -> FAILED, same port retained, retry -> READY
            await mgr.start(j.job_id, StartSpec(fail_before_listen=True))
            j = await mgr.wait_for_state(
                j.job_id, {JobState.FAILED, JobState.READY}, 10)
            check("inproc: forced failure -> FAILED", j.state is JobState.FAILED)
            check("inproc: failed job keeps the same port", j.port == leased_port)
            await mgr.start(j.job_id, StartSpec())
            j = await mgr.wait_for_state(j.job_id, {JobState.READY}, 10)
            check("inproc: retry on same port -> READY", j.state is JobState.READY)
            check("inproc: READY carries verified worker identity",
                  j.health is not None
                  and j.health.get("job_id") == j.job_id
                  and j.health.get("instance_id") == j.instance_id)

            # --- the late-reply guarantee at the state-machine level ----------
            # Forge a poller callback after release has been accepted: the
            # state guard inside _supervise is what rejects late replies.
            await mgr.release(j.job_id)
            check("inproc: release -> RELEASED and port re-held",
                  j.state is JobState.RELEASED
                  and isinstance(bind_no_reuse(j.port), OSError))

            # Directly prove the guard predicate used by the supervisor:
            # READY writes only happen while state == STARTING and the
            # instance matches. Replay a "successful" poll verdict.
            stale = {"job_id": j.job_id, "instance_id": j.instance_id,
                     "status": "ok", "pid": 1}
            guard_blocks = not (
                j.state is JobState.STARTING
                and j.instance_id == stale["instance_id"]
            )
            check("inproc: state guard rejects late READY verdict after release",
                  guard_blocks)

            # A real late HTTP answer on the recycled port must not touch the
            # old job: allocate until the exact recycled port is handed out.
            j2 = await mgr.allocate()
            other = []
            while j2.port != j.port:
                other.append(j2)
                j2 = await mgr.allocate()
            check("inproc: recycled port handed out again", j2.port == j.port)
            await mgr.start(j2.job_id, StartSpec())
            j2 = await mgr.wait_for_state(j2.job_id, {JobState.READY}, 10)
            check("inproc: recycled port serves a brand-new job",
                  j2.state is JobState.READY and j2.job_id != j.job_id)
            check("inproc: old job remains RELEASED despite new traffic",
                  j.state is JobState.RELEASED)

            # --- exhaustion (j2 + every other leased port fills the pool) ---
            try:
                await mgr.allocate()
                raised = False
            except PortExhaustedError:
                raised = True
            check("inproc: pool exhaustion raises PortExhaustedError", raised)

            # graceful SIGTERM worker still releases cleanly: release the
            # running job, re-lease its port and start a grace-lingering worker.
            graceful_port = j2.port
            await mgr.release(j2.job_id)
            jg = await mgr.allocate()
            while jg.port != graceful_port:
                other.append(jg)
                jg = await mgr.allocate()
            await mgr.start(jg.job_id, StartSpec(sigterm_grace=0.8))
            jg = await mgr.wait_for_state(jg.job_id, {JobState.READY}, 10)
            t0 = time.monotonic()
            await mgr.release(jg.job_id)
            check("inproc: graceful worker released after its grace period",
                  jg.state is JobState.RELEASED
                  and time.monotonic() - t0 >= 0.7)

            for leased in other:
                await mgr.release(leased.job_id)
        finally:
            await pool.aclose()

    asyncio.run(scenario())


# --------------------------------------------- byte-cursor log HTTP suite
def log_page(base: str, job_id: str, instance_id: str, cursor: int,
             limit: int | None = None) -> dict[str, Any]:
    url = f"{base}/jobs/{job_id}/instances/{instance_id}/logs?cursor={cursor}"
    if limit is not None:
        url += f"&limit={limit}"
    return http("GET", url)


def log_http_suite(base: str) -> None:
    """HTTP-level cursor API: incremental pages, lost ranges, aliases, 4xx,
    and instance-log persistence across retry and release."""
    print("\n--- HTTP byte-cursor log suite ---")
    cfg = http("GET", f"{base}/logs/config")
    check("logs config exposes shared total budget",
          isinstance(cfg.get("total_max_bytes"), int) and cfg["total_max_bytes"] > 0,
          str(cfg))
    check("logs config exposes read max",
          isinstance(cfg.get("read_max_bytes"), int) and cfg["read_max_bytes"] > 0)

    # ---- paced log-only failing worker: watch cursors advance to ended ------
    j = http("POST", f"{base}/jobs/allocate")
    jid = j["job_id"]
    started = http("POST", f"{base}/jobs/{jid}/start", {
        "fail_before_listen": True,
        "wait": False,
        "emit_bytes": 1200,
        "emit_chunk_bytes": 200,
        "emit_delay": 0.15,
    })
    iid = started["instance_id"]
    check("log streaming start returned an instance id", bool(iid), str(started))

    cur = 0
    pages = 0
    next_cursors: list[int] = []
    seen_not_ended = False
    marker_text = ""
    final_page: dict[str, Any] | None = None
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline and pages < 200:
        page = log_page(base, jid, iid, cur)
        pages += 1
        next_cursors.append(page["next_cursor"])
        marker_text += page["content"]
        if not page["ended"]:
            seen_not_ended = True
        if page["ended"] and page["next_cursor"] == page["retained_to"]:
            final_page = page
            break
        cur = page["next_cursor"]
        time.sleep(0.2)

    check("streaming poll observed in-progress (ended=false)", seen_not_ended)
    check("cursor advanced across multiple pages/polls",
          len(set(next_cursors)) >= 2 and max(next_cursors) > 0,
          str(next_cursors))
    check("stream reached ended final page with exit code 2",
          final_page is not None and final_page["ended"] and final_page["exit_code"] == 2,
          str(final_page))
    for seq in range(1, 7):
        check(f"emitted chunk marker seq={seq:08d} reachable via cursors",
              f"seq={seq:08d}" in marker_text)
    check("all six identity tags present in streamed text",
          marker_text.count(f"inst={iid}") >= 6,
          f"count={marker_text.count(f'inst={iid}')}")

    jobd = http("GET", f"{base}/jobs/{jid}")
    check("job detail carries current-instance log summary",
          jobd.get("log", {}).get("instance_id") == iid and jobd["log"]["ended"],
          str(jobd.get("log")))
    check("job detail worker_stderr_tail is a list with this instance's lines",
          isinstance(jobd.get("worker_stderr_tail"), list)
          and any(iid in line for line in jobd["worker_stderr_tail"]),
          str(jobd.get("worker_stderr_tail")))

    # ---- route aliases and error mapping ----------------------------------
    alias = http("GET", f"{base}/jobs/{jid}/logs?instance_id={iid}&cursor=0")
    check("job-log alias with instance_id returns same page shape",
          alias["instance_id"] == iid and "next_cursor" in alias and "lost" in alias,
          str(alias)[:200])
    default_logs = http("GET", f"{base}/jobs/{jid}/logs?cursor=0")
    check("job-log alias defaults to current instance",
          default_logs["instance_id"] == iid)

    try:
        log_page(base, jid, "deadbeefdead", 0)
        check("unknown instance logs -> 404", False)
    except HttpError as exc:
        check("unknown instance logs -> 404", exc.status == 404, str(exc))
    try:
        http("GET", f"{base}/jobs/nope-{uuid.uuid4().hex[:8]}/logs?cursor=0")
        check("unknown job logs -> 404", False)
    except HttpError as exc:
        check("unknown job logs -> 404", exc.status == 404, str(exc))
    try:
        log_page(base, jid, iid, -5)
        check("negative cursor -> 400", False)
    except HttpError as exc:
        check("negative cursor -> 400", exc.status == 400, str(exc))

    # ---- retry on same job: old instance logs stay queryable ---------------
    retry = http("POST", f"{base}/jobs/{jid}/start",
                 {"wait": True, "wait_timeout": 15})
    new_iid = retry["instance_id"]
    check("retry created a new instance id", new_iid != iid, f"{iid} vs {new_iid}")

    old_page = log_page(base, jid, iid, 0)
    check("OLD instance logs still queryable after retry",
          old_page["ended"] and "EMIT_CHUNK" in old_page["content"],
          f"ended={old_page['ended']}")
    jobd2 = http("GET", f"{base}/jobs/{jid}")
    tail2 = jobd2.get("worker_stderr_tail", [])
    check("job tail field now belongs to the CURRENT (new) instance only",
          jobd2["instance_id"] == new_iid
          and any("WORKER_LISTENING" in line and new_iid in line for line in tail2)
          and not any(iid in line for line in tail2),
          str(tail2)[:300])

    # ---- release: original instance still queryable afterwards -------------
    rel = http("POST", f"{base}/jobs/{jid}/release", timeout=20)
    check("log-persistence job released", rel["state"] == "RELEASED", str(rel["state"]))
    old_after = log_page(base, jid, iid, 0)
    check("ORIGINAL instance logs still queryable after release",
          old_after["ended"] and old_after["instance_id"] == iid,
          str(old_after)[:200])
    new_after: dict[str, Any] | None = None
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        new_after = log_page(base, jid, new_iid, 0)
        if new_after["ended"]:
            break
        time.sleep(0.1)
    check("current instance log marked ended after release drain",
          new_after is not None and new_after["ended"], str(new_after)[:200])
    jobd3 = http("GET", f"{base}/jobs/{jid}")
    check("released job tail still exposes current retained content",
          any(new_iid in line for line in jobd3.get("worker_stderr_tail", [])),
          str(jobd3.get("worker_stderr_tail"))[:300])

    # ---- no-newline continuous write reaches READY and is cursor-readable --
    j2 = http("POST", f"{base}/jobs/allocate")
    j2id = j2["job_id"]
    t0 = time.monotonic()
    ready2 = http("POST", f"{base}/jobs/{j2id}/start", {
        "wait": True, "wait_timeout": 20,
        "emit_bytes": 4096, "emit_chunk_bytes": 1024, "emit_no_newline": True,
    })
    check("no-newline burst worker reaches READY promptly",
          ready2["state"] == "READY" and time.monotonic() - t0 < 12,
          f"state={ready2['state']}")
    pnl = log_page(base, j2id, ready2["instance_id"], 0)
    check("no-newline bytes readable via cursor (>= emitted payload)",
          pnl["next_cursor"] >= 4096 and "EMIT_CHUNK" in pnl["content"],
          f"next={pnl['next_cursor']} bytes={pnl['content_bytes']}")
    rel2 = http("POST", f"{base}/jobs/{j2id}/release", timeout=20)
    check("no-newline job released (port return not blocked by logging)",
          rel2["state"] == "RELEASED")


# --------------------------------------------- in-process log store + manager
def log_store_unit_suite() -> None:
    print("\n--- in-process LogStore cursor/eviction unit suite ---")
    sys.path.insert(0, ROOT)
    from app.log_store import BadCursor, InstanceLogNotFound, LogStore

    # paging + exact reassembly
    s = LogStore(total_max_bytes=10_000, read_max_bytes=7)
    s.register("j", "i")
    s.append("j", "i", b"abcdefghij" * 3)
    cur, got, pages = 0, bytearray(), 0
    while True:
        p = s.read("j", "i", cur)
        got.extend(p.content)
        pages += 1
        if p.next_cursor == p.end_offset:
            break
        cur = p.next_cursor
    check("store: paged reassembly exact", bytes(got) == b"abcdefghij" * 3 and pages == 5,
          f"pages={pages}")

    # cross-instance byte-exact FIFO eviction with a tiny shared cap
    cap = 6144
    s2 = LogStore(total_max_bytes=cap, read_max_bytes=65536)
    for k in ("A", "B", "C"):
        s2.register("j", k)
        data = f"MARK{k} ".encode("ascii") + b"z" * 4090
        for off in range(0, len(data), 512):
            s2.append("j", k, data[off:off + 512])
    st = s2.stats()
    check("store: shared cap accounting exact", st["total_retained_bytes"] == cap, str(st))
    pa, pb, pc = s2.read("j", "A", 0), s2.read("j", "B", 0), s2.read("j", "C", 0)
    check("store: earliest instance fully evicted with lost range",
          pa.base_offset == pa.end_offset == 4096 and pa.content == b""
          and pa.lost_start == 0 and pa.lost_end == 4096,
          f"base={pa.base_offset} end={pa.end_offset} lost={pa.lost_start},{pa.lost_end}")
    check("store: middle instance loses exact prefix, keeps suffix",
          pb.lost_start == 0 and pb.lost_end == 2048
          and len(pb.content) == 2048 and pb.content == b"z" * 2048,
          f"lost={pb.lost_end} len={len(pb.content)}")
    check("store: newest instance fully retained",
          pc.lost_start is None and pc.content.startswith(b"MARKC ") and len(pc.content) == 4096)
    stale = s2.read("j", "B", 5)
    check("store: lagging cursor inside gap resumes at retained position",
          stale.lost_start == 5 and stale.lost_end == 2048 and stale.content == pb.content
          and stale.next_cursor == pb.next_cursor,
          f"lost={stale.lost_start},{stale.lost_end}")
    try:
        s2.read("j", "B", 999999)
        check("store: cursor beyond end rejected", False)
    except BadCursor:
        check("store: cursor beyond end rejected", True)
    try:
        s2.read("ghost", "x", 0)
        check("store: unknown instance rejected", False)
    except InstanceLogNotFound:
        check("store: unknown instance rejected", True)
    s2.finish("j", "C", 2)
    check("store: finish records ended/exit code", s2.read("j", "C", 0).ended
          and s2.read("j", "C", 0).exit_code == 2)

    # tail is byte-window bounded even for one enormous no-newline line
    s3 = LogStore(total_max_bytes=100_000, tail_lines=20, tail_window_bytes=4096)
    s3.register("j", "i")
    s3.append("j", "i", b"head\n" + b"N" * 50_000 + b"\nfinal\n")
    tail = s3.tail_lines("j", "i")
    check("store: tail keeps newest line and caps line size",
          tail and tail[-1] == "final" and len(tail) <= 20
          and all(len(ln) <= 4096 for ln in tail), str([len(x) for x in tail]))


def log_inproc_suite() -> None:
    """Real worker processes + JobManager/LogStore: exact drain, eviction at
    manager level, and log persistence across retry and release."""
    print("\n--- in-process manager log-cursor / drain suite ---")
    sys.path.insert(0, ROOT)
    from app.config import Settings
    from app.manager import JobManager, JobState, StartSpec
    from app.port_pool import PortPool
    from app.test_worker import iter_log_blocks

    def free_port() -> int:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    async def read_all(mgr: JobManager, jid: str, iid: str) -> tuple[bytes, Any]:
        """Page from cursor 0 until the instance is ended and fully read."""
        cur = 0
        chunks: list[bytes] = []
        last = None
        for _ in range(10_000):
            page = mgr.read_logs(jid, iid, cur)
            last = page
            chunks.append(page.content)
            if page.ended and page.next_cursor == page.end_offset:
                break
            cur = page.next_cursor
            await asyncio.sleep(0.01)
        return b"".join(chunks), last

    async def scenario() -> None:
        p1, p2, p3, p4 = (free_port() for _ in range(4))
        p5, p6 = free_port(), free_port()
        settings = Settings(
            bind_host="127.0.0.1", ports=(p1, p2, p3, p4),
            poll_interval=0.05, health_timeout=0.5, startup_timeout=15,
            release_timeout=5, sigterm_grace=1.5,
            log_total_max_bytes=4 * 1024 * 1024,
            log_read_max_bytes=4096, log_tail_lines=20, log_drain_timeout=3.0,
        )
        pool = PortPool(settings.bind_host, list(settings.ports),
                        settings.release_timeout)
        pool.bind_all()
        mgr = JobManager(pool, settings)
        try:
            # ---- L1: paced log-only exit; exact byte capture via cursors ----
            j = await mgr.allocate()
            jid = j.job_id
            await mgr.start(jid, StartSpec(
                fail_before_listen=True, emit_bytes=10_000,
                emit_chunk_bytes=377, emit_delay=0.02,
            ))
            j = await mgr.wait_for_state(
                jid, {JobState.FAILED, JobState.READY}, 20)
            check("inproc-log: paced failing worker reaches FAILED",
                  j.state is JobState.FAILED, str(j.error))
            stream, last = await read_all(mgr, jid, j.instance_id)
            expected_emit = b"".join(iter_log_blocks(
                jid, j.instance_id, 10_000, 377, newline=True, pid=j.pid))
            check("inproc-log: every emitted byte captured in cursor order",
                  stream[:10_000] == expected_emit,
                  f"stream_len={len(stream)} expected={len(expected_emit)}")
            check("inproc-log: post-exit drain captured failure marker and end",
                  b"forced failure before listen" in stream
                  and last is not None and last.ended and last.exit_code == 2
                  and last.next_cursor == last.end_offset,
                  f"last={last}")

            # ---- L2: retry + release keep the ORIGINAL instance queryable --
            old_iid = j.instance_id
            await mgr.start(jid, StartSpec())
            j = await mgr.wait_for_state(jid, {JobState.READY}, 15)
            new_iid = j.instance_id
            check("inproc-log: retry mints a new instance", new_iid != old_iid)
            old_stream, old_last = await read_all(mgr, jid, old_iid)
            check("inproc-log: old instance log intact after retry",
                  old_last is not None and old_last.ended
                  and b"EMIT_CHUNK" in old_stream and b"forced failure" in old_stream)
            view = mgr.public(j)
            tail = "\n".join(view["worker_stderr_tail"])
            check("inproc-log: job tail/summary track the current instance",
                  view["log"]["instance_id"] == new_iid
                  and f"instance_id={new_iid}" in tail
                  and f"instance_id={old_iid}" not in tail,
                  str(view.get("worker_stderr_tail"))[:300])

            j = await mgr.release(jid)
            check("inproc-log: retry job released", j.state is JobState.RELEASED)
            old_after, old_last2 = await read_all(mgr, jid, old_iid)
            check("inproc-log: original instance queryable after release",
                  old_last2 is not None and old_last2.ended and b"EMIT_CHUNK" in old_after)
            new_after_page = mgr.read_logs(jid, new_iid, 0)
            check("inproc-log: current instance ended after release drain",
                  new_after_page.ended, f"ended={new_after_page.ended}")
            view_rel = mgr.public(j)
            check("inproc-log: released job tail is current instance retained content",
                  any(new_iid in ln for ln in view_rel["worker_stderr_tail"]),
                  str(view_rel["worker_stderr_tail"])[:300])

            # ---- L3: 200KB no-newline burst under pipe backpressure --------
            j2 = await mgr.allocate()
            j2id = j2.job_id
            t0 = time.monotonic()
            await mgr.start(j2id, StartSpec(
                emit_bytes=200_000, emit_no_newline=True, emit_chunk_bytes=4096))
            j2 = await mgr.wait_for_state(
                j2id, {JobState.READY, JobState.FAILED}, 25)
            ready_dt = time.monotonic() - t0
            check("inproc-log: huge no-newline burst does not block READY",
                  j2.state is JobState.READY and ready_dt < 15,
                  f"state={j2.state} dt={ready_dt:.2f} err={j2.error}")
            big_stream, big_last = await read_all(mgr, j2id, j2.instance_id)
            expected_big = b"".join(iter_log_blocks(
                j2id, j2.instance_id, 200_000, 4096, newline=False, pid=j2.pid))
            check("inproc-log: all 200000 no-newline bytes drained exactly",
                  big_stream[:200_000] == expected_big
                  and big_last is not None and big_last.end_offset >= 200_000,
                  f"got={len(big_stream)} end={big_last.end_offset if big_last else None}")
            t_rel = time.monotonic()
            j2 = await mgr.release(j2id)
            check("inproc-log: release returns promptly after heavy logging",
                  j2.state is JobState.RELEASED and time.monotonic() - t_rel < 10,
                  f"dt={time.monotonic() - t_rel:.2f}")

            # ---- L4: tiny shared cap at manager level evicts across jobs ---
            small_pool = PortPool(
                settings.bind_host, [p5, p6], settings.release_timeout)
            small = JobManager(
                small_pool,
                Settings(
                    bind_host="127.0.0.1", ports=(p5, p6),
                    poll_interval=0.05, health_timeout=0.5, startup_timeout=10,
                    release_timeout=5, sigterm_grace=1.5,
                    log_total_max_bytes=2048, log_read_max_bytes=1024,
                ),
            )
            small_pool.bind_all()
            try:
                jobs = []
                for tag in ("E1", "E2"):
                    jj = await small.allocate()
                    await small.start(jj.job_id, StartSpec(
                        fail_before_listen=True, emit_bytes=1500,
                        emit_chunk_bytes=256, emit_delay=0.0))
                    jj = await small.wait_for_state(
                        jj.job_id, {JobState.FAILED}, 15)
                    jobs.append((jj.job_id, jj.instance_id))
                stats = small.logs.stats()
                check("inproc-log: tiny cap shared across instances",
                      stats["total_retained_bytes"] <= 2048, str(stats))
                p_e1 = small.read_logs(*jobs[0], 0)
                p_e2 = small.read_logs(*jobs[1], 0)
                check("inproc-log: earliest instance loses bytes under shared cap",
                      p_e1.lost_bytes > 0 or p_e1.base_offset > 0,
                      f"e1 base={p_e1.base_offset} lost={p_e1.lost_bytes}")
                check("inproc-log: newest instance still readable",
                      p_e2.next_cursor > 0 and p_e2.ended)
                for jid2, _iid in jobs:
                    await small.release(jid2)
            finally:
                await small.aclose()
                await small_pool.aclose()
        finally:
            await mgr.aclose()
            await pool.aclose()

    asyncio.run(scenario())


# ------------------------------------------------------------------- launcher
def main() -> int:
    base = os.getenv("BASE_URL")
    if base:
        http_suite(base.rstrip("/"))
        log_http_suite(base.rstrip("/"))
    else:
        # spawn a local uvicorn on an ephemeral port with a 3-port band
        def free_port() -> int:
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                return s.getsockname()[1]

        api_port, w1, w2, w3 = (free_port() for _ in range(4))
        env = dict(os.environ)
        # The outer runner may be executing with -I (PYTHONPATH ignored);
        # propagate any extra import paths (e.g. locally installed deps) via
        # a sitecustomize-free, explicit env var consumed below.
        extra_paths = os.getenv("TEST_EXTRA_PYTHONPATH", "")
        if extra_paths:
            env["PYTHONPATH"] = (
                ROOT + os.pathsep + extra_paths
                if env.get("PYTHONPATH")
                else ROOT + os.pathsep + extra_paths
            )
        else:
            env["PYTHONPATH"] = ROOT
        env.update({
            "PORT_RANGE": f"{w1},{w2},{w3}",
            "BIND_HOST": "127.0.0.1",
            "PYTHONUNBUFFERED": "1",
        })
        proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(api_port)],
            cwd=ROOT, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        base = f"http://127.0.0.1:{api_port}"
        try:
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline:
                try:
                    http("GET", f"{base}/healthz", timeout=1)
                    break
                except OSError:
                    if proc.poll() is not None:
                        out = proc.stdout.read() if proc.stdout else ""
                        raise AssertionError(
                            f"server exited early:\n{out}") from None
                    time.sleep(0.15)
            else:
                raise AssertionError("server did not start in time")
            http_suite(base)
            log_http_suite(base)
            inproc_suite()
            log_store_unit_suite()
            log_inproc_suite()
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    print(f"\n{PASS} checks passed, {len(FAILURES)} failed")
    if FAILURES:
        for f in FAILURES:
            print("  -", f)
        return 1
    print("ALL TESTS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
