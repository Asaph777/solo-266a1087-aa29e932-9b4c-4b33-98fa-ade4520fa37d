"""Configurable test HTTP process used as the "integration test service".

It is intentionally stdlib-only so it can run anywhere without the API
service's dependencies. Behaviour is fully controlled by CLI flags so the
allocator (and the test suite) can exercise slow starts, forced failures and
SIGTERM-resistant processes.

Endpoints:
  GET /health  -> 200 JSON identifying *this* process and its job
  GET /        -> same payload, human friendly

The server prints a structured "WORKER_LISTENING ..." line to stderr once it
has bound the port, which the allocator uses for diagnostics.
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import sys
import time
from http.server import BaseHTTPRequestHandler, HTTPServer


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="slow/failing test HTTP worker")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--job-id", required=True)
    p.add_argument("--instance-id", required=True)
    p.add_argument(
        "--startup-delay",
        type=float,
        default=0.0,
        help="seconds to sleep before binding the port (slow start)",
    )
    p.add_argument(
        "--fail-before-listen",
        action="store_true",
        help="exit non-zero after the startup delay without ever binding",
    )
    p.add_argument(
        "--no-reuseaddr",
        action="store_true",
        help="do not set SO_REUSEADDR on the listener (default: set)",
    )
    p.add_argument(
        "--ignore-sigterm",
        action="store_true",
        help="ignore SIGTERM so the allocator must escalate to SIGKILL",
    )
    p.add_argument(
        "--sigterm-grace",
        type=float,
        default=0.0,
        help="seconds to keep running after SIGTERM before exiting",
    )
    # --- deterministic stderr traffic for log-cursor / drain exercises -------
    p.add_argument(
        "--emit-lines",
        type=int,
        default=0,
        help="number of numbered EMIT_LINE records to write to stderr",
    )
    p.add_argument(
        "--emit-bytes",
        type=int,
        default=0,
        help="exact number of deterministic EMIT_CHUNK payload bytes to write",
    )
    p.add_argument(
        "--emit-chunk-bytes",
        type=int,
        default=256,
        help="target size of each emitted write (pipe-drain granularity)",
    )
    p.add_argument(
        "--emit-no-newline",
        action="store_true",
        help="write emit payload without record separators (continuous bytes)",
    )
    p.add_argument(
        "--emit-delay",
        type=float,
        default=0.0,
        help="seconds to sleep after each emitted chunk (streaming cursor demo)",
    )
    return p.parse_args(argv)


def build_log_block(
    job_id: str,
    instance_id: str,
    seq: int,
    target: int,
    newline: bool,
    pid: int | None = None,
) -> bytes:
    """Build exactly ``target`` deterministic payload bytes for one chunk.

    The block carries the job/instance identity and a sequence number so a
    cursor consumer can prove ordering and see which records survived
    eviction.  ``newline=False`` produces a continuous, separator-free byte
    stream (the no-newline drain case).  ``pid`` defaults to this process;
    tests regenerating a worker's expected stream pass the worker's pid.
    """
    head = (
        f"EMIT_CHUNK job={job_id} inst={instance_id} seq={seq:08d} "
        f"pid={os.getpid() if pid is None else pid} "
    ).encode("ascii")
    sep = b"\n" if newline else b""
    if len(head) + len(sep) >= target:
        return (head + sep)[:target]
    fill = target - len(head) - len(sep)
    return head + b"z" * fill + sep


def iter_log_blocks(
    job_id: str,
    instance_id: str,
    total_bytes: int,
    chunk_bytes: int,
    newline: bool,
    pid: int | None = None,
) -> list[bytes]:
    """Return the exact blocks :func:`emit_stderr_logs` would write."""
    blocks: list[bytes] = []
    remaining = total_bytes
    seq = 0
    while remaining > 0:
        seq += 1
        target = min(chunk_bytes, remaining)
        block = build_log_block(job_id, instance_id, seq, target, newline, pid=pid)
        blocks.append(block)
        remaining -= len(block)
    return blocks


def emit_stderr_logs(args: argparse.Namespace) -> None:
    """Write configured deterministic stderr traffic and flush every chunk."""
    pid = os.getpid()
    for i in range(args.emit_lines):
        sys.stderr.write(
            f"[worker pid={pid} job={args.job_id} inst={args.instance_id}] "
            f"EMIT_LINE seq={i:06d}\n"
        )
        sys.stderr.flush()
        if args.emit_delay > 0:
            time.sleep(args.emit_delay)

    remaining = args.emit_bytes
    seq = 0
    while remaining > 0:
        seq += 1
        target = min(args.emit_chunk_bytes, remaining)
        block = build_log_block(
            args.job_id, args.instance_id, seq, target,
            newline=not args.emit_no_newline,
        )
        # Buffer API + explicit flush: even a block with no newline reaches
        # the pipe immediately and keeps the supervisor's byte drain honest.
        sys.stderr.buffer.write(block)
        sys.stderr.buffer.flush()
        remaining -= len(block)
        if args.emit_delay > 0:
            time.sleep(args.emit_delay)


class _Handler(BaseHTTPRequestHandler):
    job_id = ""
    instance_id = ""

    def do_GET(self) -> None:  # noqa: N802 - http.server API
        if self.path not in ("/health", "/"):
            self.send_response(404)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"error": "not found"}).encode())
            return
        payload = {
            "status": "ok",
            "job_id": self.job_id,
            "instance_id": self.instance_id,
            "pid": os.getpid(),
        }
        body = json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt: str, *args: object) -> None:
        # Keep stderr clean; the allocator parses its own markers.
        sys.stderr.write(
            f"[worker pid={os.getpid()} job={self.job_id}] " + fmt % args + "\n"
        )
        sys.stderr.flush()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    if args.ignore_sigterm:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    elif args.sigterm_grace > 0:
        def _graceful(_signum: int, _frame: object) -> None:
            sys.stderr.write(
                f"[worker pid={os.getpid()}] SIGTERM received, "
                f"exiting in {args.sigterm_grace:.1f}s\n"
            )
            sys.stderr.flush()
            # The default SIGTERM disposition is restored by the handler
            # returning; this sleep makes the process linger for the grace
            # period before that happens.
            time.sleep(args.sigterm_grace)
            sys.exit(0)

        signal.signal(signal.SIGTERM, _graceful)

    if args.startup_delay > 0:
        sys.stderr.write(
            f"[worker pid={os.getpid()} job={args.job_id}] "
            f"sleeping {args.startup_delay:.2f}s before bind\n"
        )
        sys.stderr.flush()
        time.sleep(args.startup_delay)

    # Deterministic log traffic runs before the failure/listen decision so
    # the cursor/drain paths are exercised both by log-only exits and by
    # workers that subsequently become ready HTTP services.
    emit_stderr_logs(args)

    if args.fail_before_listen:
        sys.stderr.write(
            f"[worker pid={os.getpid()} job={args.job_id}] "
            f"forced failure before listen\n"
        )
        sys.stderr.flush()
        return 2

    server = HTTPServer((args.host, args.port), _Handler)
    if args.no_reuseaddr:
        server.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 0)
    _Handler.job_id = args.job_id
    _Handler.instance_id = args.instance_id

    sys.stderr.write(
        f"WORKER_LISTENING job_id={args.job_id} instance_id={args.instance_id} "
        f"pid={os.getpid()} host={args.host} port={args.port}\n"
    )
    sys.stderr.flush()
    try:
        server.serve_forever(poll_interval=0.2)
    finally:
        server.server_close()
        sys.stderr.write(
            f"[worker pid={os.getpid()} job={args.job_id}] stopped\n"
        )
        sys.stderr.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
