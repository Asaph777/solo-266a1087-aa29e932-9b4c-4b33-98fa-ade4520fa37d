"""Shared byte-cursor log retention for supervised worker instances.

Every ``start()`` mints a fresh ``instance_id`` and spawns a worker whose
stderr pipe is drained by an independent collector task
(:meth:`app.manager.JobManager._drain_logs`).  Collected bytes are appended
here and served to CI through a byte-cursor read API.

Cursor model (scoped per ``(job_id, instance_id)``):

* offsets are byte positions in the instance's *complete logical stream*,
  starting at ``0`` and growing monotonically;
* ``InstanceLog.base`` is the logical offset of the first byte still retained;
* ``InstanceLog.end`` is the total number of bytes collected so far;
* the retained window is therefore ``[base, end)``.

All instances share one retention budget (``LOG_TOTAL_MAX_BYTES``).  When an
append pushes the total over the budget, the globally earliest *collected*
bytes are evicted first — FIFO across every instance, at byte granularity.
Eviction removes bytes only; the instance record (and its cursor metadata)
survives for the lifetime of the management service, so CI can still query
an old instance after a retry or after the job has been returned.

A read at cursor ``c`` returns the page starting at ``max(c, base)`` plus the
next cursor and — when ``c < base`` — the lost range ``[c, base)``.  Content,
next cursor and lost range are assembled inside one locked snapshot, so they
always describe the same point in time.  A lagging CI simply advances to the
returned ``next_cursor`` (or re-requests with it) and continues from whatever
is still retained.
"""
from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass, field
from typing import Optional

#: Pipe read chunk size.  Positive ``StreamReader.read(n)`` returns as soon
#: as at least one byte is buffered, so a worker that never writes a newline
#: is still drained promptly.
READ_CHUNK_SIZE = 64 * 1024


class LogStoreError(Exception):
    """Base class for log-store lookup/validation failures."""


class InstanceLogNotFound(LogStoreError):
    """No log stream has ever been registered for ``(job_id, instance_id)``."""


class BadCursor(LogStoreError):
    """A cursor is negative or points beyond the collected stream end."""


@dataclass(frozen=True)
class LogPage:
    """An atomic read snapshot.

    ``content`` is the raw byte slice ``[effective_start, next_cursor)`` of
    the instance stream; all offset fields are absolute byte offsets in that
    instance's logical stream.
    """

    job_id: str
    instance_id: str
    cursor: int
    content: bytes
    next_cursor: int
    base_offset: int
    end_offset: int
    lost_start: Optional[int]
    lost_end: Optional[int]
    ended: bool
    exit_code: Optional[int]
    read_limit: int

    @property
    def lost_bytes(self) -> int:
        if self.lost_start is None or self.lost_end is None:
            return 0
        return self.lost_end - self.lost_start


@dataclass
class _InstanceLog:
    key: tuple[str, str]
    buf: bytearray = field(default_factory=bytearray)
    #: Logical offset of ``buf[0]`` (bytes evicted from the front so far).
    base: int = 0
    #: Total bytes ever appended (== base + len(buf) + fully-evicted tail...
    #: actually base + len(buf) always equals end because eviction only trims
    #: the front and advances base by the same amount).
    end: int = 0
    ended: bool = False
    exit_code: Optional[int] = None


@dataclass
class _Segment:
    """One collected append in global collection order.

    ``remaining`` is the number of its bytes still retained; head segments
    may be trimmed in place when byte-granular eviction only needs part of
    the oldest segment.
    """

    key: tuple[str, str]
    remaining: int


class LogStore:
    """Process-wide shared, cap-bounded, byte-cursor log store."""

    def __init__(
        self,
        total_max_bytes: int,
        read_max_bytes: int = 64 * 1024,
        tail_lines: int = 20,
        tail_window_bytes: int = 64 * 1024,
    ) -> None:
        if total_max_bytes < 1:
            raise ValueError("log_total_max_bytes must be >= 1")
        if read_max_bytes < 1:
            raise ValueError("log_read_max_bytes must be >= 1")
        self._cap = int(total_max_bytes)
        self._read_max = int(read_max_bytes)
        self._tail_lines = max(1, int(tail_lines))
        self._tail_window = max(1, int(tail_window_bytes))
        self._instances: dict[tuple[str, str], _InstanceLog] = {}
        #: Global FIFO of collected segments (oldest first) for cross-instance
        #: earliest-byte eviction.
        self._fifo: deque[_Segment] = deque()
        #: Sum of retained bytes across all instances (== sum(len(buf))).
        self._total = 0
        self._lock = threading.Lock()

    # ------------------------------------------------------------ registration
    def register(self, job_id: str, instance_id: str) -> None:
        """Create the stream record for a freshly started instance."""
        key = (job_id, instance_id)
        with self._lock:
            if key not in self._instances:
                self._instances[key] = _InstanceLog(key=key)

    def has(self, job_id: str, instance_id: str) -> bool:
        with self._lock:
            return (job_id, instance_id) in self._instances

    # ------------------------------------------------------------------ append
    def append(self, job_id: str, instance_id: str, data: bytes | bytearray) -> None:
        """Append collected pipe bytes and evict globally oldest bytes if needed."""
        if not data:
            return
        key = (job_id, instance_id)
        with self._lock:
            inst = self._instances.get(key)
            if inst is None:
                # Defensive: the collector may outlive a register path; create
                # the record instead of dropping diagnostics.
                inst = _InstanceLog(key=key)
                self._instances[key] = inst
            inst.buf.extend(data)
            inst.end += len(data)
            self._fifo.append(_Segment(key=key, remaining=len(data)))
            self._total += len(data)
            self._evict_locked()

    def finish(
        self, job_id: str, instance_id: str, exit_code: Optional[int] = None
    ) -> None:
        """Mark an instance's log complete (pipe drained to EOF)."""
        key = (job_id, instance_id)
        with self._lock:
            inst = self._instances.get(key)
            if inst is not None:
                inst.ended = True
                inst.exit_code = exit_code

    def _evict_locked(self) -> None:
        """Trim the globally earliest bytes until the shared cap holds.

        The global FIFO head is always the oldest surviving segment of its
        owning instance as well (segments of one instance are appended in
        order and every earlier segment was evicted first), so deleting
        ``take`` bytes from the front of that instance's buffer removes
        exactly the FIFO head's surviving prefix.
        """
        while self._total > self._cap and self._fifo:
            seg = self._fifo[0]
            excess = self._total - self._cap
            take = min(excess, seg.remaining)
            inst = self._instances[seg.key]
            if take:
                del inst.buf[:take]
                inst.base += take
            seg.remaining -= take
            self._total -= take
            if seg.remaining == 0:
                self._fifo.popleft()
        # Invariant guard (cheap and useful if this module is ever refactored):
        # retained accounting must agree with the actual buffers.
        # assert self._total == sum(len(i.buf) for i in self._instances.values())

    # -------------------------------------------------------------------- read
    def read(
        self,
        job_id: str,
        instance_id: str,
        cursor: int = 0,
        limit: Optional[int] = None,
    ) -> LogPage:
        """Read one consistent page starting at byte ``cursor``.

        See module docstring for the cursor/lost semantics.  The whole
        snapshot (offsets + copied content) is produced under the lock with
        no await in between, so the three returned quantities cannot come
        from different collection points.
        """
        key = (job_id, instance_id)
        with self._lock:
            inst = self._instances.get(key)
            if inst is None:
                raise InstanceLogNotFound(
                    f"no log stream for job={job_id} instance={instance_id}"
                )
            if isinstance(cursor, bool) or not isinstance(cursor, int):
                raise BadCursor(f"cursor must be an integer byte offset, got {cursor!r}")
            if cursor < 0:
                raise BadCursor(f"cursor must be >= 0, got {cursor}")
            if cursor > inst.end:
                raise BadCursor(
                    f"cursor {cursor} is beyond collected end {inst.end} "
                    f"for job={job_id} instance={instance_id}"
                )

            if limit is None:
                max_len = self._read_max
            else:
                max_len = max(1, min(int(limit), self._read_max))

            # --- single consistent snapshot of the retained window ----------
            base = inst.base
            end = inst.end
            ended = inst.ended
            exit_code = inst.exit_code

            start = cursor if cursor >= base else base
            stop = min(end, start + max_len)
            content = bytes(inst.buf[start - base : stop - base])

            if cursor < base:
                lost_start, lost_end = cursor, base
            else:
                lost_start = lost_end = None

            return LogPage(
                job_id=job_id,
                instance_id=instance_id,
                cursor=cursor,
                content=content,
                next_cursor=stop,
                base_offset=base,
                end_offset=end,
                lost_start=lost_start,
                lost_end=lost_end,
                ended=ended,
                exit_code=exit_code,
                read_limit=max_len,
            )

    # ------------------------------------------------------------- job tail UI
    def tail_lines(
        self, job_id: str, instance_id: str, max_lines: Optional[int] = None
    ) -> list[str]:
        """Return the newest retained log lines for the current instance.

        Byte-based (not ``readline`` based) so a worker that writes a very
        long line without newline cannot stall or explode the response: only
        the last ``tail_window_bytes`` retained bytes are inspected and the
        result is capped at ``max_lines`` non-empty stripped lines, matching
        the historical ``worker_stderr_tail`` shape.
        """
        key = (job_id, instance_id)
        with self._lock:
            inst = self._instances.get(key)
            if inst is None or not inst.buf:
                return []
            raw = bytes(inst.buf)
            truncated_front = len(raw) > self._tail_window
            if truncated_front:
                raw = raw[-self._tail_window :]
        text = raw.decode("utf-8", errors="replace")
        lines = text.split("\n")
        if truncated_front and lines:
            # The first fragment starts in the middle of a line; drop it.
            lines = lines[1:]
        out = [ln.rstrip() for ln in lines]
        out = [ln for ln in out if ln]
        return out[-max(1, max_lines or self._tail_lines) :]

    def summary(self, job_id: str, instance_id: str) -> Optional[dict[str, object]]:
        """Small cursor/retention summary for embedding in job views."""
        key = (job_id, instance_id)
        with self._lock:
            inst = self._instances.get(key)
            if inst is None:
                return None
            return {
                "instance_id": instance_id,
                "cursor_end": inst.end,
                "retained_from": inst.base,
                "retained_bytes": len(inst.buf),
                "ended": inst.ended,
                "exit_code": inst.exit_code,
            }

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "total_max_bytes": self._cap,
                "read_max_bytes": self._read_max,
                "tail_lines": self._tail_lines,
                "total_retained_bytes": self._total,
                "instance_count": len(self._instances),
            }
