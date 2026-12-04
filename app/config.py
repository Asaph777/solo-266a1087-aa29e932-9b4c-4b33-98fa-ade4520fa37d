"""Runtime configuration loaded from environment variables.

All knobs have sensible defaults so the service runs with zero configuration;
CI overrides them through the environment (see docker-compose.yml).
"""
from __future__ import annotations

import os
from dataclasses import dataclass


def _float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return float(raw)


def _int(name: str, default: int, minimum: int = 1) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    value = int(raw)
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


def parse_port_range(spec: str) -> list[int]:
    """Parse ``19000-19003`` or ``19000,19002,19005`` into a port list."""
    ports: list[int] = []
    for part in spec.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo_s, hi_s = part.split("-", 1)
            lo, hi = int(lo_s), int(hi_s)
            if lo > hi:
                raise ValueError(f"invalid port range part: {part!r}")
            ports.extend(range(lo, hi + 1))
        else:
            ports.append(int(part))
    if not ports:
        raise ValueError("no ports configured")
    if any(p < 1 or p > 65535 for p in ports):
        raise ValueError("ports must be in 1..65535")
    if len(set(ports)) != len(ports):
        raise ValueError("duplicate ports in range specification")
    return ports


@dataclass(frozen=True)
class Settings:
    bind_host: str
    ports: tuple[int, ...]
    poll_interval: float
    health_timeout: float
    startup_timeout: float
    release_timeout: float
    sigterm_grace: float
    # Shared byte budget for ALL worker instance logs (FIFO eviction of the
    # earliest collected bytes once the total exceeds it).
    log_total_max_bytes: int = 256 * 1024
    # Maximum raw bytes returned by one cursor read (CI may pass a smaller limit).
    log_read_max_bytes: int = 64 * 1024
    # Number of newest non-empty lines embedded in GET /jobs/{id}.
    log_tail_lines: int = 20
    # Bounded wait for the log collector to drain the pipe after process exit
    # during release; a timeout never cancels the collector.
    log_drain_timeout: float = 2.0

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            # 127.0.0.1 keeps everything on the loopback interface as required;
            # set BIND_HOST=0.0.0.0 only when published ports must be reachable
            # from outside the container (see docker-compose.hostports.yml).
            bind_host=os.getenv("BIND_HOST", "127.0.0.1"),
            ports=tuple(parse_port_range(os.getenv("PORT_RANGE", "19000-19003"))),
            poll_interval=_float("POLL_INTERVAL", 0.1),
            health_timeout=_float("HEALTH_TIMEOUT", 1.0),
            startup_timeout=_float("STARTUP_TIMEOUT", 30.0),
            release_timeout=_float("RELEASE_TIMEOUT", 10.0),
            sigterm_grace=_float("RELEASE_SIGTERM_GRACE", 1.5),
            log_total_max_bytes=_int("LOG_TOTAL_MAX_BYTES", 256 * 1024),
            log_read_max_bytes=_int("LOG_READ_MAX_BYTES", 64 * 1024),
            log_tail_lines=_int("LOG_TAIL_LINES", 20),
            log_drain_timeout=_float("LOG_DRAIN_TIMEOUT", 2.0),
        )


settings = Settings.from_env()
