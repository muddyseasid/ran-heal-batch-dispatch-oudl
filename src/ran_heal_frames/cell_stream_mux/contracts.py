"""Contracts for concurrent RAN session multiplexing and bounded buffer limits."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class CellStreamStatus(str, Enum):
    ACTIVE = "ACTIVE"
    STALE_TOPOLOGY = "STALE_TOPOLOGY"
    EVICTED = "EVICTED"
    CLOSED = "CLOSED"


class MuxError(Exception):
    """Base error for cell stream multiplexer."""


class SessionAlreadyOpenError(MuxError):
    """Raised when opening a session_id that is already registered."""


class SessionNotRegisteredError(MuxError):
    """Raised when accessing an unregistered stream session."""


class BufferQuotaExceededError(MuxError):
    """Raised when per-session or global buffered bytes exceed configured limits."""

    def __init__(self, message: str, session_id: str, buffered_bytes: int, limit_bytes: int) -> None:
        super().__init__(message)
        self.session_id = session_id
        self.buffered_bytes = buffered_bytes
        self.limit_bytes = limit_bytes


@dataclass(frozen=True)
class MuxConfig:
    max_session_buffer_bytes: int = 65536
    max_total_buffer_bytes: int = 1048576
    compact_threshold_bytes: int = 4096


@dataclass(frozen=True)
class MuxSessionInfo:
    session_id: str
    ne_id: str
    locked_topology_version: int
    locked_policy_epoch: int
    status: CellStreamStatus
    buffered_bytes: int
    total_ingested_bytes: int
    total_drained_bytes: int
    chunks_received: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "ne_id": self.ne_id,
            "locked_topology_version": self.locked_topology_version,
            "locked_policy_epoch": self.locked_policy_epoch,
            "status": self.status.value,
            "buffered_bytes": self.buffered_bytes,
            "total_ingested_bytes": self.total_ingested_bytes,
            "total_drained_bytes": self.total_drained_bytes,
            "chunks_received": self.chunks_received,
        }


@dataclass(frozen=True)
class MuxIngestReceipt:
    session_id: str
    ne_id: str
    accepted_bytes: int
    buffered_bytes: int
    total_ingested_bytes: int
    topology_stale: bool
    locked_topology_version: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "ne_id": self.ne_id,
            "accepted_bytes": self.accepted_bytes,
            "buffered_bytes": self.buffered_bytes,
            "total_ingested_bytes": self.total_ingested_bytes,
            "topology_stale": self.topology_stale,
            "locked_topology_version": self.locked_topology_version,
        }


@dataclass(frozen=True)
class MuxSnapshot:
    active_sessions: int
    total_buffered_bytes: int
    max_total_buffer_bytes: int
    stale_sessions: int
    evicted_sessions: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_sessions": self.active_sessions,
            "total_buffered_bytes": self.total_buffered_bytes,
            "max_total_buffer_bytes": self.max_total_buffer_bytes,
            "stale_sessions": self.stale_sessions,
            "evicted_sessions": self.evicted_sessions,
        }
