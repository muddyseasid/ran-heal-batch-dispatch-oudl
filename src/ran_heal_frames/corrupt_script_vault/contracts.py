"""Contracts for quarantining corrupt RAN frames, command injection, and resync."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class VaultFaultCode(str, Enum):
    UTF8_CORRUPT = "UTF8_CORRUPT"
    TRUNCATED_EOF = "TRUNCATED_EOF"
    FRAME_OVERFLOW = "FRAME_OVERFLOW"
    MALFORMED_JSON = "MALFORMED_JSON"
    NESTING_OVERFLOW = "NESTING_OVERFLOW"
    ILLEGAL_FSM_TRANSITION = "ILLEGAL_FSM_TRANSITION"
    COMMAND_INJECTION = "COMMAND_INJECTION"
    CONFLICT_BLOCKED = "CONFLICT_BLOCKED"
    STALE_TOPOLOGY_VERSION = "STALE_TOPOLOGY_VERSION"
    BACKPRESSURE_DROP = "BACKPRESSURE_DROP"
    DEPENDENCY_BLOCKED = "DEPENDENCY_BLOCKED"


@dataclass(frozen=True)
class InjectionFinding:
    field_path: str
    signature: str
    matched_value: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "field_path": self.field_path,
            "signature": self.signature,
            "matched_value": self.matched_value,
        }


@dataclass(frozen=True)
class ResyncResult:
    found: bool
    resume_offset: int
    skipped_bytes: int
    marker_prefix: str
    skipped_excerpt: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "found": self.found,
            "resume_offset": self.resume_offset,
            "skipped_bytes": self.skipped_bytes,
            "marker_prefix": self.marker_prefix,
            "skipped_excerpt": self.skipped_excerpt,
        }


@dataclass(frozen=True)
class VaultRecord:
    entry_id: str
    session_id: str
    ne_id: str
    topology_version: int
    fault_code: VaultFaultCode
    byte_offset: int
    raw_excerpt: str
    detail: str
    created_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "entry_id": self.entry_id,
            "session_id": self.session_id,
            "ne_id": self.ne_id,
            "topology_version": self.topology_version,
            "fault_code": self.fault_code.value,
            "byte_offset": self.byte_offset,
            "raw_excerpt": self.raw_excerpt,
            "detail": self.detail,
            "created_at": self.created_at,
        }
