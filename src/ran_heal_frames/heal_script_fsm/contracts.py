"""Typed contracts for RAN healing protocol states, events, and validation faults."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class FsmState(str, Enum):
    IDLE = "IDLE"
    ALARM_HEADER = "ALARM_HEADER"
    DIAGNOSTIC_STREAM = "DIAGNOSTIC_STREAM"
    ACTION_STAGING = "ACTION_STAGING"
    ROLLBACK_PLAN = "ROLLBACK_PLAN"
    CLOSED = "CLOSED"


class ProtocolEventKind(str, Enum):
    ALARM_CTX = "alarm_ctx"
    DIAG_METRIC = "diag_metric"
    DIAG_NOTE = "diag_note"
    HEAL_ACTION = "heal_action"
    ROLLBACK_STEP = "rollback_step"
    SESSION_SEAL = "session_seal"
    HEARTBEAT = "heartbeat"


class FsmFaultCode(str, Enum):
    UNKNOWN_EVENT_TYPE = "UNKNOWN_EVENT_TYPE"
    ILLEGAL_STATE_TRANSITION = "ILLEGAL_STATE_TRANSITION"
    MALFORMED_JSON_PAYLOAD = "MALFORMED_JSON_PAYLOAD"
    NESTING_DEPTH_EXCEEDED = "NESTING_DEPTH_EXCEEDED"
    MISSING_REQUIRED_FIELD = "MISSING_REQUIRED_FIELD"
    DUPLICATE_ACTION_SEQ = "DUPLICATE_ACTION_SEQ"
    DANGLING_ROLLBACK_TARGET = "DANGLING_ROLLBACK_TARGET"
    CYCLIC_ACTION_DEPENDENCY = "CYCLIC_ACTION_DEPENDENCY"
    ACTION_COUNT_MISMATCH = "ACTION_COUNT_MISMATCH"
    UNSEALED_ACTION_BLOCK = "UNSEALED_ACTION_BLOCK"


@dataclass(frozen=True)
class ParsedProtocolEvent:
    session_id: str
    topology_version: int
    frame_index: int
    event_id: str | None
    kind: ProtocolEventKind
    payload: dict[str, Any]
    prev_state: FsmState
    next_state: FsmState
    char_start: int
    char_end: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "topology_version": self.topology_version,
            "frame_index": self.frame_index,
            "event_id": self.event_id,
            "kind": self.kind.value,
            "payload": self.payload,
            "prev_state": self.prev_state.value,
            "next_state": self.next_state.value,
            "char_start": self.char_start,
            "char_end": self.char_end,
        }


@dataclass(frozen=True)
class FsmFault:
    code: FsmFaultCode
    state: FsmState
    frame_index: int
    char_offset: int
    raw_excerpt: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code.value,
            "state": self.state.value,
            "frame_index": self.frame_index,
            "char_offset": self.char_offset,
            "raw_excerpt": self.raw_excerpt,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class FsmStepResult:
    event: ParsedProtocolEvent | None
    fault: FsmFault | None
    current_state: FsmState


@dataclass
class StagedActionPlan:
    session_id: str
    topology_version: int
    policy_epoch: int
    frame_index: int
    action_seq: int
    ne_id: str
    command: str
    params: dict[str, Any]
    risk_level: str
    depends_on_seq: tuple[int, ...] = ()
    rollback_command: str | None = None
    rollback_params: dict[str, Any] | None = None
    rollback_ne_id: str | None = None

    def rollback_dict(self) -> dict[str, Any] | None:
        if not self.rollback_command:
            return None
        return {
            "for_action_seq": self.action_seq,
            "ne_id": self.rollback_ne_id or self.ne_id,
            "rollback_command": self.rollback_command,
            "params": self.rollback_params or {},
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "topology_version": self.topology_version,
            "frame_index": self.frame_index,
            "action_seq": self.action_seq,
            "ne_id": self.ne_id,
            "command": self.command,
            "params": self.params,
            "risk_level": self.risk_level,
            "depends_on_seq": list(self.depends_on_seq),
            "rollback": self.rollback_dict(),
        }
