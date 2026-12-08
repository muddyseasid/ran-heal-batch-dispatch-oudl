"""Protocol state machine enforcing RAN healing segment order and schema integrity."""

from __future__ import annotations

import json
from typing import Any

from ran_heal_frames.sse_frame_lexer.contracts import LexerFaultCode, SseFrame

from .contracts import (
    FsmFault,
    FsmFaultCode,
    FsmState,
    FsmStepResult,
    ParsedProtocolEvent,
    ProtocolEventKind,
)

LEGAL_TRANSITIONS: dict[FsmState, dict[ProtocolEventKind, FsmState]] = {
    FsmState.IDLE: {
        ProtocolEventKind.ALARM_CTX: FsmState.ALARM_HEADER,
        ProtocolEventKind.HEARTBEAT: FsmState.IDLE,
    },
    FsmState.ALARM_HEADER: {
        ProtocolEventKind.DIAG_METRIC: FsmState.DIAGNOSTIC_STREAM,
        ProtocolEventKind.DIAG_NOTE: FsmState.DIAGNOSTIC_STREAM,
        ProtocolEventKind.HEAL_ACTION: FsmState.ACTION_STAGING,
        ProtocolEventKind.SESSION_SEAL: FsmState.CLOSED,
        ProtocolEventKind.HEARTBEAT: FsmState.ALARM_HEADER,
    },
    FsmState.DIAGNOSTIC_STREAM: {
        ProtocolEventKind.DIAG_METRIC: FsmState.DIAGNOSTIC_STREAM,
        ProtocolEventKind.DIAG_NOTE: FsmState.DIAGNOSTIC_STREAM,
        ProtocolEventKind.HEAL_ACTION: FsmState.ACTION_STAGING,
        ProtocolEventKind.SESSION_SEAL: FsmState.CLOSED,
        ProtocolEventKind.HEARTBEAT: FsmState.DIAGNOSTIC_STREAM,
    },
    FsmState.ACTION_STAGING: {
        ProtocolEventKind.DIAG_NOTE: FsmState.ACTION_STAGING,
        ProtocolEventKind.DIAG_METRIC: FsmState.ACTION_STAGING,
        ProtocolEventKind.HEAL_ACTION: FsmState.ACTION_STAGING,
        ProtocolEventKind.ROLLBACK_STEP: FsmState.ROLLBACK_PLAN,
        ProtocolEventKind.SESSION_SEAL: FsmState.CLOSED,
        ProtocolEventKind.HEARTBEAT: FsmState.ACTION_STAGING,
    },
    FsmState.ROLLBACK_PLAN: {
        ProtocolEventKind.ROLLBACK_STEP: FsmState.ROLLBACK_PLAN,
        ProtocolEventKind.HEAL_ACTION: FsmState.ACTION_STAGING,
        ProtocolEventKind.DIAG_NOTE: FsmState.ROLLBACK_PLAN,
        ProtocolEventKind.SESSION_SEAL: FsmState.CLOSED,
        ProtocolEventKind.HEARTBEAT: FsmState.ROLLBACK_PLAN,
    },
    FsmState.CLOSED: {
        ProtocolEventKind.HEARTBEAT: FsmState.CLOSED,
    },
}

VALID_RISK_LEVELS = {"low", "medium", "high", "critical"}
VALID_SEVERITIES = {"info", "minor", "major", "critical"}


class HealScriptFsm:
    """Validates SSE frames against RAN healing protocol state transitions."""

    def __init__(
        self,
        session_id: str,
        topology_version: int,
        max_nesting_depth: int = 12,
    ) -> None:
        self.session_id = session_id
        self.topology_version = int(topology_version)
        self.max_nesting_depth = max(1, int(max_nesting_depth))
        self.state = FsmState.IDLE
        self._staged_seqs: set[int] = set()
        self._action_deps: dict[int, tuple[int, ...]] = {}
        self._rollbacks_seen: set[int] = set()
        self._sealed = False
        self._alarm_ne_id: str | None = None
        self._frames_accepted = 0
        self._faults_rejected = 0

    @property
    def staged_action_count(self) -> int:
        return len(self._staged_seqs)

    @property
    def is_sealed(self) -> bool:
        return self._sealed

    def consume_frame(self, frame: SseFrame) -> FsmStepResult:
        try:
            kind = ProtocolEventKind(frame.event_type)
        except ValueError:
            return self._reject(
                FsmFaultCode.UNKNOWN_EVENT_TYPE,
                frame,
                f"Unsupported SSE event type: {frame.event_type!r}",
            )

        transitions = LEGAL_TRANSITIONS.get(self.state, {})
        if kind not in transitions:
            return self._reject(
                FsmFaultCode.ILLEGAL_STATE_TRANSITION,
                frame,
                f"Event {kind.value!r} is illegal in state {self.state.value}",
            )

        if frame.json_scan.error_code is not None:
            fault_code = (
                FsmFaultCode.NESTING_DEPTH_EXCEEDED
                if frame.json_scan.error_code == LexerFaultCode.NESTING_DEPTH_EXCEEDED
                else FsmFaultCode.MALFORMED_JSON_PAYLOAD
            )
            return self._reject(fault_code, frame, frame.json_scan.error_detail)

        if frame.json_scan.max_depth > self.max_nesting_depth:
            return self._reject(
                FsmFaultCode.NESTING_DEPTH_EXCEEDED,
                frame,
                f"Payload depth {frame.json_scan.max_depth} exceeds max {self.max_nesting_depth}",
            )

        if kind == ProtocolEventKind.HEARTBEAT and not frame.data_text.strip():
            payload: dict[str, Any] = {}
        else:
            payload, parse_err = self._decode_json_object(frame.data_text)
            if parse_err is not None or payload is None:
                return self._reject(
                    FsmFaultCode.MALFORMED_JSON_PAYLOAD,
                    frame,
                    parse_err or "Payload is not a JSON object",
                )

        schema_fault = self._validate_schema(kind, payload, frame)
        if schema_fault is not None:
            self._faults_rejected += 1
            return FsmStepResult(event=None, fault=schema_fault, current_state=self.state)

        prev_state = self.state
        next_state = transitions[kind]
        self._apply_bookkeeping(kind, payload)
        self.state = next_state
        self._frames_accepted += 1

        event = ParsedProtocolEvent(
            session_id=self.session_id,
            topology_version=self.topology_version,
            frame_index=frame.frame_index,
            event_id=frame.event_id,
            kind=kind,
            payload=payload,
            prev_state=prev_state,
            next_state=next_state,
            char_start=frame.char_start,
            char_end=frame.char_end,
        )
        return FsmStepResult(event=event, fault=None, current_state=self.state)

    def finalize_eof(self, char_offset: int) -> FsmFault | None:
        if self._staged_seqs and not self._sealed:
            self._faults_rejected += 1
            return FsmFault(
                code=FsmFaultCode.UNSEALED_ACTION_BLOCK,
                state=self.state,
                frame_index=-1,
                char_offset=char_offset,
                raw_excerpt=f"staged_seqs={sorted(self._staged_seqs)}",
                detail="Stream reached EOF with staged healing actions before session_seal",
            )
        return None

    def summary(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "topology_version": self.topology_version,
            "state": self.state.value,
            "alarm_ne_id": self._alarm_ne_id,
            "staged_actions": sorted(self._staged_seqs),
            "rollbacks_seen": sorted(self._rollbacks_seen),
            "sealed": self._sealed,
            "frames_accepted": self._frames_accepted,
            "faults_rejected": self._faults_rejected,
        }

    def _decode_json_object(self, raw_text: str) -> tuple[dict[str, Any] | None, str | None]:
        if not raw_text.strip():
            return None, "Empty SSE data payload where JSON object is required"
        try:
            parsed = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            return None, f"Invalid JSON payload: {exc.msg} at pos {exc.pos}"
        if not isinstance(parsed, dict):
            return None, f"Expected JSON object payload, got {type(parsed).__name__}"
        return parsed, None

    def _validate_schema(
        self, kind: ProtocolEventKind, payload: dict[str, Any], frame: SseFrame
    ) -> FsmFault | None:
        if kind == ProtocolEventKind.HEARTBEAT:
            return None

        if kind == ProtocolEventKind.ALARM_CTX:
            for key in ("alarm_id", "ne_id", "cell_id", "severity", "summary"):
                if not isinstance(payload.get(key), str) or not payload[key].strip():
                    return self._build_fault(
                        FsmFaultCode.MISSING_REQUIRED_FIELD,
                        frame,
                        f"alarm_ctx requires non-empty string field {key!r}",
                    )
            if payload["severity"].lower() not in VALID_SEVERITIES:
                return self._build_fault(
                    FsmFaultCode.MISSING_REQUIRED_FIELD,
                    frame,
                    f"Unsupported alarm severity: {payload['severity']!r}",
                )
            return None

        if kind == ProtocolEventKind.DIAG_METRIC:
            for key in ("ne_id", "metric", "unit"):
                if not isinstance(payload.get(key), str) or not payload[key].strip():
                    return self._build_fault(
                        FsmFaultCode.MISSING_REQUIRED_FIELD,
                        frame,
                        f"diag_metric requires non-empty string field {key!r}",
                    )
            val = payload.get("value")
            if isinstance(val, bool) or not isinstance(val, (int, float)):
                return self._build_fault(
                    FsmFaultCode.MISSING_REQUIRED_FIELD,
                    frame,
                    "diag_metric requires numeric 'value'",
                )
            return None

        if kind == ProtocolEventKind.DIAG_NOTE:
            for key in ("ne_id", "note"):
                if not isinstance(payload.get(key), str) or not payload[key].strip():
                    return self._build_fault(
                        FsmFaultCode.MISSING_REQUIRED_FIELD,
                        frame,
                        f"diag_note requires non-empty string field {key!r}",
                    )
            return None

        if kind == ProtocolEventKind.HEAL_ACTION:
            seq = payload.get("action_seq")
            if isinstance(seq, bool) or not isinstance(seq, int) or seq <= 0:
                return self._build_fault(
                    FsmFaultCode.MISSING_REQUIRED_FIELD,
                    frame,
                    "heal_action requires positive integer 'action_seq'",
                )
            if seq in self._staged_seqs:
                return self._build_fault(
                    FsmFaultCode.DUPLICATE_ACTION_SEQ,
                    frame,
                    f"Duplicate action_seq {seq} in session {self.session_id}",
                )
            for key in ("ne_id", "command", "risk_level"):
                if not isinstance(payload.get(key), str) or not payload[key].strip():
                    return self._build_fault(
                        FsmFaultCode.MISSING_REQUIRED_FIELD,
                        frame,
                        f"heal_action requires non-empty string field {key!r}",
                    )
            if payload["risk_level"].lower() not in VALID_RISK_LEVELS:
                return self._build_fault(
                    FsmFaultCode.MISSING_REQUIRED_FIELD,
                    frame,
                    f"Unsupported risk_level: {payload['risk_level']!r}",
                )
            if not isinstance(payload.get("params"), dict):
                return self._build_fault(
                    FsmFaultCode.MISSING_REQUIRED_FIELD,
                    frame,
                    "heal_action requires object 'params'",
                )
            deps_raw = payload.get("depends_on_seq", [])
            if not isinstance(deps_raw, list) or any(
                isinstance(d, bool) or not isinstance(d, int) for d in deps_raw
            ):
                return self._build_fault(
                    FsmFaultCode.MISSING_REQUIRED_FIELD,
                    frame,
                    "depends_on_seq must be a list of integers",
                )
            if seq in deps_raw or self._creates_cycle(seq, tuple(deps_raw)):
                return self._build_fault(
                    FsmFaultCode.CYCLIC_ACTION_DEPENDENCY,
                    frame,
                    f"Cyclic or self-referential action dependency on action_seq={seq}",
                )
            return None

        if kind == ProtocolEventKind.ROLLBACK_STEP:
            target_seq = payload.get("for_action_seq")
            if isinstance(target_seq, bool) or not isinstance(target_seq, int):
                return self._build_fault(
                    FsmFaultCode.MISSING_REQUIRED_FIELD,
                    frame,
                    "rollback_step requires integer 'for_action_seq'",
                )
            if target_seq not in self._staged_seqs:
                return self._build_fault(
                    FsmFaultCode.DANGLING_ROLLBACK_TARGET,
                    frame,
                    f"rollback_step references unknown action_seq={target_seq}",
                )
            for key in ("ne_id", "rollback_command"):
                if not isinstance(payload.get(key), str) or not payload[key].strip():
                    return self._build_fault(
                        FsmFaultCode.MISSING_REQUIRED_FIELD,
                        frame,
                        f"rollback_step requires non-empty string field {key!r}",
                    )
            if not isinstance(payload.get("params"), dict):
                return self._build_fault(
                    FsmFaultCode.MISSING_REQUIRED_FIELD,
                    frame,
                    "rollback_step requires object 'params'",
                )
            return None

        if kind == ProtocolEventKind.SESSION_SEAL:
            total = payload.get("total_actions")
            if isinstance(total, bool) or not isinstance(total, int) or total < 0:
                return self._build_fault(
                    FsmFaultCode.MISSING_REQUIRED_FIELD,
                    frame,
                    "session_seal requires non-negative integer 'total_actions'",
                )
            if total != len(self._staged_seqs):
                return self._build_fault(
                    FsmFaultCode.ACTION_COUNT_MISMATCH,
                    frame,
                    f"session_seal total_actions={total} does not match staged={len(self._staged_seqs)}",
                )
            return None

        return None

    def _apply_bookkeeping(self, kind: ProtocolEventKind, payload: dict[str, Any]) -> None:
        if kind == ProtocolEventKind.ALARM_CTX:
            self._alarm_ne_id = str(payload["ne_id"])
        elif kind == ProtocolEventKind.HEAL_ACTION:
            seq = int(payload["action_seq"])
            self._staged_seqs.add(seq)
            deps = tuple(int(d) for d in payload.get("depends_on_seq", []))
            self._action_deps[seq] = deps
        elif kind == ProtocolEventKind.ROLLBACK_STEP:
            self._rollbacks_seen.add(int(payload["for_action_seq"]))
        elif kind == ProtocolEventKind.SESSION_SEAL:
            self._sealed = True

    def _creates_cycle(self, new_seq: int, deps: tuple[int, ...]) -> bool:
        graph = dict(self._action_deps)
        graph[new_seq] = deps
        visited: set[int] = set()
        stack = list(deps)
        while stack:
            cur = stack.pop()
            if cur == new_seq:
                return True
            if cur in visited:
                continue
            visited.add(cur)
            stack.extend(graph.get(cur, ()))
        return False

    def _reject(self, code: FsmFaultCode, frame: SseFrame, detail: str) -> FsmStepResult:
        self._faults_rejected += 1
        return FsmStepResult(
            event=None,
            fault=self._build_fault(code, frame, detail),
            current_state=self.state,
        )

    def _build_fault(self, code: FsmFaultCode, frame: SseFrame, detail: str) -> FsmFault:
        return FsmFault(
            code=code,
            state=self.state,
            frame_index=frame.frame_index,
            char_offset=frame.char_start,
            raw_excerpt=frame.data_text[:180],
            detail=detail,
        )
