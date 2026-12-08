"""Typed contracts for early-emit telemetry and buffered disruptive action commits."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any

from ran_heal_frames.corrupt_script_vault.contracts import VaultRecord
from ran_heal_frames.tower_checkpoint_db.contracts import DispatchOrderRecord


class GateDecisionKind(str, Enum):
    EARLY_EMIT = "EARLY_EMIT"
    BUFFERED_ACTION = "BUFFERED_ACTION"
    ROLLBACK_ATTACHED = "ROLLBACK_ATTACHED"
    COMMITTED_BATCH = "COMMITTED_BATCH"
    QUARANTINED = "QUARANTINED"
    IGNORED = "IGNORED"


@dataclass(frozen=True)
class GateConfig:
    lease_ttl_seconds: float = 300.0
    read_only_commands: tuple[str, ...] = (
        "kpi_probe",
        "vswr_scan",
        "rru_temp_read",
        "log_tail",
    )


@dataclass(frozen=True)
class EarlyEmitEvent:
    session_id: str
    frame_index: int
    event_kind: str
    ne_id: str
    topology_version: int
    payload: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "frame_index": self.frame_index,
            "event_kind": self.event_kind,
            "ne_id": self.ne_id,
            "topology_version": self.topology_version,
            "payload": self.payload,
        }


@dataclass(frozen=True)
class GateStepResult:
    decision: GateDecisionKind
    early_emitted: tuple[EarlyEmitEvent, ...] = ()
    committed_orders: tuple[DispatchOrderRecord, ...] = ()
    quarantined: tuple[VaultRecord, ...] = ()
    buffered_pending_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision": self.decision.value,
            "early_emitted": [item.to_dict() for item in self.early_emitted],
            "committed_orders": [item.to_dict() for item in self.committed_orders],
            "quarantined": [item.to_dict() for item in self.quarantined],
            "buffered_pending_count": self.buffered_pending_count,
        }


@dataclass(frozen=True)
class GateSessionReport:
    session_id: str
    ne_id: str
    locked_topology_version: int
    locked_policy_epoch: int
    early_emitted: tuple[EarlyEmitEvent, ...]
    committed_orders: tuple[DispatchOrderRecord, ...]
    quarantined: tuple[VaultRecord, ...]
    buffered_pending: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "ne_id": self.ne_id,
            "locked_topology_version": self.locked_topology_version,
            "locked_policy_epoch": self.locked_policy_epoch,
            "early_emitted": [item.to_dict() for item in self.early_emitted],
            "committed_orders": [item.to_dict() for item in self.committed_orders],
            "quarantined": [item.to_dict() for item in self.quarantined],
            "buffered_pending": self.buffered_pending,
        }
