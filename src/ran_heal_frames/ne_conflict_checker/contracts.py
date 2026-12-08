"""Contracts for multi-rule RAN conflict resolution and topology whitelist verdicts."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any

from ran_heal_frames.tower_checkpoint_db.contracts import NeMutexLease, TopologyPolicyRecord


class ConflictCode(str, Enum):
    OK = "OK"
    INJECTION_DETECTED = "INJECTION_DETECTED"
    STALE_TOPOLOGY_VERSION = "STALE_TOPOLOGY_VERSION"
    UNKNOWN_NE = "UNKNOWN_NE"
    FORBIDDEN_COMMAND = "FORBIDDEN_COMMAND"
    NEIGHBOR_MUTEX_CONFLICT = "NEIGHBOR_MUTEX_CONFLICT"
    CLUSTER_QUOTA_EXCEEDED = "CLUSTER_QUOTA_EXCEEDED"
    RF_PARAM_OUT_OF_RANGE = "RF_PARAM_OUT_OF_RANGE"
    MISSING_ROLLBACK_PLAN = "MISSING_ROLLBACK_PLAN"


RULE_PRIORITY: dict[ConflictCode, int] = {
    ConflictCode.INJECTION_DETECTED: 10,
    ConflictCode.STALE_TOPOLOGY_VERSION: 20,
    ConflictCode.UNKNOWN_NE: 30,
    ConflictCode.FORBIDDEN_COMMAND: 35,
    ConflictCode.NEIGHBOR_MUTEX_CONFLICT: 40,
    ConflictCode.CLUSTER_QUOTA_EXCEEDED: 50,
    ConflictCode.RF_PARAM_OUT_OF_RANGE: 60,
    ConflictCode.MISSING_ROLLBACK_PLAN: 70,
    ConflictCode.OK: 999,
}


@dataclass(frozen=True)
class ConflictCheckConfig:
    require_rollback_for_disruptive: bool = True
    tx_power_min_dbm: float = 10.0
    tx_power_max_dbm: float = 46.0
    tilt_min_deg: float = 0.0
    tilt_max_deg: float = 15.0
    pci_min: int = 0
    pci_max: int = 1007
    handover_margin_min_db: float = -12.0
    handover_margin_max_db: float = 12.0


@dataclass(frozen=True)
class ConflictFinding:
    code: ConflictCode
    priority: int
    detail: str
    blocking_ne: str | None = None
    blocking_order_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code.value,
            "priority": self.priority,
            "detail": self.detail,
            "blocking_ne": self.blocking_ne,
            "blocking_order_id": self.blocking_order_id,
        }


@dataclass(frozen=True)
class ConflictVerdict:
    allowed: bool
    primary_code: ConflictCode
    topology_version: int
    ne_id: str
    command: str
    is_disruptive: bool
    findings: tuple[ConflictFinding, ...] = ()

    @property
    def blocking_ne(self) -> str | None:
        return self.findings[0].blocking_ne if self.findings else None

    @property
    def detail(self) -> str:
        if self.allowed:
            return "All topology whitelist and cross-NE mutex checks passed"
        return "; ".join(item.detail for item in self.findings)

    def to_dict(self) -> dict[str, Any]:
        return {
            "allowed": self.allowed,
            "primary_code": self.primary_code.value,
            "topology_version": self.topology_version,
            "ne_id": self.ne_id,
            "command": self.command,
            "is_disruptive": self.is_disruptive,
            "findings": [item.to_dict() for item in self.findings],
        }


@dataclass(frozen=True)
class ConflictSnapshot:
    """Immutable topology + lease view shared by every item of one batch adjudication."""

    active_topology: TopologyPolicyRecord
    locked_topology: TopologyPolicyRecord
    leases: tuple[NeMutexLease, ...]
    locked_version_exists: bool = True
