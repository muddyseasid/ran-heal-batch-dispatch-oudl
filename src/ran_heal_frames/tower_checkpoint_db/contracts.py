"""Typed contracts for persistent topology versions, sessions, and dispatch orders."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from enum import Enum
from typing import Any


class SessionState(str, Enum):
    OPEN = "OPEN"
    SEALED = "SEALED"
    INVALIDATED = "INVALIDATED"
    ABORTED = "ABORTED"


class OrderStatus(str, Enum):
    COMMITTED = "COMMITTED"
    DEDUPLICATED = "DEDUPLICATED"
    ROLLED_BACK = "ROLLED_BACK"


class CheckpointDbError(Exception):
    """Base persistence error for tower checkpoint storage."""


class OptimisticLockError(CheckpointDbError):
    """Raised when a topology update or rollback fails version CAS verification."""


class TopologyVersionNotFoundError(CheckpointDbError):
    """Raised when a requested topology version does not exist in storage."""


class TopologyDriftError(CheckpointDbError):
    """Raised when a session's locked topology version or epoch is stale."""


class SessionNotFoundError(CheckpointDbError):
    """Raised when a healing session checkpoint record does not exist."""


class MutexLeaseConflictError(CheckpointDbError):
    """Raised when a target NE or its Xn neighbor already holds a disruptive lease."""


@dataclass(frozen=True)
class TopologyPolicyRecord:
    version: int
    policy_epoch: int
    cluster_id: str
    description: str
    allowed_nes: tuple[str, ...]
    neighbors: dict[str, tuple[str, ...]]
    allowed_commands: tuple[str, ...]
    disruptive_commands: tuple[str, ...]
    max_cluster_disruptive: int
    created_at: float
    is_active: bool

    def neighbors_of(self, ne_id: str) -> tuple[str, ...]:
        return self.neighbors.get(ne_id, ())

    def is_disruptive(self, command: str) -> bool:
        return command in self.disruptive_commands

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "policy_epoch": self.policy_epoch,
            "cluster_id": self.cluster_id,
            "description": self.description,
            "allowed_nes": list(self.allowed_nes),
            "neighbors": {k: list(v) for k, v in self.neighbors.items()},
            "allowed_commands": list(self.allowed_commands),
            "disruptive_commands": list(self.disruptive_commands),
            "max_cluster_disruptive": self.max_cluster_disruptive,
            "created_at": self.created_at,
            "is_active": self.is_active,
        }


@dataclass(frozen=True)
class HealSessionCheckpoint:
    session_id: str
    ne_id: str
    locked_topology_version: int
    locked_policy_epoch: int
    state: SessionState
    byte_watermark: int
    frame_watermark: int
    created_at: float
    updated_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "ne_id": self.ne_id,
            "locked_topology_version": self.locked_topology_version,
            "locked_policy_epoch": self.locked_policy_epoch,
            "state": self.state.value,
            "byte_watermark": self.byte_watermark,
            "frame_watermark": self.frame_watermark,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class DispatchOrderRecord:
    order_id: str
    idempotency_key: str
    session_id: str
    ne_id: str
    action_seq: int
    command: str
    params: dict[str, Any]
    rollback: dict[str, Any] | None
    topology_version: int
    risk_level: str
    status: OrderStatus
    created_at: float
    batch_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "idempotency_key": self.idempotency_key,
            "session_id": self.session_id,
            "ne_id": self.ne_id,
            "action_seq": self.action_seq,
            "command": self.command,
            "params": self.params,
            "rollback": self.rollback,
            "topology_version": self.topology_version,
            "risk_level": self.risk_level,
            "status": self.status.value,
            "created_at": self.created_at,
            "batch_id": self.batch_id,
        }


@dataclass(frozen=True)
class NeMutexLease:
    ne_id: str
    session_id: str
    order_id: str
    topology_version: int
    command: str
    acquired_at: float
    expires_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "ne_id": self.ne_id,
            "session_id": self.session_id,
            "order_id": self.order_id,
            "topology_version": self.topology_version,
            "command": self.command,
            "acquired_at": self.acquired_at,
            "expires_at": self.expires_at,
        }


@dataclass(frozen=True)
class QuarantineEntry:
    entry_id: str
    session_id: str
    ne_id: str
    topology_version: int
    fault_code: str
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
            "fault_code": self.fault_code,
            "byte_offset": self.byte_offset,
            "raw_excerpt": self.raw_excerpt,
            "detail": self.detail,
            "created_at": self.created_at,
        }


def decode_json_dict(raw_text: str | None) -> dict[str, Any] | None:
    if not raw_text:
        return None
    loaded = json.loads(raw_text)
    if not isinstance(loaded, dict):
        raise CheckpointDbError("Stored JSON payload must decode to an object")
    return loaded


@dataclass(frozen=True)
class BatchItemVerdictRecord:
    batch_id: str
    action_seq: int
    session_id: str
    ne_id: str
    command: str
    disposition: str
    reason_code: str
    position: int
    item_digest: str
    blocker_seq: int | None = None
    root_reason_code: str | None = None
    blocking_ne: str | None = None
    blocking_order_id: str | None = None
    order_id: str | None = None
    idempotency_key: str | None = None
    quarantine_entry_id: str | None = None
    detail: str = ""
    depends_on_seq: tuple[int, ...] = ()
    created_at: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "action_seq": self.action_seq,
            "session_id": self.session_id,
            "ne_id": self.ne_id,
            "command": self.command,
            "disposition": self.disposition,
            "reason_code": self.reason_code,
            "blocker_seq": self.blocker_seq,
            "root_reason_code": self.root_reason_code,
            "blocking_ne": self.blocking_ne,
            "blocking_order_id": self.blocking_order_id,
            "order_id": self.order_id,
            "idempotency_key": self.idempotency_key,
            "quarantine_entry_id": self.quarantine_entry_id,
            "detail": self.detail,
            "depends_on_seq": list(self.depends_on_seq),
            "item_digest": self.item_digest,
            "position": self.position,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class BatchConclusionRecord:
    batch_id: str
    session_id: str
    ne_id: str
    seal_frame_index: int
    topology_version: int
    policy_epoch: int
    verdict: str
    total_items: int
    dispatched_count: int
    blocked_count: int
    dependency_blocked_count: int
    conclusion_digest: str
    created_at: float
    settled_at: float
    items: tuple[BatchItemVerdictRecord, ...] = ()

    def verify_digest(self) -> bool:
        """Recompute the canonical per-seq verdict digest from persisted items."""
        payload = [
            {
                "action_seq": item.action_seq,
                "disposition": item.disposition,
                "reason_code": item.reason_code,
                "blocker_seq": item.blocker_seq,
                "root_reason_code": item.root_reason_code,
                "blocking_ne": item.blocking_ne,
            }
            for item in sorted(self.items, key=lambda i: i.action_seq)
        ]
        canonical = json.dumps(
            {"session_id": self.session_id, "verdicts": payload},
            sort_keys=True,
            ensure_ascii=False,
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest() == self.conclusion_digest

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "session_id": self.session_id,
            "ne_id": self.ne_id,
            "seal_frame_index": self.seal_frame_index,
            "topology_version": self.topology_version,
            "policy_epoch": self.policy_epoch,
            "verdict": self.verdict,
            "total_items": self.total_items,
            "dispatched_count": self.dispatched_count,
            "blocked_count": self.blocked_count,
            "dependency_blocked_count": self.dependency_blocked_count,
            "conclusion_digest": self.conclusion_digest,
            "digest_verified": self.verify_digest(),
            "created_at": self.created_at,
            "settled_at": self.settled_at,
            "items": [item.to_dict() for item in self.items],
        }
