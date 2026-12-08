"""Typed contracts for whole-batch adjudication, per-order verdicts, and batch conclusions."""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import Any, Iterable

from ran_heal_frames.heal_script_fsm.contracts import StagedActionPlan


class ItemDisposition(str, Enum):
    """Final destination of a single action inside a sealed batch."""

    DISPATCHED = "DISPATCHED"
    BLOCKED = "BLOCKED"
    DEPENDENCY_BLOCKED = "DEPENDENCY_BLOCKED"
    DEPENDENCY_MISSING = "DEPENDENCY_MISSING"
    DEPENDENCY_CYCLE = "DEPENDENCY_CYCLE"


class BatchVerdictKind(str, Enum):
    """System-adjudicated conclusion for one sealed batch boundary."""

    EMPTY = "EMPTY"
    FULLY_DISPATCHED = "FULLY_DISPATCHED"
    PARTIALLY_DISPATCHED = "PARTIALLY_DISPATCHED"
    REJECTED = "REJECTED"


# Synthetic reason codes for dependency-graph suppression (not ConflictCode values).
DEP_REASON_BLOCKED = "DEPENDENCY_BLOCKED"
DEP_REASON_MISSING = "DEPENDENCY_MISSING"
DEP_REASON_CYCLE = "CYCLIC_ACTION_DEPENDENCY"

_NON_DISPATCHED = {
    ItemDisposition.BLOCKED,
    ItemDisposition.DEPENDENCY_BLOCKED,
    ItemDisposition.DEPENDENCY_MISSING,
    ItemDisposition.DEPENDENCY_CYCLE,
}
_DEPENDENCY_DISPOSITIONS = {
    ItemDisposition.DEPENDENCY_BLOCKED,
    ItemDisposition.DEPENDENCY_MISSING,
    ItemDisposition.DEPENDENCY_CYCLE,
}


def canonical_action_content(plan: StagedActionPlan) -> dict[str, Any]:
    """Order-independent canonical content used by idempotency and batch digests."""
    return {
        "ne_id": plan.ne_id,
        "command": plan.command,
        "params": plan.params,
        "rollback": plan.rollback_dict(),
        "topology_version": plan.topology_version,
    }


def build_action_idempotency_key(plan: StagedActionPlan) -> str:
    """Stable idempotency key: ``<session>:<seq>:<sha256(canonical)[:16]>`."""
    canonical = json.dumps(
        canonical_action_content(plan),
        sort_keys=True,
        ensure_ascii=False,
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
    return f"{plan.session_id}:{plan.action_seq}:{digest}"


def build_item_digest(plan: StagedActionPlan) -> str:
    canonical = json.dumps(
        {
            "session_id": plan.session_id,
            "action_seq": plan.action_seq,
            "depends_on_seq": list(plan.depends_on_seq),
            **canonical_action_content(plan),
        },
        sort_keys=True,
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]


def build_batch_id(session_id: str, plans: Iterable[StagedActionPlan], topology_version: int) -> str:
    """Content-derived batch id: identical logical package gets the same boundary id."""
    items = [
        {
            "action_seq": int(plan.action_seq),
            "frame_index": int(plan.frame_index),
            "depends_on_seq": [int(d) for d in plan.depends_on_seq],
            **canonical_action_content(plan),
        }
        for plan in sorted(plans, key=lambda p: (p.action_seq, p.frame_index))
    ]
    canonical = json.dumps(
        {"session_id": session_id, "topology_version": int(topology_version), "items": items},
        sort_keys=True,
        ensure_ascii=False,
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
    return f"BATCH-{int(topology_version)}-{digest}"


def build_conclusion_digest(session_id: str, items: Iterable["BatchItemVerdict"]) -> str:
    """Digest over the canonical per-seq disposition map (order/quarantine ids excluded)."""
    payload = [
        {
            "action_seq": item.action_seq,
            "disposition": item.disposition.value,
            "reason_code": item.reason_code,
            "blocker_seq": item.blocker_seq,
            "root_reason_code": item.root_reason_code,
            "blocking_ne": item.blocking_ne,
        }
        for item in sorted(items, key=lambda i: i.action_seq)
    ]
    canonical = json.dumps(
        {"session_id": session_id, "verdicts": payload},
        sort_keys=True,
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class BatchItemVerdict:
    """Per-order destination inside a batch conclusion — independently checkable."""

    action_seq: int
    frame_index: int
    ne_id: str
    command: str
    risk_level: str
    depends_on_seq: tuple[int, ...]
    disposition: ItemDisposition
    reason_code: str
    detail: str
    item_digest: str
    position: int = 0
    blocker_seq: int | None = None
    root_reason_code: str | None = None
    blocking_ne: str | None = None
    blocking_order_id: str | None = None
    order_id: str | None = None
    idempotency_key: str | None = None
    quarantine_entry_id: str | None = None
    created_at: float = 0.0

    def with_outcome(self, **changes: Any) -> "BatchItemVerdict":
        return replace(self, **changes)

    def to_dict(self) -> dict[str, Any]:
        return {
            "action_seq": self.action_seq,
            "frame_index": self.frame_index,
            "ne_id": self.ne_id,
            "command": self.command,
            "risk_level": self.risk_level,
            "depends_on_seq": list(self.depends_on_seq),
            "disposition": self.disposition.value,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "blocker_seq": self.blocker_seq,
            "root_reason_code": self.root_reason_code,
            "blocking_ne": self.blocking_ne,
            "blocking_order_id": self.blocking_order_id,
            "order_id": self.order_id,
            "idempotency_key": self.idempotency_key,
            "quarantine_entry_id": self.quarantine_entry_id,
            "item_digest": self.item_digest,
            "position": self.position,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class BatchConclusion:
    """The system-adjudicated conclusion for one seal boundary."""

    batch_id: str
    session_id: str
    ne_id: str
    seal_frame_index: int
    topology_version: int
    policy_epoch: int
    verdict: BatchVerdictKind
    items: tuple[BatchItemVerdict, ...]
    conclusion_digest: str
    created_at: float = field(default_factory=time.time)

    @property
    def total_items(self) -> int:
        return len(self.items)

    @property
    def dispatched_count(self) -> int:
        return sum(1 for item in self.items if item.disposition == ItemDisposition.DISPATCHED)

    @property
    def blocked_count(self) -> int:
        return sum(1 for item in self.items if item.disposition == ItemDisposition.BLOCKED)

    @property
    def dependency_blocked_count(self) -> int:
        return sum(1 for item in self.items if item.disposition in _DEPENDENCY_DISPOSITIONS)

    def item_for(self, action_seq: int) -> BatchItemVerdict | None:
        for item in self.items:
            if item.action_seq == action_seq:
                return item
        return None

    def verify_digest(self) -> bool:
        return build_conclusion_digest(self.session_id, self.items) == self.conclusion_digest

    def with_items(self, items: tuple[BatchItemVerdict, ...]) -> "BatchConclusion":
        ordered = tuple(sorted(items, key=lambda i: i.position))
        counts = {
            "dispatched": sum(1 for i in ordered if i.disposition == ItemDisposition.DISPATCHED),
            "non_dispatched": sum(1 for i in ordered if i.disposition in _NON_DISPATCHED),
        }
        if not ordered:
            verdict = BatchVerdictKind.EMPTY
        elif counts["dispatched"] == len(ordered):
            verdict = BatchVerdictKind.FULLY_DISPATCHED
        elif counts["dispatched"] > 0:
            verdict = BatchVerdictKind.PARTIALLY_DISPATCHED
        else:
            verdict = BatchVerdictKind.REJECTED
        return BatchConclusion(
            batch_id=self.batch_id,
            session_id=self.session_id,
            ne_id=self.ne_id,
            seal_frame_index=self.seal_frame_index,
            topology_version=self.topology_version,
            policy_epoch=self.policy_epoch,
            verdict=verdict,
            items=ordered,
            conclusion_digest=build_conclusion_digest(self.session_id, ordered),
            created_at=self.created_at,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "session_id": self.session_id,
            "ne_id": self.ne_id,
            "seal_frame_index": self.seal_frame_index,
            "topology_version": self.topology_version,
            "policy_epoch": self.policy_epoch,
            "verdict": self.verdict.value,
            "total_items": self.total_items,
            "dispatched_count": self.dispatched_count,
            "blocked_count": self.blocked_count,
            "dependency_blocked_count": self.dependency_blocked_count,
            "conclusion_digest": self.conclusion_digest,
            "digest_verified": self.verify_digest(),
            "created_at": self.created_at,
            "items": [item.to_dict() for item in self.items],
        }


@dataclass(frozen=True)
class BatchSettlement:
    """Result of persisting one concluded batch: conclusion plus ledger outcomes."""

    conclusion: BatchConclusion
    committed_orders: tuple[Any, ...] = ()
    quarantined: tuple[Any, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "conclusion": self.conclusion.to_dict(),
            "committed_orders": [order.to_dict() for order in self.committed_orders],
            "quarantined": [record.to_dict() for record in self.quarantined],
        }


# Readable aliases for callers that name the artifact after the verdict itself.
BatchVerdict = BatchConclusion
BatchItemDecision = BatchItemVerdict
