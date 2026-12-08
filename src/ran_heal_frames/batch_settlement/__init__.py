"""Public facade for deterministic whole-batch adjudication and batch conclusions."""

from .contracts import (
    DEP_REASON_BLOCKED,
    DEP_REASON_CYCLE,
    DEP_REASON_MISSING,
    BatchConclusion,
    BatchItemDecision,
    BatchItemVerdict,
    BatchSettlement,
    BatchVerdict,
    BatchVerdictKind,
    ItemDisposition,
    build_action_idempotency_key,
    build_batch_id,
    build_conclusion_digest,
    build_item_digest,
)
from .service import BatchAdjudicator, BatchSettlementService

__all__ = [
    "BatchAdjudicator",
    "BatchConclusion",
    "BatchItemDecision",
    "BatchItemVerdict",
    "BatchSettlement",
    "BatchSettlementService",
    "BatchVerdict",
    "BatchVerdictKind",
    "ItemDisposition",
    "DEP_REASON_BLOCKED",
    "DEP_REASON_CYCLE",
    "DEP_REASON_MISSING",
    "build_action_idempotency_key",
    "build_batch_id",
    "build_conclusion_digest",
    "build_item_digest",
]
