"""Compatibility alias package for the sealed batch conclusion subsystem.

The canonical implementation lives in :mod:`ran_heal_frames.batch_settlement`;
this facade re-exports its public surface so callers using the artifact-oriented
module name ``batch_conclusion`` see the same types and service.
"""

from ran_heal_frames.batch_settlement.contracts import (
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
from ran_heal_frames.batch_settlement.service import BatchAdjudicator, BatchSettlementService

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
