"""Deterministic whole-batch adjudication and ledger settlement.

The adjudicator is a pure function of the complete staged package: item order,
arrival sequence, and byte chunking never affect per-order destinations.  The
settlement service persists the batch conclusion *before* any order row is
written, then commits every DISPATCHED item through the WAL ledger with the
batch id attached, and isolates every withheld item in the vault.
"""

from __future__ import annotations

import json
import time
from typing import Sequence

from ran_heal_frames.corrupt_script_vault.contracts import VaultFaultCode, VaultRecord
from ran_heal_frames.corrupt_script_vault.service import CorruptScriptVault
from ran_heal_frames.heal_script_fsm.contracts import StagedActionPlan
from ran_heal_frames.ne_conflict_checker.contracts import ConflictCode
from ran_heal_frames.ne_conflict_checker.service import NeConflictChecker
from ran_heal_frames.tower_checkpoint_db.contracts import (
    BatchConclusionRecord,
    BatchItemVerdictRecord,
    DispatchOrderRecord,
    MutexLeaseConflictError,
    TopologyDriftError,
)
from ran_heal_frames.tower_checkpoint_db.service import TowerCheckpointStore

from .contracts import (
    DEP_REASON_BLOCKED,
    DEP_REASON_CYCLE,
    DEP_REASON_MISSING,
    BatchConclusion,
    BatchItemVerdict,
    BatchSettlement,
    BatchVerdictKind,
    ItemDisposition,
    build_batch_id,
    build_conclusion_digest,
    build_item_digest,
    build_action_idempotency_key,
)

# ConflictCode -> vault fault code for items that fail their own rule evaluation.
_CONFLICT_TO_VAULT: dict[ConflictCode, VaultFaultCode] = {
    ConflictCode.INJECTION_DETECTED: VaultFaultCode.COMMAND_INJECTION,
    ConflictCode.STALE_TOPOLOGY_VERSION: VaultFaultCode.STALE_TOPOLOGY_VERSION,
}


class BatchAdjudicator:
    """Canonical, order-independent batch verdict with dependency closure."""

    def __init__(self, conflict_checker: NeConflictChecker) -> None:
        self._checker = conflict_checker

    def adjudicate(
        self,
        *,
        session_id: str,
        ne_id: str,
        topology_version: int,
        policy_epoch: int,
        plans: Sequence[StagedActionPlan],
        seal_frame_index: int = 0,
        now_ts: float | None = None,
    ) -> BatchConclusion:
        plan_list = list(plans)
        by_seq: dict[int, StagedActionPlan] = {int(p.action_seq): p for p in plan_list}
        ordered = sorted(plan_list, key=lambda p: (int(p.action_seq), int(p.frame_index)))

        snapshot = (
            self._checker.load_snapshot(int(topology_version), now_ts=now_ts)
            if plan_list
            else None
        )
        cyclic_seqs = self._detect_cyclic(by_seq)
        decided: dict[int, BatchItemVerdict] = {}
        occupied_disruptive_nes: set[str] = set()

        # Worklist fix-point: a dependent whose prerequisite carries a higher
        # action_seq ("依赖后置") is decided only after that prerequisite.
        progress = True
        guard = 0
        max_passes = len(ordered) + 2
        while len(decided) < len(ordered) and progress and guard < max_passes:
            progress = False
            guard += 1
            for position, plan in enumerate(ordered):
                seq = int(plan.action_seq)
                if seq in decided:
                    continue
                deps = tuple(dict.fromkeys(int(d) for d in plan.depends_on_seq))

                missing = [d for d in deps if d not in by_seq]
                if missing:
                    decided[seq] = self._dependency_verdict(
                        plan=plan,
                        position=position,
                        disposition=ItemDisposition.DEPENDENCY_MISSING,
                        reason=DEP_REASON_MISSING,
                        detail=(
                            f"Action seq={seq} depends on action_seq={missing[0]} "
                            "which is not present in the sealed batch"
                        ),
                        blocker_seq=missing[0],
                    )
                    progress = True
                    continue

                if seq in cyclic_seqs:
                    decided[seq] = self._dependency_verdict(
                        plan=plan,
                        position=position,
                        disposition=ItemDisposition.DEPENDENCY_CYCLE,
                        reason=DEP_REASON_CYCLE,
                        detail=f"Action seq={seq} participates in a cyclic dependency graph",
                        blocker_seq=None,
                    )
                    progress = True
                    continue

                pending_deps = [d for d in deps if d not in decided]
                if pending_deps:
                    continue

                failed_deps = [
                    d for d in deps
                    if decided[d].disposition != ItemDisposition.DISPATCHED
                ]
                if failed_deps:
                    blocker_seq = min(failed_deps)
                    blocker = decided[blocker_seq]
                    decided[seq] = self._dependency_verdict(
                        plan=plan,
                        position=position,
                        disposition=ItemDisposition.DEPENDENCY_BLOCKED,
                        reason=DEP_REASON_BLOCKED,
                        detail=(
                            f"Action seq={seq} ({plan.command}) withheld because prerequisite "
                            f"seq={blocker_seq} ended as {blocker.disposition.value} "
                            f"({blocker.reason_code}); dependent reset must not issue standalone"
                        ),
                        blocker_seq=blocker_seq,
                        root_reason=blocker.root_reason_code or blocker.reason_code,
                        blocking_ne=blocker.blocking_ne,
                        blocking_order_id=blocker.blocking_order_id,
                    )
                    progress = True
                    continue

                verdict = self._checker.evaluate_action(
                    plan,
                    pending_batch_disruptive_nes=tuple(sorted(occupied_disruptive_nes)),
                    now_ts=now_ts,
                    snapshot=snapshot,
                )
                if verdict.allowed:
                    decided[seq] = BatchItemVerdict(
                        action_seq=seq,
                        frame_index=int(plan.frame_index),
                        ne_id=plan.ne_id,
                        command=plan.command,
                        risk_level=plan.risk_level,
                        depends_on_seq=deps,
                        disposition=ItemDisposition.DISPATCHED,
                        reason_code=ConflictCode.OK.value,
                        detail=verdict.detail,
                        item_digest=build_item_digest(plan),
                        position=position,
                        idempotency_key=build_action_idempotency_key(plan),
                        created_at=time.time(),
                    )
                    if verdict.is_disruptive:
                        occupied_disruptive_nes.add(plan.ne_id)
                else:
                    primary = verdict.findings[0] if verdict.findings else None
                    decided[seq] = BatchItemVerdict(
                        action_seq=seq,
                        frame_index=int(plan.frame_index),
                        ne_id=plan.ne_id,
                        command=plan.command,
                        risk_level=plan.risk_level,
                        depends_on_seq=deps,
                        disposition=ItemDisposition.BLOCKED,
                        reason_code=verdict.primary_code.value,
                        detail=verdict.detail,
                        item_digest=build_item_digest(plan),
                        position=position,
                        blocking_ne=verdict.blocking_ne,
                        blocking_order_id=(
                            primary.blocking_order_id if primary is not None else None
                        ),
                        created_at=time.time(),
                    )
                progress = True

        # Defensive fallback: any un-decided node is withheld rather than silently dispatched.
        items: list[BatchItemVerdict] = []
        for position, plan in enumerate(ordered):
            seq = int(plan.action_seq)
            item = decided.get(seq)
            if item is None:
                item = self._dependency_verdict(
                    plan=plan,
                    position=position,
                    disposition=ItemDisposition.DEPENDENCY_BLOCKED,
                    reason=DEP_REASON_BLOCKED,
                    detail=f"Action seq={seq} could not be resolved in the batch dependency graph",
                )
            items.append(item)

        items_tuple = tuple(items)
        batch_id = build_batch_id(session_id, plan_list, topology_version)
        digest = build_conclusion_digest(session_id, items_tuple)
        return BatchConclusion(
            batch_id=batch_id,
            session_id=session_id,
            ne_id=ne_id,
            seal_frame_index=int(seal_frame_index),
            topology_version=int(topology_version),
            policy_epoch=int(policy_epoch),
            verdict=self._aggregate(items_tuple),
            items=items_tuple,
            conclusion_digest=digest,
        )

    @staticmethod
    def _aggregate(items: tuple[BatchItemVerdict, ...]) -> BatchVerdictKind:
        if not items:
            return BatchVerdictKind.EMPTY
        dispatched = sum(1 for i in items if i.disposition == ItemDisposition.DISPATCHED)
        if dispatched == len(items):
            return BatchVerdictKind.FULLY_DISPATCHED
        if dispatched > 0:
            return BatchVerdictKind.PARTIALLY_DISPATCHED
        return BatchVerdictKind.REJECTED

    @staticmethod
    def _dependency_verdict(
        *,
        plan: StagedActionPlan,
        position: int,
        disposition: ItemDisposition,
        reason: str,
        detail: str,
        blocker_seq: int | None,
        root_reason: str | None = None,
        blocking_ne: str | None = None,
        blocking_order_id: str | None = None,
    ) -> BatchItemVerdict:
        return BatchItemVerdict(
            action_seq=int(plan.action_seq),
            frame_index=int(plan.frame_index),
            ne_id=plan.ne_id,
            command=plan.command,
            risk_level=plan.risk_level,
            depends_on_seq=tuple(dict.fromkeys(int(d) for d in plan.depends_on_seq)),
            disposition=disposition,
            reason_code=reason,
            detail=detail,
            item_digest=build_item_digest(plan),
            position=position,
            blocker_seq=blocker_seq,
            root_reason_code=root_reason or reason,
            blocking_ne=blocking_ne,
            blocking_order_id=blocking_order_id,
            created_at=time.time(),
        )

    @staticmethod
    def _detect_cyclic(by_seq: dict[int, StagedActionPlan]) -> set[int]:
        """Return seqs that lie on a directed dependency cycle."""
        on_cycle: set[int] = set()
        for seq in by_seq:
            seen: set[int] = set()
            stack = [seq]
            while stack:
                cur = stack.pop()
                for dep in (int(d) for d in by_seq[cur].depends_on_seq):
                    if dep == seq:
                        on_cycle.add(seq)
                    if dep in seen or dep not in by_seq:
                        continue
                    seen.add(dep)
                    stack.append(dep)
        return on_cycle


class BatchSettlementService:
    """Runs adjudication and makes the conclusion + orders + quarantine durable."""

    def __init__(
        self,
        store: TowerCheckpointStore,
        conflict_checker: NeConflictChecker,
        vault: CorruptScriptVault,
        lease_ttl_seconds: float = 300.0,
    ) -> None:
        self._store = store
        self._vault = vault
        self._lease_ttl_seconds = float(lease_ttl_seconds)
        self.adjudicator = BatchAdjudicator(conflict_checker)

    @property
    def adjudicator_view(self) -> BatchAdjudicator:
        return self.adjudicator

    def settle(
        self,
        *,
        session_id: str,
        ne_id: str,
        locked_topology_version: int,
        locked_policy_epoch: int,
        plans: Sequence[StagedActionPlan],
        seal_frame_index: int,
        byte_watermark: int,
    ) -> BatchSettlement:
        plan_by_seq = {int(p.action_seq): p for p in plans}
        conclusion = self.adjudicator.adjudicate(
            session_id=session_id,
            ne_id=ne_id,
            topology_version=locked_topology_version,
            policy_epoch=locked_policy_epoch,
            plans=plans,
            seal_frame_index=seal_frame_index,
        )

        # The batch conclusion is durable BEFORE any execution order is written:
        # no order can ever land without its batch boundary conclusion.
        self._store.save_batch_conclusion(self._to_record(conclusion))

        committed_orders: list[DispatchOrderRecord] = []
        quarantined: list[VaultRecord] = []
        final_items: list[BatchItemVerdict] = []

        for item in conclusion.items:
            plan = plan_by_seq[item.action_seq]
            if item.disposition == ItemDisposition.DISPATCHED:
                order, qrec = self._commit_item(
                    item=item,
                    plan=plan,
                    batch_id=conclusion.batch_id,
                    session_id=session_id,
                    locked_topology_version=locked_topology_version,
                    locked_policy_epoch=locked_policy_epoch,
                    byte_watermark=byte_watermark,
                )
                if order is not None:
                    committed_orders.append(order)
                    final_items.append(
                        item.with_outcome(
                            order_id=order.order_id,
                            idempotency_key=order.idempotency_key,
                        )
                    )
                else:
                    assert qrec is not None
                    quarantined.append(qrec)
                    final_items.append(
                        item.with_outcome(
                            disposition=ItemDisposition.BLOCKED,
                            reason_code=qrec.fault_code.value,
                            detail=qrec.detail,
                            quarantine_entry_id=qrec.entry_id,
                        )
                    )
            else:
                qrec = self._quarantine_withheld(item=item, plan=plan, byte_watermark=byte_watermark)
                quarantined.append(qrec)
                final_items.append(item.with_outcome(quarantine_entry_id=qrec.entry_id))

        final_conclusion = conclusion.with_items(tuple(final_items))
        self._store.save_batch_conclusion(self._to_record(final_conclusion))
        return BatchSettlement(
            conclusion=final_conclusion,
            committed_orders=tuple(committed_orders),
            quarantined=tuple(quarantined),
        )

    def _commit_item(
        self,
        *,
        item: BatchItemVerdict,
        plan: StagedActionPlan,
        batch_id: str,
        session_id: str,
        locked_topology_version: int,
        locked_policy_epoch: int,
        byte_watermark: int,
    ) -> tuple[DispatchOrderRecord | None, VaultRecord | None]:
        idem_key = item.idempotency_key or build_action_idempotency_key(plan)
        try:
            order, _deduped = self._store.commit_dispatch_order_atomic(
                idempotency_key=idem_key,
                session_id=session_id,
                ne_id=plan.ne_id,
                action_seq=plan.action_seq,
                command=plan.command,
                params=plan.params,
                rollback=plan.rollback_dict(),
                expected_topology_version=locked_topology_version,
                expected_policy_epoch=locked_policy_epoch,
                risk_level=plan.risk_level,
                is_disruptive=plan.risk_level.lower() in ("high", "critical"),
                byte_watermark=byte_watermark,
                frame_watermark=plan.frame_index + 1,
                lease_ttl_seconds=self._lease_ttl_seconds,
                batch_id=batch_id,
            )
            return order, None
        except TopologyDriftError as exc:
            rec = self._vault.quarantine(
                session_id=session_id,
                ne_id=plan.ne_id,
                topology_version=locked_topology_version,
                fault_code=VaultFaultCode.STALE_TOPOLOGY_VERSION,
                byte_offset=byte_watermark,
                raw_excerpt=json.dumps(plan.to_dict(), ensure_ascii=False),
                detail=str(exc),
            )
            return None, rec
        except MutexLeaseConflictError as exc:
            rec = self._vault.quarantine(
                session_id=session_id,
                ne_id=plan.ne_id,
                topology_version=locked_topology_version,
                fault_code=VaultFaultCode.CONFLICT_BLOCKED,
                byte_offset=byte_watermark,
                raw_excerpt=json.dumps(plan.to_dict(), ensure_ascii=False),
                detail=str(exc),
            )
            return None, rec

    def _quarantine_withheld(
        self,
        *,
        item: BatchItemVerdict,
        plan: StagedActionPlan,
        byte_watermark: int,
    ) -> VaultRecord:
        if item.disposition in (
            ItemDisposition.DEPENDENCY_BLOCKED,
            ItemDisposition.DEPENDENCY_MISSING,
            ItemDisposition.DEPENDENCY_CYCLE,
        ):
            fault_code = VaultFaultCode.DEPENDENCY_BLOCKED
            detail = item.detail
        else:
            try:
                code = ConflictCode(item.reason_code)
            except ValueError:
                code = ConflictCode.OK
            fault_code = _CONFLICT_TO_VAULT.get(code, VaultFaultCode.CONFLICT_BLOCKED)
            detail = f"{item.reason_code}: {item.detail}"
        return self._vault.quarantine(
            session_id=plan.session_id,
            ne_id=plan.ne_id,
            topology_version=plan.topology_version,
            fault_code=fault_code,
            byte_offset=byte_watermark,
            raw_excerpt=json.dumps(plan.to_dict(), ensure_ascii=False),
            detail=detail,
        )

    @staticmethod
    def _to_record(conclusion: BatchConclusion) -> BatchConclusionRecord:
        items = tuple(
            BatchItemVerdictRecord(
                batch_id=conclusion.batch_id,
                action_seq=item.action_seq,
                session_id=conclusion.session_id,
                ne_id=item.ne_id,
                command=item.command,
                disposition=item.disposition.value,
                reason_code=item.reason_code,
                blocker_seq=item.blocker_seq,
                root_reason_code=item.root_reason_code,
                blocking_ne=item.blocking_ne,
                blocking_order_id=item.blocking_order_id,
                order_id=item.order_id,
                idempotency_key=item.idempotency_key,
                quarantine_entry_id=item.quarantine_entry_id,
                item_digest=item.item_digest,
                position=item.position,
                detail=item.detail,
                depends_on_seq=tuple(item.depends_on_seq),
                created_at=item.created_at,
            )
            for item in conclusion.items
        )
        return BatchConclusionRecord(
            batch_id=conclusion.batch_id,
            session_id=conclusion.session_id,
            ne_id=conclusion.ne_id,
            seal_frame_index=conclusion.seal_frame_index,
            topology_version=conclusion.topology_version,
            policy_epoch=conclusion.policy_epoch,
            verdict=conclusion.verdict.value,
            total_items=conclusion.total_items,
            dispatched_count=conclusion.dispatched_count,
            blocked_count=conclusion.blocked_count,
            dependency_blocked_count=conclusion.dependency_blocked_count,
            conclusion_digest=conclusion.conclusion_digest,
            created_at=conclusion.created_at,
            settled_at=time.time(),
            items=items,
        )
