"""Dispatch arbitration: read-only early-emit vs buffered disruptive atomic commit."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any

from ran_heal_frames.batch_settlement.contracts import BatchConclusion
from ran_heal_frames.batch_settlement.service import (
    BatchAdjudicator,
    BatchSettlementService,
)
from ran_heal_frames.corrupt_script_vault.contracts import VaultFaultCode, VaultRecord
from ran_heal_frames.corrupt_script_vault.service import CorruptScriptVault
from ran_heal_frames.heal_script_fsm.contracts import (
    ParsedProtocolEvent,
    ProtocolEventKind,
    StagedActionPlan,
)
from ran_heal_frames.ne_conflict_checker.contracts import ConflictCode
from ran_heal_frames.ne_conflict_checker.service import NeConflictChecker
from ran_heal_frames.tower_checkpoint_db.contracts import (
    DispatchOrderRecord,
    MutexLeaseConflictError,
    SessionState,
    TopologyDriftError,
)
from ran_heal_frames.tower_checkpoint_db.service import TowerCheckpointStore

from .contracts import (
    EarlyEmitEvent,
    GateConfig,
    GateDecisionKind,
    GateSessionReport,
    GateStepResult,
)


@dataclass
class _SessionGateBuffer:
    session_id: str
    ne_id: str
    locked_topology_version: int
    locked_policy_epoch: int
    buffered_actions: dict[int, StagedActionPlan] = field(default_factory=dict)
    early_emitted: list[EarlyEmitEvent] = field(default_factory=list)
    committed_orders: list[DispatchOrderRecord] = field(default_factory=list)
    quarantined: list[VaultRecord] = field(default_factory=list)
    batch_conclusions: list[BatchConclusion] = field(default_factory=list)
    invalidated: bool = False


class DispatchGatePolicy:
    """Arbitrates incremental telemetry emission against atomic high-risk action commits."""

    def __init__(
        self,
        store: TowerCheckpointStore,
        conflict_checker: NeConflictChecker,
        vault: CorruptScriptVault,
        config: GateConfig | None = None,
        batch_settler: BatchSettlementService | None = None,
    ) -> None:
        self._store = store
        self._checker = conflict_checker
        self._vault = vault
        self.config = config or GateConfig()
        self._batch_settler = batch_settler or BatchSettlementService(
            store=store,
            conflict_checker=conflict_checker,
            vault=vault,
            lease_ttl_seconds=self.config.lease_ttl_seconds,
        )
        self._sessions: dict[str, _SessionGateBuffer] = {}

    @property
    def batch_settler(self) -> BatchSettlementService:
        """Expose the deterministic batch adjudicator/settlement engine."""
        return self._batch_settler

    @property
    def batch_adjudicator(self) -> BatchAdjudicator:
        """Convenience access to the order-independent whole-batch adjudicator."""
        return self._batch_settler.adjudicator

    def adjudicate_session_batch(
        self,
        session_id: str,
        *,
        seal_frame_index: int = 0,
        now_ts: float | None = None,
    ) -> BatchConclusion:
        """Adjudicate the currently buffered package of a registered session."""
        buf = self._require_session(session_id)
        return self._batch_settler.adjudicator.adjudicate(
            session_id=buf.session_id,
            ne_id=buf.ne_id,
            topology_version=buf.locked_topology_version,
            policy_epoch=buf.locked_policy_epoch,
            plans=list(buf.buffered_actions.values()),
            seal_frame_index=seal_frame_index,
            now_ts=now_ts,
        )

    def register_session(
        self,
        session_id: str,
        ne_id: str,
        locked_topology_version: int,
        locked_policy_epoch: int,
    ) -> None:
        self._sessions[session_id] = _SessionGateBuffer(
            session_id=session_id,
            ne_id=ne_id,
            locked_topology_version=int(locked_topology_version),
            locked_policy_epoch=int(locked_policy_epoch),
        )

    def process_event(
        self,
        event: ParsedProtocolEvent,
        byte_watermark: int,
    ) -> GateStepResult:
        buf = self._require_session(event.session_id)

        if event.kind == ProtocolEventKind.HEARTBEAT:
            return GateStepResult(
                decision=GateDecisionKind.IGNORED,
                buffered_pending_count=len(buf.buffered_actions),
            )

        # Propagate topology version upgrades/rollbacks immediately before accepting actions.
        if not self._store.is_session_topology_current(event.session_id):
            purged = self._purge_stale_buffered(buf, byte_watermark)
            if event.kind in (
                ProtocolEventKind.HEAL_ACTION,
                ProtocolEventKind.ROLLBACK_STEP,
                ProtocolEventKind.SESSION_SEAL,
            ):
                rec = self._vault.quarantine(
                    session_id=buf.session_id,
                    ne_id=str(event.payload.get("ne_id", buf.ne_id)),
                    topology_version=buf.locked_topology_version,
                    fault_code=VaultFaultCode.STALE_TOPOLOGY_VERSION,
                    byte_offset=byte_watermark,
                    raw_excerpt=json.dumps(event.payload, ensure_ascii=False),
                    detail=f"Rejected {event.kind.value} due to topology policy version drift",
                )
                buf.quarantined.append(rec)
                purged.append(rec)
                return GateStepResult(
                    decision=GateDecisionKind.QUARANTINED,
                    quarantined=tuple(purged),
                    buffered_pending_count=0,
                )

        if event.kind in (
            ProtocolEventKind.ALARM_CTX,
            ProtocolEventKind.DIAG_METRIC,
            ProtocolEventKind.DIAG_NOTE,
        ):
            emitted = EarlyEmitEvent(
                session_id=buf.session_id,
                frame_index=event.frame_index,
                event_kind=event.kind.value,
                ne_id=str(event.payload.get("ne_id", buf.ne_id)),
                topology_version=buf.locked_topology_version,
                payload=dict(event.payload),
            )
            buf.early_emitted.append(emitted)
            self._store.advance_watermark(
                buf.session_id,
                byte_watermark=byte_watermark,
                frame_watermark=event.frame_index + 1,
            )
            return GateStepResult(
                decision=GateDecisionKind.EARLY_EMIT,
                early_emitted=(emitted,),
                buffered_pending_count=len(buf.buffered_actions),
            )

        if event.kind == ProtocolEventKind.HEAL_ACTION:
            return self._handle_heal_action(buf, event, byte_watermark)

        if event.kind == ProtocolEventKind.ROLLBACK_STEP:
            return self._handle_rollback_step(buf, event, byte_watermark)

        if event.kind == ProtocolEventKind.SESSION_SEAL:
            return self._handle_session_seal(buf, event, byte_watermark)

        return GateStepResult(
            decision=GateDecisionKind.IGNORED,
            buffered_pending_count=len(buf.buffered_actions),
        )

    def invalidate_session_on_topology_change(
        self, session_id: str, byte_watermark: int = 0
    ) -> list[VaultRecord]:
        buf = self._sessions.get(session_id)
        if buf is None:
            return []
        return self._purge_stale_buffered(buf, byte_watermark)

    def flush_uncommitted_eof(
        self, session_id: str, byte_watermark: int
    ) -> list[VaultRecord]:
        buf = self._sessions.get(session_id)
        if buf is None or not buf.buffered_actions:
            return []
        quarantined: list[VaultRecord] = []
        for seq in sorted(buf.buffered_actions):
            plan = buf.buffered_actions[seq]
            rec = self._vault.quarantine(
                session_id=buf.session_id,
                ne_id=plan.ne_id,
                topology_version=buf.locked_topology_version,
                fault_code=VaultFaultCode.TRUNCATED_EOF,
                byte_offset=byte_watermark,
                raw_excerpt=json.dumps(plan.to_dict(), ensure_ascii=False),
                detail=f"Discarded unsealed buffered action seq={seq} ({plan.command}) at EOF",
            )
            buf.quarantined.append(rec)
            quarantined.append(rec)
        buf.buffered_actions.clear()
        return quarantined

    def report_session(self, session_id: str) -> GateSessionReport:
        buf = self._require_session(session_id)
        return GateSessionReport(
            session_id=buf.session_id,
            ne_id=buf.ne_id,
            locked_topology_version=buf.locked_topology_version,
            locked_policy_epoch=buf.locked_policy_epoch,
            early_emitted=tuple(buf.early_emitted),
            committed_orders=tuple(buf.committed_orders),
            quarantined=tuple(buf.quarantined),
            buffered_pending=len(buf.buffered_actions),
            batch_conclusions=tuple(buf.batch_conclusions),
        )

    def _handle_heal_action(
        self,
        buf: _SessionGateBuffer,
        event: ParsedProtocolEvent,
        byte_watermark: int,
    ) -> GateStepResult:
        payload = event.payload
        plan = StagedActionPlan(
            session_id=buf.session_id,
            topology_version=buf.locked_topology_version,
            policy_epoch=buf.locked_policy_epoch,
            frame_index=event.frame_index,
            action_seq=int(payload["action_seq"]),
            ne_id=str(payload["ne_id"]),
            command=str(payload["command"]),
            params=dict(payload.get("params", {})),
            risk_level=str(payload["risk_level"]).lower(),
            depends_on_seq=tuple(int(d) for d in payload.get("depends_on_seq", [])),
        )

        # Injection pre-check immediately quarantines poisoned actions before buffering.
        finding = self._vault.inspect_for_injection(plan.command, plan.params)
        if finding is not None:
            rec = self._vault.quarantine(
                session_id=buf.session_id,
                ne_id=plan.ne_id,
                topology_version=buf.locked_topology_version,
                fault_code=VaultFaultCode.COMMAND_INJECTION,
                byte_offset=byte_watermark,
                raw_excerpt=json.dumps(payload, ensure_ascii=False),
                detail=f"Blocked injection {finding.signature} at {finding.field_path}",
            )
            buf.quarantined.append(rec)
            return GateStepResult(
                decision=GateDecisionKind.QUARANTINED,
                quarantined=(rec,),
                buffered_pending_count=len(buf.buffered_actions),
            )

        is_safe_readonly = (
            plan.command in self.config.read_only_commands and plan.risk_level == "low"
        )
        if is_safe_readonly:
            verdict = self._checker.evaluate_action(plan)
            if not verdict.allowed:
                rec = self._quarantine_verdict(buf, plan, verdict.primary_code, verdict.detail, byte_watermark)
                return GateStepResult(
                    decision=GateDecisionKind.QUARANTINED,
                    quarantined=(rec,),
                    buffered_pending_count=len(buf.buffered_actions),
                )
            emitted = EarlyEmitEvent(
                session_id=buf.session_id,
                frame_index=event.frame_index,
                event_kind="readonly_action",
                ne_id=plan.ne_id,
                topology_version=buf.locked_topology_version,
                payload=plan.to_dict(),
            )
            buf.early_emitted.append(emitted)
            order, qrec = self._commit_single_plan(buf, plan, is_disruptive=False, byte_watermark=byte_watermark)
            if qrec is not None:
                return GateStepResult(
                    decision=GateDecisionKind.QUARANTINED,
                    early_emitted=(emitted,),
                    quarantined=(qrec,),
                    buffered_pending_count=len(buf.buffered_actions),
                )
            return GateStepResult(
                decision=GateDecisionKind.EARLY_EMIT,
                early_emitted=(emitted,),
                committed_orders=(order,) if order else (),
                buffered_pending_count=len(buf.buffered_actions),
            )

        # High-risk / state-mutating actions MUST be buffered until rollback + session_seal.
        buf.buffered_actions[plan.action_seq] = plan
        return GateStepResult(
            decision=GateDecisionKind.BUFFERED_ACTION,
            buffered_pending_count=len(buf.buffered_actions),
        )

    def _handle_rollback_step(
        self,
        buf: _SessionGateBuffer,
        event: ParsedProtocolEvent,
        byte_watermark: int,
    ) -> GateStepResult:
        payload = event.payload
        target_seq = int(payload["for_action_seq"])
        plan = buf.buffered_actions.get(target_seq)
        if plan is None:
            rec = self._vault.quarantine(
                session_id=buf.session_id,
                ne_id=str(payload.get("ne_id", buf.ne_id)),
                topology_version=buf.locked_topology_version,
                fault_code=VaultFaultCode.ILLEGAL_FSM_TRANSITION,
                byte_offset=byte_watermark,
                raw_excerpt=json.dumps(payload, ensure_ascii=False),
                detail=f"No buffered action seq={target_seq} available to attach rollback",
            )
            buf.quarantined.append(rec)
            return GateStepResult(
                decision=GateDecisionKind.QUARANTINED,
                quarantined=(rec,),
                buffered_pending_count=len(buf.buffered_actions),
            )
        plan.rollback_command = str(payload["rollback_command"])
        plan.rollback_params = dict(payload.get("params", {}))
        plan.rollback_ne_id = str(payload["ne_id"])
        return GateStepResult(
            decision=GateDecisionKind.ROLLBACK_ATTACHED,
            buffered_pending_count=len(buf.buffered_actions),
        )

    def _handle_session_seal(
        self,
        buf: _SessionGateBuffer,
        event: ParsedProtocolEvent,
        byte_watermark: int,
    ) -> GateStepResult:
        # The complete staged package is adjudicated as one deterministic batch:
        # canonical seq ordering + dependency closure make the per-order outcome
        # independent of frame arrival order, dependency placement, or chunking.
        plans = list(buf.buffered_actions.values())
        settlement = self._batch_settler.settle(
            session_id=buf.session_id,
            ne_id=buf.ne_id,
            locked_topology_version=buf.locked_topology_version,
            locked_policy_epoch=buf.locked_policy_epoch,
            plans=plans,
            seal_frame_index=event.frame_index,
            byte_watermark=byte_watermark,
        )
        conclusion = settlement.conclusion

        buf.buffered_actions.clear()
        buf.committed_orders.extend(settlement.committed_orders)
        buf.quarantined.extend(settlement.quarantined)
        buf.batch_conclusions.append(conclusion)

        if self._store.is_session_topology_current(buf.session_id):
            self._store.advance_watermark(
                buf.session_id,
                byte_watermark=byte_watermark,
                frame_watermark=event.frame_index + 1,
                state=SessionState.SEALED,
            )
        decision = (
            GateDecisionKind.COMMITTED_BATCH
            if settlement.committed_orders or not settlement.quarantined
            else GateDecisionKind.QUARANTINED
        )
        return GateStepResult(
            decision=decision,
            committed_orders=settlement.committed_orders,
            quarantined=settlement.quarantined,
            buffered_pending_count=0,
            batch_conclusion=conclusion,
        )

    def _commit_single_plan(
        self,
        buf: _SessionGateBuffer,
        plan: StagedActionPlan,
        is_disruptive: bool,
        byte_watermark: int,
    ) -> tuple[DispatchOrderRecord | None, VaultRecord | None]:
        idem_key = self.build_idempotency_key(plan)
        try:
            order, _deduped = self._store.commit_dispatch_order_atomic(
                idempotency_key=idem_key,
                session_id=buf.session_id,
                ne_id=plan.ne_id,
                action_seq=plan.action_seq,
                command=plan.command,
                params=plan.params,
                rollback=plan.rollback_dict(),
                expected_topology_version=buf.locked_topology_version,
                expected_policy_epoch=buf.locked_policy_epoch,
                risk_level=plan.risk_level,
                is_disruptive=is_disruptive,
                byte_watermark=byte_watermark,
                frame_watermark=plan.frame_index + 1,
                lease_ttl_seconds=self.config.lease_ttl_seconds,
            )
            buf.committed_orders.append(order)
            return order, None
        except TopologyDriftError as exc:
            rec = self._vault.quarantine(
                session_id=buf.session_id,
                ne_id=plan.ne_id,
                topology_version=buf.locked_topology_version,
                fault_code=VaultFaultCode.STALE_TOPOLOGY_VERSION,
                byte_offset=byte_watermark,
                raw_excerpt=json.dumps(plan.to_dict(), ensure_ascii=False),
                detail=str(exc),
            )
            buf.quarantined.append(rec)
            return None, rec
        except MutexLeaseConflictError as exc:
            rec = self._vault.quarantine(
                session_id=buf.session_id,
                ne_id=plan.ne_id,
                topology_version=buf.locked_topology_version,
                fault_code=VaultFaultCode.CONFLICT_BLOCKED,
                byte_offset=byte_watermark,
                raw_excerpt=json.dumps(plan.to_dict(), ensure_ascii=False),
                detail=str(exc),
            )
            buf.quarantined.append(rec)
            return None, rec

    def _purge_stale_buffered(
        self, buf: _SessionGateBuffer, byte_watermark: int
    ) -> list[VaultRecord]:
        buf.invalidated = True
        purged: list[VaultRecord] = []
        for seq in sorted(buf.buffered_actions):
            plan = buf.buffered_actions[seq]
            rec = self._vault.quarantine(
                session_id=buf.session_id,
                ne_id=plan.ne_id,
                topology_version=buf.locked_topology_version,
                fault_code=VaultFaultCode.STALE_TOPOLOGY_VERSION,
                byte_offset=byte_watermark,
                raw_excerpt=json.dumps(plan.to_dict(), ensure_ascii=False),
                detail=f"Purged uncommitted action seq={seq} ({plan.command}) after topology change",
            )
            buf.quarantined.append(rec)
            purged.append(rec)
        buf.buffered_actions.clear()
        return purged

    def _quarantine_verdict(
        self,
        buf: _SessionGateBuffer,
        plan: StagedActionPlan,
        code: ConflictCode,
        detail: str,
        byte_watermark: int,
    ) -> VaultRecord:
        if code == ConflictCode.INJECTION_DETECTED:
            vault_code = VaultFaultCode.COMMAND_INJECTION
        elif code == ConflictCode.STALE_TOPOLOGY_VERSION:
            vault_code = VaultFaultCode.STALE_TOPOLOGY_VERSION
        else:
            vault_code = VaultFaultCode.CONFLICT_BLOCKED
        rec = self._vault.quarantine(
            session_id=buf.session_id,
            ne_id=plan.ne_id,
            topology_version=buf.locked_topology_version,
            fault_code=vault_code,
            byte_offset=byte_watermark,
            raw_excerpt=json.dumps(plan.to_dict(), ensure_ascii=False),
            detail=f"{code.value}: {detail}",
        )
        buf.quarantined.append(rec)
        return rec

    @staticmethod
    def build_idempotency_key(plan: StagedActionPlan) -> str:
        canonical = json.dumps(
            {
                "ne_id": plan.ne_id,
                "command": plan.command,
                "params": plan.params,
                "rollback": plan.rollback_dict(),
                "topology_version": plan.topology_version,
            },
            sort_keys=True,
            ensure_ascii=False,
        )
        digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
        return f"{plan.session_id}:{plan.action_seq}:{digest}"

    def _require_session(self, session_id: str) -> _SessionGateBuffer:
        buf = self._sessions.get(session_id)
        if buf is None:
            raise KeyError(f"Dispatch gate session {session_id} is not registered")
        return buf
