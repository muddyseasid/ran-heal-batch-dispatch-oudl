"""Cross-NE handover mutex, neighbor whitelist, and rule-priority conflict checker."""

from __future__ import annotations

import math
import re
from typing import Any, Iterable

from ran_heal_frames.heal_script_fsm.contracts import StagedActionPlan
from ran_heal_frames.tower_checkpoint_db.contracts import (
    NeMutexLease,
    TopologyPolicyRecord,
    TopologyVersionNotFoundError,
)
from ran_heal_frames.tower_checkpoint_db.service import TowerCheckpointStore

from .contracts import (
    RULE_PRIORITY,
    ConflictCheckConfig,
    ConflictCode,
    ConflictFinding,
    ConflictSnapshot,
    ConflictVerdict,
)

UNSAFE_TOKEN_RE = re.compile(
    r"(?:;|&&|\|\||\$\([^)]*\)|`[^`]*`|\|\s*(?:sh|bash|zsh|python|nc|curl|wget)\b|\.\./|\.\.\\|\x00)",
    re.I,
)


class NeConflictChecker:
    """Evaluates staged RAN actions under strict rule precedence and version binding."""

    def __init__(
        self,
        store: TowerCheckpointStore,
        config: ConflictCheckConfig | None = None,
    ) -> None:
        self._store = store
        self.config = config or ConflictCheckConfig()

    def load_snapshot(
        self, topology_version: int, now_ts: float | None = None
    ) -> ConflictSnapshot:
        """Load one consistent topology + active-lease view for a whole batch."""
        active_topo = self._store.get_active_topology()
        locked_version_exists = True
        try:
            locked_topo = self._store.get_topology(int(topology_version))
        except TopologyVersionNotFoundError:
            locked_version_exists = False
            locked_topo = active_topo
        leases = tuple(self._store.list_active_leases(now_ts=now_ts))
        return ConflictSnapshot(
            active_topology=active_topo,
            locked_topology=locked_topo,
            leases=leases,
            locked_version_exists=locked_version_exists,
        )

    def evaluate_action(
        self,
        plan: StagedActionPlan,
        pending_batch_disruptive_nes: Iterable[str] = (),
        now_ts: float | None = None,
        snapshot: ConflictSnapshot | None = None,
    ) -> ConflictVerdict:
        findings: list[ConflictFinding] = []

        # Priority 1: Injection / unsafe shell metacharacter gate (highest precedence).
        self._check_injection(plan.command, plan.params, "action", findings)
        if plan.rollback_command:
            self._check_injection(
                plan.rollback_command,
                plan.rollback_params or {},
                "rollback",
                findings,
            )

        # Priority 2: Topology policy version & epoch alignment.
        # A batch adjudication shares one snapshot so every item sees the same
        # topology/lease world; single-action calls load a fresh snapshot.
        if snapshot is None:
            snapshot = self.load_snapshot(plan.topology_version, now_ts=now_ts)
        active_topo = snapshot.active_topology
        locked_topo = snapshot.locked_topology

        if not snapshot.locked_version_exists:
            self._add(
                findings,
                ConflictCode.STALE_TOPOLOGY_VERSION,
                f"Locked topology version v{plan.topology_version} no longer exists",
            )

        if (
            plan.topology_version != active_topo.version
            or plan.policy_epoch != active_topo.policy_epoch
        ):
            self._add(
                findings,
                ConflictCode.STALE_TOPOLOGY_VERSION,
                f"Session locked on topology v{plan.topology_version}/e{plan.policy_epoch}, "
                f"but active version is v{active_topo.version}/e{active_topo.policy_epoch}",
            )

        # Evaluate whitelist and neighbor rules strictly against the locked topology snapshot.
        is_disruptive = locked_topo.is_disruptive(plan.command) or plan.risk_level.lower() in (
            "high",
            "critical",
        )

        # Priority 3: NE and command whitelist checks.
        if plan.ne_id not in locked_topo.allowed_nes:
            self._add(
                findings,
                ConflictCode.UNKNOWN_NE,
                f"NE {plan.ne_id!r} is not whitelisted in topology v{locked_topo.version}",
                blocking_ne=plan.ne_id,
            )

        if plan.command not in locked_topo.allowed_commands:
            self._add(
                findings,
                ConflictCode.FORBIDDEN_COMMAND,
                f"Command {plan.command!r} is not allowed in topology v{locked_topo.version}",
            )

        # Priority 4 & 5: Cross-NE neighbor Xn handover mutex & cluster concurrency ceiling.
        if is_disruptive:
            leases = list(snapshot.leases)
            pending_nes = set(pending_batch_disruptive_nes)
            self._check_neighbor_mutex(
                plan, locked_topo, leases, pending_nes, findings
            )
            self._check_cluster_quota(
                plan, locked_topo, leases, pending_nes, findings
            )

        # Priority 6: Radio parameter safety ranges.
        self._check_rf_bounds(plan.params, findings)

        # Priority 7: Mandatory rollback plan for disruptive operations.
        if is_disruptive and self.config.require_rollback_for_disruptive:
            self._check_rollback_completeness(plan, locked_topo, findings)

        findings.sort(key=lambda item: (item.priority, item.code.value))
        if findings:
            return ConflictVerdict(
                allowed=False,
                primary_code=findings[0].code,
                topology_version=locked_topo.version,
                ne_id=plan.ne_id,
                command=plan.command,
                is_disruptive=is_disruptive,
                findings=tuple(findings),
            )

        return ConflictVerdict(
            allowed=True,
            primary_code=ConflictCode.OK,
            topology_version=locked_topo.version,
            ne_id=plan.ne_id,
            command=plan.command,
            is_disruptive=is_disruptive,
            findings=(),
        )

    def _check_injection(
        self,
        command: str,
        params: dict[str, Any],
        scope: str,
        findings: list[ConflictFinding],
    ) -> None:
        if UNSAFE_TOKEN_RE.search(command):
            self._add(
                findings,
                ConflictCode.INJECTION_DETECTED,
                f"Unsafe command syntax in {scope} command: {command!r}",
            )
            return
        stack: list[tuple[str, Any]] = [(scope, params)]
        visited = 0
        while stack and visited < 512:
            path, cur = stack.pop()
            visited += 1
            if isinstance(cur, str):
                if UNSAFE_TOKEN_RE.search(cur):
                    self._add(
                        findings,
                        ConflictCode.INJECTION_DETECTED,
                        f"Command injection signature detected at {path}",
                    )
                    return
            elif isinstance(cur, dict):
                for key, val in cur.items():
                    if UNSAFE_TOKEN_RE.search(str(key)):
                        self._add(
                            findings,
                            ConflictCode.INJECTION_DETECTED,
                            f"Injection token in parameter key at {path}",
                        )
                        return
                    stack.append((f"{path}.{key}", val))
            elif isinstance(cur, (list, tuple)):
                for idx, val in enumerate(cur):
                    stack.append((f"{path}[{idx}]", val))

    def _check_neighbor_mutex(
        self,
        plan: StagedActionPlan,
        topo: TopologyPolicyRecord,
        leases: list[NeMutexLease],
        pending_batch_nes: set[str],
        findings: list[ConflictFinding],
    ) -> None:
        neighbors = set(topo.neighbors_of(plan.ne_id))
        watched = {plan.ne_id} | neighbors

        for lease in leases:
            if lease.session_id == plan.session_id:
                continue
            if lease.ne_id in watched:
                relation = "same NE" if lease.ne_id == plan.ne_id else "Xn neighbor"
                self._add(
                    findings,
                    ConflictCode.NEIGHBOR_MUTEX_CONFLICT,
                    f"Disruptive {plan.command} on {plan.ne_id} blocked by active lease on "
                    f"{relation} {lease.ne_id} (order {lease.order_id})",
                    blocking_ne=lease.ne_id,
                    blocking_order_id=lease.order_id,
                )
                return

        batch_conflicts = sorted(neighbors & pending_batch_nes)
        if batch_conflicts:
            blocker = batch_conflicts[0]
            self._add(
                findings,
                ConflictCode.NEIGHBOR_MUTEX_CONFLICT,
                f"Simultaneous disruptive action on {plan.ne_id} conflicts with pending Xn neighbor {blocker}",
                blocking_ne=blocker,
            )

    def _check_cluster_quota(
        self,
        plan: StagedActionPlan,
        topo: TopologyPolicyRecord,
        leases: list[NeMutexLease],
        pending_batch_nes: set[str],
        findings: list[ConflictFinding],
    ) -> None:
        occupied_nes = {lease.ne_id for lease in leases if lease.session_id != plan.session_id}
        occupied_nes.update(pending_batch_nes)
        if plan.ne_id not in occupied_nes and len(occupied_nes) >= topo.max_cluster_disruptive:
            self._add(
                findings,
                ConflictCode.CLUSTER_QUOTA_EXCEEDED,
                f"Cluster disruptive concurrency limit {topo.max_cluster_disruptive} already occupied "
                f"by {sorted(occupied_nes)}",
            )

    def _check_rf_bounds(
        self, params: dict[str, Any], findings: list[ConflictFinding]
    ) -> None:
        checks = (
            ("tx_power_dbm", self.config.tx_power_min_dbm, self.config.tx_power_max_dbm),
            ("tilt_deg", self.config.tilt_min_deg, self.config.tilt_max_deg),
            ("pci", float(self.config.pci_min), float(self.config.pci_max)),
            (
                "handover_margin_db",
                self.config.handover_margin_min_db,
                self.config.handover_margin_max_db,
            ),
        )
        for field_name, low, high in checks:
            if field_name not in params:
                continue
            raw_val = params[field_name]
            if isinstance(raw_val, bool) or not isinstance(raw_val, (int, float)):
                self._add(
                    findings,
                    ConflictCode.RF_PARAM_OUT_OF_RANGE,
                    f"RF parameter {field_name!r} must be numeric",
                )
                continue
            val = float(raw_val)
            if not math.isfinite(val) or val < low or val > high:
                self._add(
                    findings,
                    ConflictCode.RF_PARAM_OUT_OF_RANGE,
                    f"RF parameter {field_name}={val} out of safe range [{low}, {high}]",
                )

    def _check_rollback_completeness(
        self,
        plan: StagedActionPlan,
        topo: TopologyPolicyRecord,
        findings: list[ConflictFinding],
    ) -> None:
        if not plan.rollback_command:
            self._add(
                findings,
                ConflictCode.MISSING_ROLLBACK_PLAN,
                f"Disruptive action seq={plan.action_seq} ({plan.command}) lacks mandatory rollback_step",
            )
            return
        if plan.rollback_ne_id and plan.rollback_ne_id != plan.ne_id:
            self._add(
                findings,
                ConflictCode.MISSING_ROLLBACK_PLAN,
                f"Rollback target NE {plan.rollback_ne_id!r} mismatches action NE {plan.ne_id!r}",
            )
        if plan.rollback_command not in topo.allowed_commands:
            self._add(
                findings,
                ConflictCode.FORBIDDEN_COMMAND,
                f"Rollback command {plan.rollback_command!r} not in topology v{topo.version} whitelist",
            )

    @staticmethod
    def _add(
        findings: list[ConflictFinding],
        code: ConflictCode,
        detail: str,
        blocking_ne: str | None = None,
        blocking_order_id: str | None = None,
    ) -> None:
        findings.append(
            ConflictFinding(
                code=code,
                priority=RULE_PRIORITY[code],
                detail=detail,
                blocking_ne=blocking_ne,
                blocking_order_id=blocking_order_id,
            )
        )
