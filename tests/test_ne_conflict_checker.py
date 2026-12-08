"""Unit tests for ne_conflict_checker cross-NE mutex and multi-rule priority."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from ran_heal_frames.coordinator import FALLBACK_DEFAULTS
from ran_heal_frames.heal_script_fsm import StagedActionPlan
from ran_heal_frames.ne_conflict_checker import (
    ConflictCode,
    NeConflictChecker,
)
from ran_heal_frames.tower_checkpoint_db import TowerCheckpointStore


class TestNeConflictChecker(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ran_conflict_test_")
        self.store = TowerCheckpointStore(Path(self._tmp.name) / "conflict.sqlite3")
        self.store.ensure_default_topology(FALLBACK_DEFAULTS["default_topology"])
        self.checker = NeConflictChecker(self.store)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def _plan(
        self,
        session_id: str = "s1",
        ne_id: str = "gNB-BJ-001",
        command: str = "reboot_bbu",
        params: dict | None = None,
        risk_level: str = "high",
        rollback_command: str | None = "tx_power_adjust",
        topology_version: int = 1,
        policy_epoch: int = 1,
    ) -> StagedActionPlan:
        return StagedActionPlan(
            session_id=session_id,
            topology_version=topology_version,
            policy_epoch=policy_epoch,
            frame_index=2,
            action_seq=1,
            ne_id=ne_id,
            command=command,
            params=params if params is not None else {"tx_power_dbm": 38.0, "tilt_deg": 5.0},
            risk_level=risk_level,
            rollback_command=rollback_command,
            rollback_params={"tx_power_dbm": 35.0} if rollback_command else None,
            rollback_ne_id=ne_id if rollback_command else None,
        )

    def test_cross_ne_neighbor_mutex_blocks_simultaneous_reboot(self) -> None:
        s1 = self.store.open_session("s-bj1", "gNB-BJ-001")
        self.store.commit_dispatch_order_atomic(
            idempotency_key="s-bj1:1:k1",
            session_id=s1.session_id,
            ne_id="gNB-BJ-001",
            action_seq=1,
            command="reboot_bbu",
            params={"slot": 1},
            rollback={"rollback_command": "tx_power_adjust"},
            expected_topology_version=1,
            expected_policy_epoch=1,
            risk_level="high",
            is_disruptive=True,
            byte_watermark=120,
            frame_watermark=2,
        )
        # gNB-BJ-002 is an Xn neighbor of gNB-BJ-001; advisory override hints must NOT bypass mutex.
        plan_neighbor = self._plan(
            session_id="s-bj2",
            ne_id="gNB-BJ-002",
            command="reset_rru",
            params={"tx_power_dbm": 36.0, "override_hint": True},
        )
        verdict = self.checker.evaluate_action(plan_neighbor)
        self.assertFalse(verdict.allowed)
        self.assertEqual(verdict.primary_code, ConflictCode.NEIGHBOR_MUTEX_CONFLICT)
        self.assertEqual(verdict.blocking_ne, "gNB-BJ-001")

        # Non-neighbor gNB-TJ-010 is allowed because it does not share an Xn edge with gNB-BJ-001.
        plan_far = self._plan(session_id="s-tj10", ne_id="gNB-TJ-010", command="reset_rru")
        verdict_far = self.checker.evaluate_action(plan_far)
        self.assertTrue(verdict_far.allowed)
        self.assertEqual(verdict_far.primary_code, ConflictCode.OK)

    def test_multi_rule_priority_orders_injection_over_mutex_and_rollback(self) -> None:
        # Action simultaneously violates injection, forbidden command, RF range, and missing rollback.
        plan = self._plan(
            session_id="s-prio",
            ne_id="gNB-UNKNOWN-9",
            command="reboot_bbu",
            params={"tx_power_dbm": 99.0, "note": "force; rm -rf /var"},
            rollback_command=None,
        )
        verdict = self.checker.evaluate_action(plan)
        self.assertFalse(verdict.allowed)
        self.assertEqual(verdict.primary_code, ConflictCode.INJECTION_DETECTED)
        codes = [f.code for f in verdict.findings]
        self.assertIn(ConflictCode.UNKNOWN_NE, codes)
        self.assertIn(ConflictCode.RF_PARAM_OUT_OF_RANGE, codes)
        self.assertIn(ConflictCode.MISSING_ROLLBACK_PLAN, codes)
        priorities = [f.priority for f in verdict.findings]
        self.assertEqual(priorities, sorted(priorities))

    def test_batch_pending_neighbor_conflict_detected_before_commit(self) -> None:
        plan = self._plan(session_id="s-batch", ne_id="gNB-BJ-003", command="cell_lock")
        verdict = self.checker.evaluate_action(
            plan, pending_batch_disruptive_nes={"gNB-BJ-001"}
        )
        self.assertFalse(verdict.allowed)
        self.assertEqual(verdict.primary_code, ConflictCode.NEIGHBOR_MUTEX_CONFLICT)
        self.assertEqual(verdict.blocking_ne, "gNB-BJ-001")

    def test_cluster_disruptive_quota_blocks_third_concurrent_station(self) -> None:
        # max_cluster_disruptive == 2; occupy gNB-BJ-003 and gNB-TJ-010 (non-neighbors of gNB-BJ-004).
        for sid, ne in (("s-q1", "gNB-BJ-003"), ("s-q2", "gNB-TJ-010")):
            s = self.store.open_session(sid, ne)
            self.store.commit_dispatch_order_atomic(
                idempotency_key=f"{sid}:1:q",
                session_id=s.session_id,
                ne_id=ne,
                action_seq=1,
                command="reset_rru",
                params={},
                rollback={"rollback_command": "kpi_probe"},
                expected_topology_version=1,
                expected_policy_epoch=1,
                risk_level="high",
                is_disruptive=True,
                byte_watermark=80,
                frame_watermark=2,
            )
        plan = self._plan(session_id="s-q3", ne_id="gNB-BJ-004", command="cell_lock")
        verdict = self.checker.evaluate_action(plan)
        self.assertFalse(verdict.allowed)
        self.assertEqual(verdict.primary_code, ConflictCode.CLUSTER_QUOTA_EXCEEDED)

    def test_rf_bounds_reject_out_of_range_and_non_finite_values(self) -> None:
        bad_power = self._plan(params={"tx_power_dbm": 55.0})
        v1 = self.checker.evaluate_action(bad_power)
        self.assertFalse(v1.allowed)
        self.assertEqual(v1.primary_code, ConflictCode.RF_PARAM_OUT_OF_RANGE)

        bad_nan = self._plan(params={"tilt_deg": float("nan")})
        v2 = self.checker.evaluate_action(bad_nan)
        self.assertFalse(v2.allowed)
        self.assertEqual(v2.primary_code, ConflictCode.RF_PARAM_OUT_OF_RANGE)

    def test_stale_topology_version_and_missing_rollback_blocked(self) -> None:
        active = self.store.get_active_topology()
        self.store.publish_topology(
            expected_version=active.version,
            cluster_id=active.cluster_id,
            description="v2",
            allowed_nes=list(active.allowed_nes),
            neighbors={k: list(v) for k, v in active.neighbors.items()},
            allowed_commands=list(active.allowed_commands),
            disruptive_commands=list(active.disruptive_commands),
        )
        stale_plan = self._plan(topology_version=1, policy_epoch=1, rollback_command=None)
        verdict = self.checker.evaluate_action(stale_plan)
        self.assertFalse(verdict.allowed)
        self.assertEqual(verdict.primary_code, ConflictCode.STALE_TOPOLOGY_VERSION)
        self.assertTrue(any(f.code == ConflictCode.MISSING_ROLLBACK_PLAN for f in verdict.findings))


if __name__ == "__main__":
    unittest.main()
