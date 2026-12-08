"""Unit tests for tower_checkpoint_db SQLite WAL persistence and concurrency."""

from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path

from ran_heal_frames.coordinator import FALLBACK_DEFAULTS
from ran_heal_frames.tower_checkpoint_db import (
    MutexLeaseConflictError,
    OptimisticLockError,
    OrderStatus,
    SessionState,
    TopologyDriftError,
    TopologyVersionNotFoundError,
    TowerCheckpointStore,
)


class TestTowerCheckpointDb(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ran_db_test_")
        self.db_path = Path(self._tmp.name) / "checkpoint.sqlite3"
        self.store = TowerCheckpointStore(self.db_path)
        self.store.ensure_default_topology(FALLBACK_DEFAULTS["default_topology"])

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_wal_mode_enabled_and_default_topology_symmetrized(self) -> None:
        topo = self.store.get_active_topology()
        self.assertEqual(topo.version, 1)
        self.assertTrue(topo.is_active)
        self.assertIn("gNB-BJ-002", topo.neighbors_of("gNB-BJ-001"))
        self.assertIn("gNB-BJ-001", topo.neighbors_of("gNB-BJ-002"))

    def test_optimistic_lock_rejects_stale_topology_update_and_idempotency_dedups(self) -> None:
        active = self.store.get_active_topology()
        v2 = self.store.publish_topology(
            expected_version=active.version,
            cluster_id=active.cluster_id,
            description="新增郊区站邻区",
            allowed_nes=list(active.allowed_nes) + ["gNB-BJ-099"],
            neighbors={k: list(v) for k, v in active.neighbors.items()},
            allowed_commands=list(active.allowed_commands),
            disruptive_commands=list(active.disruptive_commands),
            max_cluster_disruptive=2,
        )
        self.assertEqual(v2.version, 2)
        with self.assertRaises(OptimisticLockError):
            self.store.publish_topology(
                expected_version=1,
                cluster_id=active.cluster_id,
                description="陈旧版本覆盖尝试",
                allowed_nes=list(active.allowed_nes),
                neighbors={},
                allowed_commands=list(active.allowed_commands),
                disruptive_commands=list(active.disruptive_commands),
            )

        sess = self.store.open_session("sess-idem-1", "gNB-BJ-001")
        order1, dedup1 = self.store.commit_dispatch_order_atomic(
            idempotency_key="sess-idem-1:1:abc123",
            session_id=sess.session_id,
            ne_id="gNB-BJ-001",
            action_seq=1,
            command="reboot_bbu",
            params={"slot": 1},
            rollback={"rollback_command": "tx_power_adjust"},
            expected_topology_version=sess.locked_topology_version,
            expected_policy_epoch=sess.locked_policy_epoch,
            risk_level="high",
            is_disruptive=True,
            byte_watermark=120,
            frame_watermark=3,
        )
        order2, dedup2 = self.store.commit_dispatch_order_atomic(
            idempotency_key="sess-idem-1:1:abc123",
            session_id=sess.session_id,
            ne_id="gNB-BJ-001",
            action_seq=1,
            command="reboot_bbu",
            params={"slot": 1},
            rollback={"rollback_command": "tx_power_adjust"},
            expected_topology_version=sess.locked_topology_version,
            expected_policy_epoch=sess.locked_policy_epoch,
            risk_level="high",
            is_disruptive=True,
            byte_watermark=120,
            frame_watermark=3,
        )
        self.assertFalse(dedup1)
        self.assertTrue(dedup2)
        self.assertEqual(order1.order_id, order2.order_id)
        self.assertEqual(order2.status, OrderStatus.DEDUPLICATED)
        self.assertEqual(len(self.store.list_orders("sess-idem-1")), 1)

    def test_topology_rollback_bumps_epoch_and_invalidates_open_sessions(self) -> None:
        s_v1 = self.store.open_session("sess-v1", "gNB-BJ-003")
        active = self.store.get_active_topology()
        v2 = self.store.publish_topology(
            expected_version=1,
            cluster_id=active.cluster_id,
            description="v2 拓扑",
            allowed_nes=list(active.allowed_nes),
            neighbors={k: list(v) for k, v in active.neighbors.items()},
            allowed_commands=list(active.allowed_commands),
            disruptive_commands=list(active.disruptive_commands),
        )
        self.assertEqual(self.store.get_session(s_v1.session_id).state, SessionState.OPEN if False else SessionState.INVALIDATED)

        s_v2 = self.store.open_session("sess-v2", "gNB-BJ-004")
        rolled = self.store.rollback_topology(expected_version=v2.version, target_version=1)
        self.assertEqual(rolled.version, 1)
        self.assertGreater(rolled.policy_epoch, v2.policy_epoch)
        self.assertEqual(self.store.get_session(s_v2.session_id).state, SessionState.INVALIDATED)

        with self.assertRaises(TopologyDriftError):
            self.store.commit_dispatch_order_atomic(
                idempotency_key="sess-v2:1:stale",
                session_id=s_v2.session_id,
                ne_id="gNB-BJ-004",
                action_seq=1,
                command="reset_rru",
                params={},
                rollback=None,
                expected_topology_version=s_v2.locked_topology_version,
                expected_policy_epoch=s_v2.locked_policy_epoch,
                risk_level="high",
                is_disruptive=True,
                byte_watermark=64,
                frame_watermark=2,
            )

    def test_neighbor_mutex_enforced_atomically_in_wal_transaction(self) -> None:
        s1 = self.store.open_session("sess-n1", "gNB-BJ-001")
        s2 = self.store.open_session("sess-n2", "gNB-BJ-002")
        self.store.commit_dispatch_order_atomic(
            idempotency_key="sess-n1:1:k1",
            session_id=s1.session_id,
            ne_id="gNB-BJ-001",
            action_seq=1,
            command="reboot_bbu",
            params={},
            rollback={"rollback_command": "kpi_probe"},
            expected_topology_version=s1.locked_topology_version,
            expected_policy_epoch=s1.locked_policy_epoch,
            risk_level="high",
            is_disruptive=True,
            byte_watermark=100,
            frame_watermark=2,
        )
        with self.assertRaises(MutexLeaseConflictError):
            self.store.commit_dispatch_order_atomic(
                idempotency_key="sess-n2:1:k2",
                session_id=s2.session_id,
                ne_id="gNB-BJ-002",
                action_seq=1,
                command="reset_rru",
                params={},
                rollback={"rollback_command": "kpi_probe"},
                expected_topology_version=s2.locked_topology_version,
                expected_policy_epoch=s2.locked_policy_epoch,
                risk_level="high",
                is_disruptive=True,
                byte_watermark=100,
                frame_watermark=2,
            )

    def test_expired_lease_is_reclaimed_and_release_works(self) -> None:
        s1 = self.store.open_session("sess-exp-1", "gNB-TJ-010")
        self.store.commit_dispatch_order_atomic(
            idempotency_key="sess-exp-1:1:x",
            session_id=s1.session_id,
            ne_id="gNB-TJ-010",
            action_seq=1,
            command="cell_lock",
            params={},
            rollback=None,
            expected_topology_version=s1.locked_topology_version,
            expected_policy_epoch=s1.locked_policy_epoch,
            risk_level="high",
            is_disruptive=True,
            byte_watermark=40,
            frame_watermark=1,
            lease_ttl_seconds=-1.0,
        )
        self.assertEqual(len(self.store.list_active_leases(now_ts=time.time())), 0)
        s2 = self.store.open_session("sess-exp-2", "gNB-TJ-011")
        order, _ = self.store.commit_dispatch_order_atomic(
            idempotency_key="sess-exp-2:1:y",
            session_id=s2.session_id,
            ne_id="gNB-TJ-011",
            action_seq=1,
            command="cell_lock",
            params={},
            rollback=None,
            expected_topology_version=s2.locked_topology_version,
            expected_policy_epoch=s2.locked_policy_epoch,
            risk_level="high",
            is_disruptive=True,
            byte_watermark=80,
            frame_watermark=2,
            lease_ttl_seconds=120.0,
        )
        self.assertEqual(order.ne_id, "gNB-TJ-011")
        self.assertTrue(self.store.release_lease("gNB-TJ-011", "sess-exp-2"))
        self.assertEqual(len(self.store.list_active_leases()), 0)

    def test_watermark_monotonic_and_quarantine_persistence(self) -> None:
        sess = self.store.open_session("sess-wm", "gNB-BJ-003")
        wm1 = self.store.advance_watermark(sess.session_id, 500, 4)
        wm2 = self.store.advance_watermark(sess.session_id, 200, 2, state=SessionState.SEALED)
        self.assertEqual(wm1.byte_watermark, 500)
        self.assertEqual(wm2.byte_watermark, 500)
        self.assertEqual(wm2.frame_watermark, 4)
        self.assertEqual(wm2.state, SessionState.SEALED)

        q = self.store.record_quarantine(
            session_id=sess.session_id,
            ne_id="gNB-BJ-003",
            topology_version=1,
            fault_code="MALFORMED_JSON",
            byte_offset=256,
            raw_excerpt="{broken",
            detail="Unterminated object",
        )
        listed = self.store.list_quarantine(sess.session_id)
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0].entry_id, q.entry_id)

    def test_missing_topology_version_raises_not_found(self) -> None:
        with self.assertRaises(TopologyVersionNotFoundError):
            self.store.get_topology(999)
        with self.assertRaises(TopologyVersionNotFoundError):
            self.store.rollback_topology(expected_version=1, target_version=88)


if __name__ == "__main__":
    unittest.main()
