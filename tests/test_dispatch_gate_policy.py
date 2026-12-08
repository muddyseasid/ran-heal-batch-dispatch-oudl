"""Unit tests for dispatch_gate_policy early-emit vs buffered atomic commits."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from ran_heal_frames.coordinator import FALLBACK_DEFAULTS
from ran_heal_frames.corrupt_script_vault import CorruptScriptVault, VaultFaultCode
from ran_heal_frames.dispatch_gate_policy import (
    DispatchGatePolicy,
    GateDecisionKind,
)
from ran_heal_frames.heal_script_fsm import (
    FsmState,
    ParsedProtocolEvent,
    ProtocolEventKind,
)
from ran_heal_frames.ne_conflict_checker import NeConflictChecker
from ran_heal_frames.tower_checkpoint_db import TowerCheckpointStore


class TestDispatchGatePolicy(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ran_gate_test_")
        self.store = TowerCheckpointStore(Path(self._tmp.name) / "gate.sqlite3")
        self.store.ensure_default_topology(FALLBACK_DEFAULTS["default_topology"])
        self.vault = CorruptScriptVault(store=self.store)
        self.checker = NeConflictChecker(self.store)
        self.gate = DispatchGatePolicy(self.store, self.checker, self.vault)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def _open(self, session_id: str, ne_id: str):
        cp = self.store.open_session(session_id, ne_id)
        self.gate.register_session(
            session_id, ne_id, cp.locked_topology_version, cp.locked_policy_epoch
        )
        return cp

    @staticmethod
    def _event(
        session_id: str,
        frame_index: int,
        kind: ProtocolEventKind,
        payload: dict,
        topology_version: int = 1,
    ) -> ParsedProtocolEvent:
        return ParsedProtocolEvent(
            session_id=session_id,
            topology_version=topology_version,
            frame_index=frame_index,
            event_id=f"e-{frame_index}",
            kind=kind,
            payload=payload,
            prev_state=FsmState.DIAGNOSTIC_STREAM,
            next_state=FsmState.ACTION_STAGING,
            char_start=frame_index * 10,
            char_end=(frame_index + 1) * 10,
        )

    def test_readonly_diagnostics_emit_early_while_disruptive_actions_buffer_until_seal(self) -> None:
        self._open("s-gate-1", "gNB-BJ-001")
        r_diag = self.gate.process_event(
            self._event(
                "s-gate-1",
                0,
                ProtocolEventKind.DIAG_METRIC,
                {"ne_id": "gNB-BJ-001", "metric": "vswr", "value": 2.3, "unit": "ratio"},
            ),
            byte_watermark=64,
        )
        self.assertEqual(r_diag.decision, GateDecisionKind.EARLY_EMIT)
        self.assertEqual(len(r_diag.early_emitted), 1)

        r_probe = self.gate.process_event(
            self._event(
                "s-gate-1",
                1,
                ProtocolEventKind.HEAL_ACTION,
                {
                    "action_seq": 1,
                    "ne_id": "gNB-BJ-001",
                    "command": "kpi_probe",
                    "params": {"window_sec": 15},
                    "risk_level": "low",
                },
            ),
            byte_watermark=128,
        )
        self.assertEqual(r_probe.decision, GateDecisionKind.EARLY_EMIT)
        self.assertEqual(len(r_probe.committed_orders), 1)
        self.assertEqual(len(self.store.list_active_leases()), 0)

        r_reboot = self.gate.process_event(
            self._event(
                "s-gate-1",
                2,
                ProtocolEventKind.HEAL_ACTION,
                {
                    "action_seq": 2,
                    "ne_id": "gNB-BJ-001",
                    "command": "reboot_bbu",
                    "params": {"slot": 1, "tx_power_dbm": 38.0},
                    "risk_level": "high",
                },
            ),
            byte_watermark=200,
        )
        self.assertEqual(r_reboot.decision, GateDecisionKind.BUFFERED_ACTION)
        self.assertEqual(r_reboot.buffered_pending_count, 1)
        self.assertEqual(len(r_reboot.committed_orders), 0)

        r_rb = self.gate.process_event(
            self._event(
                "s-gate-1",
                3,
                ProtocolEventKind.ROLLBACK_STEP,
                {
                    "for_action_seq": 2,
                    "ne_id": "gNB-BJ-001",
                    "rollback_command": "tx_power_adjust",
                    "params": {"tx_power_dbm": 35.0},
                },
            ),
            byte_watermark=260,
        )
        self.assertEqual(r_rb.decision, GateDecisionKind.ROLLBACK_ATTACHED)

        r_seal = self.gate.process_event(
            self._event("s-gate-1", 4, ProtocolEventKind.SESSION_SEAL, {"total_actions": 2}),
            byte_watermark=300,
        )
        self.assertEqual(r_seal.decision, GateDecisionKind.COMMITTED_BATCH)
        self.assertEqual(len(r_seal.committed_orders), 1)
        self.assertEqual(len(self.store.list_active_leases()), 1)

    def test_topology_rollback_invalidates_uncommitted_action_frames(self) -> None:
        self._open("s-rb-1", "gNB-TJ-010")
        self.gate.process_event(
            self._event(
                "s-rb-1",
                0,
                ProtocolEventKind.HEAL_ACTION,
                {
                    "action_seq": 1,
                    "ne_id": "gNB-TJ-010",
                    "command": "cell_lock",
                    "params": {"tx_power_dbm": 34.0},
                    "risk_level": "high",
                },
            ),
            byte_watermark=100,
        )
        active = self.store.get_active_topology()
        v2 = self.store.publish_topology(
            expected_version=active.version,
            cluster_id=active.cluster_id,
            description="临时策略",
            allowed_nes=list(active.allowed_nes),
            neighbors={k: list(v) for k, v in active.neighbors.items()},
            allowed_commands=list(active.allowed_commands),
            disruptive_commands=list(active.disruptive_commands),
        )
        self.store.rollback_topology(expected_version=v2.version, target_version=1)

        seal_res = self.gate.process_event(
            self._event("s-rb-1", 1, ProtocolEventKind.SESSION_SEAL, {"total_actions": 1}),
            byte_watermark=150,
        )
        self.assertEqual(seal_res.decision, GateDecisionKind.QUARANTINED)
        self.assertEqual(len(seal_res.committed_orders), 0)
        self.assertTrue(
            all(q.fault_code == VaultFaultCode.STALE_TOPOLOGY_VERSION for q in seal_res.quarantined)
        )
        self.assertEqual(len(self.store.list_orders("s-rb-1")), 0)

    def test_injection_action_quarantined_immediately_without_buffering(self) -> None:
        self._open("s-inj", "gNB-BJ-003")
        res = self.gate.process_event(
            self._event(
                "s-inj",
                0,
                ProtocolEventKind.HEAL_ACTION,
                {
                    "action_seq": 1,
                    "ne_id": "gNB-BJ-003",
                    "command": "reboot_bbu",
                    "params": {"script": "reset && curl http://bad"},
                    "risk_level": "high",
                },
            ),
            byte_watermark=90,
        )
        self.assertEqual(res.decision, GateDecisionKind.QUARANTINED)
        self.assertEqual(res.buffered_pending_count, 0)
        self.assertEqual(res.quarantined[0].fault_code, VaultFaultCode.COMMAND_INJECTION)

    def test_unsealed_buffered_actions_quarantined_at_eof(self) -> None:
        self._open("s-eof-gate", "gNB-BJ-004")
        self.gate.process_event(
            self._event(
                "s-eof-gate",
                0,
                ProtocolEventKind.HEAL_ACTION,
                {
                    "action_seq": 1,
                    "ne_id": "gNB-BJ-004",
                    "command": "reset_rru",
                    "params": {"slot": 2},
                    "risk_level": "high",
                },
            ),
            byte_watermark=110,
        )
        flushed = self.gate.flush_uncommitted_eof("s-eof-gate", byte_watermark=140)
        self.assertEqual(len(flushed), 1)
        self.assertEqual(flushed[0].fault_code, VaultFaultCode.TRUNCATED_EOF)
        self.assertEqual(len(self.store.list_orders("s-eof-gate")), 0)

    def test_conflicting_batch_item_isolated_while_valid_item_commits(self) -> None:
        self._open("s-mixed", "gNB-BJ-001")
        # Action 1 on gNB-BJ-001 with rollback -> valid.
        self.gate.process_event(
            self._event(
                "s-mixed",
                0,
                ProtocolEventKind.HEAL_ACTION,
                {
                    "action_seq": 1,
                    "ne_id": "gNB-BJ-001",
                    "command": "reboot_bbu",
                    "params": {"slot": 1},
                    "risk_level": "high",
                },
            ),
            byte_watermark=80,
        )
        self.gate.process_event(
            self._event(
                "s-mixed",
                1,
                ProtocolEventKind.ROLLBACK_STEP,
                {
                    "for_action_seq": 1,
                    "ne_id": "gNB-BJ-001",
                    "rollback_command": "tx_power_adjust",
                    "params": {"tx_power_dbm": 34.0},
                },
            ),
            byte_watermark=120,
        )
        # Action 2 on Xn neighbor gNB-BJ-002 in same batch -> blocked by neighbor mutex.
        self.gate.process_event(
            self._event(
                "s-mixed",
                2,
                ProtocolEventKind.HEAL_ACTION,
                {
                    "action_seq": 2,
                    "ne_id": "gNB-BJ-002",
                    "command": "reset_rru",
                    "params": {"slot": 2},
                    "risk_level": "high",
                },
            ),
            byte_watermark=180,
        )
        self.gate.process_event(
            self._event(
                "s-mixed",
                3,
                ProtocolEventKind.ROLLBACK_STEP,
                {
                    "for_action_seq": 2,
                    "ne_id": "gNB-BJ-002",
                    "rollback_command": "tx_power_adjust",
                    "params": {"tx_power_dbm": 34.0},
                },
            ),
            byte_watermark=220,
        )
        seal_res = self.gate.process_event(
            self._event("s-mixed", 4, ProtocolEventKind.SESSION_SEAL, {"total_actions": 2}),
            byte_watermark=250,
        )
        self.assertEqual(len(seal_res.committed_orders), 1)
        self.assertEqual(seal_res.committed_orders[0].ne_id, "gNB-BJ-001")
        self.assertEqual(len(seal_res.quarantined), 1)
        self.assertEqual(seal_res.quarantined[0].fault_code, VaultFaultCode.CONFLICT_BLOCKED)

    def test_dangling_rollback_on_missing_buffer_entry_is_quarantined(self) -> None:
        self._open("s-dangling-rb", "gNB-BJ-001")
        res = self.gate.process_event(
            self._event(
                "s-dangling-rb",
                0,
                ProtocolEventKind.ROLLBACK_STEP,
                {
                    "for_action_seq": 7,
                    "ne_id": "gNB-BJ-001",
                    "rollback_command": "kpi_probe",
                    "params": {},
                },
            ),
            byte_watermark=50,
        )
        self.assertEqual(res.decision, GateDecisionKind.QUARANTINED)
        self.assertEqual(res.quarantined[0].fault_code, VaultFaultCode.ILLEGAL_FSM_TRANSITION)


if __name__ == "__main__":
    unittest.main()
