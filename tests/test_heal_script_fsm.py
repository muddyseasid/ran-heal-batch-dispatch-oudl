"""Unit tests for heal_script_fsm protocol state transitions and schema checks."""

from __future__ import annotations

import json
import unittest

from ran_heal_frames.heal_script_fsm import (
    FsmFaultCode,
    FsmState,
    HealScriptFsm,
    ProtocolEventKind,
)
from ran_heal_frames.sse_frame_lexer import LexerConfig, SseFrameLexer


class TestHealScriptFsm(unittest.TestCase):
    def _make_frames(self, events: list[tuple[str, str]], max_depth: int = 12):
        lexer = SseFrameLexer(LexerConfig(max_nesting_depth=max_depth))
        raw = "".join(f"event: {ev}\ndata: {body}\n\n" for ev, body in events)
        return lexer.feed_text(raw).frames

    def test_valid_full_healing_lifecycle_transitions_cleanly(self) -> None:
        fsm = HealScriptFsm("sess-life", topology_version=1)
        frames = self._make_frames(
            [
                (
                    "alarm_ctx",
                    json.dumps(
                        {
                            "alarm_id": "ALM-1",
                            "ne_id": "gNB-BJ-001",
                            "cell_id": "C1",
                            "severity": "major",
                            "summary": "RRU 驻波告警",
                        },
                        ensure_ascii=False,
                    ),
                ),
                (
                    "diag_metric",
                    json.dumps({"ne_id": "gNB-BJ-001", "metric": "vswr", "value": 2.4, "unit": "ratio"}),
                ),
                (
                    "heal_action",
                    json.dumps(
                        {
                            "action_seq": 1,
                            "ne_id": "gNB-BJ-001",
                            "command": "reboot_bbu",
                            "params": {"slot": 1},
                            "risk_level": "high",
                        }
                    ),
                ),
                (
                    "rollback_step",
                    json.dumps(
                        {
                            "for_action_seq": 1,
                            "ne_id": "gNB-BJ-001",
                            "rollback_command": "tx_power_adjust",
                            "params": {"tx_power_dbm": 36.0},
                        }
                    ),
                ),
                ("session_seal", json.dumps({"total_actions": 1})),
            ]
        )
        expected_states = [
            FsmState.ALARM_HEADER,
            FsmState.DIAGNOSTIC_STREAM,
            FsmState.ACTION_STAGING,
            FsmState.ROLLBACK_PLAN,
            FsmState.CLOSED,
        ]
        for frame, expected_state in zip(frames, expected_states):
            step = fsm.consume_frame(frame)
            self.assertIsNone(step.fault)
            self.assertIsNotNone(step.event)
            self.assertEqual(step.current_state, expected_state)
        self.assertTrue(fsm.is_sealed)
        self.assertIsNone(fsm.finalize_eof(char_offset=100))

    def test_illegal_transition_and_deep_nesting_quarantined_with_recovery(self) -> None:
        fsm = HealScriptFsm("sess-bad", topology_version=1, max_nesting_depth=5)
        deep_payload = '{"n":' * 8 + "1" + "}" * 8
        frames = self._make_frames(
            [
                # Illegal before alarm_ctx
                (
                    "heal_action",
                    json.dumps(
                        {
                            "action_seq": 1,
                            "ne_id": "gNB-BJ-001",
                            "command": "reboot_bbu",
                            "params": {},
                            "risk_level": "high",
                        }
                    ),
                ),
                # Legal alarm_ctx recovers cleanly
                (
                    "alarm_ctx",
                    json.dumps(
                        {
                            "alarm_id": "ALM-2",
                            "ne_id": "gNB-BJ-001",
                            "cell_id": "C2",
                            "severity": "minor",
                            "summary": "恢复校验",
                        },
                        ensure_ascii=False,
                    ),
                ),
                # Over-nested JSON rejected without breaking state
                ("diag_note", deep_payload),
                # Subsequent valid diag_metric still succeeds
                (
                    "diag_metric",
                    json.dumps({"ne_id": "gNB-BJ-001", "metric": "temp_c", "value": 64.5, "unit": "C"}),
                ),
            ],
            max_depth=5,
        )
        r0 = fsm.consume_frame(frames[0])
        self.assertIsNotNone(r0.fault)
        self.assertEqual(r0.fault.code, FsmFaultCode.ILLEGAL_STATE_TRANSITION)
        self.assertEqual(fsm.state, FsmState.IDLE)

        r1 = fsm.consume_frame(frames[1])
        self.assertIsNone(r1.fault)
        self.assertEqual(fsm.state, FsmState.ALARM_HEADER)

        r2 = fsm.consume_frame(frames[2])
        self.assertIsNotNone(r2.fault)
        self.assertEqual(r2.fault.code, FsmFaultCode.NESTING_DEPTH_EXCEEDED)
        self.assertEqual(fsm.state, FsmState.ALARM_HEADER)

        r3 = fsm.consume_frame(frames[3])
        self.assertIsNone(r3.fault)
        self.assertEqual(r3.event.kind, ProtocolEventKind.DIAG_METRIC)
        self.assertEqual(fsm.state, FsmState.DIAGNOSTIC_STREAM)

    def test_duplicate_action_seq_and_dangling_rollback_rejected(self) -> None:
        fsm = HealScriptFsm("sess-dup", topology_version=1)
        frames = self._make_frames(
            [
                (
                    "alarm_ctx",
                    json.dumps(
                        {
                            "alarm_id": "A",
                            "ne_id": "gNB-BJ-001",
                            "cell_id": "C1",
                            "severity": "major",
                            "summary": "test",
                        }
                    ),
                ),
                (
                    "heal_action",
                    json.dumps(
                        {
                            "action_seq": 1,
                            "ne_id": "gNB-BJ-001",
                            "command": "kpi_probe",
                            "params": {},
                            "risk_level": "low",
                        }
                    ),
                ),
                (
                    "heal_action",
                    json.dumps(
                        {
                            "action_seq": 1,
                            "ne_id": "gNB-BJ-001",
                            "command": "vswr_scan",
                            "params": {},
                            "risk_level": "low",
                        }
                    ),
                ),
                (
                    "rollback_step",
                    json.dumps(
                        {
                            "for_action_seq": 99,
                            "ne_id": "gNB-BJ-001",
                            "rollback_command": "kpi_probe",
                            "params": {},
                        }
                    ),
                ),
            ]
        )
        fsm.consume_frame(frames[0])
        self.assertIsNone(fsm.consume_frame(frames[1]).fault)
        dup_res = fsm.consume_frame(frames[2])
        self.assertEqual(dup_res.fault.code, FsmFaultCode.DUPLICATE_ACTION_SEQ)
        dangling_res = fsm.consume_frame(frames[3])
        self.assertEqual(dangling_res.fault.code, FsmFaultCode.DANGLING_ROLLBACK_TARGET)

    def test_cyclic_action_dependency_rejected(self) -> None:
        fsm = HealScriptFsm("sess-cyc", topology_version=1)
        frames = self._make_frames(
            [
                (
                    "alarm_ctx",
                    json.dumps(
                        {
                            "alarm_id": "A",
                            "ne_id": "gNB-BJ-001",
                            "cell_id": "C1",
                            "severity": "major",
                            "summary": "cycle",
                        }
                    ),
                ),
                (
                    "heal_action",
                    json.dumps(
                        {
                            "action_seq": 1,
                            "ne_id": "gNB-BJ-001",
                            "command": "kpi_probe",
                            "params": {},
                            "risk_level": "low",
                            "depends_on_seq": [1],
                        }
                    ),
                ),
            ]
        )
        fsm.consume_frame(frames[0])
        res = fsm.consume_frame(frames[1])
        self.assertIsNotNone(res.fault)
        self.assertEqual(res.fault.code, FsmFaultCode.CYCLIC_ACTION_DEPENDENCY)

    def test_seal_action_count_mismatch_and_post_close_rejection(self) -> None:
        fsm = HealScriptFsm("sess-seal", topology_version=1)
        frames = self._make_frames(
            [
                (
                    "alarm_ctx",
                    json.dumps(
                        {
                            "alarm_id": "A",
                            "ne_id": "gNB-BJ-001",
                            "cell_id": "C1",
                            "severity": "info",
                            "summary": "check",
                        }
                    ),
                ),
                ("session_seal", json.dumps({"total_actions": 3})),
                ("session_seal", json.dumps({"total_actions": 0})),
                (
                    "diag_note",
                    json.dumps({"ne_id": "gNB-BJ-001", "note": "after close"}),
                ),
            ]
        )
        fsm.consume_frame(frames[0])
        bad_seal = fsm.consume_frame(frames[1])
        self.assertEqual(bad_seal.fault.code, FsmFaultCode.ACTION_COUNT_MISMATCH)
        good_seal = fsm.consume_frame(frames[2])
        self.assertIsNone(good_seal.fault)
        self.assertEqual(fsm.state, FsmState.CLOSED)
        post_close = fsm.consume_frame(frames[3])
        self.assertEqual(post_close.fault.code, FsmFaultCode.ILLEGAL_STATE_TRANSITION)

    def test_unsealed_actions_flagged_at_eof(self) -> None:
        fsm = HealScriptFsm("sess-eof", topology_version=1)
        frames = self._make_frames(
            [
                (
                    "alarm_ctx",
                    json.dumps(
                        {
                            "alarm_id": "A",
                            "ne_id": "gNB-BJ-001",
                            "cell_id": "C1",
                            "severity": "major",
                            "summary": "eof check",
                        }
                    ),
                ),
                (
                    "heal_action",
                    json.dumps(
                        {
                            "action_seq": 1,
                            "ne_id": "gNB-BJ-001",
                            "command": "reboot_bbu",
                            "params": {},
                            "risk_level": "high",
                        }
                    ),
                ),
            ]
        )
        fsm.consume_frame(frames[0])
        fsm.consume_frame(frames[1])
        eof_fault = fsm.finalize_eof(char_offset=200)
        self.assertIsNotNone(eof_fault)
        self.assertEqual(eof_fault.code, FsmFaultCode.UNSEALED_ACTION_BLOCK)


if __name__ == "__main__":
    unittest.main()
