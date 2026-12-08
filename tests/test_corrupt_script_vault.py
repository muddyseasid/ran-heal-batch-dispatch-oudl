"""Unit tests for corrupt_script_vault quarantine, injection guard, and resync."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from ran_heal_frames.coordinator import FALLBACK_DEFAULTS
from ran_heal_frames.corrupt_script_vault import (
    CorruptScriptVault,
    VaultFaultCode,
)
from ran_heal_frames.tower_checkpoint_db import TowerCheckpointStore


class TestCorruptScriptVault(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ran_vault_test_")
        self.store = TowerCheckpointStore(Path(self._tmp.name) / "vault.sqlite3")
        self.store.ensure_default_topology(FALLBACK_DEFAULTS["default_topology"])
        self.vault = CorruptScriptVault(store=self.store)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_truncated_frame_quarantine_and_stream_resync(self) -> None:
        corrupt_stream = (
            b"event: heal_action\n"
            b'data: {"action_seq":1,"broken":\xff\xfe\r\n\r\n'
            b"id: recover-7\r\n"
            b"event: diag_metric\r\n"
            b'data: {"ne_id":"gNB-BJ-001","metric":"rsrp","value":-88.5,"unit":"dBm"}\r\n\r\n'
        )
        rec = self.vault.quarantine(
            session_id="sess-resync",
            ne_id="gNB-BJ-001",
            topology_version=1,
            fault_code=VaultFaultCode.TRUNCATED_EOF,
            byte_offset=0,
            raw_excerpt=corrupt_stream[:48],
            detail="Malformed frame header before resync",
        )
        self.assertEqual(rec.fault_code, VaultFaultCode.TRUNCATED_EOF)

        resync = self.vault.resync_stream(corrupt_stream, start_pos=0)
        self.assertTrue(resync.found)
        self.assertEqual(resync.marker_prefix, "id:")
        self.assertTrue(corrupt_stream[resync.resume_offset :].startswith(b"id: recover-7"))

    def test_resync_returns_not_found_when_no_clean_boundary_exists(self) -> None:
        garbage = b"random binary noise without blank line marker"
        resync = self.vault.resync_stream(garbage, start_pos=0)
        self.assertFalse(resync.found)
        self.assertEqual(resync.resume_offset, len(garbage))
        self.assertEqual(resync.skipped_bytes, len(garbage))

    def test_injection_detector_blocks_shell_chain_subshell_and_traversal(self) -> None:
        hit1 = self.vault.inspect_for_injection("reboot_bbu", {"note": "slot1; rm -rf /tmp"})
        hit2 = self.vault.inspect_for_injection("kpi_probe", {"nested": ["$(cat /etc/passwd)"]})
        hit3 = self.vault.inspect_for_injection("log_tail", {"path": "../../etc/shadow"})
        clean = self.vault.inspect_for_injection(
            "tx_power_adjust", {"tx_power_dbm": 38.0, "reason": "驻波比优化"}
        )

        self.assertIsNotNone(hit1)
        self.assertEqual(hit1.signature, "SHELL_CHAIN")
        self.assertIsNotNone(hit2)
        self.assertEqual(hit2.signature, "SUBSHELL_SUBST")
        self.assertIsNotNone(hit3)
        self.assertEqual(hit3.signature, "PATH_TRAVERSAL")
        self.assertIsNone(clean)

    def test_injection_detector_catches_pipe_exec_and_excessive_param_depth(self) -> None:
        hit_pipe = self.vault.inspect_for_injection("log_tail", {"filter": "err | sh"})
        self.assertIsNotNone(hit_pipe)
        self.assertEqual(hit_pipe.signature, "PIPE_EXEC")

        deep: dict = {"leaf": "ok"}
        for _ in range(14):
            deep = {"wrap": deep}
        hit_depth = self.vault.inspect_for_injection("kpi_probe", deep, max_depth=8)
        self.assertIsNotNone(hit_depth)
        self.assertEqual(hit_depth.signature, "EXCESSIVE_PARAM_DEPTH")

    def test_quarantine_persists_to_store_and_sanitizes_control_bytes(self) -> None:
        rec = self.vault.quarantine(
            session_id="sess-ctrl",
            ne_id="gNB-BJ-002",
            topology_version=1,
            fault_code=VaultFaultCode.MALFORMED_JSON,
            byte_offset=42,
            raw_excerpt=b"bad\x00\x07\x1btext",
            detail="Control character sanitization check",
        )
        self.assertIn("\\x00", rec.raw_excerpt)
        self.assertIn("\\x07", rec.raw_excerpt)
        persisted = self.store.list_quarantine("sess-ctrl")
        self.assertEqual(len(persisted), 1)
        self.assertEqual(persisted[0].entry_id, rec.entry_id)

    def test_counts_by_code_and_bounded_memory_ring(self) -> None:
        ring_vault = CorruptScriptVault(store=None, max_memory_records=16)
        for idx in range(24):
            ring_vault.quarantine(
                session_id="sess-ring",
                ne_id="gNB-BJ-001",
                topology_version=1,
                fault_code=VaultFaultCode.FRAME_OVERFLOW if idx % 2 == 0 else VaultFaultCode.UTF8_CORRUPT,
                byte_offset=idx * 10,
                raw_excerpt=f"frame-{idx}",
                detail="ring test",
            )
        self.assertEqual(len(ring_vault.list_records("sess-ring")), 16)
        counts = ring_vault.counts_by_code("sess-ring")
        self.assertEqual(counts["FRAME_OVERFLOW"], 8)
        self.assertEqual(counts["UTF8_CORRUPT"], 8)


if __name__ == "__main__":
    unittest.main()
