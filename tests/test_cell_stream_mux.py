"""Unit tests for cell_stream_mux session isolation, topology lock, and backpressure."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from ran_heal_frames.cell_stream_mux import (
    BoundedByteQueue,
    BufferQuotaExceededError,
    CellStreamMux,
    CellStreamStatus,
    MuxConfig,
    SessionAlreadyOpenError,
)
from ran_heal_frames.coordinator import FALLBACK_DEFAULTS
from ran_heal_frames.tower_checkpoint_db import TowerCheckpointStore


class TestCellStreamMux(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ran_mux_test_")
        self.store = TowerCheckpointStore(Path(self._tmp.name) / "mux.sqlite3")
        self.store.ensure_default_topology(FALLBACK_DEFAULTS["default_topology"])
        self.mux = CellStreamMux(
            self.store,
            MuxConfig(
                max_session_buffer_bytes=128,
                max_total_buffer_bytes=200,
                compact_threshold_bytes=64,
            ),
        )

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_open_session_locks_active_topology_version_and_prevents_duplicates(self) -> None:
        info = self.mux.open_session("s-bj-1", "gNB-BJ-001")
        self.assertEqual(info.locked_topology_version, 1)
        self.assertEqual(info.status, CellStreamStatus.ACTIVE)
        with self.assertRaises(SessionAlreadyOpenError):
            self.mux.open_session("s-bj-1", "gNB-BJ-001")

    def test_concurrent_sessions_isolated_with_per_session_quota(self) -> None:
        self.mux.open_session("s-a", "gNB-BJ-001")
        self.mux.open_session("s-b", "gNB-TJ-010")
        self.mux.push_chunk("s-a", b"A" * 100)
        with self.assertRaises(BufferQuotaExceededError):
            self.mux.push_chunk("s-a", b"A" * 40)
        # Sibling session s-b remains healthy and unaffected.
        receipt = self.mux.push_chunk("s-b", b"B" * 80)
        self.assertEqual(receipt.accepted_bytes, 80)
        self.assertEqual(self.mux.drain_bytes("s-a"), b"A" * 100)
        self.assertEqual(self.mux.drain_bytes("s-b"), b"B" * 80)

    def test_global_buffer_limit_enforces_backpressure_and_recovers_after_drain(self) -> None:
        self.mux.open_session("s-1", "gNB-BJ-001")
        self.mux.open_session("s-2", "gNB-BJ-003")
        self.mux.push_chunk("s-1", b"x" * 120)
        with self.assertRaises(BufferQuotaExceededError):
            self.mux.push_chunk("s-2", b"y" * 90)
        self.assertEqual(len(self.mux.drain_bytes("s-1", max_bytes=100)), 100)
        receipt = self.mux.push_chunk("s-2", b"y" * 90)
        self.assertEqual(receipt.accepted_bytes, 90)

    def test_bounded_byte_queue_compacts_cursor_without_data_loss(self) -> None:
        queue = BoundedByteQueue(max_bytes=512, compact_threshold=64)
        chunks_out: list[bytes] = []
        for idx in range(50):
            payload = f"frame-{idx:02d}-ran-telemetry;".encode("ascii")
            queue.append(payload, "s-q")
            chunks_out.append(queue.drain(20))
        chunks_out.append(queue.drain())
        joined = b"".join(chunks_out)
        expected = b"".join(f"frame-{idx:02d}-ran-telemetry;".encode("ascii") for idx in range(50))
        self.assertEqual(joined, expected)
        self.assertEqual(queue.buffered_bytes, 0)

    def test_topology_update_invalidates_stale_sessions_and_drops_buffered_bytes(self) -> None:
        self.mux.open_session("s-old", "gNB-BJ-001")
        self.mux.push_chunk("s-old", b"pending-partial-frame")
        active = self.store.get_active_topology()
        self.store.publish_topology(
            expected_version=active.version,
            cluster_id=active.cluster_id,
            description="v2 upgrade",
            allowed_nes=list(active.allowed_nes),
            neighbors={k: list(v) for k, v in active.neighbors.items()},
            allowed_commands=list(active.allowed_commands),
            disruptive_commands=list(active.disruptive_commands),
        )
        stale_ids = self.mux.invalidate_stale_sessions()
        self.assertEqual(stale_ids, ["s-old"])
        self.assertEqual(self.mux.snapshot().total_buffered_bytes, 0)
        receipt = self.mux.push_chunk("s-old", b"more-data")
        self.assertTrue(receipt.topology_stale)
        self.assertEqual(receipt.accepted_bytes, 0)

    def test_evict_and_close_session_release_global_buffer_budget(self) -> None:
        self.mux.open_session("s-evict", "gNB-BJ-004")
        self.mux.push_chunk("s-evict", b"Z" * 100)
        dropped = self.mux.evict_session("s-evict")
        self.assertEqual(dropped, 100)
        snap = self.mux.snapshot()
        self.assertEqual(snap.evicted_sessions, 1)
        self.assertEqual(snap.total_buffered_bytes, 0)

        self.mux.open_session("s-close", "gNB-TJ-011")
        self.mux.push_chunk("s-close", b"hello")
        self.mux.drain_bytes("s-close")
        closed_info = self.mux.close_session("s-close", frame_watermark=3)
        self.assertEqual(closed_info.status, CellStreamStatus.CLOSED)


if __name__ == "__main__":
    unittest.main()
