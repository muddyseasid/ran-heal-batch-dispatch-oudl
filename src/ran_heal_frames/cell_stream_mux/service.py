"""Multi-base-station stream multiplexer with O(1) amortized bounded buffers."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field

from ran_heal_frames.tower_checkpoint_db.contracts import SessionState
from ran_heal_frames.tower_checkpoint_db.service import TowerCheckpointStore

from .contracts import (
    BufferQuotaExceededError,
    CellStreamStatus,
    MuxConfig,
    MuxIngestReceipt,
    MuxSessionInfo,
    MuxSnapshot,
    SessionAlreadyOpenError,
    SessionNotRegisteredError,
)


class BoundedByteQueue:
    """Cursor-backed bytearray queue avoiding O(N^2) prefix slicing copies."""

    def __init__(self, max_bytes: int, compact_threshold: int = 4096) -> None:
        self._max_bytes = max(1, int(max_bytes))
        self._compact_threshold = max(64, int(compact_threshold))
        self._buf = bytearray()
        self._head = 0

    @property
    def buffered_bytes(self) -> int:
        return len(self._buf) - self._head

    @property
    def capacity(self) -> int:
        return self._max_bytes

    def append(self, chunk: bytes | bytearray | memoryview, session_id: str) -> int:
        raw = bytes(chunk)
        incoming = len(raw)
        if incoming == 0:
            return 0
        if self.buffered_bytes + incoming > self._max_bytes:
            raise BufferQuotaExceededError(
                f"Session {session_id} buffer would exceed {self._max_bytes} bytes",
                session_id=session_id,
                buffered_bytes=self.buffered_bytes + incoming,
                limit_bytes=self._max_bytes,
            )
        self._buf.extend(raw)
        return incoming

    def drain(self, max_bytes: int | None = None) -> bytes:
        avail = self.buffered_bytes
        if avail <= 0:
            return b""
        take = avail if max_bytes is None else min(avail, max(0, int(max_bytes)))
        if take == 0:
            return b""
        end = self._head + take
        out = bytes(self._buf[self._head : end])
        self._head = end
        self._maybe_compact()
        return out

    def clear(self) -> int:
        dropped = self.buffered_bytes
        self._buf.clear()
        self._head = 0
        return dropped

    def _maybe_compact(self) -> None:
        if self._head == len(self._buf):
            self._buf.clear()
            self._head = 0
            return
        if self._head >= self._compact_threshold and self._head * 2 >= len(self._buf):
            del self._buf[: self._head]
            self._head = 0


@dataclass
class _SessionSlot:
    session_id: str
    ne_id: str
    locked_topology_version: int
    locked_policy_epoch: int
    queue: BoundedByteQueue
    status: CellStreamStatus = CellStreamStatus.ACTIVE
    total_ingested_bytes: int = 0
    total_drained_bytes: int = 0
    chunks_received: int = 0
    dropped_on_invalidation: int = 0
    metadata: dict[str, str] = field(default_factory=dict)


class CellStreamMux:
    """Isolates concurrent base-station healing streams and enforces memory backpressure."""

    def __init__(
        self,
        store: TowerCheckpointStore,
        config: MuxConfig | None = None,
    ) -> None:
        self._store = store
        self.config = config or MuxConfig()
        self._lock = threading.RLock()
        self._slots: dict[str, _SessionSlot] = {}
        self._total_buffered = 0
        self._evicted_count = 0

    def open_session(self, session_id: str, ne_id: str) -> MuxSessionInfo:
        with self._lock:
            if session_id in self._slots and self._slots[session_id].status == CellStreamStatus.ACTIVE:
                raise SessionAlreadyOpenError(f"Session {session_id} is already active")
            checkpoint = self._store.open_session(session_id, ne_id)
            queue = BoundedByteQueue(
                max_bytes=self.config.max_session_buffer_bytes,
                compact_threshold=self.config.compact_threshold_bytes,
            )
            slot = _SessionSlot(
                session_id=session_id,
                ne_id=ne_id,
                locked_topology_version=checkpoint.locked_topology_version,
                locked_policy_epoch=checkpoint.locked_policy_epoch,
                queue=queue,
            )
            self._slots[session_id] = slot
            return self._slot_info(slot)

    def push_chunk(self, session_id: str, chunk: bytes | bytearray | memoryview) -> MuxIngestReceipt:
        raw = bytes(chunk)
        with self._lock:
            slot = self._require_slot(session_id)
            if slot.status in (CellStreamStatus.CLOSED, CellStreamStatus.EVICTED):
                raise SessionNotRegisteredError(
                    f"Session {session_id} is {slot.status.value} and cannot accept chunks"
                )
            topology_current = self._store.is_session_topology_current(session_id)
            if not topology_current:
                dropped = slot.queue.clear()
                self._total_buffered -= dropped
                slot.dropped_on_invalidation += dropped
                slot.status = CellStreamStatus.STALE_TOPOLOGY
                return MuxIngestReceipt(
                    session_id=session_id,
                    ne_id=slot.ne_id,
                    accepted_bytes=0,
                    buffered_bytes=0,
                    total_ingested_bytes=slot.total_ingested_bytes,
                    topology_stale=True,
                    locked_topology_version=slot.locked_topology_version,
                )

            incoming = len(raw)
            if self._total_buffered + incoming > self.config.max_total_buffer_bytes:
                raise BufferQuotaExceededError(
                    f"Global mux buffer limit {self.config.max_total_buffer_bytes} exceeded",
                    session_id=session_id,
                    buffered_bytes=self._total_buffered + incoming,
                    limit_bytes=self.config.max_total_buffer_bytes,
                )

            accepted = slot.queue.append(raw, session_id=session_id)
            self._total_buffered += accepted
            slot.total_ingested_bytes += accepted
            slot.chunks_received += 1
            return MuxIngestReceipt(
                session_id=session_id,
                ne_id=slot.ne_id,
                accepted_bytes=accepted,
                buffered_bytes=slot.queue.buffered_bytes,
                total_ingested_bytes=slot.total_ingested_bytes,
                topology_stale=False,
                locked_topology_version=slot.locked_topology_version,
            )

    def drain_bytes(self, session_id: str, max_bytes: int | None = None) -> bytes:
        with self._lock:
            slot = self._require_slot(session_id)
            data = slot.queue.drain(max_bytes=max_bytes)
            self._total_buffered -= len(data)
            slot.total_drained_bytes += len(data)
            return data

    def invalidate_stale_sessions(self) -> list[str]:
        with self._lock:
            active_topo = self._store.get_active_topology()
            stale_ids: list[str] = []
            for session_id, slot in self._slots.items():
                if slot.status != CellStreamStatus.ACTIVE:
                    continue
                if (
                    slot.locked_topology_version != active_topo.version
                    or slot.locked_policy_epoch != active_topo.policy_epoch
                ):
                    dropped = slot.queue.clear()
                    self._total_buffered -= dropped
                    slot.dropped_on_invalidation += dropped
                    slot.status = CellStreamStatus.STALE_TOPOLOGY
                    stale_ids.append(session_id)
            return stale_ids

    def evict_session(self, session_id: str) -> int:
        with self._lock:
            slot = self._require_slot(session_id)
            dropped = slot.queue.clear()
            self._total_buffered -= dropped
            slot.status = CellStreamStatus.EVICTED
            self._evicted_count += 1
            self._store.advance_watermark(
                session_id,
                byte_watermark=slot.total_drained_bytes,
                frame_watermark=0,
                state=SessionState.ABORTED,
            )
            return dropped

    def close_session(self, session_id: str, frame_watermark: int = 0) -> MuxSessionInfo:
        with self._lock:
            slot = self._require_slot(session_id)
            dropped = slot.queue.clear()
            self._total_buffered -= dropped
            if slot.status == CellStreamStatus.ACTIVE:
                slot.status = CellStreamStatus.CLOSED
                self._store.advance_watermark(
                    session_id,
                    byte_watermark=slot.total_drained_bytes,
                    frame_watermark=frame_watermark,
                    state=SessionState.SEALED,
                )
            return self._slot_info(slot)

    def get_session_info(self, session_id: str) -> MuxSessionInfo:
        with self._lock:
            return self._slot_info(self._require_slot(session_id))

    def snapshot(self) -> MuxSnapshot:
        with self._lock:
            active = sum(1 for s in self._slots.values() if s.status == CellStreamStatus.ACTIVE)
            stale = sum(1 for s in self._slots.values() if s.status == CellStreamStatus.STALE_TOPOLOGY)
            return MuxSnapshot(
                active_sessions=active,
                total_buffered_bytes=self._total_buffered,
                max_total_buffer_bytes=self.config.max_total_buffer_bytes,
                stale_sessions=stale,
                evicted_sessions=self._evicted_count,
            )

    def _require_slot(self, session_id: str) -> _SessionSlot:
        slot = self._slots.get(session_id)
        if slot is None:
            raise SessionNotRegisteredError(f"Session {session_id} is not registered in mux")
        return slot

    @staticmethod
    def _slot_info(slot: _SessionSlot) -> MuxSessionInfo:
        return MuxSessionInfo(
            session_id=slot.session_id,
            ne_id=slot.ne_id,
            locked_topology_version=slot.locked_topology_version,
            locked_policy_epoch=slot.locked_policy_epoch,
            status=slot.status,
            buffered_bytes=slot.queue.buffered_bytes,
            total_ingested_bytes=slot.total_ingested_bytes,
            total_drained_bytes=slot.total_drained_bytes,
            chunks_received=slot.chunks_received,
        )
