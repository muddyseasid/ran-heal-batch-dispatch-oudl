"""End-to-end orchestrator wiring all RAN self-healing streaming subsystems."""

from __future__ import annotations

import json
import random
import tempfile
import threading
import time
import tracemalloc
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ran_heal_frames.cell_stream_mux import (
    CellStreamMux,
    MuxConfig,
    SessionNotRegisteredError,
)
from ran_heal_frames.corrupt_script_vault import CorruptScriptVault, VaultFaultCode
from ran_heal_frames.dispatch_gate_policy import DispatchGatePolicy, GateConfig
from ran_heal_frames.heal_script_fsm import FsmFaultCode, HealScriptFsm
from ran_heal_frames.multibyte_utf8_stitch import Utf8StreamStitcher
from ran_heal_frames.ne_conflict_checker import ConflictCheckConfig, NeConflictChecker
from ran_heal_frames.sse_frame_lexer import LexerConfig, LexerFaultCode, SseFrameLexer
from ran_heal_frames.tower_checkpoint_db import TowerCheckpointStore

FALLBACK_DEFAULTS: dict[str, Any] = {
    "stream_limits": {
        "max_session_buffer_bytes": 65536,
        "max_total_buffer_bytes": 1048576,
        "max_frame_bytes": 32768,
        "max_line_bytes": 16384,
        "max_nesting_depth": 12,
    },
    "dispatch_policy": {
        "lease_ttl_seconds": 300,
        "require_rollback_for_disruptive": True,
        "max_cluster_concurrent_disruptive": 2,
        "tx_power_dbm_range": [10.0, 46.0],
        "tilt_deg_range": [0.0, 15.0],
    },
    "default_topology": {
        "version": 1,
        "cluster_id": "ran-north-01",
        "description": "华北 5G SA 宏站初始邻区拓扑与白名单策略",
        "allowed_nes": [
            "gNB-BJ-001",
            "gNB-BJ-002",
            "gNB-BJ-003",
            "gNB-BJ-004",
            "gNB-TJ-010",
            "gNB-TJ-011",
        ],
        "neighbors": {
            "gNB-BJ-001": ["gNB-BJ-002", "gNB-BJ-003"],
            "gNB-BJ-002": ["gNB-BJ-001", "gNB-BJ-004"],
            "gNB-BJ-003": ["gNB-BJ-001"],
            "gNB-BJ-004": ["gNB-BJ-002"],
            "gNB-TJ-010": ["gNB-TJ-011"],
            "gNB-TJ-011": ["gNB-TJ-010"],
        },
        "allowed_commands": [
            "kpi_probe",
            "vswr_scan",
            "rru_temp_read",
            "log_tail",
            "tx_power_adjust",
            "tilt_adjust",
            "reset_rru",
            "reboot_bbu",
            "cell_lock",
            "pci_reassign",
        ],
        "disruptive_commands": [
            "reset_rru",
            "reboot_bbu",
            "cell_lock",
            "pci_reassign",
        ],
        "max_cluster_disruptive": 2,
    },
}


def load_default_config(config_path: str | Path | None = None) -> dict[str, Any]:
    candidates: list[Path] = []
    if config_path is not None:
        candidates.append(Path(config_path))
    candidates.append(Path(__file__).resolve().parents[2] / "config" / "defaults.json")
    for path in candidates:
        if path.is_file():
            return json.loads(path.read_text(encoding="utf-8"))
    return json.loads(json.dumps(FALLBACK_DEFAULTS))


@dataclass
class _ActiveStreamRuntime:
    session_id: str
    ne_id: str
    locked_topology_version: int
    locked_policy_epoch: int
    stitcher: Utf8StreamStitcher
    lexer: SseFrameLexer
    fsm: HealScriptFsm
    finished: bool = False


class RanHealPipeline:
    """Coordinates stream multiplexing, parsing, conflict checking, and WAL commits."""

    def __init__(
        self,
        data_dir: str | Path,
        config: dict[str, Any] | None = None,
    ) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.config = config or load_default_config()
        limits = self.config.get("stream_limits", {})
        policy = self.config.get("dispatch_policy", {})
        tx_range = policy.get("tx_power_dbm_range", [10.0, 46.0])
        tilt_range = policy.get("tilt_deg_range", [0.0, 15.0])

        self.store = TowerCheckpointStore(self.data_dir / "ran_heal_frames.sqlite3")
        self.store.ensure_default_topology(self.config.get("default_topology", FALLBACK_DEFAULTS["default_topology"]))

        self.mux = CellStreamMux(
            self.store,
            MuxConfig(
                max_session_buffer_bytes=int(limits.get("max_session_buffer_bytes", 65536)),
                max_total_buffer_bytes=int(limits.get("max_total_buffer_bytes", 1048576)),
            ),
        )
        self.vault = CorruptScriptVault(store=self.store)
        self.conflict_checker = NeConflictChecker(
            self.store,
            ConflictCheckConfig(
                require_rollback_for_disruptive=bool(
                    policy.get("require_rollback_for_disruptive", True)
                ),
                tx_power_min_dbm=float(tx_range[0]),
                tx_power_max_dbm=float(tx_range[1]),
                tilt_min_deg=float(tilt_range[0]),
                tilt_max_deg=float(tilt_range[1]),
            ),
        )
        self.gate = DispatchGatePolicy(
            store=self.store,
            conflict_checker=self.conflict_checker,
            vault=self.vault,
            config=GateConfig(lease_ttl_seconds=float(policy.get("lease_ttl_seconds", 300))),
        )
        self._lexer_config = LexerConfig(
            max_line_bytes=int(limits.get("max_line_bytes", 16384)),
            max_frame_bytes=int(limits.get("max_frame_bytes", 32768)),
            max_nesting_depth=int(limits.get("max_nesting_depth", 12)),
        )
        self._lock = threading.RLock()
        self._sessions: dict[str, _ActiveStreamRuntime] = {}

    def close(self) -> None:
        self.store.close()

    def open_session(self, session_id: str, ne_id: str) -> dict[str, Any]:
        with self._lock:
            mux_info = self.mux.open_session(session_id, ne_id)
            runtime = _ActiveStreamRuntime(
                session_id=session_id,
                ne_id=ne_id,
                locked_topology_version=mux_info.locked_topology_version,
                locked_policy_epoch=mux_info.locked_policy_epoch,
                stitcher=Utf8StreamStitcher(strip_leading_bom=True),
                lexer=SseFrameLexer(self._lexer_config),
                fsm=HealScriptFsm(
                    session_id=session_id,
                    topology_version=mux_info.locked_topology_version,
                    max_nesting_depth=self._lexer_config.max_nesting_depth,
                ),
            )
            self._sessions[session_id] = runtime
            self.gate.register_session(
                session_id=session_id,
                ne_id=ne_id,
                locked_topology_version=mux_info.locked_topology_version,
                locked_policy_epoch=mux_info.locked_policy_epoch,
            )
            return mux_info.to_dict()

    def feed_bytes(self, session_id: str, chunk: bytes) -> dict[str, Any]:
        with self._lock:
            rt = self._require_runtime(session_id)
            receipt = self.mux.push_chunk(session_id, chunk)
            early_emitted: list[dict[str, Any]] = []
            committed_orders: list[dict[str, Any]] = []
            quarantined: list[dict[str, Any]] = []

            if receipt.topology_stale:
                purged = self.gate.invalidate_session_on_topology_change(
                    session_id, byte_watermark=receipt.total_ingested_bytes
                )
                quarantined.extend(rec.to_dict() for rec in purged)
                chunk_rec = self.vault.quarantine(
                    session_id=session_id,
                    ne_id=rt.ne_id,
                    topology_version=rt.locked_topology_version,
                    fault_code=VaultFaultCode.STALE_TOPOLOGY_VERSION,
                    byte_offset=receipt.total_ingested_bytes,
                    raw_excerpt=chunk[:160],
                    detail="Rejected incoming stream chunk after topology policy version change",
                )
                quarantined.append(chunk_rec.to_dict())
                return {
                    "session_id": session_id,
                    "topology_stale": True,
                    "bytes_consumed": 0,
                    "fsm_state": rt.fsm.state.value,
                    "early_emitted": early_emitted,
                    "committed_orders": committed_orders,
                    "quarantined": quarantined,
                }

            raw = self.mux.drain_bytes(session_id)
            span = rt.stitcher.feed(raw)
            for fault in span.faults:
                rec = self.vault.quarantine(
                    session_id=session_id,
                    ne_id=rt.ne_id,
                    topology_version=rt.locked_topology_version,
                    fault_code=VaultFaultCode.UTF8_CORRUPT,
                    byte_offset=fault.byte_offset,
                    raw_excerpt=fault.raw_hex,
                    detail=f"{fault.kind.value}: {fault.detail}",
                )
                quarantined.append(rec.to_dict())

            lex_out = rt.lexer.feed_span(span)
            self._handle_lexer_faults(rt, lex_out.faults, quarantined)
            self._process_frames(rt, lex_out.frames, early_emitted, committed_orders, quarantined)

            return {
                "session_id": session_id,
                "topology_stale": False,
                "bytes_consumed": len(raw),
                "fsm_state": rt.fsm.state.value,
                "early_emitted": early_emitted,
                "committed_orders": committed_orders,
                "quarantined": quarantined,
            }

    def finish_session(self, session_id: str) -> dict[str, Any]:
        with self._lock:
            rt = self._require_runtime(session_id)
            early_emitted: list[dict[str, Any]] = []
            committed_orders: list[dict[str, Any]] = []
            quarantined: list[dict[str, Any]] = []

            if not rt.finished:
                eof_span = rt.stitcher.flush_eof()
                for fault in eof_span.faults:
                    rec = self.vault.quarantine(
                        session_id=session_id,
                        ne_id=rt.ne_id,
                        topology_version=rt.locked_topology_version,
                        fault_code=VaultFaultCode.UTF8_CORRUPT,
                        byte_offset=fault.byte_offset,
                        raw_excerpt=fault.raw_hex,
                        detail=f"{fault.kind.value}: {fault.detail}",
                    )
                    quarantined.append(rec.to_dict())
                if eof_span.text:
                    tail_lex = rt.lexer.feed_span(eof_span)
                    self._handle_lexer_faults(rt, tail_lex.faults, quarantined)
                    self._process_frames(rt, tail_lex.frames, early_emitted, committed_orders, quarantined)

                eof_lex = rt.lexer.flush_eof()
                self._handle_lexer_faults(rt, eof_lex.faults, quarantined)
                self._process_frames(rt, eof_lex.frames, early_emitted, committed_orders, quarantined)

                stats = rt.stitcher.stats()
                fsm_eof_fault = rt.fsm.finalize_eof(stats.chars_emitted)
                if fsm_eof_fault is not None:
                    rec = self.vault.quarantine(
                        session_id=session_id,
                        ne_id=rt.ne_id,
                        topology_version=rt.locked_topology_version,
                        fault_code=VaultFaultCode.TRUNCATED_EOF,
                        byte_offset=stats.bytes_consumed,
                        raw_excerpt=fsm_eof_fault.raw_excerpt,
                        detail=f"{fsm_eof_fault.code.value}: {fsm_eof_fault.detail}",
                    )
                    quarantined.append(rec.to_dict())

                uncommitted = self.gate.flush_uncommitted_eof(
                    session_id, byte_watermark=stats.bytes_consumed
                )
                quarantined.extend(rec.to_dict() for rec in uncommitted)
                self.mux.close_session(session_id, frame_watermark=rt.fsm.summary()["frames_accepted"])
                rt.finished = True

            gate_report = self.gate.report_session(session_id)
            all_vault = self.vault.list_records(session_id)
            return {
                "session_id": session_id,
                "ne_id": rt.ne_id,
                "locked_topology_version": rt.locked_topology_version,
                "fsm_summary": rt.fsm.summary(),
                "stitcher_stats": rt.stitcher.stats().to_dict(),
                "early_emitted": [item.to_dict() for item in gate_report.early_emitted],
                "committed_orders": [item.to_dict() for item in gate_report.committed_orders],
                "quarantined": [item.to_dict() for item in all_vault],
                "session_checkpoint": self.store.get_session(session_id).to_dict(),
            }

    def publish_topology(
        self,
        expected_version: int,
        cluster_id: str,
        description: str,
        allowed_nes: list[str],
        neighbors: dict[str, list[str]],
        allowed_commands: list[str],
        disruptive_commands: list[str],
        max_cluster_disruptive: int = 2,
    ) -> dict[str, Any]:
        with self._lock:
            topo = self.store.publish_topology(
                expected_version=expected_version,
                cluster_id=cluster_id,
                description=description,
                allowed_nes=allowed_nes,
                neighbors=neighbors,
                allowed_commands=allowed_commands,
                disruptive_commands=disruptive_commands,
                max_cluster_disruptive=max_cluster_disruptive,
            )
            stale_ids = self.mux.invalidate_stale_sessions()
            purged_total = 0
            for sid in stale_ids:
                purged_total += len(self.gate.invalidate_session_on_topology_change(sid))
            return {
                "topology": topo.to_dict(),
                "invalidated_sessions": stale_ids,
                "purged_uncommitted_actions": purged_total,
            }

    def rollback_topology(self, expected_version: int, target_version: int) -> dict[str, Any]:
        with self._lock:
            topo = self.store.rollback_topology(
                expected_version=expected_version,
                target_version=target_version,
            )
            stale_ids = self.mux.invalidate_stale_sessions()
            purged_total = 0
            for sid in stale_ids:
                purged_total += len(self.gate.invalidate_session_on_topology_change(sid))
            return {
                "topology": topo.to_dict(),
                "invalidated_sessions": stale_ids,
                "purged_uncommitted_actions": purged_total,
            }

    def health_snapshot(self) -> dict[str, Any]:
        topo = self.store.get_active_topology()
        return {
            "ok": True,
            "service": "ran_heal_frames",
            "active_topology_version": topo.version,
            "active_policy_epoch": topo.policy_epoch,
            "mux": self.mux.snapshot().to_dict(),
            "committed_orders": len(self.store.list_orders()),
            "active_leases": len(self.store.list_active_leases()),
            "quarantined_records": len(self.store.list_quarantine()),
        }

    def _handle_lexer_faults(
        self,
        rt: _ActiveStreamRuntime,
        faults: tuple[Any, ...],
        quarantined: list[dict[str, Any]],
    ) -> None:
        direct_codes = {
            LexerFaultCode.FRAME_OVERFLOW: VaultFaultCode.FRAME_OVERFLOW,
            LexerFaultCode.LINE_OVERFLOW: VaultFaultCode.FRAME_OVERFLOW,
            LexerFaultCode.TRUNCATED_EOF_FRAME: VaultFaultCode.TRUNCATED_EOF,
            LexerFaultCode.INVALID_RETRY_FIELD: VaultFaultCode.MALFORMED_JSON,
        }
        byte_pos = rt.stitcher.stats().bytes_consumed
        for fault in faults:
            vcode = direct_codes.get(fault.code)
            if vcode is None:
                continue
            rec = self.vault.quarantine(
                session_id=rt.session_id,
                ne_id=rt.ne_id,
                topology_version=rt.locked_topology_version,
                fault_code=vcode,
                byte_offset=byte_pos,
                raw_excerpt=fault.raw_excerpt,
                detail=f"{fault.code.value}: {fault.detail}",
            )
            quarantined.append(rec.to_dict())

    def _process_frames(
        self,
        rt: _ActiveStreamRuntime,
        frames: tuple[Any, ...],
        early_emitted: list[dict[str, Any]],
        committed_orders: list[dict[str, Any]],
        quarantined: list[dict[str, Any]],
    ) -> None:
        byte_pos = rt.stitcher.stats().bytes_consumed
        for frame in frames:
            step = rt.fsm.consume_frame(frame)
            if step.fault is not None:
                vcode = self._map_fsm_fault(step.fault.code)
                rec = self.vault.quarantine(
                    session_id=rt.session_id,
                    ne_id=rt.ne_id,
                    topology_version=rt.locked_topology_version,
                    fault_code=vcode,
                    byte_offset=byte_pos,
                    raw_excerpt=step.fault.raw_excerpt,
                    detail=f"{step.fault.code.value}: {step.fault.detail}",
                )
                quarantined.append(rec.to_dict())
                continue

            if step.event is not None:
                gate_res = self.gate.process_event(step.event, byte_watermark=byte_pos)
                early_emitted.extend(item.to_dict() for item in gate_res.early_emitted)
                committed_orders.extend(item.to_dict() for item in gate_res.committed_orders)
                quarantined.extend(item.to_dict() for item in gate_res.quarantined)

    @staticmethod
    def _map_fsm_fault(code: FsmFaultCode) -> VaultFaultCode:
        if code == FsmFaultCode.NESTING_DEPTH_EXCEEDED:
            return VaultFaultCode.NESTING_OVERFLOW
        if code == FsmFaultCode.MALFORMED_JSON_PAYLOAD:
            return VaultFaultCode.MALFORMED_JSON
        return VaultFaultCode.ILLEGAL_FSM_TRANSITION

    def _require_runtime(self, session_id: str) -> _ActiveStreamRuntime:
        rt = self._sessions.get(session_id)
        if rt is None:
            raise SessionNotRegisteredError(f"Session {session_id} not opened in pipeline")
        return rt


def build_sample_heal_stream(ne_id: str, action_cmd: str = "reboot_bbu") -> bytes:
    """Construct a realistic BOM + CRLF/LF + CJK/Emoji + multiline escaped SSE stream."""
    chunks = [
        "\ufeff",
        ": keepalive-ran-controller\r\n",
        "id: evt-1\r\n",
        "event: alarm_ctx\r\n",
        (
            'data: {"alarm_id":"ALM-5G-901","ne_id":"'
            + ne_id
            + '","cell_id":"CELL-NR-01","severity":"major",'
            + '"summary":"射频通道驻波比告警 📡 e\u0301 \\"RRU-A\\" 过温"}\r\n\r\n'
        ),
        "id: evt-2\n",
        "event: diag_metric\n",
        'data: {"ne_id":"' + ne_id + '","metric":"vswr_ratio","value":2.65,"unit":"ratio"}\n\n',
        "id: evt-3\r\n",
        "event: heal_action\r\n",
        'data: {"action_seq":1,"ne_id":"' + ne_id + '","command":"kpi_probe",\r\n',
        'data: "params":{"window_sec":30,"note":"巡检\\"前采样"},"risk_level":"low"}\r\n\r\n',
        "id: evt-4\n",
        "event: heal_action\n",
        'data: {"action_seq":2,"ne_id":"' + ne_id + '","command":"' + action_cmd + '",\n',
        'data: "params":{"slot":2,"tx_power_dbm":38.5,"tilt_deg":6.0,"reason":"驻波恢复"},\n',
        'data: "risk_level":"high"}\n\n',
        "id: evt-5\r\n",
        "event: rollback_step\r\n",
        'data: {"for_action_seq":2,"ne_id":"' + ne_id + '","rollback_command":"tx_power_adjust",\r\n',
        'data: "params":{"tx_power_dbm":35.0}}\r\n\r\n',
        "id: evt-6\n",
        "event: session_seal\n",
        'data: {"total_actions":2}\n\n',
    ]
    return "".join(chunks).encode("utf-8")


def slice_bytes(raw: bytes, mode: str, seed: int = 42) -> list[bytes]:
    if mode == "whole":
        return [raw]
    if mode == "single_byte":
        return [raw[i : i + 1] for i in range(len(raw))]
    rng = random.Random(seed)
    parts: list[bytes] = []
    pos = 0
    n = len(raw)
    while pos < n:
        step = rng.randint(1, 17)
        parts.append(raw[pos : pos + step])
        pos += step
    return parts


def run_demo_workflow(data_dir: str | Path) -> dict[str, Any]:
    pipeline = RanHealPipeline(data_dir)
    try:
        # Release any stale lease left over by a previous demo run on the same data_dir.
        for lease in pipeline.store.list_active_leases():
            if lease.session_id.startswith("sess-demo-"):
                pipeline.store.release_lease(lease.ne_id, lease.session_id)

        # 1. Primary station gNB-BJ-001 completes early-emit telemetry + buffered reboot_bbu.
        s1 = f"sess-demo-bj1-{int(time.time() * 1000)}"
        pipeline.open_session(s1, "gNB-BJ-001")
        raw1 = build_sample_heal_stream("gNB-BJ-001", "reboot_bbu")
        for piece in slice_bytes(raw1, "random", seed=101):
            pipeline.feed_bytes(s1, piece)
        r1 = pipeline.finish_session(s1)

        # 2. Xn neighbor gNB-BJ-002 attempts concurrent reset_rru -> blocked by neighbor mutex.
        s2 = f"sess-demo-bj2-{int(time.time() * 1000)}"
        pipeline.open_session(s2, "gNB-BJ-002")
        raw2 = build_sample_heal_stream("gNB-BJ-002", "reset_rru")
        for piece in slice_bytes(raw2, "random", seed=202):
            pipeline.feed_bytes(s2, piece)
        r2 = pipeline.finish_session(s2)

        # 3. Topology upgrade + rollback invalidates uncommitted buffered action on gNB-TJ-010.
        s3 = f"sess-demo-tj10-{int(time.time() * 1000)}"
        pipeline.open_session(s3, "gNB-TJ-010")
        partial_tj = (
            'event: alarm_ctx\ndata: {"alarm_id":"ALM-TJ-1","ne_id":"gNB-TJ-010",'
            '"cell_id":"CELL-TJ-1","severity":"minor","summary":"时延抖动"}\n\n'
            'event: heal_action\ndata: {"action_seq":1,"ne_id":"gNB-TJ-010",'
            '"command":"cell_lock","params":{"tx_power_dbm":32.0},"risk_level":"high"}\n\n'
        ).encode("utf-8")
        pipeline.feed_bytes(s3, partial_tj)
        active = pipeline.store.get_active_topology()
        pub_res = pipeline.publish_topology(
            expected_version=active.version,
            cluster_id=active.cluster_id,
            description="临时扩容邻区拓扑",
            allowed_nes=list(active.allowed_nes),
            neighbors={k: list(v) for k, v in active.neighbors.items()},
            allowed_commands=list(active.allowed_commands),
            disruptive_commands=list(active.disruptive_commands),
            max_cluster_disruptive=active.max_cluster_disruptive,
        )
        rb_res = pipeline.rollback_topology(
            expected_version=pub_res["topology"]["version"],
            target_version=active.version,
        )
        pipeline.feed_bytes(s3, b'event: session_seal\ndata: {"total_actions":1}\n\n')
        r3 = pipeline.finish_session(s3)

        return {
            "ok": True,
            "primary_session": {
                "session_id": s1,
                "early_emitted": len(r1["early_emitted"]),
                "committed_orders": len(r1["committed_orders"]),
                "quarantined": len(r1["quarantined"]),
            },
            "neighbor_conflict_session": {
                "session_id": s2,
                "early_emitted": len(r2["early_emitted"]),
                "committed_orders": len(r2["committed_orders"]),
                "quarantined": len(r2["quarantined"]),
                "conflict_details": [q["detail"] for q in r2["quarantined"]],
            },
            "topology_rollback_session": {
                "session_id": s3,
                "published_version": pub_res["topology"]["version"],
                "rolled_back_to": rb_res["topology"]["version"],
                "committed_orders": len(r3["committed_orders"]),
                "quarantined": len(r3["quarantined"]),
            },
            "health": pipeline.health_snapshot(),
        }
    finally:
        pipeline.close()


def run_benchmark(items: int = 600, data_dir: str | Path | None = None) -> dict[str, Any]:
    count = max(20, int(items))
    with tempfile.TemporaryDirectory(prefix="ran_heal_bench_") as tmp_dir:
        base_dir = Path(data_dir) if data_dir is not None else Path(tmp_dir)
        pipeline = RanHealPipeline(base_dir)
        try:
            sess_id = f"bench-{int(time.time() * 1000)}"
            pipeline.open_session(sess_id, "gNB-BJ-001")
            header = (
                '\ufeffevent: alarm_ctx\r\ndata: {"alarm_id":"ALM-BENCH","ne_id":"gNB-BJ-001",'
                '"cell_id":"CELL-01","severity":"minor","summary":"压测基站自愈流 📡"}\r\n\r\n'
            ).encode("utf-8")

            tracemalloc.start()
            t0 = time.perf_counter()
            pipeline.feed_bytes(sess_id, header)
            latencies_ms: list[float] = []
            rng = random.Random(2026)

            for idx in range(count):
                frame_bytes = (
                    f"id: b-{idx}\r\n"
                    f"event: diag_metric\n"
                    f'data: {{"ne_id":"gNB-BJ-001","metric":"sinr_db","value":{12.5 + (idx % 10) * 0.2:.2f},'
                    f'"unit":"dB","note":"小区扇区#{idx} \\"稳态\\""}}\r\n\r\n'
                ).encode("utf-8")
                split_at = rng.randint(1, max(1, len(frame_bytes) - 1))
                ft0 = time.perf_counter()
                pipeline.feed_bytes(sess_id, frame_bytes[:split_at])
                pipeline.feed_bytes(sess_id, frame_bytes[split_at:])
                latencies_ms.append((time.perf_counter() - ft0) * 1000.0)

            pipeline.feed_bytes(sess_id, b'event: session_seal\ndata: {"total_actions":0}\n\n')
            report = pipeline.finish_session(sess_id)
            elapsed_s = max(1e-6, time.perf_counter() - t0)
            _cur_bytes, peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()

            latencies_ms.sort()
            p95_idx = min(len(latencies_ms) - 1, int(len(latencies_ms) * 0.95))
            return {
                "ok": True,
                "items": count,
                "frames_emitted": len(report["early_emitted"]),
                "elapsed_ms": round(elapsed_s * 1000.0, 2),
                "throughput_frames_per_sec": round((count + 1) / elapsed_s, 1),
                "p95_frame_latency_ms": round(latencies_ms[p95_idx], 4),
                "peak_memory_kib": round(peak_bytes / 1024.0, 2),
                "quarantined": len(report["quarantined"]),
            }
        finally:
            pipeline.close()


def _canonical_session_output(report: dict[str, Any]) -> dict[str, Any]:
    return {
        "early_emitted": [
            {
                "frame_index": item["frame_index"],
                "event_kind": item["event_kind"],
                "ne_id": item["ne_id"],
                "payload": item["payload"],
            }
            for item in report["early_emitted"]
        ],
        "committed_orders": [
            {
                "action_seq": item["action_seq"],
                "ne_id": item["ne_id"],
                "command": item["command"],
                "params": item["params"],
                "rollback": item["rollback"],
                "topology_version": item["topology_version"],
            }
            for item in report["committed_orders"]
        ],
        "quarantined_codes": [item["fault_code"] for item in report["quarantined"]],
        "fsm_state": report["fsm_summary"]["state"],
        "chars_emitted": report["stitcher_stats"]["chars_emitted"],
        "bom_stripped": report["stitcher_stats"]["bom_stripped"],
    }


def run_fuzz_suite(
    seed: int = 42, iterations: int = 40, data_dir: str | Path | None = None
) -> dict[str, Any]:
    rng = random.Random(seed)
    iters = max(5, int(iterations))
    equivalence_passed = 0
    adversarial_quarantined = 0
    resync_recovered = 0
    dirty_commits = 0

    for i in range(iters):
        ne_id = "gNB-BJ-001" if i % 2 == 0 else "gNB-TJ-010"
        raw = build_sample_heal_stream(ne_id, "reboot_bbu" if i % 2 == 0 else "reset_rru")
        outputs: dict[str, dict[str, Any]] = {}
        for mode in ("whole", "single_byte", "random"):
            with tempfile.TemporaryDirectory(prefix="ran_heal_fuzz_eq_") as tmp:
                pipe = RanHealPipeline(tmp)
                try:
                    sid = f"eq-{i}"
                    pipe.open_session(sid, ne_id)
                    for part in slice_bytes(raw, mode, seed=seed + i):
                        pipe.feed_bytes(sid, part)
                    outputs[mode] = _canonical_session_output(pipe.finish_session(sid))
                finally:
                    pipe.close()
        if outputs["whole"] == outputs["single_byte"] == outputs["random"]:
            equivalence_passed += 1

    # Adversarial cases: invalid UTF-8 surrogates, deep nesting, injection, truncated EOF, resync.
    with tempfile.TemporaryDirectory(prefix="ran_heal_fuzz_adv_") as tmp:
        pipe = RanHealPipeline(tmp)
        try:
            adv_sid = "adv-corrupt-1"
            pipe.open_session(adv_sid, "gNB-BJ-003")
            deep_nested = '{"a":' * 16 + "1" + "}" * 16
            corrupt_stream = (
                b'\xef\xbb\xbfevent: alarm_ctx\r\n'
                b'data: {"alarm_id":"ALM-ADV","ne_id":"gNB-BJ-003","cell_id":"C3","severity":"major","summary":"\xed\xa0\x80\xe5\x91\x8a\xe8\xad\xa6"}\r\n\r\n'
                b'event: diag_note\ndata: ' + deep_nested.encode("ascii") + b"\n\n"
                b'event: heal_action\ndata: {"action_seq":1,"ne_id":"gNB-BJ-003","command":"reboot_bbu","params":{"note":"ok; rm -rf /"},"risk_level":"high"}\n\n'
                b'event: heal_action\ndata: {"action_seq":2,"ne_id":"gNB-BJ-003","command":"reset_rru","params":{"slot":1},"risk_level":"high"}\n\n'
                b'event: rollback_step\ndata: {"for_action_seq":2'
            )
            for piece in slice_bytes(corrupt_stream, "random", seed=seed + 999):
                pipe.feed_bytes(adv_sid, piece)
            adv_report = pipe.finish_session(adv_sid)
            adversarial_quarantined = len(adv_report["quarantined"])
            dirty_commits = len(adv_report["committed_orders"])

            broken_wire = (
                b"event: broken\ndata: {unclosed\xff\xfegarbage\r\n\r\n"
                b'event: diag_metric\ndata: {"ne_id":"gNB-BJ-003","metric":"rsrp","value":-85,"unit":"dBm"}\n\n'
            )
            resync = pipe.vault.resync_stream(broken_wire, start_pos=0)
            if resync.found and broken_wire[resync.resume_offset :].startswith(b"event: diag_metric"):
                resync_recovered += 1
        finally:
            pipe.close()

    ok = (
        equivalence_passed == iters
        and adversarial_quarantined >= 4
        and dirty_commits == 0
        and resync_recovered == 1
    )
    return {
        "ok": ok,
        "seed": seed,
        "iterations": iters,
        "split_equivalence_passed": equivalence_passed,
        "adversarial_quarantined": adversarial_quarantined,
        "dirty_commits": dirty_commits,
        "resync_recovered": resync_recovered,
    }
