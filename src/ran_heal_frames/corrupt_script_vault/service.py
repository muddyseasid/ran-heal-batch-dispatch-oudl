"""Quarantine storage, command-injection detector, and SSE boundary resynchronizer."""

from __future__ import annotations

import hashlib
import re
import time
from collections import deque
from typing import Any

from ran_heal_frames.tower_checkpoint_db.service import TowerCheckpointStore

from .contracts import InjectionFinding, ResyncResult, VaultFaultCode, VaultRecord

INJECTION_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("SHELL_CHAIN", re.compile(r"(?:;|&&|\|\|)")),
    ("SUBSHELL_SUBST", re.compile(r"(?:\$\([^)]*\)|`[^`]*`)")),
    ("PIPE_EXEC", re.compile(r"\|\s*(?:sh|bash|zsh|python|nc|curl|wget)\b", re.I)),
    ("PATH_TRAVERSAL", re.compile(r"(?:\.\./|\.\.\\)")),
    ("DESTRUCTIVE_CMD", re.compile(r"\b(?:rm\s+-rf|mkfs|dd\s+if=|shutdown\s+-h)\b", re.I)),
    ("NULL_BYTE", re.compile(r"\x00")),
)

SSE_VALID_MARKERS: tuple[bytes, ...] = (
    b"event:",
    b"id:",
    b"data:",
    b"retry:",
    b":",
)


class CorruptScriptVault:
    """Isolates corrupt or unsafe frames without tainting subsequent stream frames."""

    def __init__(
        self,
        store: TowerCheckpointStore | None = None,
        max_memory_records: int = 500,
    ) -> None:
        self._store = store
        self._records: deque[VaultRecord] = deque(maxlen=max(16, int(max_memory_records)))

    def sanitize_excerpt(self, raw: str | bytes, max_len: int = 200) -> str:
        if isinstance(raw, bytes):
            text = raw.decode("utf-8", errors="replace")
        else:
            text = str(raw)
        cleaned = "".join(
            ch if (ch >= " " or ch in ("\t", "\n")) else f"\\x{ord(ch):02x}"
            for ch in text
        )
        return cleaned[:max_len]

    def inspect_for_injection(
        self, command: str, params: dict[str, Any] | None = None, max_depth: int = 10
    ) -> InjectionFinding | None:
        cmd_hit = self._match_string("command", command)
        if cmd_hit is not None:
            return cmd_hit
        if params is None:
            return None
        return self._walk_payload("params", params, depth=0, max_depth=max_depth)

    def _walk_payload(
        self, path: str, value: Any, depth: int, max_depth: int
    ) -> InjectionFinding | None:
        if depth > max_depth:
            return InjectionFinding(
                field_path=path,
                signature="EXCESSIVE_PARAM_DEPTH",
                matched_value=f"depth>{max_depth}",
            )
        if isinstance(value, str):
            return self._match_string(path, value)
        if isinstance(value, dict):
            for key, item in value.items():
                key_hit = self._match_string(f"{path}.<key>", str(key))
                if key_hit is not None:
                    return key_hit
                hit = self._walk_payload(f"{path}.{key}", item, depth + 1, max_depth)
                if hit is not None:
                    return hit
            return None
        if isinstance(value, (list, tuple)):
            for index, item in enumerate(value):
                hit = self._walk_payload(f"{path}[{index}]", item, depth + 1, max_depth)
                if hit is not None:
                    return hit
        return None

    @staticmethod
    def _match_string(field_path: str, text: str) -> InjectionFinding | None:
        for signature, pattern in INJECTION_PATTERNS:
            if pattern.search(text):
                return InjectionFinding(
                    field_path=field_path,
                    signature=signature,
                    matched_value=text[:120],
                )
        return None

    def quarantine(
        self,
        session_id: str,
        ne_id: str,
        topology_version: int,
        fault_code: VaultFaultCode,
        byte_offset: int,
        raw_excerpt: str | bytes,
        detail: str,
    ) -> VaultRecord:
        safe_excerpt = self.sanitize_excerpt(raw_excerpt)
        if self._store is not None:
            persisted = self._store.record_quarantine(
                session_id=session_id,
                ne_id=ne_id,
                topology_version=topology_version,
                fault_code=fault_code.value,
                byte_offset=byte_offset,
                raw_excerpt=safe_excerpt,
                detail=detail,
            )
            record = VaultRecord(
                entry_id=persisted.entry_id,
                session_id=persisted.session_id,
                ne_id=persisted.ne_id,
                topology_version=persisted.topology_version,
                fault_code=fault_code,
                byte_offset=persisted.byte_offset,
                raw_excerpt=persisted.raw_excerpt,
                detail=persisted.detail,
                created_at=persisted.created_at,
            )
        else:
            now = time.time()
            seed = f"{session_id}|{fault_code.value}|{byte_offset}|{now:.6f}|{safe_excerpt[:48]}"
            entry_id = f"QR-{hashlib.sha256(seed.encode('utf-8')).hexdigest()[:12]}"
            record = VaultRecord(
                entry_id=entry_id,
                session_id=session_id,
                ne_id=ne_id,
                topology_version=int(topology_version),
                fault_code=fault_code,
                byte_offset=int(byte_offset),
                raw_excerpt=safe_excerpt,
                detail=detail,
                created_at=now,
            )
        self._records.append(record)
        return record

    def list_records(self, session_id: str | None = None) -> list[VaultRecord]:
        if session_id is None:
            return list(self._records)
        return [rec for rec in self._records if rec.session_id == session_id]

    def counts_by_code(self, session_id: str | None = None) -> dict[str, int]:
        counts: dict[str, int] = {}
        for rec in self.list_records(session_id):
            key = rec.fault_code.value
            counts[key] = counts.get(key, 0) + 1
        return counts

    def resync_stream(self, raw_bytes: bytes, start_pos: int = 0) -> ResyncResult:
        """Scan past a corrupt payload to locate the next clean SSE frame boundary."""
        n = len(raw_bytes)
        cursor = max(0, min(int(start_pos), n))
        best_offset: int | None = None
        best_marker = ""

        # Check all standard blank-line boundaries (\n\n, \r\n\r\n, \r\r) followed by a valid field.
        delimiters = (b"\r\n\r\n", b"\n\n", b"\r\r")
        search_pos = cursor
        while search_pos < n:
            nearest = -1
            delim_len = 0
            for delim in delimiters:
                idx = raw_bytes.find(delim, search_pos)
                if idx != -1 and (nearest == -1 or idx < nearest):
                    nearest = idx
                    delim_len = len(delim)
            if nearest == -1:
                break
            candidate = nearest + delim_len
            while candidate < n and raw_bytes[candidate] in (0x0A, 0x0D):
                candidate += 1
            if candidate >= n:
                break
            tail = raw_bytes[candidate : candidate + 8]
            matched_prefix = next((m for m in SSE_VALID_MARKERS if tail.startswith(m)), None)
            if matched_prefix is not None:
                best_offset = candidate
                best_marker = matched_prefix.decode("ascii")
                break
            search_pos = candidate

        if best_offset is None:
            return ResyncResult(
                found=False,
                resume_offset=n,
                skipped_bytes=n - cursor,
                marker_prefix="",
                skipped_excerpt=self.sanitize_excerpt(raw_bytes[cursor : cursor + 120]),
            )

        return ResyncResult(
            found=True,
            resume_offset=best_offset,
            skipped_bytes=best_offset - cursor,
            marker_prefix=best_marker,
            skipped_excerpt=self.sanitize_excerpt(raw_bytes[cursor : min(best_offset, cursor + 120)]),
        )
