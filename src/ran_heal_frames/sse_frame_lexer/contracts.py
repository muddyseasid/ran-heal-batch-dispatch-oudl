"""Typed contracts for SSE wire frames, lexer limits, and JSON pre-scan faults."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class LexerFaultCode(str, Enum):
    FRAME_OVERFLOW = "FRAME_OVERFLOW"
    LINE_OVERFLOW = "LINE_OVERFLOW"
    INVALID_RETRY_FIELD = "INVALID_RETRY_FIELD"
    TRUNCATED_EOF_FRAME = "TRUNCATED_EOF_FRAME"
    UNCLOSED_JSON_STRING = "UNCLOSED_JSON_STRING"
    UNBALANCED_JSON_NESTING = "UNBALANCED_JSON_NESTING"
    NESTING_DEPTH_EXCEEDED = "NESTING_DEPTH_EXCEEDED"
    INVALID_ESCAPE_SEQUENCE = "INVALID_ESCAPE_SEQUENCE"


@dataclass(frozen=True)
class LexerConfig:
    max_line_bytes: int = 16384
    max_frame_bytes: int = 32768
    max_nesting_depth: int = 12


@dataclass(frozen=True)
class JsonScanSnapshot:
    balanced: bool
    in_string: bool
    max_depth: int
    current_depth: int
    error_code: LexerFaultCode | None
    error_detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "balanced": self.balanced,
            "in_string": self.in_string,
            "max_depth": self.max_depth,
            "current_depth": self.current_depth,
            "error_code": self.error_code.value if self.error_code else None,
            "error_detail": self.error_detail,
        }


@dataclass(frozen=True)
class LexerFault:
    code: LexerFaultCode
    char_offset: int
    raw_excerpt: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code.value,
            "char_offset": self.char_offset,
            "raw_excerpt": self.raw_excerpt,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class SseFrame:
    frame_index: int
    event_type: str
    event_id: str | None
    retry_ms: int | None
    data_text: str
    char_start: int
    char_end: int
    byte_length: int
    json_scan: JsonScanSnapshot

    def to_dict(self) -> dict[str, Any]:
        return {
            "frame_index": self.frame_index,
            "event_type": self.event_type,
            "event_id": self.event_id,
            "retry_ms": self.retry_ms,
            "data_text": self.data_text,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "byte_length": self.byte_length,
            "json_scan": self.json_scan.to_dict(),
        }


@dataclass(frozen=True)
class LexerStepOutput:
    frames: tuple[SseFrame, ...]
    faults: tuple[LexerFault, ...]
    comments_seen: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "frames": [frame.to_dict() for frame in self.frames],
            "faults": [fault.to_dict() for fault in self.faults],
            "comments_seen": self.comments_seen,
        }
