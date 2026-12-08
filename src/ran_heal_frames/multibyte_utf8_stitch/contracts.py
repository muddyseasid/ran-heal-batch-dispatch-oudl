"""Contracts for cross-chunk UTF-8 decoding, BOM handling, and offset tracking."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class Utf8FaultKind(str, Enum):
    INVALID_LEAD_BYTE = "INVALID_LEAD_BYTE"
    UNEXPECTED_CONTINUATION = "UNEXPECTED_CONTINUATION"
    TRUNCATED_SEQUENCE = "TRUNCATED_SEQUENCE"
    OVERLONG_ENCODING = "OVERLONG_ENCODING"
    SURROGATE_CODEPOINT = "SURROGATE_CODEPOINT"
    OUT_OF_RANGE_CODEPOINT = "OUT_OF_RANGE_CODEPOINT"
    TRUNCATED_EOF = "TRUNCATED_EOF"


@dataclass(frozen=True)
class Utf8Fault:
    kind: Utf8FaultKind
    byte_offset: int
    raw_hex: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "byte_offset": self.byte_offset,
            "raw_hex": self.raw_hex,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class Utf8TextSpan:
    text: str
    byte_start: int
    byte_end: int
    char_start: int
    char_end: int
    bom_stripped: bool
    faults: tuple[Utf8Fault, ...] = ()

    @property
    def has_faults(self) -> bool:
        return bool(self.faults)

    def to_dict(self) -> dict[str, Any]:
        return {
            "text": self.text,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "bom_stripped": self.bom_stripped,
            "faults": [fault.to_dict() for fault in self.faults],
        }


@dataclass(frozen=True)
class StitcherStats:
    bytes_consumed: int
    chars_emitted: int
    bom_stripped: bool
    pending_bytes: int
    fault_count: int
    combining_marks_seen: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "bytes_consumed": self.bytes_consumed,
            "chars_emitted": self.chars_emitted,
            "bom_stripped": self.bom_stripped,
            "pending_bytes": self.pending_bytes,
            "fault_count": self.fault_count,
            "combining_marks_seen": self.combining_marks_seen,
        }
