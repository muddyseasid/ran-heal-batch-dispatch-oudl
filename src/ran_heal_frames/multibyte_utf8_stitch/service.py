"""Byte-exact RFC 3629 incremental UTF-8 stitcher with BOM & surrogate protection."""

from __future__ import annotations

import unicodedata
from typing import Iterable

from .contracts import StitcherStats, Utf8Fault, Utf8FaultKind, Utf8TextSpan

REPLACEMENT_CHAR = "\ufffd"


class Utf8StreamStitcher:
    """Decodes arbitrary byte slices into deterministic text spans and offsets."""

    def __init__(self, strip_leading_bom: bool = True) -> None:
        self._strip_leading_bom = strip_leading_bom
        self._pending = bytearray()
        self._pending_start_offset = 0
        self._expected_len = 0
        self._lower_bound = 0x80
        self._upper_bound = 0xBF
        self._byte_offset = 0
        self._char_offset = 0
        self._at_stream_start = True
        self._bom_stripped = False
        self._fault_count = 0
        self._combining_marks_seen = 0

    def reset(self) -> None:
        self._pending.clear()
        self._pending_start_offset = 0
        self._expected_len = 0
        self._lower_bound = 0x80
        self._upper_bound = 0xBF
        self._byte_offset = 0
        self._char_offset = 0
        self._at_stream_start = True
        self._bom_stripped = False
        self._fault_count = 0
        self._combining_marks_seen = 0

    def stats(self) -> StitcherStats:
        return StitcherStats(
            bytes_consumed=self._byte_offset,
            chars_emitted=self._char_offset,
            bom_stripped=self._bom_stripped,
            pending_bytes=len(self._pending),
            fault_count=self._fault_count,
            combining_marks_seen=self._combining_marks_seen,
        )

    def feed(self, chunk: bytes | bytearray | memoryview) -> Utf8TextSpan:
        raw = bytes(chunk)
        span_byte_start = self._byte_offset
        span_char_start = self._char_offset
        emitted_chars: list[str] = []
        faults: list[Utf8Fault] = []
        bom_stripped_here = False

        idx = 0
        n = len(raw)
        while idx < n:
            byte_val = raw[idx]
            cur_offset = self._byte_offset

            if self._expected_len == 0:
                if byte_val <= 0x7F:
                    self._byte_offset += 1
                    idx += 1
                    self._at_stream_start = False
                    emitted_chars.append(chr(byte_val))
                    self._char_offset += 1
                    continue

                if 0x80 <= byte_val <= 0xBF:
                    self._byte_offset += 1
                    idx += 1
                    self._at_stream_start = False
                    faults.append(
                        self._record_fault(
                            Utf8FaultKind.UNEXPECTED_CONTINUATION,
                            cur_offset,
                            bytes([byte_val]),
                            "Unexpected UTF-8 continuation byte without lead byte",
                        )
                    )
                    emitted_chars.append(REPLACEMENT_CHAR)
                    self._char_offset += 1
                    continue

                if byte_val in (0xC0, 0xC1):
                    self._byte_offset += 1
                    idx += 1
                    self._at_stream_start = False
                    faults.append(
                        self._record_fault(
                            Utf8FaultKind.OVERLONG_ENCODING,
                            cur_offset,
                            bytes([byte_val]),
                            "Overlong 2-byte UTF-8 lead byte rejected",
                        )
                    )
                    emitted_chars.append(REPLACEMENT_CHAR)
                    self._char_offset += 1
                    continue

                if 0xC2 <= byte_val <= 0xDF:
                    self._begin_sequence(byte_val, cur_offset, 2, 0x80, 0xBF)
                    self._byte_offset += 1
                    idx += 1
                    continue

                if 0xE0 <= byte_val <= 0xEF:
                    low = 0xA0 if byte_val == 0xE0 else 0x80
                    high = 0x9F if byte_val == 0xED else 0xBF
                    self._begin_sequence(byte_val, cur_offset, 3, low, high)
                    self._byte_offset += 1
                    idx += 1
                    continue

                if 0xF0 <= byte_val <= 0xF4:
                    low = 0x90 if byte_val == 0xF0 else 0x80
                    high = 0x8F if byte_val == 0xF4 else 0xBF
                    self._begin_sequence(byte_val, cur_offset, 4, low, high)
                    self._byte_offset += 1
                    idx += 1
                    continue

                self._byte_offset += 1
                idx += 1
                self._at_stream_start = False
                faults.append(
                    self._record_fault(
                        Utf8FaultKind.OUT_OF_RANGE_CODEPOINT,
                        cur_offset,
                        bytes([byte_val]),
                        "UTF-8 lead byte exceeds maximum Unicode scalar U+10FFFF",
                    )
                )
                emitted_chars.append(REPLACEMENT_CHAR)
                self._char_offset += 1
                continue

            # Continuing a pending multi-byte sequence.
            is_second_byte = len(self._pending) == 1
            low = self._lower_bound if is_second_byte else 0x80
            high = self._upper_bound if is_second_byte else 0xBF

            if not (low <= byte_val <= high):
                kind = self._classify_continuation_error(byte_val, is_second_byte)
                bad_bytes = bytes(self._pending)
                start_off = self._pending_start_offset
                self._clear_pending()
                self._at_stream_start = False
                faults.append(
                    self._record_fault(
                        kind,
                        start_off,
                        bad_bytes,
                        f"Interrupted/invalid multi-byte sequence before byte 0x{byte_val:02x}",
                    )
                )
                emitted_chars.append(REPLACEMENT_CHAR)
                self._char_offset += 1
                # Do NOT advance idx: re-examine byte_val as a fresh leading byte,
                # except when byte_val itself was an illegal continuation in 0x80..0xBF
                # that triggered overlong/surrogate/out-of-range.
                if 0x80 <= byte_val <= 0xBF and kind in (
                    Utf8FaultKind.OVERLONG_ENCODING,
                    Utf8FaultKind.SURROGATE_CODEPOINT,
                    Utf8FaultKind.OUT_OF_RANGE_CODEPOINT,
                ):
                    self._byte_offset += 1
                    idx += 1
                continue

            self._pending.append(byte_val)
            self._byte_offset += 1
            idx += 1

            if len(self._pending) == self._expected_len:
                cp = self._decode_pending_codepoint()
                self._clear_pending()
                if self._at_stream_start and self._strip_leading_bom and cp == 0xFEFF:
                    self._at_stream_start = False
                    self._bom_stripped = True
                    bom_stripped_here = True
                    continue
                self._at_stream_start = False
                ch = chr(cp)
                if unicodedata.combining(ch):
                    self._combining_marks_seen += 1
                emitted_chars.append(ch)
                self._char_offset += 1

        return Utf8TextSpan(
            text="".join(emitted_chars),
            byte_start=span_byte_start,
            byte_end=self._byte_offset,
            char_start=span_char_start,
            char_end=self._char_offset,
            bom_stripped=bom_stripped_here,
            faults=tuple(faults),
        )

    def flush_eof(self) -> Utf8TextSpan:
        span_byte_start = self._byte_offset
        span_char_start = self._char_offset
        if not self._pending:
            return Utf8TextSpan(
                text="",
                byte_start=span_byte_start,
                byte_end=self._byte_offset,
                char_start=span_char_start,
                char_end=self._char_offset,
                bom_stripped=False,
                faults=(),
            )
        bad_bytes = bytes(self._pending)
        start_off = self._pending_start_offset
        self._clear_pending()
        self._at_stream_start = False
        fault = self._record_fault(
            Utf8FaultKind.TRUNCATED_EOF,
            start_off,
            bad_bytes,
            "Stream ended with incomplete trailing UTF-8 sequence",
        )
        self._char_offset += 1
        return Utf8TextSpan(
            text=REPLACEMENT_CHAR,
            byte_start=start_off,
            byte_end=self._byte_offset,
            char_start=span_char_start,
            char_end=self._char_offset,
            bom_stripped=False,
            faults=(fault,),
        )

    def decode_chunks(self, chunks: Iterable[bytes]) -> tuple[str, tuple[Utf8Fault, ...]]:
        parts: list[str] = []
        all_faults: list[Utf8Fault] = []
        for chunk in chunks:
            span = self.feed(chunk)
            if span.text:
                parts.append(span.text)
            if span.faults:
                all_faults.extend(span.faults)
        tail = self.flush_eof()
        if tail.text:
            parts.append(tail.text)
        if tail.faults:
            all_faults.extend(tail.faults)
        return "".join(parts), tuple(all_faults)

    def _begin_sequence(
        self, lead: int, offset: int, expected_len: int, lower_bound: int, upper_bound: int
    ) -> None:
        self._pending.clear()
        self._pending.append(lead)
        self._pending_start_offset = offset
        self._expected_len = expected_len
        self._lower_bound = lower_bound
        self._upper_bound = upper_bound

    def _clear_pending(self) -> None:
        self._pending.clear()
        self._expected_len = 0
        self._lower_bound = 0x80
        self._upper_bound = 0xBF

    def _classify_continuation_error(self, byte_val: int, is_second_byte: bool) -> Utf8FaultKind:
        if is_second_byte and 0x80 <= byte_val <= 0xBF:
            lead = self._pending[0]
            if lead == 0xED and byte_val >= 0xA0:
                return Utf8FaultKind.SURROGATE_CODEPOINT
            if lead in (0xE0, 0xF0) and byte_val < self._lower_bound:
                return Utf8FaultKind.OVERLONG_ENCODING
            if lead == 0xF4 and byte_val > self._upper_bound:
                return Utf8FaultKind.OUT_OF_RANGE_CODEPOINT
        return Utf8FaultKind.TRUNCATED_SEQUENCE

    def _decode_pending_codepoint(self) -> int:
        seq = self._pending
        length = len(seq)
        if length == 2:
            return ((seq[0] & 0x1F) << 6) | (seq[1] & 0x3F)
        if length == 3:
            return ((seq[0] & 0x0F) << 12) | ((seq[1] & 0x3F) << 6) | (seq[2] & 0x3F)
        return (
            ((seq[0] & 0x07) << 18)
            | ((seq[1] & 0x3F) << 12)
            | ((seq[2] & 0x3F) << 6)
            | (seq[3] & 0x3F)
        )

    def _record_fault(
        self, kind: Utf8FaultKind, byte_offset: int, raw_bytes: bytes, detail: str
    ) -> Utf8Fault:
        self._fault_count += 1
        return Utf8Fault(
            kind=kind,
            byte_offset=byte_offset,
            raw_hex=raw_bytes.hex(),
            detail=detail,
        )
