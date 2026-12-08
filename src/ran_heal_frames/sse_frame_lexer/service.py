"""Incremental SSE frame lexer with CRLF/LF boundary handling and JSON escape scanning."""

from __future__ import annotations

from ran_heal_frames.multibyte_utf8_stitch.contracts import Utf8TextSpan

from .contracts import (
    JsonScanSnapshot,
    LexerConfig,
    LexerFault,
    LexerFaultCode,
    LexerStepOutput,
    SseFrame,
)

VALID_JSON_ESCAPES = {'"', "\\", "/", "b", "f", "n", "r", "t", "u"}
HEX_CHARS = set("0123456789abcdefABCDEF")


class IncrementalJsonScanner:
    """Tracks JSON quotes, escapes, and container nesting incrementally across lines/chunks."""

    def __init__(self, max_nesting_depth: int = 12) -> None:
        self._max_nesting_depth = max(1, int(max_nesting_depth))
        self.reset()

    def reset(self) -> None:
        self._in_string = False
        self._escape_pending = False
        self._unicode_hex_left = 0
        self._stack: list[str] = []
        self._max_depth = 0
        self._saw_non_ws = False
        self._error_code: LexerFaultCode | None = None
        self._error_detail = ""

    def feed(self, text: str) -> None:
        if self._error_code is not None:
            return
        for ch in text:
            if self._unicode_hex_left > 0:
                if ch not in HEX_CHARS:
                    self._error_code = LexerFaultCode.INVALID_ESCAPE_SEQUENCE
                    self._error_detail = f"Invalid hex digit in \\uXXXX escape: {ch!r}"
                    return
                self._unicode_hex_left -= 1
                continue

            if self._in_string:
                if self._escape_pending:
                    self._escape_pending = False
                    if ch not in VALID_JSON_ESCAPES:
                        self._error_code = LexerFaultCode.INVALID_ESCAPE_SEQUENCE
                        self._error_detail = f"Unsupported JSON backslash escape: \\{ch}"
                        return
                    if ch == "u":
                        self._unicode_hex_left = 4
                    continue
                if ch == "\\":
                    self._escape_pending = True
                    continue
                if ch == '"':
                    self._in_string = False
                    continue
                continue

            if ch in (" ", "\t", "\r", "\n"):
                continue
            self._saw_non_ws = True

            if ch == '"':
                self._in_string = True
                continue
            if ch in ("{", "["):
                expected_close = "}" if ch == "{" else "]"
                self._stack.append(expected_close)
                depth = len(self._stack)
                if depth > self._max_depth:
                    self._max_depth = depth
                if depth > self._max_nesting_depth:
                    self._error_code = LexerFaultCode.NESTING_DEPTH_EXCEEDED
                    self._error_detail = (
                        f"JSON nesting depth {depth} exceeds limit {self._max_nesting_depth}"
                    )
                    return
                continue
            if ch in ("}", "]"):
                if not self._stack or self._stack[-1] != ch:
                    self._error_code = LexerFaultCode.UNBALANCED_JSON_NESTING
                    self._error_detail = f"Unexpected closing delimiter {ch!r}"
                    return
                self._stack.pop()

    def snapshot(self) -> JsonScanSnapshot:
        error_code = self._error_code
        error_detail = self._error_detail
        if error_code is None:
            if self._in_string or self._escape_pending or self._unicode_hex_left > 0:
                error_code = LexerFaultCode.UNCLOSED_JSON_STRING
                error_detail = "JSON string or escape sequence remained unclosed at frame boundary"
            elif self._stack:
                error_code = LexerFaultCode.UNBALANCED_JSON_NESTING
                error_detail = f"Unclosed JSON container(s): expected {''.join(reversed(self._stack))}"
        balanced = error_code is None and self._saw_non_ws and not self._stack and not self._in_string
        return JsonScanSnapshot(
            balanced=balanced,
            in_string=self._in_string,
            max_depth=self._max_depth,
            current_depth=len(self._stack),
            error_code=error_code,
            error_detail=error_detail,
        )


class SseFrameLexer:
    """Arbitrary-split incremental SSE lexer supporting mixed CRLF/LF and multiline data."""

    def __init__(self, config: LexerConfig | None = None) -> None:
        self.config = config or LexerConfig()
        self._json_scanner = IncrementalJsonScanner(self.config.max_nesting_depth)
        self.reset()

    def reset(self) -> None:
        self._pending_cr = False
        self._line_parts: list[str] = []
        self._line_bytes = 0
        self._line_overflow = False
        self._event_type = "message"
        self._has_event_field = False
        self._event_id: str | None = None
        self._retry_ms: int | None = None
        self._data_lines: list[str] = []
        self._frame_bytes = 0
        self._frame_overflow = False
        self._frame_has_any_field = False
        self._frame_char_start: int | None = None
        self._char_cursor = 0
        self._frame_counter = 0
        self._comments_total = 0
        self._json_scanner.reset()

    def feed_span(self, span: Utf8TextSpan) -> LexerStepOutput:
        return self.feed_text(span.text)

    def feed_text(self, text: str) -> LexerStepOutput:
        frames: list[SseFrame] = []
        faults: list[LexerFault] = []
        comments_here = 0

        pos = 0
        length = len(text)
        while pos < length:
            ch = text[pos]
            if self._pending_cr:
                self._pending_cr = False
                if ch == "\n":
                    self._char_cursor += 1
                    pos += 1
                    continue

            if ch == "\r" or ch == "\n":
                if ch == "\r":
                    self._pending_cr = True
                line = "".join(self._line_parts)
                was_line_overflow = self._line_overflow
                self._line_parts.clear()
                self._line_bytes = 0
                self._line_overflow = False
                self._char_cursor += 1
                pos += 1
                comments_here += self._handle_completed_line(
                    line, was_line_overflow, frames, faults
                )
                continue

            # Scan ahead to next CR/LF in a single slice for O(N) performance.
            next_lf = text.find("\n", pos)
            next_cr = text.find("\r", pos)
            if next_lf == -1 and next_cr == -1:
                end = length
            elif next_lf == -1:
                end = next_cr
            elif next_cr == -1:
                end = next_lf
            else:
                end = next_lf if next_lf < next_cr else next_cr

            segment = text[pos:end]
            if self._frame_char_start is None and not self._frame_has_any_field and not self._line_parts:
                self._frame_char_start = self._char_cursor

            seg_bytes = len(segment.encode("utf-8"))
            self._line_bytes += seg_bytes
            if self._line_bytes > self.config.max_line_bytes:
                self._line_overflow = True
                self._line_parts.clear()
            elif not self._line_overflow:
                self._line_parts.append(segment)

            self._char_cursor += len(segment)
            pos = end

        self._comments_total += comments_here
        return LexerStepOutput(
            frames=tuple(frames),
            faults=tuple(faults),
            comments_seen=comments_here,
        )

    def flush_eof(self) -> LexerStepOutput:
        frames: list[SseFrame] = []
        faults: list[LexerFault] = []
        self._pending_cr = False

        if self._line_parts or self._line_overflow:
            trailing = "".join(self._line_parts)
            self._line_parts.clear()
            self._line_bytes = 0
            self._line_overflow = False
            if trailing.strip() or self._frame_has_any_field:
                excerpt = (("\n".join(self._data_lines) + "\n" + trailing).strip())[:180]
                faults.append(
                    LexerFault(
                        code=LexerFaultCode.TRUNCATED_EOF_FRAME,
                        char_offset=self._frame_char_start or self._char_cursor,
                        raw_excerpt=excerpt,
                        detail="Incomplete SSE line without terminating newline at EOF",
                    )
                )
                self._reset_frame_state()
                return LexerStepOutput(frames=(), faults=tuple(faults), comments_seen=0)

        if self._frame_has_any_field or self._data_lines:
            excerpt = "\n".join(self._data_lines)[:180] or f"event:{self._event_type}"
            faults.append(
                LexerFault(
                    code=LexerFaultCode.TRUNCATED_EOF_FRAME,
                    char_offset=self._frame_char_start or self._char_cursor,
                    raw_excerpt=excerpt,
                    detail="Unfinished SSE frame missing terminating blank line at EOF",
                )
            )
            self._reset_frame_state()

        return LexerStepOutput(frames=tuple(frames), faults=tuple(faults), comments_seen=0)

    def _handle_completed_line(
        self,
        line: str,
        was_line_overflow: bool,
        frames: list[SseFrame],
        faults: list[LexerFault],
    ) -> int:
        if was_line_overflow:
            self._frame_overflow = True
            self._frame_has_any_field = True
            faults.append(
                LexerFault(
                    code=LexerFaultCode.LINE_OVERFLOW,
                    char_offset=self._frame_char_start or self._char_cursor,
                    raw_excerpt=line[:120],
                    detail=f"SSE line exceeded max_line_bytes={self.config.max_line_bytes}",
                )
            )
            return 0

        if line == "":
            self._dispatch_current_frame(frames, faults)
            return 0

        if line.startswith(":"):
            return 1

        self._frame_has_any_field = True
        if self._frame_char_start is None:
            self._frame_char_start = max(0, self._char_cursor - len(line) - 1)

        line_byte_len = len(line.encode("utf-8")) + 1
        self._frame_bytes += line_byte_len
        if self._frame_bytes > self.config.max_frame_bytes:
            if not self._frame_overflow:
                self._frame_overflow = True
                faults.append(
                    LexerFault(
                        code=LexerFaultCode.FRAME_OVERFLOW,
                        char_offset=self._frame_char_start,
                        raw_excerpt=line[:120],
                        detail=f"SSE frame exceeded max_frame_bytes={self.config.max_frame_bytes}",
                    )
                )
            return 0

        if ":" in line:
            field_name, value = line.split(":", 1)
            if value.startswith(" "):
                value = value[1:]
        else:
            field_name, value = line, ""

        if field_name == "event":
            self._event_type = value or "message"
            self._has_event_field = True
        elif field_name == "data":
            if self._data_lines:
                self._json_scanner.feed("\n")
            self._data_lines.append(value)
            self._json_scanner.feed(value)
        elif field_name == "id":
            if "\x00" not in value:
                self._event_id = value
        elif field_name == "retry":
            if value.isdigit():
                self._retry_ms = int(value)
            else:
                faults.append(
                    LexerFault(
                        code=LexerFaultCode.INVALID_RETRY_FIELD,
                        char_offset=self._frame_char_start,
                        raw_excerpt=line[:80],
                        detail=f"Non-integer SSE retry value: {value!r}",
                    )
                )
        return 0

    def _dispatch_current_frame(
        self, frames: list[SseFrame], faults: list[LexerFault]
    ) -> None:
        if self._frame_overflow:
            self._reset_frame_state()
            return
        if not self._data_lines and not self._has_event_field and self._event_id is None:
            self._reset_frame_state()
            return

        data_text = "\n".join(self._data_lines)
        scan = self._json_scanner.snapshot()
        frame = SseFrame(
            frame_index=self._frame_counter,
            event_type=self._event_type,
            event_id=self._event_id,
            retry_ms=self._retry_ms,
            data_text=data_text,
            char_start=self._frame_char_start or 0,
            char_end=self._char_cursor,
            byte_length=self._frame_bytes,
            json_scan=scan,
        )
        self._frame_counter += 1
        if scan.error_code is not None and data_text.strip():
            faults.append(
                LexerFault(
                    code=scan.error_code,
                    char_offset=frame.char_start,
                    raw_excerpt=data_text[:180],
                    detail=scan.error_detail,
                )
            )
        frames.append(frame)
        self._reset_frame_state()

    def _reset_frame_state(self) -> None:
        self._event_type = "message"
        self._has_event_field = False
        self._event_id = None
        self._retry_ms = None
        self._data_lines.clear()
        self._frame_bytes = 0
        self._frame_overflow = False
        self._frame_has_any_field = False
        self._frame_char_start = None
        self._json_scanner.reset()
