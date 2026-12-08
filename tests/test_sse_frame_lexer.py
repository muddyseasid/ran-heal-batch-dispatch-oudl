"""Unit tests for sse_frame_lexer arbitrary-split framing and JSON escape scanning."""

from __future__ import annotations

import random
import unittest

from ran_heal_frames.multibyte_utf8_stitch import Utf8StreamStitcher
from ran_heal_frames.sse_frame_lexer import (
    LexerConfig,
    LexerFaultCode,
    SseFrameLexer,
)


class TestSseFrameLexer(unittest.TestCase):
    def _lex_bytes_with_chunks(
        self, raw: bytes, chunks: list[bytes], config: LexerConfig | None = None
    ) -> tuple[list[dict], list[dict]]:
        stitcher = Utf8StreamStitcher(strip_leading_bom=True)
        lexer = SseFrameLexer(config=config)
        frames: list[dict] = []
        faults: list[dict] = []
        for chunk in chunks:
            span = stitcher.feed(chunk)
            out = lexer.feed_span(span)
            frames.extend(f.to_dict() for f in out.frames)
            faults.extend(fl.to_dict() for fl in out.faults)
        tail_span = stitcher.flush_eof()
        if tail_span.text:
            out = lexer.feed_span(tail_span)
            frames.extend(f.to_dict() for f in out.frames)
            faults.extend(fl.to_dict() for fl in out.faults)
        eof_out = lexer.flush_eof()
        frames.extend(f.to_dict() for f in eof_out.frames)
        faults.extend(fl.to_dict() for fl in eof_out.faults)
        return frames, faults

    def test_one_byte_random_and_whole_chunk_equivalence(self) -> None:
        stream = (
            "\ufeff: keepalive comment\r\n"
            "id: f-1\r\n"
            "event: alarm_ctx\r\n"
            'data: {"ne_id":"gNB-BJ-001","summary":"驻波比告警📡 \\"RRU-1\\" \\u4e2d\\u6587"}\r\n\r\n'
            "id: f-2\n"
            "event: heal_action\n"
            'data: {"action_seq":1,"ne_id":"gNB-BJ-001",\n'
            'data: "params":{"note":"line1\\\\nline2","nested":{"a":[1,2,3]}}}\n\n'
        ).encode("utf-8")

        whole_frames, whole_faults = self._lex_bytes_with_chunks(stream, [stream])
        byte_frames, byte_faults = self._lex_bytes_with_chunks(
            stream, [stream[i : i + 1] for i in range(len(stream))]
        )

        rng = random.Random(1234)
        rand_chunks: list[bytes] = []
        pos = 0
        while pos < len(stream):
            step = rng.randint(1, 17)
            rand_chunks.append(stream[pos : pos + step])
            pos += step
        rand_frames, rand_faults = self._lex_bytes_with_chunks(stream, rand_chunks)

        self.assertEqual(len(whole_frames), 2)
        self.assertEqual(whole_faults, [])
        self.assertEqual(whole_frames, byte_frames)
        self.assertEqual(whole_frames, rand_frames)
        self.assertEqual(byte_faults, [])
        self.assertEqual(rand_faults, [])

    def test_split_crlf_boundary_does_not_false_dispatch_frame(self) -> None:
        # Split right between \r and \n in the middle of a frame header.
        chunks = [
            b"event: diag_metric\r",
            b'\ndata: {"ne_id":"gNB-BJ-001",',
            b'"value":2.1}\r',
            b"\n\r",
            b"\n",
        ]
        frames, faults = self._lex_bytes_with_chunks(b"".join(chunks), chunks)
        self.assertEqual(len(frames), 1)
        self.assertEqual(faults, [])
        self.assertEqual(frames[0]["event_type"], "diag_metric")
        self.assertIn('"value":2.1', frames[0]["data_text"])

    def test_cross_chunk_backslash_escape_and_unicode_escape(self) -> None:
        lexer = SseFrameLexer()
        # Split inside \" and \u4e2d across chunks.
        parts = [
            'event: diag_note\ndata: {"note":"alpha\\',
            '"beta\\u4e',
            '2dgamma"}\n\n',
        ]
        emitted = []
        faults = []
        for p in parts:
            res = lexer.feed_text(p)
            emitted.extend(res.frames)
            faults.extend(res.faults)
        self.assertEqual(len(emitted), 1)
        self.assertEqual(faults, [])
        self.assertTrue(emitted[0].json_scan.balanced)

    def test_unclosed_string_and_nesting_depth_exceeded_flagged(self) -> None:
        lexer = SseFrameLexer(LexerConfig(max_nesting_depth=4))
        deep = '{"a":{"b":{"c":{"d":{"e":1}}}}}\n\n'
        unclosed = 'event: diag_note\ndata: {"note":"unterminated\n\n'
        out1 = lexer.feed_text("event: diag_note\ndata: " + deep)
        out2 = lexer.feed_text(unclosed)

        self.assertEqual(len(out1.faults), 1)
        self.assertEqual(out1.faults[0].code, LexerFaultCode.NESTING_DEPTH_EXCEEDED)
        self.assertEqual(len(out2.faults), 1)
        self.assertEqual(out2.faults[0].code, LexerFaultCode.UNCLOSED_JSON_STRING)

    def test_truncated_eof_frame_emits_explicit_fault(self) -> None:
        lexer = SseFrameLexer()
        out = lexer.feed_text('event: heal_action\ndata: {"action_seq":1')
        self.assertEqual(len(out.frames), 0)
        eof = lexer.flush_eof()
        self.assertEqual(len(eof.frames), 0)
        self.assertEqual(len(eof.faults), 1)
        self.assertEqual(eof.faults[0].code, LexerFaultCode.TRUNCATED_EOF_FRAME)

    def test_frame_overflow_isolated_without_breaking_next_frame(self) -> None:
        lexer = SseFrameLexer(LexerConfig(max_line_bytes=200, max_frame_bytes=120))
        oversized = "event: diag_note\ndata: " + ("x" * 140) + "\n\n"
        healthy = 'event: diag_note\ndata: {"ne_id":"gNB-BJ-001","note":"ok"}\n\n'
        out = lexer.feed_text(oversized + healthy)
        self.assertTrue(any(f.code == LexerFaultCode.FRAME_OVERFLOW for f in out.faults))
        self.assertEqual(len(out.frames), 1)
        self.assertEqual(out.frames[0].event_type, "diag_note")
        self.assertIn('"note":"ok"', out.frames[0].data_text)

    def test_invalid_retry_and_comment_counting(self) -> None:
        lexer = SseFrameLexer()
        out = lexer.feed_text(
            ': hb-1\n: hb-2\nretry: not-a-num\nevent: heartbeat\ndata: {}\n\n'
        )
        self.assertEqual(out.comments_seen, 2)
        self.assertEqual(len(out.frames), 1)
        self.assertEqual(len(out.faults), 1)
        self.assertEqual(out.faults[0].code, LexerFaultCode.INVALID_RETRY_FIELD)


if __name__ == "__main__":
    unittest.main()
