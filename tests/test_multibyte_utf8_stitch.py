"""Unit tests for multibyte_utf8_stitch incremental decoding and offset accounting."""

from __future__ import annotations

import random
import unittest

from ran_heal_frames.multibyte_utf8_stitch import (
    Utf8FaultKind,
    Utf8StreamStitcher,
)


class TestMultibyteUtf8Stitch(unittest.TestCase):
    def test_cjk_emoji_combining_split_preserves_offsets(self) -> None:
        sample = "基站告警📡🔥: RRU射频驻波比异常 cafe\u0301 通道#1"
        raw = sample.encode("utf-8")

        whole_stitcher = Utf8StreamStitcher()
        whole_text, whole_faults = whole_stitcher.decode_chunks([raw])

        byte_stitcher = Utf8StreamStitcher()
        byte_parts: list[str] = []
        last_char_end = 0
        for i in range(len(raw)):
            span = byte_stitcher.feed(raw[i : i + 1])
            self.assertEqual(span.char_start, last_char_end)
            last_char_end = span.char_end
            byte_parts.append(span.text)
        tail = byte_stitcher.flush_eof()
        byte_text = "".join(byte_parts) + tail.text

        rng = random.Random(77)
        rand_chunks: list[bytes] = []
        pos = 0
        while pos < len(raw):
            step = rng.randint(1, 5)
            rand_chunks.append(raw[pos : pos + step])
            pos += step
        rand_stitcher = Utf8StreamStitcher()
        rand_text, rand_faults = rand_stitcher.decode_chunks(rand_chunks)

        self.assertEqual(whole_text, sample)
        self.assertEqual(byte_text, sample)
        self.assertEqual(rand_text, sample)
        self.assertEqual(len(whole_faults), 0)
        self.assertEqual(len(rand_faults), 0)
        self.assertEqual(whole_stitcher.stats().chars_emitted, len(sample))
        self.assertEqual(byte_stitcher.stats().chars_emitted, len(sample))
        self.assertEqual(byte_stitcher.stats().bytes_consumed, len(raw))
        self.assertEqual(byte_stitcher.stats().combining_marks_seen, 1)

    def test_split_bom_stripped_only_at_stream_start(self) -> None:
        raw = b"\xef\xbb\xbfevent: alarm_ctx\n\xef\xbb\xbfmid"
        stitcher = Utf8StreamStitcher(strip_leading_bom=True)
        out_parts: list[str] = []
        bom_hits = 0
        for i in range(len(raw)):
            span = stitcher.feed(raw[i : i + 1])
            if span.bom_stripped:
                bom_hits += 1
            out_parts.append(span.text)
        stitcher.flush_eof()
        decoded = "".join(out_parts)

        self.assertEqual(bom_hits, 1)
        self.assertTrue(decoded.startswith("event: alarm_ctx\n"))
        self.assertIn("\ufeffmid", decoded)
        self.assertTrue(stitcher.stats().bom_stripped)
        self.assertEqual(stitcher.stats().chars_emitted, len(decoded))

    def test_utf16_surrogate_bytes_rejected_without_corrupting_tail(self) -> None:
        raw = b"OK-\xed\xa0\x80-END"
        s_whole = Utf8StreamStitcher()
        t_whole, f_whole = s_whole.decode_chunks([raw])

        s_byte = Utf8StreamStitcher()
        t_byte, f_byte = s_byte.decode_chunks([raw[i : i + 1] for i in range(len(raw))])

        self.assertEqual(t_whole, t_byte)
        self.assertTrue(t_whole.startswith("OK-"))
        self.assertTrue(t_whole.endswith("-END"))
        self.assertTrue(any(f.kind == Utf8FaultKind.SURROGATE_CODEPOINT for f in f_whole))
        self.assertEqual([f.kind for f in f_whole], [f.kind for f in f_byte])

    def test_overlong_and_out_of_range_sequences_classified(self) -> None:
        raw = b"\xc0\xaf\xe0\x80\xaf\xf4\x90\x80\x80\xf5ok"
        stitcher = Utf8StreamStitcher()
        text, faults = stitcher.decode_chunks([raw])
        kinds = {f.kind for f in faults}
        self.assertIn(Utf8FaultKind.OVERLONG_ENCODING, kinds)
        self.assertIn(Utf8FaultKind.OUT_OF_RANGE_CODEPOINT, kinds)
        self.assertTrue(text.endswith("ok"))

    def test_unexpected_continuation_and_interrupted_sequence_recover_ascii(self) -> None:
        raw = b"\x80\xe4\xb8A\xe5\x91\x8a"
        stitcher = Utf8StreamStitcher()
        text, faults = stitcher.decode_chunks([raw[i : i + 1] for i in range(len(raw))])
        kinds = [f.kind for f in faults]
        self.assertIn(Utf8FaultKind.UNEXPECTED_CONTINUATION, kinds)
        self.assertIn(Utf8FaultKind.TRUNCATED_SEQUENCE, kinds)
        self.assertIn("A告", text)

    def test_truncated_multibyte_sequence_at_eof_emits_eof_fault(self) -> None:
        raw = "基站".encode("utf-8")[:-1]
        stitcher = Utf8StreamStitcher()
        span = stitcher.feed(raw)
        self.assertEqual(span.text, "基")
        self.assertEqual(stitcher.stats().pending_bytes, 2)
        eof_span = stitcher.flush_eof()
        self.assertEqual(eof_span.text, "\ufffd")
        self.assertEqual(len(eof_span.faults), 1)
        self.assertEqual(eof_span.faults[0].kind, Utf8FaultKind.TRUNCATED_EOF)

    def test_reset_restores_clean_initial_state(self) -> None:
        stitcher = Utf8StreamStitcher()
        stitcher.feed(b"\xef\xbb\xbfabc")
        self.assertTrue(stitcher.stats().bom_stripped)
        stitcher.reset()
        stats = stitcher.stats()
        self.assertEqual(stats.bytes_consumed, 0)
        self.assertEqual(stats.chars_emitted, 0)
        self.assertFalse(stats.bom_stripped)


if __name__ == "__main__":
    unittest.main()
