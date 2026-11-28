#!/usr/bin/env python3
"""Check bounded, interleavable capture transport and early STT delivery."""
from __future__ import annotations

import json
import struct
import unittest

from test_streamed_wake_audio import stream


def chunk(kind, *, flags=7, request_id=99, samples=48000, window=16000, offset=0, body=b"", meta=None):
    size = 0
    if kind == stream.BEGIN:
        values = {"source_device": "Voice PE", "wake_word": "hey_tater", "verification_samples": window,
                  "max_probability": 1.0, "average_probability": .99, "probability_cutoff": .99,
                  "peak_probability_cutoff": .99, "rise_score": .1, "active_windows": 5,
                  "min_active_windows": 3, "detection_profile": "balanced", "probability_history": "1,1,1"}
        values.update(meta or {})
        body = json.dumps(values).encode(); size = len(body)
    return stream.CHUNK_HEADER.pack(b"TWA2", 2, kind, flags, request_id, 16000, samples, window, offset, size) + body


def recording_frames(*, flags=7, request_id=99, samples=48000, window=16000):
    pcm = b"".join(struct.pack("<h", i % 30000) for i in range(samples))
    common = dict(flags=flags, request_id=request_id, samples=samples, window=window)
    frames = [chunk(stream.BEGIN, **common)]
    ranges = [(samples-window, samples), (0, samples-window)] if window else [(0, samples)]
    for start, end in ranges:
        for offset in range(start, end, 512):
            frames.append(chunk(stream.DATA, offset=offset, body=pcm[offset*2:min(end, offset+512)*2], **common))
    if flags & (stream.CAPTURE_WAKE | stream.CAPTURE_CLOSE):
        frames.append(chunk(stream.END, **common))
    return frames, pcm


class ChunkedAudioTests(unittest.TestCase):
    def test_three_second_capture_verifies_its_tail_before_background_prefix(self):
        assembler = stream.ChunkAssembler(); frames, pcm = recording_frames(); checks = []; uploads = []
        for frame in frames:
            event = assembler.feed(frame)
            if "verify" in event:
                self.assertEqual(len(uploads), 0)
                self.assertLess(assembler.jobs[99]["prefix"], 1)
                checks.append(event["verify"])
            if "capture" in event: uploads.append(event["capture"])
        self.assertEqual(len(checks), 1); self.assertEqual(len(uploads), 1)
        self.assertEqual(struct.unpack_from("<4sBBHIII", checks[0]), (b"TWV1", 1, 1, 1, 99, 16000, 16000))
        self.assertEqual(checks[0][20:], pcm[-32000:])
        self.assertEqual(uploads[0]["pcm"], pcm)
        self.assertEqual(uploads[0]["sample_count"], 48000)
        self.assertFalse(uploads[0]["verify"])
        self.assertEqual(uploads[0]["streaming_version"], 2)
        self.assertFalse(assembler.jobs)

    def test_configured_verification_windows_are_preserved(self):
        for samples in (8000, 16000, 32000):
            assembler = stream.ChunkAssembler(); frames, pcm = recording_frames(flags=3, samples=samples, window=samples)
            events = [e for frame in frames if (e := assembler.feed(frame))]
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["verify"][20:], pcm)
            self.assertFalse(assembler.jobs)

    def test_full_window_still_waits_for_idle_end_before_upload(self):
        assembler = stream.ChunkAssembler(); frames, _ = recording_frames(samples=16000, window=16000)
        events = [e for frame in frames[:-1] if (e := assembler.feed(frame))]
        self.assertEqual(list(events[0]), ["verify"])
        self.assertTrue(assembler.jobs)
        self.assertIn("capture", assembler.feed(frames[-1]))

    def test_close_misses_keep_the_full_clip_and_never_request_stt(self):
        assembler = stream.ChunkAssembler(); frames, pcm = recording_frames(flags=8, window=0)
        events = [e for frame in frames if (e := assembler.feed(frame))]
        self.assertEqual(len(events), 1)
        packet = events[0]["capture"]
        self.assertEqual(packet["capture_event"], "close_miss")
        self.assertEqual(packet["pcm"], pcm)
        _, headers, body = stream.capture_request(packet, "http://trainer:8789")
        self.assertEqual(body, pcm); self.assertEqual(headers["X-Notes"], "Tater native streamed capture")

    def test_partial_duplicate_and_out_of_order_data_cannot_train(self):
        frames, _ = recording_frames()
        for bad in (frames[-1], frames[1], chunk(stream.DATA, offset=0, body=b"\0\0"),
                    chunk(stream.DATA, offset=32512, body=b"\0"),
                    chunk(stream.DATA, offset=32512, body=b"\0"*1026),
                    chunk(stream.DATA, flags=6, offset=32512, body=b"\0\0")):
            assembler = stream.ChunkAssembler(); assembler.feed(frames[0]); assembler.feed(frames[1])
            with self.subTest(bad=bad[:32]), self.assertRaises(ValueError): assembler.feed(bad)
            self.assertFalse(assembler.jobs)
        assembler = stream.ChunkAssembler(); assembler.feed(frames[0])
        with self.assertRaises(ValueError): assembler.feed(frames[0])
        self.assertFalse(assembler.jobs)

    def test_rejects_oversize_or_invalid_metadata_before_allocating(self):
        bad = [chunk(stream.BEGIN, samples=48001), chunk(stream.BEGIN, window=32001),
               chunk(stream.BEGIN, flags=15), chunk(stream.BEGIN, meta={"verification_samples": 100}),
               chunk(stream.BEGIN, meta={"max_probability": float("nan")}),
               chunk(stream.BEGIN, meta={"wake_word": "x"*129}), chunk(stream.BEGIN)[:-1], b"TWA2"]
        for frame in bad:
            assembler = stream.ChunkAssembler()
            with self.subTest(frame=frame[:32]), self.assertRaises(ValueError): assembler.feed(frame)
            self.assertFalse(assembler.jobs)

    def test_bounded_jobs_expiry_cancel_and_replay(self):
        now = [0.0]; assembler = stream.ChunkAssembler(clock=lambda: now[0])
        assembler.feed(chunk(stream.BEGIN, request_id=1)); assembler.feed(chunk(stream.BEGIN, request_id=2))
        with self.assertRaises(ValueError): assembler.feed(chunk(stream.BEGIN, request_id=3))
        self.assertEqual(sum(len(j["pcm"]) for j in assembler.jobs.values()), 192000)
        now[0] = 90; self.assertEqual(assembler.expire(), [1, 2]); self.assertFalse(assembler.jobs)
        assembler.feed(chunk(stream.BEGIN, request_id=3)); assembler.feed(chunk(stream.CANCEL, request_id=3))
        self.assertFalse(assembler.jobs)
        with self.assertRaises(ValueError): assembler.feed(chunk(stream.BEGIN, request_id=3))
        frames, _ = recording_frames(request_id=4)
        for frame in frames: assembler.feed(frame)
        with self.assertRaises(ValueError): assembler.feed(frames[-1])
        with self.assertRaises(ValueError): assembler.feed(frames[0])


if __name__ == "__main__": unittest.main()
