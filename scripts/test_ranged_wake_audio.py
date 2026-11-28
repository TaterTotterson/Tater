#!/usr/bin/env python3
"""Explicit detector-anchored STT and trainer subranges on the shared wire."""
import json
import struct
import unittest
from test_streamed_wake_audio import stream


def frames(*, start=8000, window=32000, samples=48640, capture_start=320, capture_count=48000, request_id=100, flags=7):
    pcm = b"".join(struct.pack("<H", i % 65536) for i in range(samples))
    metadata = {"verification_samples": window, "verification_offset": start,
                "capture_offset": capture_start, "capture_samples": capture_count}
    body = json.dumps(metadata).encode()
    def packet(kind, offset=0, body=b"", meta_size=0):
        return stream.CHUNK_HEADER.pack(b"TWA3", 3, kind, flags, request_id, 16000, samples, window, offset, meta_size) + body
    result = [packet(1, body=body, meta_size=len(body))]
    for begin, end in ((start, start+window), (0, start), (start+window, samples)):
        for offset in range(begin, end, 512):
            result.append(packet(2, offset, pcm[offset*2:min(end, offset+512)*2]))
        if flags & 12 == 0:
            return result, pcm
    result.append(packet(3))
    return result, pcm


class RangedAudioTests(unittest.TestCase):
    def test_interior_verification_then_exact_trainer_interval(self):
        assembler = stream.ChunkAssembler()
        wire, pcm = frames()
        verified = []
        for frame in wire[:-1]:
            event = assembler.feed(frame)
            self.assertNotIn("capture", event)
            if "verify" in event:
                verified.append(event["verify"])
                self.assertEqual(event["verify"][20:], pcm[16000:80000])
        self.assertEqual(len(verified), 1)
        capture = assembler.feed(wire[-1])["capture"]
        self.assertEqual(capture["pcm"], pcm[640:96640])
        self.assertEqual(capture["sample_count"], 48000)
        self.assertEqual(capture["streaming_version"], 3)
        self.assertFalse(assembler.jobs)

    def test_invalid_ranges_and_cross_version_chunks(self):
        for value in (-1, True, 999999):
            wire, _ = frames(start=value if type(value) is int and value >= 0 and value <= 16000 else 8000)
            header = list(stream.CHUNK_HEADER.unpack_from(wire[0]))
            meta = json.loads(wire[0][32:]);meta["verification_offset"] = value
            body = json.dumps(meta).encode();header[-1] = len(body)
            with self.assertRaises(ValueError): stream.ChunkAssembler().feed(stream.CHUNK_HEADER.pack(*header)+body)
        wire, _ = frames()
        assembler = stream.ChunkAssembler();assembler.feed(wire[0])
        bad = bytearray(wire[1]);bad[:4] = b"TWA2";bad[4] = 2
        with self.assertRaises(ValueError): assembler.feed(bad)

    def test_optional_error_after_verification_does_not_fail_open(self):
        wire, _ = frames();assembler = stream.ChunkAssembler()
        for frame in wire:
            if "verify" in assembler.feed(frame): break
        with self.assertRaises(stream.ChunkError) as error: assembler.feed(wire[-1])
        self.assertFalse(error.exception.verification_failed)

    def test_verify_only_interior_range_needs_no_trainer_end(self):
        wire, pcm = frames(flags=3);assembler = stream.ChunkAssembler()
        for frame in wire:
            event=assembler.feed(frame)
            if "verify" in event:
                self.assertEqual(event["verify"][20:],pcm[16000:80000]);break
        self.assertFalse(assembler.jobs)

if __name__ == "__main__": unittest.main()
