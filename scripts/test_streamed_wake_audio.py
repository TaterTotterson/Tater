#!/usr/bin/env python3
"""Validate the low-memory capture wire format and trainer compatibility."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import struct
import unittest

ROOT=Path(__file__).resolve().parents[1]
MODULE=ROOT/"tater_voice/wake_audio_stream.py"
if not MODULE.exists(): MODULE=ROOT/"custom_components/tater_satellite/wake_audio_stream.py"
spec=importlib.util.spec_from_file_location("wake_audio_stream_under_test",MODULE)
stream=importlib.util.module_from_spec(spec);spec.loader.exec_module(stream)

def packet(*,flags=7,samples=24000,meta=None):
    metadata={"source_device":"Atom Office","wake_word":"hey_tater","verification_samples":min(16000,samples),
              "max_probability":1.0,"average_probability":.99,"probability_cutoff":.99,
              "peak_probability_cutoff":.99,"rise_score":.1,"active_windows":5,"min_active_windows":3,
              "detection_profile":"balanced","probability_history":"0.8,0.9,1"}
    metadata.update(meta or {})
    encoded=json.dumps(metadata).encode()
    return stream.HEADER.pack(b"TWA1",1,1,flags,99,16000,samples,len(encoded))+encoded+b"\x01\x02"*samples

class StreamTests(unittest.TestCase):
    def test_shared_clip_preserves_capture_and_verification_window(self):
        parsed=stream.parse_packet(packet())
        self.assertTrue(parsed["verify"] and parsed["enforce"])
        self.assertEqual(parsed["capture_event"],"wake_detected")
        legacy=stream.verifier_packet(parsed)
        self.assertEqual(struct.unpack_from("<4sBBHIII",legacy),(b"TWV1",1,1,1,99,16000,16000))
        self.assertEqual(legacy[20:],parsed["pcm"][-32000:])
        target,headers,pcm=stream.capture_request(parsed,"http://10.0.0.5:8789/",source_device="Office Atom")
        self.assertEqual(target,"http://10.0.0.5:8789/api/upload_captured_audio_raw")
        self.assertEqual(headers["X-Event-Type"],"wake_detected")
        self.assertEqual(headers["X-Source-Device"],"Office Atom")
        self.assertEqual(headers["X-Probability-Cutoff"],"252")
        self.assertEqual(headers["X-Audio-Format"],"pcm_s16le")
        self.assertEqual(pcm,parsed["pcm"])

    def test_close_miss_does_not_request_verification(self):
        parsed=stream.parse_packet(packet(flags=8))
        self.assertFalse(parsed["verify"] or parsed["enforce"])
        self.assertEqual(parsed["capture_event"],"close_miss")

    def test_old_default_trainer_host_and_existing_upload_path(self):
        parsed=stream.parse_packet(packet(flags=4))
        self.assertEqual(stream.capture_request(parsed,"http://trainer.local:8789")[0],
                         "http://127.0.0.1:8789/api/upload_captured_audio_raw")
        self.assertEqual(stream.capture_request(parsed,"https://trainer.local:8789/api/upload_captured_audio_raw",fallback_host="10.1.2.3")[0],
                         "https://10.1.2.3:8789/api/upload_captured_audio_raw")
        for target in ("file:///tmp", "http://user:password@example.test", "http://x/?token=secret"):
            with self.subTest(target=target),self.assertRaises(ValueError):stream.capture_request(parsed,target)

    def test_truncated_extra_and_oversized_payloads_rejected(self):
        raw=packet()
        for bad in (raw[:-1],raw+b"\0",raw[:20],packet(samples=24001),packet(samples=0)):
            with self.assertRaises(ValueError):stream.parse_packet(bad)
        for flags in (0,1,12,16,32768):
            with self.subTest(flags=flags),self.assertRaises(ValueError):stream.parse_packet(packet(flags=flags))

    def test_invalid_metadata_cannot_reach_trainer(self):
        for meta in ({"max_probability":float("nan")},{"average_probability":2},
                     {"verification_samples":True},{"verification_samples":24001},
                     {"active_windows":-1},{"wake_word":[]},{"probability_history":"x"*300}):
            with self.subTest(meta=meta),self.assertRaises(ValueError):stream.parse_packet(packet(meta=meta))
        raw=bytearray(packet());raw[24]=255
        with self.assertRaises(ValueError):stream.parse_packet(raw)

    def test_header_values_cannot_inject_http_headers(self):
        parsed=stream.parse_packet(packet(meta={"wake_word":"Hey Tater\r\nInjected: yes"}))
        _,headers,_=stream.capture_request(parsed,"http://trainer")
        self.assertFalse(any("\r" in value or "\n" in value for value in headers.values()))

if __name__=="__main__":unittest.main()
