#!/usr/bin/env python3
"""Exercise real verifier deadlines, socket invalidation and background recovery."""
from __future__ import annotations

import asyncio
import base64
import json
from pathlib import Path
import sys
import threading
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tater_voice import native_live_settings, voice_pipeline as vp, wake_verifier
from tater_voice.voice_pipeline import backends


class RealtimeSocket:
    def __init__(self, *, blocked_commit=0, slow_close=False, prime_error=False):
        self.inbox = asyncio.Queue()
        self.sent = []
        self.audio = []
        self.commits = 0
        self.blocked_commit = blocked_commit
        self.prime_error = prime_error
        self.close_code = None
        self.blocked = asyncio.Event()
        self.close_started = asyncio.Event()
        self.close_release = asyncio.Event()
        if not slow_close:
            self.close_release.set()

    async def __aenter__(self):
        self.inbox.put_nowait({"type": "session.created"})
        return self

    async def __aexit__(self, *_args):
        self.close_started.set()
        await self.close_release.wait()
        self.close_code = 1000

    async def send(self, payload):
        event = json.loads(payload)
        self.sent.append(event)
        kind = event["type"]
        if kind == "session.update":
            self.inbox.put_nowait({"type": "session.updated"})
        elif kind == "input_audio_buffer.append":
            self.audio.append(base64.b64decode(event["audio"]))
        elif kind == "input_audio_buffer.commit":
            self.commits += 1
            if self.commits == self.blocked_commit:
                self.blocked.set()
            elif self.commits == 1 and self.prime_error:
                self.inbox.put_nowait({"type": "error", "error": {"message": "prime failed"}})
            else:
                # Even a hallucinated primer transcript must never be used as
                # a wake decision or counted as a real verification request.
                self.complete("primer must be discarded" if self.commits == 1 else "Hey Tater")

    def complete(self, text):
        self.inbox.put_nowait({
            "type": "conversation.item.input_audio_transcription.completed",
            "transcript": text,
        })

    async def recv(self):
        return json.dumps(await self.inbox.get())


class RealtimeWakeVerifierRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sockets = []
        self.state = {"api_key": "test-key", "base_url": "http://127.0.0.1:12345"}
        self.client = backends._RealtimeWakeVerifierClient(
            load_server=mock.Mock(), process_lock=threading.RLock(), state=self.state,
            model_alias="test-realtime", backend_label="Test Realtime",
        )
        self.server = mock.patch.object(
            backends, "run_stt", new=mock.AsyncMock(return_value={"base_url": self.state["base_url"]}),
        )
        self.connect_patch = mock.patch.object(backends, "websocket_connect", side_effect=self.connect)
        self.server.start()
        self.connector = self.connect_patch.start()
        self.tasks = []
        self.pcm = b"\x01\x00" * 16000
        self.fmt = {"rate": 16000, "width": 2, "channels": 1}

    def connect(self, *_args, **_kwargs):
        return self.sockets[self.connector.call_count - 1]

    async def asyncTearDown(self):
        for socket in self.sockets:
            socket.close_release.set()
        for task in self.tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        await self.client.close()
        self.connect_patch.stop()
        self.server.stop()

    async def verify(self):
        async def transcribe(**kwargs):
            return await self.client.transcribe(kwargs["audio_bytes"], kwargs["audio_format"], kwargs["language"])

        with (
            mock.patch.object(native_live_settings, "shared_wake_settings_snapshot", return_value={
                "wake_word": "hey_tater", "wake_verifier_timeout_ms": 350,
            }),
            mock.patch.object(vp, "_selected_stt_backend", return_value="voxtral_realtime_llama_cpp"),
            mock.patch.object(vp, "_resolve_stt_backend", return_value=("voxtral_realtime_llama_cpp", "")),
            mock.patch.object(vp, "_native_transcribe_wake_audio_bytes", side_effect=transcribe),
        ):
            return await wake_verifier.verify_packet(wake_verifier.build_packet(self.pcm, request_id=12))

    async def test_silent_inference_is_drained_once_before_first_real_check(self):
        socket = RealtimeSocket()
        self.sockets.append(socket)
        snapshot = await self.client.warm()
        self.assertEqual(socket.audio, [bytes(32000)])
        self.assertTrue(snapshot["ready"])
        self.assertEqual(snapshot["requests"], 0)
        result = await self.verify()
        self.assertEqual(result["transcript"], "Hey Tater")
        self.assertEqual(result["reason"], "matched")
        self.assertEqual(socket.audio, [bytes(32000), self.pcm])
        await self.client.warm()
        self.assertEqual(socket.commits, 2)
        self.assertEqual(self.client.requests, 1)
        # Ready checks do not queue another load operation in the STT executor.
        self.assertEqual(backends.run_stt.await_count, 2)  # two explicit warm calls

    async def test_timeout_returns_before_slow_close_then_rewarms_without_stale_text(self):
        old = RealtimeSocket(blocked_commit=2, slow_close=True)
        replacement = RealtimeSocket()
        self.sockets.extend([old, replacement])
        await self.client.warm()
        result = await asyncio.wait_for(self.verify(), timeout=0.4)
        self.assertEqual(result["reason"], "server_timeout_fail_open")
        self.assertFalse(result["available"])
        self.assertTrue(result["accepted"])
        self.assertIsNone(self.client.websocket)
        self.assertIsNone(old.close_code)
        self.assertFalse(old.close_release.is_set())

        # No new request may wait behind recovery or read an in-flight result
        # that arrives on the timed-out socket after cancellation.
        old.complete("wrong stale wake transcript")
        next_result = await asyncio.wait_for(self.verify(), timeout=0.1)
        self.assertEqual(next_result["reason"], "stt_warming_fail_open")
        self.assertEqual(next_result["transcript"], "")
        self.assertEqual(self.connector.call_count, 1)
        recovery = self.client.recovery_task
        old.close_release.set()
        await asyncio.wait_for(recovery, timeout=0.5)
        self.assertEqual(replacement.audio, [bytes(32000)])
        result = await self.verify()
        self.assertEqual(result["reason"], "matched")
        self.assertEqual(result["transcript"], "Hey Tater")
        self.assertEqual(old.close_code, 1000)
        self.assertEqual(self.connector.call_count, 2)

    async def test_queued_timeout_does_not_discard_another_active_check(self):
        socket = RealtimeSocket(blocked_commit=2)
        self.sockets.append(socket)
        await self.client.warm()
        first = asyncio.create_task(self.client.transcribe(self.pcm, self.fmt, "en"))
        self.tasks.append(first)
        await asyncio.wait_for(socket.blocked.wait(), timeout=0.5)
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.client.transcribe(self.pcm, self.fmt, "en"), timeout=0.02)
        self.assertFalse(socket.close_started.is_set())
        self.assertIsNone(self.client.recovery_task)
        socket.complete("first check transcript")
        self.assertEqual(await first, "first check transcript")
        self.assertTrue(self.client.snapshot()["ready"])

    async def test_cold_checks_schedule_only_one_warmup_and_fail_open_promptly(self):
        socket = RealtimeSocket(blocked_commit=1)
        self.sockets.append(socket)
        for _ in range(2):
            result = await asyncio.wait_for(self.verify(), timeout=0.1)
            self.assertEqual(result["reason"], "stt_warming_fail_open")
        await asyncio.wait_for(socket.blocked.wait(), timeout=0.5)
        self.assertEqual(self.connector.call_count, 1)
        self.assertEqual(socket.audio, [bytes(32000)])
        self.assertEqual(self.client.requests, 0)
        recovery = self.client.recovery_task
        await self.client.close()
        self.assertTrue(recovery.done())
        self.assertIsNone(self.client.websocket)
        self.assertIsNone(self.client.recovery_task)
        self.assertFalse(self.client.cleanup_tasks)

    async def test_restart_discards_old_session_and_primes_the_new_server(self):
        old, replacement = RealtimeSocket(), RealtimeSocket()
        self.sockets.extend([old, replacement])
        await self.client.warm()
        self.state["api_key"] = "new-server-key"
        result = await self.verify()
        self.assertEqual(result["reason"], "stt_warming_fail_open")
        await asyncio.wait_for(self.client.recovery_task, timeout=0.5)
        self.assertEqual(old.commits, 1)
        self.assertEqual(replacement.audio, [bytes(32000)])
        self.assertEqual((await self.verify())["reason"], "matched")

    async def test_failed_primer_never_marks_ready_and_next_check_recovers(self):
        old, replacement = RealtimeSocket(prime_error=True, slow_close=True), RealtimeSocket()
        self.sockets.extend([old, replacement])
        with self.assertRaisesRegex(RuntimeError, "prime failed"):
            await self.client.warm()
        self.assertFalse(self.client.snapshot()["ready"])
        self.assertIsNone(self.client.websocket)
        self.assertEqual((await self.verify())["reason"], "stt_warming_fail_open")
        await asyncio.wait_for(old.close_started.wait(), timeout=0.5)
        self.assertEqual(self.connector.call_count, 1)
        old.close_release.set()
        await asyncio.wait_for(self.client.recovery_task, timeout=0.5)
        self.assertEqual((await self.verify())["reason"], "matched")

    async def test_server_error_rewarms_without_retrying_inside_the_decision(self):
        old, replacement = RealtimeSocket(blocked_commit=2), RealtimeSocket()
        self.sockets.extend([old, replacement])
        await self.client.warm()
        task = asyncio.create_task(self.verify())
        self.tasks.append(task)
        await asyncio.wait_for(old.blocked.wait(), timeout=0.5)
        old.inbox.put_nowait({"type": "error", "error": {"message": "connection lost"}})
        result = await task
        self.assertFalse(result["available"])
        self.assertIn("verifier_error_fail_open", result["reason"])
        self.assertEqual(old.commits, 2)
        await asyncio.wait_for(self.client.recovery_task, timeout=0.5)
        self.assertEqual(replacement.commits, 1)
        self.assertEqual((await self.verify())["reason"], "matched")

    async def test_shutdown_during_cleanup_does_not_reconnect(self):
        socket = RealtimeSocket(blocked_commit=2, slow_close=True)
        self.sockets.append(socket)
        await self.client.warm()
        await self.verify()
        await asyncio.wait_for(socket.close_started.wait(), timeout=0.5)
        close_task = asyncio.create_task(self.client.close())
        self.tasks.append(close_task)
        await asyncio.sleep(0)
        socket.close_release.set()
        await asyncio.wait_for(close_task, timeout=0.5)
        self.assertEqual(self.connector.call_count, 1)
        self.assertIsNone(self.client.recovery_task)
        self.assertFalse(self.client.cleanup_tasks)


if __name__ == "__main__":
    unittest.main()
