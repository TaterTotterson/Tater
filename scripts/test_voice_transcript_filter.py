#!/usr/bin/env python3
from __future__ import annotations

import asyncio
import contextlib
import unittest
from unittest import mock

from tater_voice import voice_pipeline as vp
from tater_voice.voice_pipeline import backends, conversation
from tater_voice import display_cameras, intercom, speaker_focus, speaker_id


def session(**kwargs):
    values = {
        "selector": "native:voice-test",
        "session_id": "test-turn",
        "conversation_id": "test-conversation",
        "wake_word": "hey_tater",
        "audio_format": {"rate": 16000, "width": 2, "channels": 1},
        "started_ts": 1.0,
        "startup_gate_until_ts": 0.0,
    }
    return conversation.VoiceSessionRuntime(**(values | kwargs))


class VoiceTranscriptTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        for owner, name, result in (
            (speaker_id, "consume_pending_enrollment", None),
            (display_cameras, "is_talkback_wake_word", False),
            (intercom, "is_broadcast_wake_word", False),
            (vp, "_native_debug", None),
            (vp, "_voice_metrics_record_stt", None),
            (vp, "_voice_metrics_record_turn", None),
            (vp, "_cancel_audio_stall_watch", None),
        ):
            self.stack.enter_context(mock.patch.object(owner, name, return_value=result))
        self.stack.enter_context(
            mock.patch.object(intercom, "handle_voice_turn", new=mock.AsyncMock(return_value=None))
        )
        self.stack.enter_context(
            mock.patch.object(intercom, "close_auto_reply_for_selector", new=mock.AsyncMock())
        )
        self.stack.enter_context(
            mock.patch.object(
                vp, "run_speech", new=mock.AsyncMock(return_value={"reason": "disabled"})
            )
        )
        self.stack.enter_context(
            mock.patch.object(vp, "_publish_conversation_display", new=mock.AsyncMock())
        )
        self.hydra = self.stack.enter_context(
            mock.patch.object(
                vp, "_run_hydra_turn_for_voice", new=mock.AsyncMock(return_value="Understood.")
            )
        )

    async def test_recognized_speech_reaches_hydra_without_word_or_duration_rules(self):
        for text in (
            "You're cool, dude. You know that?",
            "What's that?",
            "I like this.",
            "yes",
            "go",
            "turn on",
            "turn on the",
            "hmm",
            "是",
            "é",
            "こんにちは",
            "5",
        ):
            with self.subTest(text=text):
                self.hydra.reset_mock()
                turn = session(speech_duration_s=0.02)
                with mock.patch.object(
                    vp, "_native_transcribe_session_audio", new=mock.AsyncMock(return_value=text)
                ):
                    result = await vp._process_voice_turn(turn)
                self.assertEqual(result["transcript"], text)
                self.assertEqual(result["response_text"], "Understood.")
                self.hydra.assert_awaited_once_with(
                    transcript=text, conv_id=turn.conversation_id, session=turn
                )

    async def test_blank_or_punctuation_only_text_does_not_call_hydra(self):
        for text in ("", " ", "...", "?!", "—"):
            with self.subTest(text=text):
                self.hydra.reset_mock()
                with mock.patch.object(
                    vp, "_native_transcribe_session_audio", new=mock.AsyncMock(return_value=text)
                ):
                    result = await vp._process_voice_turn(session())
                self.assertTrue(result["no_op"])
                self.hydra.assert_not_awaited()

    async def test_focused_stream_starts_after_confirmation_and_sends_only_isolated_audio(self):
        focus = speaker_focus.SpeakerFocusTurn(None, None, None, endpoint=False, extract=True)
        focus.output.extend(b"first word")
        turn = session(speaker_focus=focus, stt_backend_effective="voxtral_realtime_llama_cpp")
        received = []

        async def transcribe_stream(*, queue, session_ref, **kwargs):
            while (chunk := await queue.get()) is not None:
                received.append(chunk)
            session_ref.stt_transcript = "First word and the rest."

        with (
            mock.patch.object(vp, "_native_voxtral_realtime_stream_stt_task", new=transcribe_stream),
            mock.patch.object(vp, "_wyoming_stt_queue_max_chunks", return_value=8),
            mock.patch.object(vp, "_transcribe_captured_pcm", new=mock.AsyncMock()) as batch,
        ):
            vp._feed_speaker_focus_stt(turn)
            self.assertIsNone(turn.stt_task)
            focus.confirmed = True
            vp._feed_speaker_focus_stt(turn)
            self.assertEqual(turn.speaker_focus_stt_bytes, len(b"first word"))
            result = await vp._finish_speaker_focus_stt(turn, b"first word and the rest")
        self.assertEqual(received, [b"first word", b" and the rest"])
        self.assertEqual(result, "First word and the rest.")
        batch.assert_not_awaited()

    async def test_unclear_focused_speech_ends_quietly_without_using_mixed_audio(self):
        for confirmed, wake_score, isolated, followup in (
            (True, None, b"isolated", False), (False, .72, b"", False), (False, None, b"", True),
        ):
            with self.subTest(confirmed=confirmed, followup=followup):
                focus = speaker_focus.SpeakerFocusTurn(None, None, None, endpoint=True, extract=True, followup=followup)
                focus.confirmed, focus.wake_score = confirmed, wake_score
                turn = session(speaker_focus=focus, audio_buffer=bytearray(b"mixed audio"), speech_duration_s=1.0)
                runtime = {"lock": asyncio.Lock(), "session": turn}
                with (
                    mock.patch.object(vp, "_selector_runtime", return_value=runtime),
                    mock.patch.object(focus, "extracted_audio", new=mock.AsyncMock(return_value=isolated)),
                    mock.patch.object(vp, "_native_transcribe_session_audio", new=mock.AsyncMock()) as regular,
                    mock.patch.object(vp, "_transcribe_captured_pcm", new=mock.AsyncMock(return_value="")) as batch,
                    mock.patch.object(speaker_focus, "record_turn") as record,
                    mock.patch.object(vp, "_esphome_send_event", new=mock.AsyncMock()) as send_event,
                    mock.patch.object(vp, "_send_voice_no_text_recognized", new=mock.AsyncMock()) as error,
                    mock.patch.object(vp, "_send_voice_run_end", new=mock.AsyncMock()) as finish,
                    mock.patch.object(vp, "_continued_chat_enabled") as continued_chat,
                ):
                    await vp._finalize_session(
                        turn.selector, object(), object(), session_id=turn.session_id,
                        abort=False, reason="speaker_focus" if confirmed else "server_vad",
                    )
                self.assertIsNone(runtime["session"])
                self.assertEqual(turn.stt_transcript, "")
                self.assertEqual(record.call_args.kwargs["reason"], "speaker_focus_unclear")
                self.assertEqual(finish.await_args.kwargs["reason"], "speaker_focus_unclear")
                self.assertEqual([call.args[2][-1] for call in send_event.await_args_list], ["STT_VAD_END", "STT_END"])
                error.assert_not_awaited()
                continued_chat.assert_not_called()
                if isolated:
                    batch.assert_awaited_once_with(turn, isolated)
                else:
                    batch.assert_not_awaited()
                regular.assert_not_awaited()
                self.hydra.assert_not_awaited()

    def test_followup_voice_is_consumed_only_for_the_pending_conversation(self):
        runtime = {}
        with mock.patch.object(vp, "_now", return_value=1.0) as now:
            for conversation in ("", "chat"):
                vp._arm_pending_followup(runtime, "chat", speaker_id="speaker")
                self.assertEqual(vp._claim_pending_followup(runtime, conversation), ("chat", "speaker"))
                self.assertEqual(vp._claim_pending_followup(runtime), ("", ""))

            vp._arm_pending_followup(runtime, "chat", speaker_id="speaker")
            self.assertEqual(vp._claim_pending_followup(runtime, "new chat"), ("", ""))
            self.assertEqual(vp._claim_pending_followup(runtime, "chat"), ("", ""))

            vp._arm_pending_followup(runtime, "chat", speaker_id="speaker")
            now.return_value += vp.DEFAULT_CONTINUED_CHAT_REUSE_SECONDS + 1
            self.assertEqual(vp._claim_pending_followup(runtime), ("", ""))

            vp._arm_pending_followup(runtime, "chat", speaker_id="speaker", playback_s=40.0)
            now.return_value += 40.0
            self.assertEqual(vp._claim_pending_followup(runtime, "chat"), ("chat", "speaker"))

    async def test_unconfirmed_focus_uses_regular_transcription(self):
        focus = speaker_focus.SpeakerFocusTurn(None, None, None, endpoint=True, extract=True)
        turn = session(speaker_focus=focus, stt_backend_effective="voxtral_realtime_llama_cpp")
        turn.audio_buffer.extend(b"room audio")
        with (
            mock.patch.object(backends, "spud_link_should_use_hub", return_value=False),
            mock.patch.object(speaker_focus, "record_turn"),
            mock.patch.object(vp, "_transcribe_captured_pcm", new=mock.AsyncMock(return_value="Hello")) as batch,
        ):
            self.assertEqual(await vp._transcribe_with_speaker_focus(turn), "Hello")
        batch.assert_awaited_once_with(turn, b"room audio")

    async def test_no_speech_finishes_quietly_without_an_error_prompt(self):
        turn = session(audio_buffer=bytearray(32000))
        runtime = {"lock": asyncio.Lock(), "session": turn}
        with (
            mock.patch.object(vp, "_selector_runtime", return_value=runtime),
            mock.patch.object(
                vp, "_native_transcribe_session_audio", new=mock.AsyncMock(return_value="")
            ),
            mock.patch.object(vp, "_esphome_send_event", new=mock.AsyncMock()),
            mock.patch.object(vp, "_send_voice_no_text_recognized", new=mock.AsyncMock()) as error,
            mock.patch.object(vp, "_send_voice_run_end", new=mock.AsyncMock()) as finish,
        ):
            await vp._finalize_session(
                turn.selector,
                object(),
                object(),
                session_id=turn.session_id,
                abort=False,
                reason="server_vad",
            )
        finish.assert_awaited_once()
        error.assert_not_awaited()
        self.hydra.assert_not_awaited()
        self.assertIsNone(runtime["session"])

    async def test_detected_speech_with_two_blank_results_requests_a_repeat_only_after_retry(self):
        turn = session(audio_buffer=bytearray(b"\x01\x00" * 2000), speech_duration_s=0.02)
        runtime = {"lock": asyncio.Lock(), "session": turn}
        with (
            mock.patch.object(vp, "_selector_runtime", return_value=runtime),
            mock.patch.object(
                backends,
                "_native_transcribe_session_audio_once",
                new=mock.AsyncMock(return_value=""),
            ),
            mock.patch.object(
                backends,
                "_native_transcribe_local_audio_bytes",
                new=mock.AsyncMock(return_value=""),
            ) as retry,
            mock.patch.object(vp, "_esphome_send_event", new=mock.AsyncMock()),
            mock.patch.object(vp, "_send_voice_no_text_recognized", new=mock.AsyncMock()) as error,
            mock.patch.object(vp, "_send_voice_run_end", new=mock.AsyncMock()),
        ):
            await vp._finalize_session(
                turn.selector,
                object(),
                object(),
                session_id=turn.session_id,
                abort=False,
                reason="server_vad",
            )
            self.assertTrue(turn.stt_empty_retry_attempted)
        retry.assert_awaited_once()
        error.assert_awaited_once()
        self.hydra.assert_not_awaited()


class EmptyTranscriptRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_punctuation_only_results_are_empty_for_retry_and_silence_handling(self):
        for speech, expected in ((0.02, "Yes"), (0.0, "")):
            with self.subTest(speech=speech):
                turn = session(speech_duration_s=speech, audio_buffer=bytearray(32000))
                with (
                    mock.patch.object(
                        backends,
                        "_native_transcribe_session_audio_once",
                        new=mock.AsyncMock(return_value="..."),
                    ),
                    mock.patch.object(
                        backends,
                        "_native_transcribe_local_audio_bytes",
                        new=mock.AsyncMock(return_value="Yes"),
                    ) as retry,
                ):
                    self.assertEqual(
                        await backends._native_transcribe_session_audio(turn), expected
                    )
                self.assertEqual(retry.await_count, int(speech > 0))

    async def test_short_speech_retries_the_full_recording_with_the_selected_provider_once(self):
        turn = session(
            stt_backend="voxtral_realtime_llama_cpp",
            stt_backend_effective="voxtral_realtime_llama_cpp",
            speech_duration_s=0.02,
            audio_buffer=bytearray(b"\x01\x00" * 2000),
        )
        with (
            mock.patch.object(
                backends,
                "_native_transcribe_session_audio_once",
                new=mock.AsyncMock(return_value=""),
            ) as first,
            mock.patch.object(
                backends,
                "_native_transcribe_local_audio_bytes",
                new=mock.AsyncMock(return_value="Yes."),
            ) as retry,
        ):
            self.assertEqual(await backends._native_transcribe_session_audio(turn), "Yes.")
            self.assertEqual(await backends._native_transcribe_session_audio(turn), "Yes.")
        first.assert_awaited_once()
        retry.assert_awaited_once_with(
            backend="voxtral_realtime_llama_cpp",
            audio_bytes=bytes(turn.audio_buffer),
            audio_format=turn.audio_format,
            language=turn.language,
            selector=turn.selector,
            session_id=turn.session_id,
            partial=False,
        )

    async def test_silence_and_successful_transcripts_do_not_retry(self):
        for text, speech in (("", 0.0), ("No.", 0.02)):
            with self.subTest(text=text):
                turn = session(audio_buffer=bytearray(32000), speech_duration_s=speech)
                with (
                    mock.patch.object(
                        backends,
                        "_native_transcribe_session_audio_once",
                        new=mock.AsyncMock(return_value=text),
                    ),
                    mock.patch.object(
                        backends, "_native_transcribe_local_audio_bytes", new=mock.AsyncMock()
                    ) as retry,
                ):
                    self.assertEqual(await backends._native_transcribe_session_audio(turn), text)
                retry.assert_not_awaited()

    async def test_a_second_empty_result_does_not_loop(self):
        turn = session(speech_duration_s=0.1, audio_buffer=bytearray(32000))
        with (
            mock.patch.object(
                backends,
                "_native_transcribe_session_audio_once",
                new=mock.AsyncMock(return_value=""),
            ) as first,
            mock.patch.object(
                backends,
                "_native_transcribe_local_audio_bytes",
                new=mock.AsyncMock(return_value=""),
            ) as retry,
        ):
            self.assertEqual(await backends._native_transcribe_session_audio(turn), "")
            self.assertEqual(await backends._native_transcribe_session_audio(turn), "")
        first.assert_awaited_once()
        retry.assert_awaited_once()

    async def test_wyoming_retry_uses_its_whole_buffer_protocol(self):
        turn = session(
            stt_backend="wyoming",
            stt_backend_effective="wyoming",
            speech_duration_s=0.1,
            audio_buffer=bytearray(32000),
        )
        with (
            mock.patch.object(
                backends,
                "_native_transcribe_session_audio_once",
                new=mock.AsyncMock(return_value=""),
            ),
            mock.patch.object(backends, "spud_link_should_use_hub", return_value=False),
            mock.patch.object(
                backends,
                "_native_wyoming_transcribe_audio_bytes",
                new=mock.AsyncMock(return_value="Go"),
            ) as retry,
        ):
            self.assertEqual(await backends._native_transcribe_session_audio(turn), "Go")
        retry.assert_awaited_once_with(bytes(turn.audio_buffer), turn.audio_format, turn.language)

    async def test_an_existing_stream_fallback_does_not_add_another_retry(self):
        turn = session(
            stt_stream_fallback_used=True, speech_duration_s=0.1, audio_buffer=bytearray(32000)
        )
        with (
            mock.patch.object(
                backends,
                "_native_transcribe_session_audio_once",
                new=mock.AsyncMock(return_value=""),
            ),
            mock.patch.object(
                backends, "_native_transcribe_local_audio_bytes", new=mock.AsyncMock()
            ) as retry,
        ):
            self.assertEqual(await backends._native_transcribe_session_audio(turn), "")
        retry.assert_not_awaited()

    async def test_an_empty_stream_retry_recovers_a_real_short_command(self):
        turn = session(
            stt_backend="voxtral_realtime_llama_cpp",
            stt_backend_effective="voxtral_realtime_llama_cpp",
            speech_duration_s=0.02,
            audio_buffer=bytearray(b"\x01\x00" * 2000),
        )
        with (
            mock.patch.object(backends, "spud_link_should_use_hub", return_value=False),
            mock.patch.object(
                backends,
                "_native_transcribe_local_audio_bytes",
                new=mock.AsyncMock(return_value="What's that?"),
            ) as retry,
        ):
            self.assertEqual(await backends._native_transcribe_session_audio(turn), "What's that?")
        retry.assert_awaited_once()

    async def test_retry_provider_failure_does_not_crash_the_voice_turn(self):
        turn = session(speech_duration_s=0.1, audio_buffer=bytearray(32000))
        with (
            mock.patch.object(
                backends,
                "_native_transcribe_session_audio_once",
                new=mock.AsyncMock(return_value=""),
            ),
            mock.patch.object(
                backends,
                "_native_transcribe_local_audio_bytes",
                new=mock.AsyncMock(side_effect=RuntimeError("provider unavailable")),
            ) as retry,
        ):
            self.assertEqual(await backends._native_transcribe_session_audio(turn), "")
            self.assertEqual(await backends._native_transcribe_session_audio(turn), "")
        retry.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()
