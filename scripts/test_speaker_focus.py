"""Target-speaker enrollment and the regular audio fallback."""
from __future__ import annotations

import asyncio
from pathlib import Path
import sys
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tater_voice import speaker_focus as focus


class FakeStream:
    def push(self, audio, *, finish=False):
        return bytes(audio)


def voiceprint():
    return {"revision": focus.MODEL_REVISION, "embedding": [1.0] * focus.VOICEPRINT_DIMENSIONS, "floor": 40.0}


class SpeakerFocusTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.active = b"\xe8\x03" * (focus.CONFIRMATION_BYTES // 2)

    def turn(self, callback, *, endpoint=True, extract=True):
        result = focus.SpeakerFocusTurn(Path("/unused"), voiceprint(), callback, endpoint=endpoint, extract=extract)
        result.stream = FakeStream()
        return result

    def test_voiceprints_are_revision_and_dimension_checked(self):
        self.assertEqual(focus.normalize_voiceprint(voiceprint()), voiceprint())
        self.assertFalse(focus.normalize_voiceprint(dict(voiceprint(), revision="old")))
        self.assertFalse(focus.normalize_voiceprint(dict(voiceprint(), embedding=[1])))
        self.assertFalse(focus.normalize_voiceprint(dict(voiceprint(), embedding=[float("nan")] * 256)))

    async def test_tv_or_guest_can_be_filtered_but_cannot_enable_focus(self):
        turn = self.turn(lambda _: (False, .41))
        turn.output[:] = self.active
        turn.scheduled = len(turn.output)
        turn._schedule_confirmation()
        self.assertEqual(await turn.extracted_audio(self.active), b"")
        self.assertFalse(turn.confirmed)
        self.assertEqual(turn.score, .41)
        self.assertEqual(turn.endpoint_silence(len(turn.output), .7), 0.0)

    async def test_verified_voice_uses_extracted_pcm_from_the_first_frame(self):
        turn = self.turn(lambda _: (True, .78), endpoint=False)
        turn.output[:] = self.active
        turn.scheduled = len(turn.output)
        turn._schedule_confirmation()
        raw = b"\xd0\x07" * (len(turn.output) // 2)
        result = await turn.extracted_audio(raw)
        self.assertTrue(turn.confirmed)
        self.assertEqual(result, self.active)
        self.assertEqual(turn.endpoint_silence(len(raw), .72), 0.0)

    async def test_confirmation_retries_after_initial_mix(self):
        answers = iter([(False, .45), (True, .68)])
        turn = self.turn(lambda _: next(answers))
        turn.output[:] = self.active
        turn._schedule_confirmation()
        await turn.confirmation_task
        turn.output.extend(self.active[:focus.CONFIRMATION_STEP_BYTES])
        turn._schedule_confirmation()
        await turn.confirmation_task
        turn._collect_confirmation()
        self.assertEqual(turn.checks, 2)
        self.assertTrue(turn.confirmed)
        self.assertEqual(turn.score, .68)

    async def test_only_fresh_confirmed_target_silence_ends_a_turn(self):
        turn = self.turn(lambda _: (True, .78), extract=False)
        silence = bytes(focus.FRAME_BYTES)
        turn.is_speech = lambda frame: frame != silence
        turn.output[:] = self.active
        turn._schedule_confirmation()
        await turn.confirmation_task
        turn.output.extend(silence * 57)
        size = len(turn.output)
        self.assertAlmostEqual(turn.endpoint_silence(size, .72), 1.14)
        self.assertEqual(turn.endpoint_silence(size + 9000, .72), 0.0)
        self.assertEqual(turn.endpoint_silence(size, 1.2), 0.0)
        turn.output.extend(self.active[:focus.FRAME_BYTES])
        self.assertAlmostEqual(turn.endpoint_silence(len(turn.output), .72), 1.16)
        turn.output.extend(self.active[:3 * focus.FRAME_BYTES])
        self.assertEqual(turn.endpoint_silence(len(turn.output), .72), 0.0)
        self.assertEqual(await turn.extracted_audio(bytes(turn.output)), b"")

    async def test_live_audio_replays_the_start_and_excludes_the_background_tail(self):
        turn = self.turn(lambda _: (True, .78))
        silence = bytes(focus.FRAME_BYTES)
        turn.is_speech = lambda frame: frame != silence
        turn.output[:] = silence * 3 + self.active
        turn.scheduled = len(turn.output)
        turn._schedule_confirmation()
        self.assertEqual(turn.live_audio(0), b"")
        await turn.confirmation_task
        prefix = turn.live_audio(0)
        self.assertEqual(prefix, silence * 3 + self.active)

        turn.output.extend(silence * 60)
        turn.scheduled = len(turn.output)
        self.assertEqual(turn.live_audio(len(prefix)), silence * 9)
        self.assertAlmostEqual(turn.endpoint_silence(len(turn.output), .72), 1.2)
        raw = b"\xd0\x07" * (len(turn.output) // 2)
        self.assertEqual(await turn.extracted_audio(raw), prefix + silence * 9)

    async def test_preselected_speaker_can_confirm_from_the_marked_wake_phrase(self):
        turn = self.automatic_turn(lambda _: ("second", .72))
        target = turn.voices["second"]
        turn.voiceprint, turn.confirm_voice, turn.speaker_name = target.voiceprint, target.confirm, target.name
        turn.stream = FakeStream()
        turn.add_wake_audio(self.active)
        turn.finish_wake_audio()
        await turn.selection_task
        command = self.active[:focus.MIN_CONFIRMATION_BYTES]
        turn.output[:] = command
        turn.scheduled = len(command)
        turn.observe(bytearray(command))
        self.assertEqual(turn.wake_score, .72)
        await turn.confirmation_task
        self.assertEqual(turn.live_audio(0), command)

    def automatic_turn(self, wake_match=None, *, first=.77, second=.61):
        voices = {
            "first": focus.FocusVoice("First", voiceprint(), lambda _: (True, first), speaker_id="first"),
            "second": focus.FocusVoice("Second", voiceprint(), lambda _: (True, second), speaker_id="second"),
        }
        return focus.SpeakerFocusTurn(
            Path("/unused"), None, None, endpoint=True, extract=True,
            voices=voices, wake_match=wake_match,
        )

    async def test_wake_resolves_the_voice_once_and_stays_out_of_the_command(self):
        match_wake = mock.Mock(return_value=("second", .72))
        turn = self.automatic_turn(match_wake)
        wake = b"\xd0\x07" * (focus.MAX_WAKE_REFERENCE_BYTES // 2)
        turn.add_wake_audio(wake + wake)
        self.assertEqual(len(turn.wake_audio), len(wake))
        turn.finish_wake_audio()
        await turn.selection_task
        turn._collect_selection()
        self.assertEqual(turn.speaker_name, "Second")
        self.assertEqual(turn.selection_source, "wake")
        self.assertFalse(turn.confirmed)
        self.assertEqual(turn.wake_score, .72)
        self.assertFalse(turn.output)
        self.assertFalse(turn.wake_audio)
        match_wake.assert_called_once_with(wake)
        turn.add_wake_audio(wake)
        turn.finish_wake_audio()

        with mock.patch.object(focus, "_open_stream", return_value=(FakeStream(), self.active)) as start:
            turn.observe(bytearray(self.active))
            await turn.task
            turn._collect_audio()
            self.assertEqual(turn.output, self.active)
            start.assert_called_once_with(Path("/unused"), turn.voices["second"].voiceprint, self.active)
        self.assertEqual(turn.speaker_name, "Second")
        match_wake.assert_called_once()

    async def test_short_wake_is_combined_with_early_command_but_never_reaches_stt(self):
        match_wake = mock.Mock(return_value=("second", .83))
        turn = self.automatic_turn(match_wake)
        wake = b"\xd0\x07" * (12 * focus.FRAME_BYTES // 2)
        turn.add_wake_audio(wake)
        turn.finish_wake_audio()
        self.assertIsNone(turn.selection_task)
        self.assertFalse(turn.wake_pending)
        match_wake.assert_not_called()

        command = self.active[:48 * focus.FRAME_BYTES]
        with mock.patch.object(focus, "_open_stream", return_value=(FakeStream(), command)) as start:
            turn.observe(bytearray(command))
            await turn.selection_task
            turn.observe(bytearray(command))
            await turn.task
            turn.observe(bytearray(command))
            self.assertEqual(turn.live_audio(0), command)
            self.assertEqual(await turn.extracted_audio(command), command)
        match_wake.assert_called_once_with(wake + command)
        start.assert_called_once_with(Path("/unused"), turn.voices["second"].voiceprint, command)
        self.assertEqual(turn.selection_source, "wake_command")
        self.assertEqual(turn.speaker_id, "second")

    async def test_weak_or_missing_wake_can_select_from_filtered_command(self):
        for complete in (True, False):
            with self.subTest(complete=complete):
                match_wake = mock.Mock(return_value=("", .42))
                turn = self.automatic_turn(match_wake)
                turn.add_wake_audio(self.active)
                turn.finish_wake_audio(complete=complete)
                if complete:
                    await turn.selection_task
                else:
                    match_wake.assert_not_called()

                command = (self.active + self.active)[:focus.COMMAND_PROBE_BYTES]
                with mock.patch.object(focus, "_open_stream", return_value=(FakeStream(), command)):
                    turn.observe(bytearray(command))
                    await turn.selection_task
                    turn._collect_selection()
                    if complete:
                        self.assertFalse(turn.confirmed)
                        turn.observe(bytearray(command))
                        await turn.selection_task
                        turn._collect_selection()
                self.assertTrue(turn.confirmed)
                self.assertEqual(turn.speaker_name, "First")
                self.assertEqual(turn.selection_source, "command")
                self.assertEqual(await turn.extracted_audio(command), command)

    async def test_followup_confirms_short_speech_for_its_existing_target(self):
        confirm = mock.Mock(return_value=(True, .80))
        turn = focus.SpeakerFocusTurn(
            Path("/unused"), voiceprint(), confirm, endpoint=False, extract=True,
            speaker_id="original", followup=True,
        )
        turn.stream = FakeStream()
        answer = self.active[:14 * focus.FRAME_BYTES] + bytes(25 * focus.FRAME_BYTES)
        self.assertEqual(await turn.extracted_audio(answer), answer)
        confirm.assert_called_once_with(answer)
        self.assertEqual(turn.speaker_id, "original")
        self.assertEqual(turn.selection_source, "continued_chat")

    async def test_two_close_command_matches_leave_audio_and_endpointing_on_normal_path(self):
        turn = self.automatic_turn(first=.77, second=.74)
        command = (self.active + self.active)[:focus.COMMAND_PROBE_BYTES]
        with mock.patch.object(focus, "_open_stream", return_value=(FakeStream(), command)):
            turn.observe(bytearray(command))
            await turn.selection_task
            turn._collect_selection()
        self.assertEqual(turn.reason, "ambiguous_voice")
        self.assertFalse(turn.confirmed)
        self.assertEqual(turn.speaker_name, "")
        self.assertEqual(turn.endpoint_silence(len(command), .70), 0.0)
        self.assertEqual(await turn.extracted_audio(command), b"")

    async def test_oversized_turn_cancels_pending_work(self):
        turn = self.turn(lambda _: (True, .78))
        turn.task = asyncio.create_task(asyncio.sleep(60))
        turn.confirmation_task = asyncio.create_task(asyncio.sleep(60))
        pending = (turn.task, turn.confirmation_task)
        turn.observe(bytearray(focus.MAX_TURN_BYTES + 2))
        for task in pending:
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(turn.reason, "turn_too_long")


if __name__ == "__main__":
    unittest.main()
