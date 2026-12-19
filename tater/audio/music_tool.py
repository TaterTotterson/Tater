"""Compose and deliver a song using Tater's native ACE Music generator."""

import asyncio
import json
import logging
import math

from tater.audio import music_generation
from tater.extensions.base import ToolVerba
from tater.extensions.results import action_failure, action_success
from tater.llm.runtime import get_primary_llm_client_from_env, llm_structured_chat

logger = logging.getLogger(__name__)
ACE_CREDIT = "[ACE Music](https://acemusic.ai)"
SONG_PLAN = (
    "Plan the requested original song. Use a short caption describing the genre, mood, instruments, and vocal style. "
    "For a vocal song, preserve lyrics the user supplied or write original lyrics in the requested language, "
    "using section tags like [Verse] and [Chorus]. For instrumental music use empty lyrics. "
    "Match the lyrics to the requested length. Leave the duration unset if the user gives no length."
)
SONG_PLAN_SCHEMA = {
    "type": "object",
    "properties": {
        "caption": {"type": "string", "minLength": 1},
        "lyrics": {"type": "string"},
        "duration_seconds": {"type": ["number", "null"], "minimum": 0.08, "maximum": 600},
    },
    "required": ["caption", "lyrics"],
    "additionalProperties": False,
}


async def _announce_song_failure(selector: str, *, saved: bool) -> None:
    from tater.audio import speech
    from tater_voice.voice_pipeline import wait_for_voice_idle

    text = (
        "I saved your song in the music gallery, but I couldn't play it here."
        if saved else "I couldn't finish creating your song. Please try again."
    )
    try:
        await wait_for_voice_idle(selector)
        result = await speech.speak_announcement_targets(
            targets=[f"voice_core:{selector}"], text=text, backend=speech.ANNOUNCEMENT_TTS_DIRECT_BACKEND,
            ha_base="", token="", tts_kind="announcement",
        )
        if not result.get("ok"):
            logger.warning("Could not deliver the song failure announcement")
    except Exception as exc:
        logger.warning("Song failure announcement failed (%s)", type(exc).__name__)


class AceMusicVerba(ToolVerba):
    name = "ace_music"
    verba_name = "ACE Music"
    pretty_name = "ACE Music"
    description = (
        "Turn a description or lyrics into an original song, jingle, or instrumental. "
        "Hear it on the requesting satellite or get an MP3 in chat. Powered by ACE Music (https://acemusic.ai)."
    )
    verba_dec = description
    tags = ["music", "audio", "generation"]
    platforms = ["voice_core", "webui", "discord", "matrix", "telegram"]
    usage = '{"function":"ace_music","arguments":{"request":"Make a 30-second instrumental with warm piano and soft drums."}}'
    when_to_use = "Generate original songs, jingles, and instrumentals as audio using ACE Music."
    how_to_use = (
        "Default to ACE Music for original music generation. Use the requested generator if the user names one. "
        "Use music playback for existing tracks and answer lyrics-only requests in chat. "
        "Pass the full request, preserving supplied lyrics, language, genre, mood, instruments, and duration."
    )
    argument_schema = {
        "type": "object",
        "properties": {
            "request": {
                "type": "string",
                "description": (
                    "The full request to render a new track, including any lyrics, musical style, and duration. "
                    "Choose playback for existing music, answer lyrics-only requests in chat, and honor a named generator."
                ),
            },
        },
        "required": ["request"],
    }
    common_needs = ["request"]
    waiting_prompt_template = "Briefly acknowledge the song request without saying generation has started. Output only that message."

    def __init__(self):
        self._satellite_jobs: set[asyncio.Task] = set()

    @staticmethod
    async def _generate(query, llm_client):
        response = await llm_structured_chat(
            llm_client,
            messages=[{"role": "system", "content": SONG_PLAN}, {"role": "user", "content": query}],
            schema=SONG_PLAN_SCHEMA, function_name="plan_ace_music_song",
        )
        plan = json.loads(response["message"]["content"])
        caption = plan["caption"].strip()
        if not caption:
            raise ValueError("Could not interpret the song request.")
        duration = plan.get("duration_seconds")
        if duration is not None and not math.isfinite(duration):
            raise ValueError("Invalid song duration.")
        return await music_generation.generate_music(caption, lyrics=plan["lyrics"], duration_seconds=duration)

    @staticmethod
    def _preflight(query):
        if not query:
            return action_failure(code="missing_request", message="Describe the song you’d like to create.")
        try:
            music_generation.require_music_ready(allow_loading=True)
        except music_generation.MusicGenerationUnavailable as exc:
            return action_failure(code=exc.code, message=str(exc))
        return None

    async def handle_webui(self, args, llm_client, context=None):
        query = str((args or {}).get("request") or "").strip()
        failure = self._preflight(query)
        if failure:
            return failure
        try:
            track = await self._generate(query, llm_client)
        except music_generation.MusicGenerationUnavailable as exc:
            return action_failure(code=exc.code, message=str(exc))
        except Exception as exc:
            logger.warning("ACE Music generation failed (%s)", type(exc).__name__)
            return action_failure(
                code="song_generation_failed",
                message="Tater couldn’t finish creating the song. Check Music generation settings or try again.",
            )
        return action_success(
            facts={"title": track.title, "duration_seconds": track.duration_seconds, "track_id": track.track_id},
            summary_for_user=f"Created “{track.title}”. The song is attached.",
            flair=ACE_CREDIT,
            artifacts=[{
                "type": "audio", "name": track.filename, "mimetype": track.content_type,
                "size": len(track.audio_bytes), "bytes": track.audio_bytes,
            }],
        )

    handle_openai_api = handle_discord = handle_matrix = handle_telegram = handle_webui

    async def handle_voice_core(self, args=None, llm_client=None, context=None):
        query = str((args or {}).get("request") or "").strip()
        failure = self._preflight(query)
        if failure:
            return failure
        ctx = context if isinstance(context, dict) else {}
        selector = str(ctx.get("satellite_selector") or "").strip()
        if not selector:
            return action_failure(code="missing_satellite", message="Tater couldn’t identify the satellite for playback.")
        job = asyncio.create_task(self._generate_and_play(query, selector))
        self._satellite_jobs.add(job)
        job.add_done_callback(self._satellite_jobs.discard)
        return action_success(
            facts={"background_started": True},
            summary_for_user="I’m creating your song with ACE Music. I’ll play it here when it’s ready.",
        )

    async def _generate_and_play(self, query, selector):
        try:
            async with get_primary_llm_client_from_env() as llm_client:
                track = await self._generate(query, llm_client)
        except Exception as exc:
            logger.warning("ACE Music satellite generation failed (%s)", type(exc).__name__)
            await _announce_song_failure(selector, saved=False)
            return

        async def playback_failed():
            await _announce_song_failure(selector, saved=True)

        try:
            from tater.audio.playback import play_media_url_targets
            from tater_voice.voice_pipeline import wait_for_voice_idle

            await wait_for_voice_idle(selector)
            result = await asyncio.to_thread(
                play_media_url_targets, [f"voice_core:{selector}"], "", audio_bytes=track.audio_bytes,
                media_type=track.content_type, filename=track.filename, title=track.title,
                artist="ACE Music (acemusic.ai)", duration_seconds=track.duration_seconds,
                volume_percent=None, respect_reply_playback=False, source_owner="music_core",
                on_sendspin_error=playback_failed,
            )
            if result.get("ok"):
                return
            logger.warning("Could not start ACE Music playback for saved track %s", track.track_id)
        except Exception as exc:
            logger.warning("ACE Music satellite playback failed (%s)", type(exc).__name__)
        await playback_failed()
