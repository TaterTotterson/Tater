"""Read-only progress for the startup dialog. Never start a loader from a poll."""

from __future__ import annotations

from tater.audio import music_generation as music
from tater.identity import runtime as face
from tater.images import generation as images
from tater.video import generation as video
from tater.spudlink.models import should_use_hub
from tater_voice import emotion_id, speaker_id, voice_pipeline

_SPEECH_ROLES = {
    "stt": "Speech-to-text", "tts": "Text-to-speech",
    "speaker_id": "Speaker identification", "emotion_id": "Emotion detection",
}
_SPEECH_NAMES = {
    "voxtral_realtime_llama_cpp": "Voxtral Realtime",
    "qwen3_asr_llama_cpp": "Qwen3-ASR", "lfm3_audio_llama_cpp": "LFM3-Audio 2B",
    "parakeet_onnx": "Parakeet ONNX", "faster_whisper": "Faster Whisper",
    "pocket_tts": "Pocket TTS", "qwen3_tts": "Qwen3-TTS", "omnivoice": "OmniVoice",
    "w2v_bert2_sv": "w2v-BERT 2.0 SV", "emotion2vec": "Emotion2vec+ Base",
}
_FINISHED = {"loaded", "downloaded", "error", "cancelled", "canceled"}


def _row(group, key, role, name, state, *, progress=None, error="", message=""):
    return {
        "group": group, "key": key, "role": role, "model": name,
        "status": state, "progress": 100 if state in {"loaded", "downloaded"} else progress,
        "message": error or message, "error": error,
    }


def speech_rows(store, items):
    # A remote provider does not perform a local load. Do not return voice
    # references, cloned voice names or the speech configuration to the UI.
    rows = []
    for item in items:
        kind, backend = item["kind"], item["backend"]
        state = item.get("status", "pending")
        if state == "skipped" or backend in {"wyoming", "openai_compatible"}:
            continue
        if state in {"pending", "loading"}:
            # The ordinary identity settings readers can migrate legacy settings.
            # A progress request only needs the two enabled flags.
            if kind == "speaker_id" and not voice_pipeline._as_bool(
                store.hget(speaker_id.SPEAKER_ID_SETTINGS_HASH_KEY, "VOICE_SPEAKER_ID_ENABLED"),
                speaker_id.DEFAULT_SPEAKER_ID_ENABLED,
            ):
                continue
            if kind == "emotion_id" and not voice_pipeline._as_bool(
                store.hget(emotion_id.EMOTION_ID_SETTINGS_HASH_KEY, "VOICE_EMOTION_ID_ENABLED"),
                emotion_id.DEFAULT_EMOTION_ID_ENABLED,
            ):
                continue
            if should_use_hub(kind, redis_conn=store):
                continue
        role = "Announcement voice" if item.get("announcement") else _SPEECH_ROLES[kind]
        name = _SPEECH_NAMES.get(backend, backend)
        if backend in {"qwen3_tts", "omnivoice", "qwen3_asr_llama_cpp"} and item.get("model"):
            name = item["model"].split("/")[-1]
        key = "announcement" if item.get("announcement") else kind
        rows.append(_row("voice", key, role, name, state, error=item.get("error", ""), message=item.get("message", "")))
    return rows


def _voice_rows(store, items, scheduled):
    silero = voice_pipeline.SileroVadBackend
    vad = silero.startup_status
    if not vad and not scheduled:
        backend = voice_pipeline._normalize_vad_backend(store.hget(voice_pipeline.VOICE_CORE_SETTINGS_HASH_KEY, "VOICE_VAD_BACKEND"))
        if backend == "spud_link":
            backend = voice_pipeline.DEFAULT_VAD_BACKEND
        if backend in {"silero", "auto"}:
            vad = "pending"
    if vad:
        yield _row("voice", "vad", "Voice activity detection", "Silero VAD", vad,
                   error=silero._shared_error if vad == "error" else "")
    yield from items
    if face.is_enabled(store):
        status = face.status(store)
        if status["state"] not in {"disabled", "remote"}:
            state = {"idle": "pending", "ready": "loaded"}.get(status["state"], status["state"])
            yield _row("voice", "face", "Face ID", status["model"], state,
                       error=status["error"] if state == "error" else "", message=status["message"])


def _media_rows(store, scheduled):
    if music.ace_music_enabled(store):
        job = music.runtime.status()
        download = job.get("download_progress") or {}
        state = {"idle": "pending", "warming": "loading", "ready": "loaded"}.get(job["phase"], job["phase"])
        yield _row("media", "music", "Music generation", "ACE Music V1 Flash", state,
                   progress=download.get("percent"), error=job["error"], message=download.get("transferred", ""))

    roles = {}
    for mode, model_id in images.selected_models(store).items():
        if model_id:
            roles.setdefault(model_id, []).append("Image editing" if mode == "edit" else "Image generation")
    selected_video = video.selected_model(store)
    video_roles = {selected_video: ["Video generation"]} if selected_video else {}
    for module, selection in ((images, roles), (video, video_roles)):
        for model_id, labels in selection.items():
            model = module.MODELS[model_id]
            job = module.runtime.status(model)
            phase = job["phase"]
            state = {"ready": "downloaded", "idle": "pending", "queued": "pending"}.get(phase, phase)
            error = job["error"]
            if phase == "ready" and job.get("keep_loaded"):
                state = job.get("residency", "loading")
                error = job.get("residency_error", "")
            if phase == "idle" and scheduled:
                state, error = "error", "The renderer is unavailable. Check the model in Settings."
            progress = None
            if phase in {"downloading", "verifying"} and model.size:
                progress = 100 * job["downloaded_bytes"] / model.size
            yield _row("media", model_id, " · ".join(labels), model.name, state, progress=progress, error=error)


def snapshot(store, *, language, speech, planned_speech, scheduled, pending, bootstrap_error, decision=None):
    """Combine startup work only. Settings changes use the original individual snapshots."""
    startup = {"startup", "runtime-bootstrap"}
    llm = language if language.get("reason") in startup else {}
    voice = speech if speech.get("reason") in startup else {}
    items = [dict(row, group="intelligence") for row in llm.get("items", [])]
    errors = list(llm.get("errors", []))
    if decision and decision.get("enabled", True) and not bootstrap_error:
        row = _row("intelligence", "tater-dual", "Decision Router", decision["name"],
                   decision["phase"], progress=decision["progress"], message=decision["message"],
                   error=decision["error"])
        items.append(row)
        if row["status"] == "error":
            errors.append(row["error"])
    if not bootstrap_error:
        rows = speech_rows(store, voice["items"]) if voice.get("items") else planned_speech
        items.extend(_voice_rows(store, rows, scheduled))
        items.extend(_media_rows(store, scheduled))
    else:
        errors.append(bootstrap_error)
    for row in items:
        if scheduled and row["key"] in {"face", "music"} and row["status"] == "pending":
            row.update(status="error", error="The model did not start. Check its settings and retry.")
        if row["group"] != "intelligence" and row["status"] == "error":
            errors.append(f"{row['role']} — {row.get('error') or 'Could not load the model.'}")
        if row["status"] in {"cancelled", "canceled"}:
            errors.append(f"{row.get('model')} was cancelled.")
    running = not bootstrap_error and (
        pending or bool(llm.get("running") or voice.get("running"))
        or any(row["status"] not in _FINISHED for row in items)
    )
    return {
        "reason": "startup", "items": items, "errors": errors, "running": running,
        "startup_bootstrap_pending": pending, "startup_bootstrap_error": bootstrap_error,
    }
