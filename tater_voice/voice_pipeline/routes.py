from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import re
import sys
from typing import Any, AsyncIterator, Dict, Optional

from fastapi import APIRouter, Header, HTTPException, Response, WebSocket
from fastapi.responses import FileResponse, StreamingResponse

from .conversation import VoiceSessionRuntime


def _vp():
    return sys.modules[__package__]


def _next_stream_chunk(iterator: Any) -> tuple[bool, bytes]:
    try:
        return False, bytes(next(iterator))
    except StopIteration:
        return True, b""


async def _iter_sync_tts_stream_with_fallback(
    iterator: Any,
    row: Dict[str, Any],
) -> AsyncIterator[bytes]:
    vp = _vp()
    emitted = False
    failure: Optional[Exception] = None
    try:
        while True:
            done, chunk = await asyncio.to_thread(_next_stream_chunk, iterator)
            if done:
                break
            if not chunk:
                continue
            emitted = True
            yield chunk
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        failure = exc
    finally:
        close = getattr(iterator, "close", None)
        if callable(close):
            with contextlib.suppress(Exception):
                await asyncio.to_thread(close)

    if failure is None:
        return
    backend = vp._normalize_tts_backend((row or {}).get("backend"))
    wyoming_ok, _wyoming_reason = vp._tts_backend_available("wyoming")
    if emitted or backend == "wyoming" or not wyoming_ok:
        raise failure
    vp.logger.warning(
        "[native-voice] streaming TTS backend fallback effective=%s fallback=wyoming reason=%s",
        backend,
        vp._text(failure),
    )
    fallback_row = dict(row or {})
    fallback_row["backend"] = "wyoming"
    async for chunk in vp._iter_wyoming_tts_stream_response(fallback_row):
        yield chunk


router = APIRouter()

_DISPLAY_SNAPSHOT_KEY_PREFIX = "awareness:event_snapshot:"
_SNAPSHOT_ID_RE = re.compile(r"^[A-Fa-f0-9]{16,64}$")
_EVENT_LOOP_WATCHDOG_INTERVAL_S = 0.25
_EVENT_LOOP_STALL_WARNING_S = 0.50


async def _event_loop_watchdog() -> None:
    vp = _vp()
    loop = asyncio.get_running_loop()
    expected = loop.time() + _EVENT_LOOP_WATCHDOG_INTERVAL_S
    try:
        while True:
            await asyncio.sleep(_EVENT_LOOP_WATCHDOG_INTERVAL_S)
            now = loop.time()
            lag_s = max(0.0, now - expected)
            expected = now + _EVENT_LOOP_WATCHDOG_INTERVAL_S
            if lag_s < _EVENT_LOOP_STALL_WARNING_S:
                continue

            active_sessions = 0
            with contextlib.suppress(Exception):
                active_sessions = sum(
                    1
                    for runtime in vp._voice_selector_runtime.values()
                    if isinstance(runtime, dict)
                    and isinstance(runtime.get("session"), VoiceSessionRuntime)
                )
            pending_tasks = max(0, len(asyncio.all_tasks(loop)) - 1)
            vp.logger.warning(
                "[voice_core] event loop stall detected lag_ms=%.1f active_voice_sessions=%s pending_tasks=%s",
                lag_s * 1000.0,
                active_sessions,
                pending_tasks,
            )
    except asyncio.CancelledError:
        raise


def _display_snapshot_response(snapshot_id: str) -> Response:
    vp = _vp()
    token = vp._text(snapshot_id)
    if not token or not _SNAPSHOT_ID_RE.match(token):
        raise HTTPException(status_code=404, detail="Snapshot not found")

    try:
        raw = vp.redis_client.get(f"{_DISPLAY_SNAPSHOT_KEY_PREFIX}{token}")
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Snapshot store unavailable: {exc}") from exc
    if raw in (None, ""):
        raise HTTPException(status_code=404, detail="Snapshot not found")
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="replace")

    try:
        payload = json.loads(str(raw))
    except Exception as exc:
        raise HTTPException(status_code=404, detail="Snapshot payload invalid") from exc
    if not isinstance(payload, dict):
        raise HTTPException(status_code=404, detail="Snapshot payload invalid")

    data_b64 = vp._text(payload.get("data_b64") or payload.get("data"))
    if not data_b64:
        raise HTTPException(status_code=404, detail="Snapshot payload empty")
    try:
        image_bytes = base64.b64decode(data_b64, validate=True)
    except Exception as exc:
        raise HTTPException(status_code=404, detail="Snapshot payload invalid") from exc
    if not image_bytes:
        raise HTTPException(status_code=404, detail="Snapshot payload empty")

    media_type = vp._text(payload.get("content_type") or "image/jpeg").split(";", 1)[0].strip().lower()
    if not media_type.startswith("image/"):
        media_type = "image/jpeg"
    return Response(
        content=image_bytes,
        media_type=media_type,
        headers={
            "Cache-Control": "no-store, max-age=0",
            "X-Tater-Snapshot-Id": token,
        },
    )


def _prepare_startup_models(vp: Any) -> None:
    selected_stt_backend = vp._selected_stt_backend()
    effective_stt_backend, stt_backend_note = vp._resolve_stt_backend()
    selected_tts_backend = vp._selected_tts_backend()
    effective_tts_backend, tts_backend_note = vp._resolve_tts_backend()
    voice_cfg = vp._voice_config_snapshot()
    eou_cfg = voice_cfg.get("eou") if isinstance(voice_cfg.get("eou"), dict) else {}
    selected_vad_backend = vp._normalize_vad_backend(eou_cfg.get("backend"))
    local_vad_backend = selected_vad_backend
    if local_vad_backend == "spud_link":
        local_vad_backend = vp._normalize_vad_backend(eou_cfg.get("local_backend"), default="webrtc")
        if local_vad_backend in {"auto", "spud_link"}:
            local_vad_backend = "webrtc" if vp.remote_only_enabled() else "silero"
    vp.logger.info(
        "[voice_core] startup version=%s backend=tater_native_satellite legacy_api=false",
        vp.__version__,
    )
    vp.logger.info(
        "[native-voice] pcm path audioop=%s input_gain=%.2f",
        "enabled" if vp._audioop is not None else "fallback",
        vp._as_float(eou_cfg.get("input_gain"), vp.DEFAULT_AUDIO_INPUT_GAIN, minimum=0.5, maximum=16.0),
    )
    if vp._audioop is None:
        if sys.version_info < (3, 13):
            vp.logger.warning(
                "[native-voice] audioop unavailable on Python %s.%s; fallback PCM math is slower and may add VAD latency",
                sys.version_info.major,
                sys.version_info.minor,
            )
        else:
            vp.logger.warning(
                "[native-voice] audioop unavailable (expected on Python 3.13+); fallback PCM math is active"
            )
    else:
        vp.logger.info("[native-voice] audioop fast path active")
    vp.logger.info(
        "[native-voice] vad backend selected=%s local_fallback=%s threshold=%.2f neg_threshold=%.2f webrtc_aggressiveness=%s",
        selected_vad_backend,
        local_vad_backend,
        vp._as_float(eou_cfg.get("silero_threshold"), vp.DEFAULT_SILERO_THRESHOLD, minimum=0.01, maximum=0.99),
        vp._as_float(eou_cfg.get("silero_neg_threshold"), vp.DEFAULT_SILERO_NEG_THRESHOLD, minimum=0.0, maximum=0.99),
        int(eou_cfg.get("webrtc_aggressiveness") or vp.DEFAULT_WEBRTC_VAD_AGGRESSIVENESS),
    )
    vp.logger.info(
        "[native-voice] stt backend selected=%s effective=%s faster_whisper=%s parakeet_onnx=%s qwen3_asr_llama_cpp=%s voxtral_realtime_llama_cpp=%s lfm3_audio_llama_cpp=%s wyoming=%s",
        selected_stt_backend,
        effective_stt_backend,
        "available" if vp.WhisperModel is not None else "missing",
        "available" if vp.OnnxASR is not None else "missing",
        "available" if vp._qwen3_asr_llama_cpp_available()[0] else "missing",
        "available" if vp._voxtral_realtime_llama_cpp_available()[0] else "missing",
        "available" if vp._lfm3_audio_llama_cpp_available()[0] else "missing",
        "available" if vp.AsyncTcpClient is not None else "missing",
    )
    vp.logger.info("[native-voice] stt model root=%s", vp._stt_model_root())
    vp.logger.info(
        "[native-voice] acceleration selected=%s effective=%s cuda_available=%s rocm_available=%s ctranslate2_cuda=%s onnx_cuda=%s onnx_rocm=%s torch_cuda=%s torch_rocm=%s mps_available=%s faster_whisper_device=%s",
        vp.normalize_speech_acceleration(vp._voice_settings_with_shared_speech().get("VOICE_ACCELERATION")),
        vp._effective_speech_acceleration(),
        vp._cuda_runtime_available(),
        vp._torch_rocm_available() or vp._onnx_rocm_available(),
        vp._ctranslate2_cuda_available(),
        vp._onnx_cuda_available(),
        vp._onnx_rocm_available(),
        vp._torch_cuda_available(),
        vp._torch_rocm_available(),
        vp._mps_runtime_available(),
        vp._faster_whisper_device(),
    )
    vp.logger.info(
        "[native-voice] tts backend selected=%s effective=%s openai_compatible=%s pocket_tts=%s wyoming=%s",
        selected_tts_backend,
        effective_tts_backend,
        "configured" if vp._text(((vp._tts_config_snapshot().get("openai_compatible") or {}).get("base_url"))) else "missing",
        "available" if vp.PocketTTSModel is not None else "missing",
        "available" if vp.AsyncTcpClient is not None else "missing",
    )
    vp.logger.info("[native-voice] tts model root=%s", vp._tts_model_root())
    if stt_backend_note:
        vp.logger.warning("[native-voice] stt backend note: %s", stt_backend_note)
    if tts_backend_note:
        vp.logger.warning("[native-voice] tts backend note: %s", tts_backend_note)

    vp.SileroVadBackend.startup_status = ""
    if local_vad_backend in {"silero", "auto"}:
        vp.SileroVadBackend.startup_status = "loading"
        try:
            vp.SileroVadBackend._ensure_shared()
            if vp.SileroVadBackend._shared_ready:
                owner_keys = []
                with vp.contextlib.suppress(Exception):
                    for row in vp._load_satellite_registry():
                        meta = row.get("metadata") if isinstance(row.get("metadata"), dict) else {}
                        if not vp._as_bool(meta.get("native_selected"), False):
                            continue
                        selector = vp._text(row.get("selector"))
                        if selector:
                            owner_keys.append(selector)
                if not owner_keys:
                    owner_keys = ["default"]
                preloaded = 0
                for owner_key in owner_keys:
                    if vp.SileroVadBackend.preload_owner(eou_cfg, owner_key=owner_key):
                        preloaded += 1
                vp.logger.info(
                    "[native-voice] silero VAD model pre-loaded successfully owners=%s",
                    preloaded,
                )
                vp.SileroVadBackend.startup_status = "loaded" if preloaded else "error"
            else:
                vp.SileroVadBackend.startup_status = "error"
                vp.logger.warning("[native-voice] silero VAD model pre-load failed: %s", vp.SileroVadBackend._shared_error)
        except Exception as exc:
            vp.SileroVadBackend.startup_status = "error"
            vp.logger.warning("[native-voice] silero VAD model pre-load error: %s", exc)
    if local_vad_backend in {"webrtc", "auto"}:
        try:
            vp.importlib.import_module("webrtcvad")
            vp.logger.info("[native-voice] webrtc VAD dependency available")
        except Exception as exc:
            vp.logger.warning("[native-voice] webrtc VAD dependency unavailable: %s", exc)

    vp.logger.info("[native-voice] satellite transport active=native_websocket legacy_satellite_api=disabled")


async def startup() -> None:
    vp = _vp()
    from .. import native_satellite

    native_satellite.bind_runtime_loop()
    # Model imports, device probes, and VAD preloads must not block HTTP startup.
    await asyncio.to_thread(_prepare_startup_models, vp)

    watchdog = vp._background_tasks.get("event_loop_watchdog")
    if not isinstance(watchdog, asyncio.Task) or watchdog.done():
        vp._background_tasks["event_loop_watchdog"] = asyncio.create_task(
            _event_loop_watchdog(),
            name="voice-event-loop-watchdog",
        )


async def shutdown() -> None:
    vp = _vp()
    tasks = [task for task in list(vp._background_tasks.values()) if isinstance(task, asyncio.Task)]
    for task in tasks:
        if not task.done():
            task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    vp._background_tasks.clear()
    vp._shutdown_qwen3_asr_llama_cpp_server()
    vp._shutdown_voxtral_realtime_llama_cpp_server()
    vp._shutdown_lfm3_audio_llama_cpp_server()


@router.websocket("/api/tater/satellite/v1/ws")
async def native_satellite_ws(websocket: WebSocket) -> None:
    from .. import native_satellite

    await native_satellite.handle_websocket(websocket)


@router.get("/api/tater/satellite/v1/firmware/{artifact_id}/{relative_path:path}")
async def native_satellite_firmware_artifact(artifact_id: str, relative_path: str) -> FileResponse:
    from .. import firmware as firmware_module

    try:
        path = firmware_module.native_ota_artifact_path(artifact_id, relative_path)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return FileResponse(path, media_type="application/octet-stream")


@router.get("/api/tater/satellite/v1/wake-package/{package_id}/manifest.json")
async def native_satellite_wake_package_manifest(package_id: str) -> Response:
    vp = _vp()
    from .. import wake_package_proxy

    try:
        body = await vp.run_background(wake_package_proxy.manifest_bytes, package_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except (ValueError, wake_package_proxy.WakePackageProxyError) as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return Response(
        content=body,
        media_type="application/json",
        headers={"Cache-Control": "no-store"},
    )


@router.get("/api/tater/satellite/v1/wake-package/{package_id}/model.tflite")
async def native_satellite_wake_package_model(package_id: str) -> Response:
    vp = _vp()
    from .. import wake_package_proxy

    try:
        body = await vp.run_background(wake_package_proxy.model_bytes, package_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except (ValueError, wake_package_proxy.WakePackageProxyError) as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return Response(
        content=body,
        media_type="application/octet-stream",
        headers={"Cache-Control": "no-store"},
    )


@router.get("/api/tater/satellite/v1/wake-package/{package_id}/manifest.wake-bundle.json")
@router.get("/api/tater/satellite/v1/wake-package/{package_id}/bundle.wake-bundle.json")
async def native_satellite_wake_package_bundle(package_id: str) -> Response:
    vp = _vp()
    from .. import wake_package_proxy

    try:
        body = await vp.run_background(wake_package_proxy.bundle_bytes, package_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except (ValueError, wake_package_proxy.WakePackageProxyError) as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return Response(content=body, media_type="application/json", headers={"Cache-Control": "no-store"})


@router.get("/api/tater/satellite/v1/wake-package/{package_id}/oww-metadata.json")
async def native_satellite_oww_metadata(package_id: str) -> Response:
    vp = _vp()
    from .. import wake_package_proxy

    try:
        body = await vp.run_background(wake_package_proxy.oww_metadata_bytes, package_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except (ValueError, wake_package_proxy.WakePackageProxyError) as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return Response(content=body, media_type="application/json", headers={"Cache-Control": "no-store"})


@router.get("/api/tater/satellite/v1/wake-package/{package_id}/oww-model.onnx")
async def native_satellite_oww_model(package_id: str) -> Response:
    vp = _vp()
    from .. import wake_package_proxy

    try:
        body = await vp.run_background(wake_package_proxy.oww_model_bytes, package_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except (ValueError, wake_package_proxy.WakePackageProxyError) as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return Response(content=body, media_type="application/octet-stream", headers={"Cache-Control": "no-store"})


@router.get("/api/tater/satellite/v1/wake-package/{package_id}/nww-{architecture}-model.onnx")
async def native_satellite_nww_model(package_id: str, architecture: str) -> Response:
    vp = _vp()
    from .. import wake_package_proxy

    try:
        body = await vp.run_background(wake_package_proxy.nww_model_bytes, package_id, architecture)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except (ValueError, wake_package_proxy.WakePackageProxyError) as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return Response(content=body, media_type="application/octet-stream", headers={"Cache-Control": "no-store"})


@router.get("/api/tater/satellite/v1/wake-package/{package_id}/boundary-model.tflite")
async def wake_package_boundary_model(package_id: str) -> Response:
    vp = _vp()
    from .. import wake_package_proxy

    try:
        body = await vp.run_background(wake_package_proxy.boundary_model_bytes, package_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except (ValueError, wake_package_proxy.WakePackageProxyError) as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return Response(content=body, media_type="application/octet-stream", headers={"Cache-Control": "no-store"})


@router.get("/api/tater/satellite/v1/wake-package/{package_id}/verifier.json")
async def wake_package_verifier_profile(package_id: str) -> Response:
    vp = _vp()
    from .. import wake_package_proxy

    try:
        body = await vp.run_background(wake_package_proxy.verifier_profile_bytes, package_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except (ValueError, wake_package_proxy.WakePackageProxyError) as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return Response(content=body, media_type="application/json", headers={"Cache-Control": "no-store"})


@router.get("/api/tater/satellite/v1/display-photo/{photo_id}")
async def native_satellite_display_photo(photo_id: str) -> FileResponse:
    # The opaque, random URL is sent directly to the paired satellite. It must
    # remain readable without browser-session auth because the screen process
    # fetches it over the LAN after receiving an authenticated settings frame.
    from .. import display_photos

    try:
        path = display_photos.resolve_photo(photo_id)
    except (FileNotFoundError, ValueError) as exc:
        raise HTTPException(status_code=404, detail="Display photo not found") from exc
    return FileResponse(
        path,
        media_type="image/jpeg",
        headers={"Cache-Control": "private, max-age=86400, immutable"},
    )


@router.post("/api/tater/satellite/v1/trainer/wake-word")
async def linked_trainer_wake_word_save(
    payload: Dict[str, Any],
    x_tater_trainer_token: Optional[str] = Header(None),
) -> Dict[str, Any]:
    from .. import native_satellite, wake_trainer_link

    try:
        link = wake_trainer_link.authorize(x_tater_trainer_token)
        body = payload if isinstance(payload, dict) else {}
        wake_word_name = str(body.get("wake_word_name") or body.get("wake_word") or "").strip()
        wake_word_url = wake_trainer_link.validate_wake_word_url(body.get("wake_word_url"), link)
        result = await native_satellite.save_live_settings(
            {
                "wake_detector_mode": "mww",
                "wake_word": "custom_url",
                "wake_word_url": wake_word_url,
            },
            wake_family="shared",
        )
        wake_trainer_link.record_publish(
            wake_word=wake_word_name,
            wake_word_url=wake_word_url,
        )
    except PermissionError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {
        "ok": True,
        "wake_word": wake_word_name,
        "wake_word_url": wake_word_url,
        **result,
        "trainer_link": wake_trainer_link.status(),
    }


@router.post("/api/tater/satellite/v1/trainer/link/claim")
async def linked_trainer_claim(payload: Dict[str, Any]) -> Dict[str, Any]:
    from .. import wake_trainer_link

    body = payload if isinstance(payload, dict) else {}
    try:
        return wake_trainer_link.claim_pairing(
            pairing_code=body.get("pairing_code"),
            trainer_id=body.get("trainer_id"),
            trainer_name=body.get("trainer_name"),
            trainer_url=body.get("trainer_url"),
            publish_base_url=body.get("publish_base_url"),
        )
    except ValueError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc


@router.post("/api/tater/satellite/v1/trainer/link/unlink")
async def linked_trainer_unlink(
    x_tater_trainer_token: Optional[str] = Header(None),
) -> Dict[str, Any]:
    from .. import wake_trainer_link

    try:
        wake_trainer_link.authorize(x_tater_trainer_token)
    except PermissionError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc
    return wake_trainer_link.unlink()


@router.post("/api/tater/satellite/v1/command")
async def native_satellite_command(payload: Dict[str, Any], x_tater_token: Optional[str] = Header(None)) -> Dict[str, Any]:
    from .. import developer_api, native_satellite

    developer_api.require_command_access(x_tater_token)
    vp = _vp()

    selector = vp._text((payload or {}).get("selector"))
    message_type = vp._text((payload or {}).get("type") or (payload or {}).get("message_type"))
    message_payload = (payload or {}).get("payload")
    if not isinstance(message_payload, dict):
        message_payload = {}
    try:
        return await native_satellite.send_command(selector, message_type, message_payload)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get("/tater-ha/v1/display/snapshots/{snapshot_id}")
async def display_snapshot(snapshot_id: str) -> Response:
    vp = _vp()
    return _display_snapshot_response(snapshot_id)


@router.get("/api/tater/satellite/v1/tts/{stream_id}.mp3")
@router.get("/api/tater/satellite/v1/tts/{stream_id}.wav")
async def native_tts_stream(stream_id: str) -> Response:
    vp = _vp()
    row = vp._fetch_tts_url(stream_id)
    if not isinstance(row, dict):
        raise HTTPException(status_code=404, detail="TTS stream not found or expired")

    headers = {
        "Cache-Control": "no-store, max-age=0",
        "Pragma": "no-cache",
    }
    if vp._text(row.get("stream_kind")) == "native_tts":
        backend = vp._normalize_tts_backend(row.get("backend"))
        vp._native_debug(
            f"native streaming tts fetch backend={backend} stream_id={vp._text(stream_id)} "
            f"session_id={vp._text(row.get('session_id'))} selector={vp._text(row.get('selector'))}"
        )
        if backend == "openai_compatible":
            try:
                upstream_response = await asyncio.to_thread(
                    vp._open_openai_compatible_tts_stream_response,
                    row,
                )
            except Exception as exc:
                wyoming_ok, _wyoming_reason = vp._tts_backend_available("wyoming")
                if not wyoming_ok:
                    raise HTTPException(
                        status_code=502,
                        detail=vp._text(exc) or "OpenAI-compatible TTS stream failed",
                    ) from exc
                vp.logger.warning(
                    "[native-voice] streaming TTS backend fallback effective=openai_compatible "
                    "fallback=wyoming reason=%s",
                    vp._text(exc),
                )
                fallback_row = dict(row)
                fallback_row["backend"] = "wyoming"
                return StreamingResponse(
                    vp._iter_wyoming_tts_stream_response(fallback_row),
                    media_type="audio/wav",
                    headers=headers,
                )
            return StreamingResponse(
                _iter_sync_tts_stream_with_fallback(
                    vp._iter_openai_compatible_tts_stream_response(upstream_response, row),
                    row,
                ),
                media_type="audio/wav",
                headers=headers,
            )
        if backend == "wyoming":
            return StreamingResponse(
                vp._iter_wyoming_tts_stream_response(row),
                media_type="audio/wav",
                headers=headers,
            )
        if backend == "pocket_tts":
            return StreamingResponse(
                _iter_sync_tts_stream_with_fallback(
                    vp._iter_native_tts_stream_response(row),
                    row,
                ),
                media_type="audio/wav",
                headers=headers,
            )
        raise HTTPException(status_code=404, detail="Unsupported TTS stream backend")

    body_bytes = row.get("body_bytes") if isinstance(row.get("body_bytes"), (bytes, bytearray)) else b""
    if not body_bytes:
        body_bytes = row.get("wav_bytes") if isinstance(row.get("wav_bytes"), (bytes, bytearray)) else b""
    if not body_bytes:
        raise HTTPException(status_code=404, detail="TTS stream has no audio data")
    media_type = vp._text(row.get("media_type")).split(";", 1)[0].strip().lower() or "audio/wav"

    vp._native_debug(
        f"native tts url fetch stream_id={vp._text(stream_id)} session_id={vp._text(row.get('session_id'))} "
        f"selector={vp._text(row.get('selector'))} bytes={len(body_bytes)} media_type={media_type}"
    )
    return Response(content=bytes(body_bytes), media_type=media_type, headers=headers)


@router.get("/api/tater/satellite/v1/media/{stream_id}")
async def native_media_stream(stream_id: str) -> Response:
    vp = _vp()
    row = vp._fetch_tts_url(stream_id)
    if not isinstance(row, dict):
        raise HTTPException(status_code=404, detail="Media stream not found or expired")

    body_bytes = row.get("body_bytes") if isinstance(row.get("body_bytes"), (bytes, bytearray)) else b""
    if not body_bytes:
        raise HTTPException(status_code=404, detail="Media stream has no audio data")

    media_type = vp._text(row.get("media_type")).split(";", 1)[0].strip().lower() or "application/octet-stream"
    vp._native_debug(
        f"native media url fetch stream_id={vp._text(stream_id)} session_id={vp._text(row.get('session_id'))} "
        f"selector={vp._text(row.get('selector'))} bytes={len(body_bytes)} media_type={media_type}"
    )

    headers = {
        "Cache-Control": "no-store, max-age=0",
        "Pragma": "no-cache",
    }
    return Response(content=bytes(body_bytes), media_type=media_type, headers=headers)
