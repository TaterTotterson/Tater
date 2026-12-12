"""Internal satellite audio services; no HTTP control routes are registered here."""

from __future__ import annotations

import base64
import contextlib
import sys
import uuid
from typing import Any, Dict

from fastapi import HTTPException


def _vp():
    return sys.modules[__package__]


def _native_audio_scene_payload(raw: Any) -> Dict[str, Any]:
    vp = _vp()
    scene = raw if isinstance(raw, dict) else {}
    background = scene.get("background") if isinstance(scene.get("background"), dict) else {}
    foreground = scene.get("foreground") if isinstance(scene.get("foreground"), dict) else {}
    ducking = scene.get("ducking") if isinstance(scene.get("ducking"), dict) else {}
    finish = scene.get("finish") if isinstance(scene.get("finish"), dict) else {}
    background_url = vp._text(background.get("url") or scene.get("background_url"))
    if not background_url:
        return {}

    def _percent(value: Any, default: int) -> int:
        return max(0, min(100, int(vp._as_float(value, float(default)))))

    def _milliseconds(value: Any, default: int, maximum: int = 10000) -> int:
        return max(0, min(maximum, int(vp._as_float(value, float(default)))))

    scene_id = vp._text(scene.get("scene_id"))[:64]
    normalized: Dict[str, Any] = {
        "background": {
            "url": background_url,
            "loop": vp._as_bool(background.get("loop"), True),
            "volume_percent": _percent(background.get("volume_percent"), 60),
        },
        "foreground": {
            "volume_percent": _percent(
                foreground.get("volume_percent"),
                100,
            ),
            "start_delay_ms": _milliseconds(
                foreground.get("start_delay_ms", scene.get("tts_start_delay_ms")),
                0,
                30000,
            ),
        },
        "ducking": {
            "target_percent": _percent(ducking.get("target_percent"), 35),
            "attack_ms": _milliseconds(ducking.get("attack_ms"), 150),
            "release_ms": _milliseconds(ducking.get("release_ms"), 350),
        },
        "finish": {
            "fade_ms": _milliseconds(finish.get("fade_ms"), 500),
        },
    }
    if scene_id:
        normalized["scene_id"] = scene_id
    return normalized



def _native_ducking_payload(raw: Any = None) -> Dict[str, int]:
    vp = _vp()
    source = raw if isinstance(raw, dict) else {}
    try:
        from tater.audio.settings import get_speech_settings

        settings = get_speech_settings()
    except Exception:
        settings = {}

    def _number(key: str, default: int, maximum: int) -> int:
        value = source.get(key)
        if value is None:
            value = settings.get(f"satellite_ducking_{key}")
        return max(0, min(maximum, int(vp._as_float(value, float(default)))))

    return {
        "target_percent": _number("target_percent", 20, 100),
        "attack_ms": _number("attack_ms", 150, 10000),
        "release_ms": _number("release_ms", 350, 10000),
    }



async def _render_native_audio_scene(
    vp: Any,
    audio_scene: Dict[str, Any],
    foreground_bytes: bytes,
    *,
    foreground_media_type: str,
    foreground_filename: str,
) -> Dict[str, Any]:
    background = (
        audio_scene.get("background")
        if isinstance(audio_scene.get("background"), dict)
        else {}
    )
    foreground = (
        audio_scene.get("foreground")
        if isinstance(audio_scene.get("foreground"), dict)
        else {}
    )
    scene_ducking = (
        audio_scene.get("ducking")
        if isinstance(audio_scene.get("ducking"), dict)
        else {}
    )
    finish = (
        audio_scene.get("finish")
        if isinstance(audio_scene.get("finish"), dict)
        else {}
    )
    background_source_url = vp._text(background.get("url"))
    background_bytes, background_media_type = await vp._download_media_source(
        background_source_url
    )
    return await vp._render_native_audio_scene_asset(
        foreground_bytes,
        foreground_media_type=foreground_media_type,
        foreground_filename=foreground_filename,
        background_bytes=background_bytes,
        background_media_type=(
            vp._text(background_media_type) or "application/octet-stream"
        ),
        background_filename="background-audio",
        background_loop=bool(background.get("loop", True)),
        foreground_volume_percent=int(foreground.get("volume_percent", 100)),
        background_volume_percent=int(background.get("volume_percent", 60)),
        start_delay_ms=int(foreground.get("start_delay_ms", 0)),
        ducking_target_percent=int(scene_ducking.get("target_percent", 35)),
        ducking_attack_ms=int(scene_ducking.get("attack_ms", 150)),
        ducking_release_ms=int(scene_ducking.get("release_ms", 350)),
        fade_ms=int(finish.get("fade_ms", 500)),
    )



async def native_satellite_play_group(
    payload: Dict[str, Any],
) -> Dict[str, Any]:
    vp = _vp()
    from .. import native_satellite, stereo_pairs

    requested_selectors: list[str] = []
    for raw_selector in list(payload.get("selectors") or []):
        selector = vp._text(raw_selector)
        if selector and selector not in requested_selectors:
            requested_selectors.append(selector)
    if not requested_selectors:
        raise HTTPException(status_code=400, detail="selectors are required")
    if len(requested_selectors) > 32:
        raise HTTPException(status_code=400, detail="A synchronized group can contain at most 32 destinations")

    source_url = vp._text(payload.get("source_url"))
    audio_b64 = vp._text(payload.get("audio_b64"))
    if not source_url and not audio_b64:
        raise HTTPException(status_code=400, detail="source_url or audio_b64 is required")
    filename = vp._text(payload.get("filename")) or "audio.bin"
    title = vp._text(payload.get("title"))
    artist = vp._text(payload.get("artist"))
    album = vp._text(payload.get("album"))
    requested_media_type = vp._text(payload.get("media_type")).split(";", 1)[0].strip().lower()
    media_content_type = vp._text(payload.get("media_content_type")).lower() or "music"
    media_volume_percent = max(0, min(100, int(vp._as_float(payload.get("volume_percent"), 100.0))))
    media_start_position_ms = max(0, int(vp._as_float(payload.get("start_position_ms"), 0.0)))
    media_loop = vp._as_bool(payload.get("loop"), False)
    start_lead_ms = max(250, min(5000, int(vp._as_float(payload.get("start_lead_ms"), 750.0))))
    timeout_s = vp._as_float(payload.get("timeout_s"), 180.0)
    wait_for_completion = vp._as_bool(payload.get("wait_for_completion"), False)
    audio_scene = _native_audio_scene_payload(payload.get("audio_scene"))
    raw_player_settings = payload.get("player_settings")
    player_settings = raw_player_settings if isinstance(raw_player_settings, dict) else {}

    def destination_setting(selector: str) -> Dict[str, int]:
        raw = player_settings.get(selector)
        values = raw if isinstance(raw, dict) else {}
        return {
            "volume_percent": max(
                0,
                min(100, int(vp._as_float(values.get("volume_percent"), media_volume_percent))),
            ),
            "sync_offset_ms": max(
                -1000,
                min(1000, int(vp._as_float(values.get("sync_offset_ms"), 0.0))),
            ),
        }

    destination_settings = {
        selector: destination_setting(selector) for selector in requested_selectors
    }
    minimum_sync_offset_ms = min(
        setting["sync_offset_ms"] for setting in destination_settings.values()
    )

    member_rows: list[Dict[str, Any]] = []
    destination_members: Dict[str, list[str]] = {}
    skipped_destinations: list[Dict[str, Any]] = []
    seen_members: set[str] = set()
    for selector in requested_selectors:
        setting = destination_settings[selector]
        destination_delay_ms = setting["sync_offset_ms"] - minimum_sync_offset_ms
        destination_volume_percent = setting["volume_percent"]
        if stereo_pairs.is_stereo_selector(selector):
            pair = stereo_pairs.get_pair(selector)
            if not isinstance(pair, dict) or not pair:
                destination_members[selector] = []
                skipped_destinations.append(
                    {"selector": selector, "reason": "stereo pair was not found", "members": []}
                )
                continue
            pair_members = (
                (
                    vp._text(pair.get("left_selector")),
                    "left",
                    pair.get("left_delay_ms"),
                    pair.get("left_volume_percent"),
                ),
                (
                    vp._text(pair.get("right_selector")),
                    "right",
                    pair.get("right_delay_ms"),
                    pair.get("right_volume_percent"),
                ),
            )
            destination_members[selector] = [
                member
                for member, _channel, _delay_ms, _relative_volume in pair_members
                if member
            ]
            for member, channel, delay_ms, relative_volume in pair_members:
                if not member or member in seen_members:
                    continue
                seen_members.add(member)
                calibrated_volume = int(
                    round(
                        destination_volume_percent
                        * max(0, min(100, int(vp._as_float(relative_volume, 100.0))))
                        / 100.0
                    )
                )
                member_rows.append(
                    {
                        "selector": member,
                        "channel": channel,
                        "delay_ms": max(
                            0,
                            min(
                                2000,
                                destination_delay_ms
                                + max(0, min(250, int(vp._as_float(delay_ms, 0.0)))),
                            ),
                        ),
                        "volume_percent": calibrated_volume,
                        "destination_selector": selector,
                        "stereo_member": True,
                    }
                )
            continue
        if not selector.startswith("native:"):
            raise HTTPException(status_code=400, detail=f"Unsupported synchronized destination: {selector}")
        destination_members[selector] = [selector]
        if selector in seen_members:
            continue
        seen_members.add(selector)
        member_rows.append(
            {
                "selector": selector,
                "channel": "mono",
                "delay_ms": destination_delay_ms,
                "volume_percent": destination_volume_percent,
                "destination_selector": selector,
                "stereo_member": False,
            }
        )
    if not member_rows:
        detail = "; ".join(
            f"{vp._text(row.get('selector'))}: {vp._text(row.get('reason'))}"
            for row in skipped_destinations
        )
        raise HTTPException(
            status_code=409,
            detail=detail or "The synchronized group has no available satellite members",
        )

    sendspin_targets_by_member: Dict[str, Dict[str, Any]] = {}
    if audio_scene:
        # A rendered announcement is one ordinary audio stream. Sendspin only
        # supplies synchronized delivery; satellites never mix or duck it.
        ready_members: set[str] = set()
        unavailable_by_selector: Dict[str, str] = {}
        for destination_selector, members in destination_members.items():
            if not members:
                continue
            try:
                sendspin_targets = await native_satellite.sendspin_targets_for_selectors(
                    [destination_selector]
                )
            except Exception as exc:
                reason = vp._text(exc) or "Sendspin playback is unavailable"
                unavailable_by_selector.update({member: reason for member in members})
                continue
            targets_by_selector = {
                vp._text(row.get("selector")): dict(row)
                for row in list(sendspin_targets or [])
                if isinstance(row, dict) and vp._text(row.get("selector"))
            }
            missing_members = [
                member for member in members if member not in targets_by_selector
            ]
            if missing_members:
                reason = "Sendspin target was not resolved"
                unavailable_by_selector.update(
                    {member: reason for member in missing_members}
                )
                continue
            ready_members.update(members)
            sendspin_targets_by_member.update(targets_by_selector)
    else:
        member_status = await native_satellite.media_group_member_status(
            [vp._text(row.get("selector")) for row in member_rows]
        )
        ready_members = {
            vp._text(selector)
            for selector in list(member_status.get("ready_selectors") or [])
            if vp._text(selector)
        }
        unavailable_by_selector = {
            vp._text(row.get("selector")): vp._text(row.get("reason")) or "unavailable"
            for row in list(member_status.get("unavailable") or [])
            if isinstance(row, dict) and vp._text(row.get("selector"))
        }
    skipped_selector_ids = {
        vp._text(row.get("selector"))
        for row in skipped_destinations
        if vp._text(row.get("selector"))
    }
    for selector, members in destination_members.items():
        if selector in skipped_selector_ids or not members:
            continue
        unavailable_members = [member for member in members if member not in ready_members]
        if not unavailable_members:
            continue
        reasons = [
            f"{member} ({unavailable_by_selector.get(member, 'unavailable')})"
            for member in unavailable_members
        ]
        skipped_destinations.append(
            {
                "selector": selector,
                "reason": "; ".join(reasons),
                "members": members,
            }
        )
        skipped_selector_ids.add(selector)

    member_rows = [
        row
        for row in member_rows
        if vp._text(row.get("destination_selector")) not in skipped_selector_ids
        and vp._text(row.get("selector")) in ready_members
    ]
    if not member_rows:
        detail = "; ".join(
            f"{vp._text(row.get('selector'))}: {vp._text(row.get('reason'))}"
            for row in skipped_destinations
        )
        raise HTTPException(
            status_code=409,
            detail="No selected satellites are currently available. " + detail,
        )
    played_selectors = [
        selector for selector in requested_selectors if selector not in skipped_selector_ids
    ]
    playback_members = []
    for row in member_rows:
        member = {
            key: value
            for key, value in row.items()
            if key != "destination_selector"
        }
        if audio_scene:
            member = {
                **sendspin_targets_by_member[vp._text(row.get("selector"))],
                **member,
            }
        playback_members.append(member)

    passthrough_url = (
        ""
        if audio_b64 or audio_scene
        else vp._native_persistent_media_source_url(
            source_url,
            media_content_type=media_content_type,
            start_position_ms=media_start_position_ms,
        )
    )
    fetched_media_type = ""
    if audio_b64:
        try:
            media_bytes = base64.b64decode(audio_b64, validate=True)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"audio_b64 is invalid: {exc}") from exc
        if not media_bytes:
            raise HTTPException(status_code=400, detail="audio_b64 decoded to empty content")
    elif not passthrough_url:
        try:
            media_bytes, fetched_media_type = await vp._download_media_source(source_url)
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"Failed to fetch audio source: {exc}") from exc
    media_type = requested_media_type or fetched_media_type or "application/octet-stream"
    scene_summary: Dict[str, Any] = {}
    rendered_audio_scene_started = False
    if audio_scene:
        try:
            scene_asset = await _render_native_audio_scene(
                vp,
                audio_scene,
                media_bytes,
                foreground_media_type=media_type,
                foreground_filename=filename,
            )
        except Exception as exc:
            raise HTTPException(
                status_code=409,
                detail=f"Failed to render synchronized announcement: {exc}",
            ) from exc
        media_bytes = bytes(scene_asset.get("bytes") or b"")
        media_type = vp._text(scene_asset.get("media_type")) or "audio/mpeg"
        filename = vp._text(scene_asset.get("filename")) or "announcement-scene.mp3"
        media_content_type = "announcement"
        media_start_position_ms = 0
        media_loop = False
        rendered_audio_scene_started = True
        scene_summary = {
            key: value
            for key, value in scene_asset.items()
            if key != "bytes"
        }
        scene_duration_s = max(0.0, vp._as_float(scene_asset.get("duration_s"), 0.0))
        foreground_duration_s = max(
            0.0,
            vp._as_float(scene_asset.get("foreground_duration_s"), 0.0),
        )
        completion_timeout_s = timeout_s + max(
            0.0,
            scene_duration_s - foreground_duration_s,
        )
    elif not passthrough_url:
        prepared_asset = await vp._prepare_native_media_asset(
            media_bytes,
            media_type=media_type,
            filename=filename,
            playback_kind=media_content_type,
        )
        media_bytes = bytes(prepared_asset.get("bytes") or b"")
        media_type = vp._text(prepared_asset.get("media_type")) or media_type
        filename = vp._text(prepared_asset.get("filename")) or filename
        completion_timeout_s = timeout_s
    else:
        completion_timeout_s = timeout_s
    playback_id = uuid.uuid4().hex
    session_id = f"{playback_id}-scene" if audio_scene else playback_id
    playback_url = passthrough_url or vp._store_media_url(
        playback_members[0]["selector"],
        session_id,
        media_bytes,
        media_type=media_type,
        filename=filename,
    )
    if not playback_url:
        raise HTTPException(status_code=500, detail="Failed to store synchronized media for playback")

    group_id = f"multi-{playback_id[:12]}"
    try:
        if rendered_audio_scene_started:
            from .. import sendspin_playback

            result = await sendspin_playback.start_media_url_stream(
                group_id,
                playback_members,
                playback_url,
                group_name=title or "Tater Announcement",
                start_lead_ms=start_lead_ms,
                title=title or "Announcement",
                artist=artist or "Tater",
                album=album,
                duration_seconds=scene_duration_s,
                wait_for_completion=wait_for_completion,
                completion_timeout_s=completion_timeout_s,
            )
        else:
            result = await native_satellite.prepare_group_media_session(
                playback_members,
                group_id=group_id,
                group_selector=f"group:{group_id}",
                session_id=session_id,
                media_url=playback_url,
                start_position_ms=media_start_position_ms,
                loop=media_loop,
                content_type=media_content_type,
                title=title,
                artist=artist,
                album=album,
                channel_mode="mixed" if any(row.get("channel") != "mono" for row in playback_members) else "mono",
                start_lead_ms=start_lead_ms,
                compatibility_checked=True,
                wait_for_completion=wait_for_completion,
                completion_timeout_s=completion_timeout_s,
            )
    except Exception as exc:
        raise HTTPException(status_code=409, detail=f"Failed to queue synchronized playback: {exc}") from exc
    response = {
        "ok": True,
        "selectors": requested_selectors,
        "played_selectors": played_selectors,
        "skipped_destinations": skipped_destinations,
        "source_url": source_url,
        "playback_url": playback_url,
        "source_passthrough": bool(passthrough_url),
        "media_type": media_type,
        "media_content_type": media_content_type,
        "start_position_ms": media_start_position_ms,
        "start_lead_ms": start_lead_ms,
        "playback_mode": (
            "sendspin_synchronized_group"
            if rendered_audio_scene_started
            else "synchronized_group"
        ),
        "media_session_started": not rendered_audio_scene_started,
        "audio_scene_started": rendered_audio_scene_started,
        "rendered_audio_scene_started": rendered_audio_scene_started,
        "audio_overlay_started": False,
        **result,
    }
    if rendered_audio_scene_started:
        response["audio_scene_render"] = scene_summary
    if skipped_destinations:
        response["warnings"] = [
            "Skipped unavailable playback destinations: "
            + "; ".join(
                f"{vp._text(row.get('selector'))} ({vp._text(row.get('reason'))})"
                for row in skipped_destinations
            )
        ]
    return response



async def native_satellite_play(payload: Dict[str, Any]) -> Dict[str, Any]:
    vp = _vp()
    from .. import stereo_pairs

    selector = vp._text(payload.get("selector"))
    source_url = vp._text(payload.get("source_url"))
    audio_b64 = vp._text(payload.get("audio_b64"))
    announce_text = vp._text(payload.get("text"))
    tts_kind = vp._text(payload.get("tts_kind"))
    continue_conversation = vp._as_bool(payload.get("continue_conversation"), False)
    respect_reply_playback = vp._as_bool(payload.get("respect_reply_playback"), True)
    conversation_id = vp._text(payload.get("conversation_id"))
    filename = vp._text(payload.get("filename")) or "audio.bin"
    title = vp._text(payload.get("title"))
    artist = vp._text(payload.get("artist"))
    album = vp._text(payload.get("album"))
    requested_media_type = vp._text(payload.get("media_type")).split(";", 1)[0].strip().lower()
    media_content_type = vp._text(payload.get("media_content_type")).lower()
    playback_role = vp._text(payload.get("playback_role")).lower()
    persistent_media_requested = playback_role in {"media", "music", "background"}
    media_loop = vp._as_bool(payload.get("loop"), False)
    media_volume_percent = max(
        0,
        min(100, int(vp._as_float(payload.get("volume_percent"), 100.0))),
    )
    media_start_position_ms = max(
        0,
        int(vp._as_float(payload.get("start_position_ms"), 0.0)),
    )
    ducking = _native_ducking_payload(payload.get("ducking"))
    timeout_s = vp._as_float(payload.get("timeout_s"), 180.0)
    wait_for_completion = vp._as_bool(payload.get("wait_for_completion"), False)
    audio_scene = _native_audio_scene_payload(payload.get("audio_scene"))

    if not selector:
        raise HTTPException(status_code=400, detail="selector is required")
    stereo_pair = stereo_pairs.get_pair(selector) if stereo_pairs.is_stereo_selector(selector) else {}
    if stereo_pairs.is_stereo_selector(selector) and not stereo_pair:
        raise HTTPException(status_code=404, detail="Stereo pair was not found")
    if not source_url and not audio_b64:
        raise HTTPException(status_code=400, detail="source_url or audio_b64 is required")

    passthrough_url = (
        ""
        if audio_b64 or respect_reply_playback or audio_scene or not persistent_media_requested
        else vp._native_persistent_media_source_url(
            source_url,
            media_content_type=media_content_type or "music",
            start_position_ms=media_start_position_ms,
        )
    )
    fetched_media_type = ""
    media_bytes = b""
    if audio_b64:
        try:
            media_bytes = base64.b64decode(audio_b64, validate=True)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"audio_b64 is invalid: {exc}") from exc
        if not media_bytes:
            raise HTTPException(status_code=400, detail="audio_b64 decoded to empty content")
    elif not passthrough_url:
        try:
            media_bytes, fetched_media_type = await vp._download_media_source(source_url)
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"Failed to fetch audio source: {exc}") from exc

    media_type = requested_media_type or fetched_media_type or "application/octet-stream"

    reply_playback_target = vp.reply_playback.REPLY_PLAYBACK_DEVICE
    if respect_reply_playback:
        try:
            satellite_row = vp._satellite_lookup(selector)
            client_row: Dict[str, Any] = {}
            with contextlib.suppress(Exception):
                client_row = vp._esphome_client_row_snapshot_sync(selector)
            reply_playback_target = vp.reply_playback.resolve_reply_playback_target(
                satellite_row,
                client_row=client_row,
            )
        except Exception as exc:
            vp.logger.warning(
                "[voice_core] failed resolving reply playback target selector=%s error=%s",
                selector,
                exc,
            )
            reply_playback_target = vp.reply_playback.REPLY_PLAYBACK_DEVICE

    if respect_reply_playback and reply_playback_target == vp.reply_playback.REPLY_PLAYBACK_SILENT:
        return {
            "ok": True,
            "selector": selector,
            "source_url": source_url,
            "media_type": media_type,
            "media_content_type": media_content_type,
            "playback_mode": "silent",
            "reply_playback_target": reply_playback_target,
        }

    if respect_reply_playback and reply_playback_target != vp.reply_playback.REPLY_PLAYBACK_DEVICE:
        try:
            ha_config = vp.load_homeassistant_config(required=False)
        except Exception:
            ha_config = {"base": "", "token": ""}
        from tater.audio.speech import play_announcement_audio_targets

        result = await play_announcement_audio_targets(
            text=announce_text or "Playing audio.",
            wav_bytes=media_bytes,
            ha_base=vp._text(ha_config.get("base")),
            token=vp._text(ha_config.get("token")),
            targets=[reply_playback_target],
            public_base_url=vp._text(vp.os.getenv("VOICE_CORE_PUBLIC_BASE_URL")),
            backend="",
            tts_kind=tts_kind,
            continue_conversation=continue_conversation,
            conversation_id=conversation_id,
            media_type=media_type,
            filename=filename,
        )
        external_ok = bool(result.get("ok")) if isinstance(result, dict) else False
        if not external_ok:
            detail = vp._text(result.get("error") if isinstance(result, dict) else "") or "External reply playback failed."
            raise HTTPException(status_code=409, detail=detail)
        return {
            "ok": True,
            "selector": selector,
            "source_url": source_url,
            "media_type": media_type,
            "media_content_type": media_content_type,
            "playback_mode": "reply_playback_external",
            "reply_playback_target": reply_playback_target,
            "audio_scene_started": False,
            "audio_scene_fallback_reason": "External reply playback does not support rendered background audio."
            if audio_scene
            else "",
            **result,
        }

    sendspin_transient_pair = bool(stereo_pair and not persistent_media_requested)
    if not passthrough_url and not sendspin_transient_pair and not audio_scene:
        prepared_asset = await vp._prepare_native_media_asset(
            media_bytes,
            media_type=media_type,
            filename=filename,
            playback_kind=media_content_type or "tts",
        )
        media_bytes = bytes(prepared_asset.get("bytes") or b"")
        media_type = vp._text(prepared_asset.get("media_type")) or media_type
        filename = vp._text(prepared_asset.get("filename")) or filename

    playback_id = uuid.uuid4().hex
    playback_url = ""
    if not audio_scene:
        playback_url = passthrough_url or vp._store_media_url(
            selector,
            playback_id,
            media_bytes,
            media_type=media_type,
            filename=filename,
        )
    if not audio_scene and not playback_url:
        raise HTTPException(status_code=500, detail="Failed to store media for playback")

    audio_scene_started = False
    audio_scene_fallback_reason = ""
    media_session_started = False
    media_session_fallback_reason = ""
    audio_overlay_started = False
    rendered_audio_scene_started = False
    rendered_scene_cache: Dict[str, Any] = {}

    async def _render_audio_scene() -> Dict[str, Any]:
        if rendered_scene_cache:
            return rendered_scene_cache
        scene_asset = await _render_native_audio_scene(
            vp,
            audio_scene,
            media_bytes,
            foreground_media_type=media_type,
            foreground_filename=filename,
        )
        scene_session_id = f"{playback_id}-scene"
        scene_url = vp._store_media_url(
            selector,
            scene_session_id,
            bytes(scene_asset.get("bytes") or b""),
            media_type=vp._text(scene_asset.get("media_type")) or "audio/mpeg",
            filename=(
                vp._text(scene_asset.get("filename"))
                or "announcement-scene.mp3"
            ),
        )
        if not scene_url:
            raise RuntimeError("Failed to store rendered announcement audio")
        scene_summary = {
            key: value
            for key, value in scene_asset.items()
            if key != "bytes"
        }
        rendered_scene_cache.update(
            {
                "session_id": scene_session_id,
                "url": scene_url,
                "asset": scene_asset,
                "summary": scene_summary,
            }
        )
        return rendered_scene_cache

    def _scene_completion_timeout(scene: Dict[str, Any]) -> float:
        asset = scene.get("asset") if isinstance(scene.get("asset"), dict) else {}
        scene_duration_s = max(0.0, vp._as_float(asset.get("duration_s"), 0.0))
        foreground_duration_s = max(
            0.0,
            vp._as_float(asset.get("foreground_duration_s"), 0.0),
        )
        return timeout_s + max(0.0, scene_duration_s - foreground_duration_s)

    if stereo_pair:
        try:
            from .. import native_satellite, sendspin_playback

            if audio_scene:
                scene = await _render_audio_scene()
                playback_url = vp._text(scene.get("url"))
                scene_asset = scene.get("asset") if isinstance(scene.get("asset"), dict) else {}
                targets = await native_satellite.sendspin_targets_for_selectors([selector])
                scene_result = await sendspin_playback.start_media_url_stream(
                    f"stereo-{playback_id[:12]}",
                    targets,
                    playback_url,
                    group_name=vp._text(stereo_pair.get("name")) or "Tater Announcement",
                    title=title or "Announcement",
                    artist=artist or "Tater",
                    album=album,
                    duration_seconds=max(
                        0.0,
                        vp._as_float(scene_asset.get("duration_s"), 0.0),
                    ),
                    wait_for_completion=wait_for_completion,
                    completion_timeout_s=_scene_completion_timeout(scene),
                )
                result = {
                    **scene_result,
                    "stereo_audio_scene_started": True,
                    "rendered_audio_scene_started": True,
                    "rendered_scene_url": vp._text(scene.get("url")),
                    "audio_scene_render": dict(scene.get("summary") or {}),
                }
                audio_scene_started = True
                rendered_audio_scene_started = True
            elif persistent_media_requested:
                result = await native_satellite.prepare_stereo_media_session(
                    stereo_pair,
                    session_id=playback_id,
                    media_url=playback_url,
                    volume_percent=media_volume_percent,
                    start_position_ms=media_start_position_ms,
                    loop=media_loop,
                    content_type=media_content_type or "music",
                    title=title,
                    artist=artist,
                    album=album,
                    channel_mode="stereo",
                )
                media_session_started = True
            else:
                targets = await native_satellite.sendspin_stereo_pair_targets(stereo_pair)
                result = await sendspin_playback.play_stereo_pair_audio(
                    stereo_pair,
                    targets,
                    media_bytes,
                    preserve_stereo=False,
                    wait_for_completion=wait_for_completion,
                    completion_timeout_s=timeout_s,
                )
        except Exception as exc:
            raise HTTPException(status_code=409, detail=f"Failed to queue Sendspin stereo-pair playback: {exc}") from exc
    elif selector.startswith("native:"):
        try:
            from .. import native_satellite

            if audio_scene:
                try:
                    scene = await _render_audio_scene()
                    playback_url = vp._text(scene.get("url"))
                    command_payload = {
                        "url": playback_url,
                        "tts_kind": tts_kind or "announcement",
                    }
                    if continue_conversation:
                        command_payload["continue_conversation"] = True
                    if conversation_id:
                        command_payload["conversation_id"] = conversation_id
                    scene_result = await native_satellite.send_command(
                        selector,
                        "play.url",
                        command_payload,
                    )
                    result = {
                        **scene_result,
                        "single_audio_scene_started": True,
                        "rendered_audio_scene_started": True,
                        "rendered_scene_url": vp._text(scene.get("url")),
                        "audio_scene_render": dict(scene.get("summary") or {}),
                    }
                    audio_scene_started = True
                    rendered_audio_scene_started = True
                except Exception as exc:
                    vp.logger.warning(
                        "[voice_core] rendered audio scene failed selector=%s error=%s",
                        selector,
                        exc,
                    )
                    raise RuntimeError(f"Rendered audio scene failed: {exc}") from exc

            media_session_supported = (
                persistent_media_requested
                and not audio_scene_started
                and await native_satellite.client_has_capability(
                    selector,
                    "persistent_media_sessions",
                )
            )
            if persistent_media_requested and not audio_scene_started and media_session_supported:
                command_payload = {
                    "session_id": playback_id,
                    "media": {
                        "url": playback_url,
                        "volume_percent": media_volume_percent,
                        "start_position_ms": media_start_position_ms,
                        "loop": media_loop,
                        "content_type": media_content_type or "music",
                        "title": title,
                        "artist": artist,
                        "album": album,
                    },
                }
                result = await native_satellite.send_command(
                    selector,
                    "media.session.start",
                    command_payload,
                )
                media_session_started = True
            elif persistent_media_requested and not audio_scene_started:
                media_session_fallback_reason = (
                    "Satellite firmware does not advertise persistent media-session support."
                )

            overlay_supported = (
                not persistent_media_requested
                and not audio_scene_started
                and not media_session_started
                and await native_satellite.client_has_capability(selector, "tts_overlays")
                and await native_satellite.client_media_session_active(selector)
            )
            if overlay_supported:
                command_payload = {
                    "overlay_id": playback_id,
                    "foreground": {
                        "url": playback_url,
                        "kind": tts_kind or "tts",
                        "volume_percent": 100,
                    },
                    "ducking": dict(ducking),
                }
                if continue_conversation:
                    command_payload["continue_conversation"] = True
                if conversation_id:
                    command_payload["conversation_id"] = conversation_id
                result = await native_satellite.send_command(
                    selector,
                    "audio.overlay.start",
                    command_payload,
                )
                audio_overlay_started = True

            if not audio_scene_started and not media_session_started and not audio_overlay_started:
                command_payload = {"url": playback_url}
                if tts_kind:
                    command_payload["tts_kind"] = tts_kind
                if not persistent_media_requested:
                    command_payload["ducking"] = dict(ducking)
                if continue_conversation:
                    command_payload["continue_conversation"] = True
                if conversation_id:
                    command_payload["conversation_id"] = conversation_id
                result = await native_satellite.send_command(selector, "play.url", command_payload)
        except Exception as exc:
            raise HTTPException(status_code=409, detail=f"Failed to queue native satellite playback: {exc}") from exc
    else:
        raise HTTPException(status_code=410, detail="Legacy satellite playback has been removed. Use a native satellite selector.")

    return {
        "ok": True,
        "selector": selector,
        "source_url": source_url,
        "playback_url": playback_url,
        "source_passthrough": bool(passthrough_url),
        "media_type": media_type,
        "media_content_type": media_content_type,
        "start_position_ms": media_start_position_ms,
        "playback_mode": "device",
        "reply_playback_target": reply_playback_target,
        "respect_reply_playback": respect_reply_playback,
        "audio_scene_started": audio_scene_started,
        "audio_scene_fallback_reason": audio_scene_fallback_reason,
        "media_session_started": media_session_started,
        "media_session_fallback_reason": media_session_fallback_reason,
        "audio_overlay_started": audio_overlay_started,
        "rendered_audio_scene_started": rendered_audio_scene_started,
        **result,
    }
