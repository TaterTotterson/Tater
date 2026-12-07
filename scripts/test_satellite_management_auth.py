"""No external control wrappers; authenticated UI and paired-device transports."""

from __future__ import annotations

import ast
import asyncio
import copy
import hashlib
from pathlib import Path
import sys
import threading
from types import SimpleNamespace
from typing import Any, Dict, Optional
import unittest
from unittest import mock

from fastapi import APIRouter, FastAPI, Header, HTTPException, Request, Response, WebSocket
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
import httpx

from tater_voice import developer_api, native_bluetooth, native_satellite
from tater.web.external_access import require_portal_access
from tater.identity.accounts import current_identity
from scripts.account_test_fixture import browser_auth_fixture
from scripts import test_native_audio_scene_route as audio_scene_tests

ROOT = Path(__file__).resolve().parents[1]
APP_SOURCE = ROOT / "tater/web/application.py"
ROUTES_SOURCE = ROOT / "tater_voice/voice_pipeline/routes.py"
APP_TREE = ast.parse(APP_SOURCE.read_text())
ROUTES_TREE = ast.parse(ROUTES_SOURCE.read_text())
COOKIE = "tater_webui_session"


def run_test_operation(operation, **_unused):
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(operation)
    finally:
        loop.close()


def load_functions(tree, names, scope, filename, *, decorators=False):
    nodes = [copy.deepcopy(node) for node in tree.body
             if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in names]
    if not decorators:
        for node in nodes:
            node.decorator_list = []
    future = ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0)
    module = ast.fix_missing_locations(ast.Module(body=[future, *nodes], type_ignores=[]))
    exec(compile(module, str(filename), "exec"), scope)
    return scope


def middleware_scope():
    scope = {
        "Request": Request, "JSONResponse": JSONResponse, "HTTPException": HTTPException,
        "_is_spud_link_path": lambda path: path.startswith("/api/spudlink/"),
        "_is_spud_link_external_api_path": lambda path: False,
        "_webui_password_is_set": mock.Mock(return_value=True),
        "_webui_session_is_valid": mock.Mock(side_effect=lambda value: value == "valid-session"),
        "WEBUI_AUTH_COOKIE_NAME": COOKIE,
        "require_portal_access": require_portal_access, "redis_client": mock.Mock(),
        "_current_account": current_identity,
    }
    scope["account_web"] = browser_auth_fixture(scope["_webui_password_is_set"], scope["_webui_session_is_valid"], COOKIE)
    return load_functions(APP_TREE, {"_webui_auth_middleware", "_require_webui_session"}, scope, APP_SOURCE)


def device_router(vp):
    names = {node.name for node in ROUTES_TREE.body
             if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and any(
                 isinstance(d, ast.Call) and isinstance(d.func, ast.Attribute)
                 and isinstance(d.func.value, ast.Name) and d.func.value.id == "router"
                 for d in node.decorator_list)}
    scope = load_functions(ROUTES_TREE, names, {
        **globals(), "router": APIRouter(), "_vp": lambda: vp,
        "__package__": "tater_voice.voice_pipeline",
    }, ROUTES_SOURCE, decorators=True)
    return scope["router"]


# Public HTTP entry points removed after their built-in callers were checked.
# Exercise concrete URLs, including legacy aliases, rather than only scanning
# source for the presence of an authorization helper.
REMOVED_ROUTES = [
    ("GET", "/api/tater/satellite/v1/status"),
    ("GET", "/api/tater/satellite/v1/settings"),
    ("POST", "/api/tater/satellite/v1/settings"),
    ("GET", "/api/tater/satellite/v1/logs?selector=native:test"),
    ("GET", "/api/tater/satellite/v1/sat-chat"),
    ("GET", "/api/tater/satellite/v1/sat-chat/diagnostics"),
    ("POST", "/api/tater/satellite/v1/sat-chat"),
    ("GET", "/api/tater/satellite/v1/bluetooth"),
    ("POST", "/api/tater/satellite/v1/bluetooth/scan"),
    ("POST", "/api/tater/satellite/v1/bluetooth/pair"),
    ("GET", "/api/tater/satellite/v1/video?selector=native:test"),
    ("POST", "/api/tater/satellite/v1/video"),
    ("GET", "/api/tater/satellite/v1/timers"),
    ("POST", "/api/tater/satellite/v1/timers"),
    ("POST", "/api/tater/satellite/v1/timers/cancel"),
    ("POST", "/api/tater/satellite/v1/timers/snooze"),
    ("POST", "/api/tater/satellite/v1/play"),
    ("POST", "/api/tater/satellite/v1/play-group"),
    ("GET", "/tater-ha/v1/health"),
    ("GET", "/tater-ha/v1/voice/config"),
    ("GET", "/tater-ha/v1/voice/native/status"),
    ("GET", "/tater-ha/v1/voice/satellites"),
    ("POST", "/tater-ha/v1/voice/satellites/select"),
    ("GET", "/tater-ha/v1/voice/wyoming/tts/voices"),
    ("POST", "/tater-ha/v1/voice/wyoming/tts/voices/refresh"),
    ("GET", "/tater-ha/v1/display/feed"),
    ("POST", "/tater-ha/v1/display/feed"),
    ("GET", "/tater-ha/v1/display/events"),
    ("POST", "/tater-ha/v1/display/events"),
] + [(method, f"{prefix}/intercom/{action}")
     for prefix in ("/api/tater/satellite/v1", "/tater-ha/v1/voice")
     for method, action in (("GET", "targets"), ("GET", "status"), ("POST", "start"), ("POST", "cancel"))]


class SatelliteAccessTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.developer_key = "test-developer-key-" + "a" * 48
        self.developer_settings = {}
        self.developer_redis = mock.Mock()
        self.developer_redis.hgetall.side_effect = lambda key: dict(self.developer_settings)
        patcher = mock.patch.object(developer_api, "_client", return_value=self.developer_redis)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.command = mock.AsyncMock(return_value={"ok": True})
        patcher = mock.patch.object(native_satellite, "send_command", self.command)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.vp = SimpleNamespace(
            _text=lambda value: str(value or "").strip(),
            _fetch_tts_url=lambda token: {"body_bytes": b"audio", "media_type": "audio/wav"} if token == "test-scoped-stream" else None,
            _native_debug=lambda *_: None,
        )
        self.router = device_router(self.vp)
        self.app = FastAPI()
        self.app.include_router(self.router)
        self.middleware = middleware_scope()
        self.app.middleware("http")(self.middleware["_webui_auth_middleware"])
        self.private_handler = mock.Mock()

        @self.app.get("/api/private-fixture")
        def private():
            self.private_handler()
            return {"ok": True}

        for path in ("/api/settings/voice/runtime/action", "/api/settings/esphome/runtime/action"):
            self.app.add_api_route(path, private, methods=["POST"])

        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url="http://tater.test")
        self.addAsyncCleanup(self.client.aclose)

    async def test_removed_routes_are_unavailable_even_with_a_cookie_or_legacy_api_key(self):
        for logged_in in (False, True):
            if logged_in:
                self.client.cookies.set(COOKIE, "valid-session")
            for method, path in REMOVED_ROUTES:
                response = await self.client.request(method, path, headers={"X-Tater-Token": "old-voice-key"},
                                                     **({"json": {}} if method == "POST" else {}))
                self.assertEqual(response.status_code, 404, (method, path, logged_in))
        self.command.assert_not_awaited()

    async def test_raw_commands_default_off_and_enabled_commands_require_their_own_key(self):
        response = await self.client.post("/api/tater/satellite/v1/command", json={})
        self.assertEqual(response.status_code, 404)
        self.command.assert_not_awaited()
        self.developer_settings.update({developer_api.ENABLED_FIELD: "true",
            developer_api.KEY_HASH_FIELD: hashlib.sha256(self.developer_key.encode()).hexdigest()})
        self.client.cookies.set(COOKIE, "valid-session")
        for token in (None, "wrong", "old-voice-key"):
            response = await self.client.post("/api/tater/satellite/v1/command", json={},
                headers={"X-Tater-Token": token} if token else {})
            self.assertEqual(response.status_code, 401)
        self.command.assert_not_awaited()
        response = await self.client.post("/api/tater/satellite/v1/command", json={},
            headers={"X-Tater-Token": self.developer_key})
        self.assertEqual(response.status_code, 200)
        self.command.assert_awaited_once()
        self.developer_settings[developer_api.ENABLED_FIELD] = "false"
        self.assertEqual((await self.client.post("/api/tater/satellite/v1/command", json={},
            headers={"X-Tater-Token": self.developer_key})).status_code, 404)
        self.assertEqual(self.command.await_count, 1)

    async def test_developer_store_errors_fail_closed(self):
        self.developer_redis.hgetall.side_effect = RuntimeError("offline")
        self.assertEqual((await self.client.post("/api/tater/satellite/v1/command", json={})).status_code, 503)
        self.command.assert_not_awaited()

    async def test_scoped_device_media_urls_work_without_a_browser_login(self):
        response = await self.client.get("/api/tater/satellite/v1/media/test-scoped-stream")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content, b"audio")
        self.assertEqual((await self.client.get("/api/tater/satellite/v1/media/unknown")).status_code, 404)
        self.middleware["_webui_password_is_set"].assert_not_called()

    async def test_webui_authentication_errors_never_reach_a_protected_handler(self):
        self.assertEqual((await self.client.get("/api/private-fixture")).status_code, 401)
        for lookup in ("_webui_password_is_set", "_webui_session_is_valid"):
            check = self.middleware[lookup]
            original = check.side_effect
            check.side_effect = RuntimeError("simulated authentication-store failure")
            self.assertEqual((await self.client.get("/api/private-fixture")).status_code, 503)
            self.private_handler.assert_not_called()
            check.side_effect = original

    async def test_satellite_webui_actions_and_legacy_alias_always_require_a_login(self):
        for path in ("/api/settings/voice/runtime/action", "/api/settings/esphome/runtime/action"):
            self.client.cookies.clear()
            self.middleware["_webui_password_is_set"].return_value = False
            self.assertEqual((await self.client.post(path)).status_code, 401)
            self.middleware["_webui_password_is_set"].return_value = True
            self.assertEqual((await self.client.post(path, headers={"X-Tater-Token": "old-voice-key"})).status_code, 401)
            self.client.cookies.set(COOKIE, "valid-session")
            self.assertEqual((await self.client.post(path)).status_code, 200)

    async def test_reverse_proxy_prefix_does_not_bypass_login_or_break_device_downloads(self):
        mounted = FastAPI()
        mounted.mount("/tater", self.app)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=mounted), base_url="http://tater.test") as client:
            action = "/tater/api/settings/voice/runtime/action"
            self.assertEqual((await client.post(action)).status_code, 401)
            self.private_handler.assert_not_called()
            self.assertEqual((await client.get("/tater/api/tater/satellite/v1/media/test-scoped-stream")).status_code, 200)
            self.assertEqual((await client.post("/tater/api/tater/satellite/v1/play", json={})).status_code, 404)
            client.cookies.set(COOKIE, "valid-session")
            self.assertEqual((await client.post(action)).status_code, 200)

    def test_only_device_transports_downloads_and_the_opt_in_command_route_are_registered(self):
        remaining = {route.path for route in self.router.routes}
        self.assertEqual(remaining, {
            "/api/tater/satellite/v1/ws", "/api/tater/satellite/v1/command",
            "/api/tater/satellite/v1/trainer/wake-word",
            "/api/tater/satellite/v1/trainer/link/claim", "/api/tater/satellite/v1/trainer/link/unlink",
            "/api/tater/satellite/v1/firmware/{artifact_id}/{relative_path:path}",
            "/api/tater/satellite/v1/display-photo/{photo_id}",
            "/api/tater/satellite/v1/wake-package/{package_id}/manifest.json",
            "/api/tater/satellite/v1/wake-package/{package_id}/model.tflite",
            "/api/tater/satellite/v1/wake-package/{package_id}/manifest.wake-bundle.json",
            "/api/tater/satellite/v1/wake-package/{package_id}/bundle.wake-bundle.json",
            "/api/tater/satellite/v1/wake-package/{package_id}/oww-metadata.json",
            "/api/tater/satellite/v1/wake-package/{package_id}/oww-model.onnx",
            "/api/tater/satellite/v1/wake-package/{package_id}/nww-{architecture}-model.onnx",
            "/api/tater/satellite/v1/wake-package/{package_id}/boundary-model.tflite",
            "/api/tater/satellite/v1/wake-package/{package_id}/verifier.json",
            "/api/tater/satellite/v1/tts/{stream_id}.mp3", "/api/tater/satellite/v1/tts/{stream_id}.wav",
            "/api/tater/satellite/v1/media/{stream_id}", "/tater-ha/v1/display/snapshots/{snapshot_id}",
        })


class BluetoothWebUiTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        scope = middleware_scope()
        self.auth = scope
        self.snapshot = mock.Mock(return_value={"scanners": [], "devices": []})
        self.scan = mock.AsyncMock(return_value={"ok": True})
        for module, name, replacement in (
            (native_bluetooth, "snapshot", self.snapshot), (native_bluetooth, "scan", self.scan),
            (native_satellite, "run_on_runtime_loop", run_test_operation),
        ):
            patcher = mock.patch.object(module, name, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)
        app = FastAPI()
        # Direct handler checks must protect even a missing/broken middleware.
        scope.update({**globals(), "app": app, "native_satellite_module": native_satellite})
        load_functions(APP_TREE, {"get_satellite_bluetooth", "satellite_bluetooth_action"}, scope,
                       APP_SOURCE, decorators=True)
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://tater.test")
        self.addAsyncCleanup(self.client.aclose)

    async def test_bluetooth_requires_login_and_rejects_legacy_keys(self):
        self.assertEqual((await self.client.get("/api/settings/voice/bluetooth")).status_code, 401)
        self.assertEqual((await self.client.post("/api/settings/voice/bluetooth/scan", json={},
            headers={"X-Tater-Token": "old-voice-key"})).status_code, 401)
        self.snapshot.assert_not_called()
        self.scan.assert_not_awaited()
        self.client.cookies.set(COOKIE, "valid-session")
        self.assertEqual((await self.client.get("/api/settings/voice/bluetooth")).status_code, 200)
        response = await self.client.post("/api/settings/voice/bluetooth/scan",
            json={"selector": "native:test", "duration_s": 15})
        self.assertEqual(response.status_code, 200)
        self.scan.assert_awaited_once_with(selector="native:test", duration_s=15)

    async def test_missing_password_and_lookup_errors_cannot_open_bluetooth_controls(self):
        self.auth["_webui_password_is_set"].return_value = False
        self.assertEqual((await self.client.get("/api/settings/voice/bluetooth")).status_code, 401)
        self.auth["_webui_password_is_set"].return_value = True
        for lookup in ("_webui_password_is_set", "_webui_session_is_valid"):
            check = self.auth[lookup]
            check.side_effect = RuntimeError("offline")
            self.assertEqual((await self.client.get("/api/settings/voice/bluetooth")).status_code, 503)
            check.side_effect = None
            check.return_value = True
        self.snapshot.assert_not_called()


class InternalPlaybackTests(unittest.IsolatedAsyncioTestCase):
    async def test_single_and_group_audio_services_work_without_any_http_control_route(self):
        from tater_voice import playback as bridge
        fixture = audio_scene_tests.NativeAudioSceneRouteTests()
        fixture.setUp()
        self.addCleanup(fixture.tearDown)
        fixture.routes._native_ducking_payload = lambda values: dict(values or {})
        sys.modules["tater_voice.voice_pipeline"].playback = fixture.routes
        fixture_native = sys.modules["tater_voice.native_satellite"]
        with mock.patch.object(fixture_native, "run_on_runtime_loop", side_effect=run_test_operation, create=True):
            single = await asyncio.to_thread(bridge.play_sync, fixture._payload())
            payload = fixture._payload()
            payload["selectors"] = ["native:kitchen", "native:office"]
            group = await asyncio.to_thread(bridge.play_sync, payload, group=True)
        self.assertTrue(single["ok"])
        self.assertTrue(group["ok"])
        self.assertTrue(fixture.commands or fixture.single_overlay_calls or fixture.sendspin_calls)


class PlaybackLoopTests(unittest.TestCase):
    def test_internal_playback_runs_on_the_loop_that_owns_satellite_connections(self):
        from tater_voice import playback as bridge
        from tater_voice.voice_pipeline import playback as service
        loop = asyncio.new_event_loop()
        thread = threading.Thread(target=loop.run_forever, daemon=True)
        thread.start()
        observed = []

        async def play(payload):
            observed.append(asyncio.get_running_loop())
            return {"ok": True, "selector": payload["selector"]}

        try:
            with mock.patch.object(native_satellite, "_runtime_loop", return_value=loop), \
                 mock.patch.object(service, "native_satellite_play", side_effect=play):
                result = bridge.play_sync({"selector": "native:test"}, timeout=2)
            self.assertTrue(result["ok"])
            self.assertEqual(observed, [loop])
        finally:
            loop.call_soon_threadsafe(loop.stop)
            thread.join(2)
            loop.close()


if __name__ == "__main__":
    unittest.main()
