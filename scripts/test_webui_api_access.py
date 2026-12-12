"""Exercise HTTP boundaries without starting models, hardware, or live Redis."""

from __future__ import annotations

import asyncio
import ast
import copy
import hmac
import json
import logging
from pathlib import Path
import re
import secrets
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
from typing import Any, Dict, Optional
import unittest
from unittest import mock

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
import httpx

from tater.web.external_access import require_portal_access, scope_shared_portal_chat
from tater.extensions.environment import store_environment_snapshot
from tater.identity.accounts import current_identity
from tateros import integration_store
from scripts.account_test_fixture import browser_auth_fixture


SOURCE = Path(__file__).resolve().parents[1] / "tater/web/application.py"
TREE = ast.parse(SOURCE.read_text())
COOKIE = "tater_webui_session"


def load(names, scope):
    nodes = [copy.deepcopy(n) for n in TREE.body
             if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name in names]
    for node in nodes:
        node.decorator_list = []
    future = ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0)
    exec(compile(ast.fix_missing_locations(ast.Module(body=[future, *nodes], type_ignores=[])), str(SOURCE), "exec"), scope)
    return scope


class ApiAccessTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.settings = {}
        self.redis = mock.Mock()
        self.redis.hgetall.side_effect = lambda key: self.settings.get(key, {})
        self.password_set = mock.Mock(return_value=True)
        self.session_valid = mock.Mock(side_effect=lambda token: token == "valid")
        self.reached = mock.Mock(return_value={"ok": True})
        self.runtime = SimpleNamespace(_import_module=mock.Mock(return_value=SimpleNamespace(app=object())))
        self.scope = load({"_webui_auth_middleware", "_require_webui_session", "run_portal_api", "run_portal_webhook", "run_core_webhook", "run_integration_webhook"}, {
            **globals(), "redis_client": self.redis, "WEBUI_AUTH_COOKIE_NAME": COOKIE,
            "_webui_password_is_set": self.password_set, "_webui_session_is_valid": self.session_valid,
            "_is_spud_link_path": lambda path: path.startswith("/api/spudlink/"),
            "_is_spud_link_external_api_path": lambda path: path == "/api/spudlink/status",
            "_extract_spud_link_token": lambda request: request.headers.get("x-spudlink-token"),
            "_require_little_spud_music_request": mock.Mock(),
            "portal_runtime": self.runtime, "core_runtime": self.runtime, "logger": logging.getLogger(__name__),
            "_call_portal_asgi_app": mock.AsyncMock(side_effect=lambda *_: self.reached()),
            "_surface_request_payload": mock.AsyncMock(return_value=({}, "")),
            "_call_surface_handler": mock.AsyncMock(side_effect=lambda *_args, **_kwargs: self.reached()),
            "_coerce_surface_result": lambda value: value,
            "integration_store_module": SimpleNamespace(get_integration_webhook_methods=lambda _: ()),
            "_current_account": current_identity,
            "account_web": browser_auth_fixture(self.password_set, self.session_valid, COOKIE),
        })
        self.app = FastAPI()
        self.app.middleware("http")(self.scope["_webui_auth_middleware"])
        for path in ("/api/settings", "/api/settings/spud-link", "/api/redis/status", "/api/terminal/run", "/api/auth/unknown", "/api/native/mascot/unknown"):
            self.app.add_api_route(path, self.private, methods=["GET", "POST"], include_in_schema=False)
        for path in ("/", "/api/auth/status", "/api/auth/setup", "/api/auth/login", "/api/auth/logout", "/api/native/mascot/status", "/api/spudlink/status", "/v1/models", "/api/media/shared/opaque-token"):
            self.app.add_api_route(path, self.private, methods=["GET", "POST"], include_in_schema=False)
        self.app.add_api_route("/api/portals/{portal_key}/api/{api_path:path}", self.scope["run_portal_api"], methods=["GET", "POST", "DELETE"], include_in_schema=False)
        self.app.add_api_route("/api/portals/{portal_key}/webhook/{webhook_name}", self.scope["run_portal_webhook"], methods=["GET", "POST"], include_in_schema=False)
        self.app.add_api_route("/api/integrations/{integration_id}/webhook", self.scope["run_integration_webhook"], methods=["GET", "POST"], include_in_schema=False)
        self.app.add_api_route("/api/cores/{core_key}/webhook/{webhook_name}", self.scope["run_core_webhook"], methods=["GET", "POST"], include_in_schema=False)
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url="http://tater.test")
        self.addAsyncCleanup(self.client.aclose)

    async def private(self):
        return self.reached()

    async def test_all_private_api_families_and_docs_require_login_even_before_password_setup(self):
        paths = ("/api/settings", "/api/settings/spud-link", "/api/redis/status", "/api/terminal/run", "/api/auth/unknown", "/api/native/mascot/unknown", "/docs", "/redoc", "/openapi.json", "/docs/oauth2-redirect")
        for password_set in (False, True):
            self.password_set.return_value = password_set
            for path in paths:
                response = await self.client.get(path)
                self.assertEqual(response.status_code, 401, (path, password_set))
        self.reached.assert_not_called()
        self.client.cookies.set(COOKIE, "valid")
        for path in paths:
            self.assertEqual((await self.client.get(path)).status_code, 200, path)

    async def test_setup_and_independently_authenticated_integrations_keep_their_own_boundary(self):
        self.password_set.side_effect = RuntimeError("must not consult WebUI auth")
        # Fixtures prove middleware delegation only; these handlers retain
        # their own token/pairing/asset checks in the production application.
        for path in ("/", "/api/auth/status", "/api/auth/setup", "/api/auth/login", "/api/auth/logout", "/api/native/mascot/status", "/api/spudlink/status", "/v1/models", "/api/media/shared/opaque-token"):
            self.assertEqual((await self.client.get(path)).status_code, 200, path)

    async def test_unknown_extension_calls_and_music_artwork_cannot_import_modules_anonymously(self):
        for path in ("/api/cores/unknown/webhook/run", "/api/cores/music_core/webhook/artwork", "/api/portals/unknown/api/run", "/api/portals/unknown/webhook/run", "/api/portals/homekit_portal/api/docs"):
            self.assertEqual((await self.client.get(path)).status_code, 401, path)
        self.runtime._import_module.assert_not_called()
        self.reached.assert_not_called()

    async def test_only_public_xbox_resources_remain_available_without_a_key(self):
        for method, path in (("POST", "homekit_portal/api/tater-homekit/v1/message"), ("POST", "xbmc_portal/api/tater-xbmc/v1/message"), ("POST", "xbmc_portal/api/tater-xbmc/v1/tts.wav"), ("GET", "xbmc_portal/api/tater-xbmc/v1/weather")):
            self.assertEqual((await self.client.request(method, f"/api/portals/{path}")).status_code, 503, path)
        self.runtime._import_module.assert_not_called()
        for route in ("health", "skin/latest", "skin/latest.zip", "bgvideo.avi"):
            method, path = "GET", f"xbmc_portal/api/tater-xbmc/v1/{route}"
            self.assertEqual((await self.client.request(method, f"/api/portals/{path}")).status_code, 200, path)
        count = self.runtime._import_module.call_count
        # An unauthenticated caller cannot use a legacy Portal's other routes
        # or apply a different method to a permitted route.
        for path in ("/api/portals/xbmc_portal/api/docs", "/api/portals/xbmc_portal/api/tater-xbmc/v1/message"):
            self.assertEqual((await self.client.get(path)).status_code, 401)
        self.assertEqual(self.runtime._import_module.call_count, count)

    async def test_configured_portal_tokens_are_enforced_before_import_or_handler(self):
        path = "/api/portals/homekit_portal/api/tater-homekit/v1/message"
        for flag in (None, "", "true", "false"):
            self.settings["homekit_portal_settings"] = {"API_AUTH_KEY": "portal-secret"}
            if flag is not None:
                self.settings["homekit_portal_settings"]["API_AUTH_ENABLED"] = flag
            for supplied in (None, "wrong"):
                response = await self.client.post(path, headers={"X-Tater-Token": supplied} if supplied else {})
                self.assertEqual(response.status_code, 401)
        self.runtime._import_module.assert_not_called()
        self.assertEqual((await self.client.post(path, headers={"X-Tater-Token": "portal-secret"})).status_code, 200)

    async def test_disabled_legacy_auth_and_public_xbox_video_keep_existing_compatibility(self):
        self.settings["homekit_portal_settings"] = {"API_AUTH_ENABLED": "false", "API_AUTH_KEY": "old-key"}
        self.assertEqual((await self.client.post("/api/portals/homekit_portal/api/tater-homekit/v1/message")).status_code, 401)
        self.assertEqual((await self.client.post("/api/portals/homekit_portal/api/tater-homekit/v1/message", headers={"X-Tater-Token": "old-key"})).status_code, 200)
        self.settings["xbmc_portal_settings"] = {"API_AUTH_ENABLED": "true", "API_AUTH_KEY": "video-client-does-not-send-this"}
        self.assertEqual((await self.client.get("/api/portals/xbmc_portal/api/tater-xbmc/v1/bgvideo.avi")).status_code, 200)
        self.assertEqual((await self.client.get("/api/portals/xbmc_portal/api/tater-xbmc/v1/weather")).status_code, 401)

    async def test_shared_portal_key_scopes_chat_and_ignores_person_claims(self):
        self.settings["homekit_portal_settings"] = {"API_AUTH_KEY": "portal-secret"}
        target = FastAPI()
        seen = []

        @target.post("/tater-homekit/v1/message")
        async def receive(payload: dict):
            seen.append(payload)
            return {"ok": True}

        self.runtime._import_module.return_value = SimpleNamespace(app=target)
        self.scope.update(load({"_call_portal_asgi_app"}, {**globals(), "redis_client": self.redis}))
        self.scope["_maybe_await_result"] = lambda result: result
        path = "/api/portals/homekit_portal/api/tater-homekit/v1/message"
        for user in ("Member", "Owner"):
            response = await self.client.post(path, headers={"X-Tater-Token": "portal-secret"},
                                              json={"text": "Test", "session_id": "example", "user_id": user})
            self.assertEqual(response.status_code, 200)
        self.assertEqual(seen[0], seen[1])
        self.assertEqual(seen[0]["user_id"], "authenticated-service")
        self.assertNotEqual(seen[0]["session_id"], "example")
        self.assertEqual(seen[0]["text"], "Test")

    async def test_homekit_legacy_token_and_custom_portal_keys_still_work(self):
        self.settings["homekit_portal_settings"] = {"AUTH_TOKEN": "legacy-siri-key"}
        path = "/api/portals/homekit_portal/api/tater-homekit/v1/message"
        self.assertEqual((await self.client.post(path)).status_code, 401)
        self.assertEqual((await self.client.post(path, headers={"X-Tater-Token": "legacy-siri-key"})).status_code, 200)
        self.settings["custom_portal_settings"] = {"API_AUTH_ENABLED": "true", "API_AUTH_KEY": "custom-client-key"}
        path = "/api/portals/custom_portal/api/custom/v1/message"
        self.assertEqual((await self.client.post(path)).status_code, 401)
        self.assertEqual((await self.client.post(path, headers={"X-Tater-Token": "custom-client-key"})).status_code, 200)

    async def test_portal_auth_errors_and_missing_keys_fail_closed(self):
        path = "/api/portals/homekit_portal/api/tater-homekit/v1/message"
        self.settings["homekit_portal_settings"] = {"API_AUTH_ENABLED": "true"}
        self.assertEqual((await self.client.post(path)).status_code, 503)
        self.redis.hgetall.side_effect = RuntimeError("offline")
        self.assertEqual((await self.client.post(path)).status_code, 503)
        self.runtime._import_module.assert_not_called()

    async def test_webhook_delegates_only_declared_methods_to_the_enabled_integration(self):
        async def invoke(handler, **kwargs):
            return handler(**kwargs)

        definition = {"id": "station_receiver", "webhook": {"auth": "integration", "methods": ["POST"]}}
        receiver = mock.Mock(return_value={"ok": True})
        import_module = mock.Mock(return_value=SimpleNamespace(INTEGRATION=definition, handle_integration_webhook=receiver))
        methods = mock.Mock(side_effect=lambda key: integration_store.integration_webhook_methods(key, definition))
        self.scope.update({
            "integration_store_module": SimpleNamespace(
                integration_module=import_module,
                get_integration_webhook_methods=methods,
                integration_webhook_methods=integration_store.integration_webhook_methods,
            ),
            "_call_surface_handler": invoke,
        })
        path = "/api/integrations/station_receiver/webhook"
        self.assertEqual((await self.client.get(path)).status_code, 401)
        self.assertEqual((await self.client.put(path)).status_code, 401)
        self.assertEqual((await self.client.post("/api/cores/environment_core/webhook/ecowitt")).status_code, 401)
        self.assertEqual((await self.client.post("/api/integrations/unknown/webhook")).status_code, 401)
        import_module.assert_not_called()

        response = await self.client.post(f"{path}?sample=123", headers={"x-station-token": "device-key"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"ok": True})
        self.assertEqual(receiver.call_args.kwargs["query"], {"sample": "123"})
        self.assertEqual(receiver.call_args.kwargs["headers"]["x-station-token"], "device-key")
        self.assertIs(receiver.call_args.kwargs["client"], self.redis)
        import_module.assert_called_once_with(integration_id="station_receiver", auto_restore=False)
        self.runtime._import_module.assert_not_called()

        receiver.side_effect = PermissionError("Wrong PASSKEY")
        self.assertEqual((await self.client.post(path)).status_code, 403)
        import_module.return_value = SimpleNamespace(INTEGRATION={"id": "station_receiver"}, handle_integration_webhook=receiver)
        self.assertEqual((await self.client.post(path)).status_code, 404)
        self.assertEqual(receiver.call_count, 2)

    def test_device_webhook_opt_in_is_read_without_importing_the_module(self):
        with TemporaryDirectory() as directory:
            source = Path(directory) / "station_receiver.py"
            source.write_text('raise RuntimeError("Do not import during authorization")\n'
                              'INTEGRATION = {"id": "station_receiver", "webhook": {"auth": "integration", "methods": ["POST"]}}\n')
            with (mock.patch.object(integration_store, "INTEGRATION_DIR", directory),
                  mock.patch.object(integration_store, "get_integration_enabled", return_value=True) as enabled):
                self.assertEqual(integration_store.get_integration_webhook_methods("station_receiver"), ("POST",))
                enabled.return_value = False
                self.assertEqual(integration_store.get_integration_webhook_methods("station_receiver"), ())

    async def test_music_artwork_also_accepts_existing_authorized_little_spud_token(self):
        self.runtime._import_module.return_value = SimpleNamespace(handle_core_webhook=mock.Mock())
        path = "/api/cores/music_core/webhook/artwork"
        self.assertEqual((await self.client.get(path, headers={"X-Spudlink-Token": "paired"})).status_code, 200)
        self.scope["_require_little_spud_music_request"].assert_called_once()
        self.scope["_require_little_spud_music_request"].side_effect = HTTPException(403, "Wrong role")
        self.assertEqual((await self.client.get(path, headers={"X-Spudlink-Token": "wrong-role"})).status_code, 403)
        self.assertEqual(self.runtime._import_module.call_count, 1)

    async def test_reverse_proxy_mount_keeps_gateway_and_docs_access_rules(self):
        outer = FastAPI()
        outer.mount("/tater", self.app)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=outer), base_url="http://tater.test") as client:
            self.assertEqual((await client.get("/tater/openapi.json")).status_code, 401)
            self.assertEqual((await client.get("/tater/api/portals/homekit_portal/api/docs")).status_code, 401)
            self.settings["homekit_portal_settings"] = {"API_AUTH_KEY": "portal-secret"}
            path = "/tater/api/portals/homekit_portal/api/tater-homekit/v1/message"
            self.assertEqual((await client.post(path)).status_code, 401)
            self.assertEqual((await client.post(path, headers={"X-Tater-Token": "portal-secret"})).status_code, 200)


class WebuiSetupTests(unittest.TestCase):


    def test_password_removal_rejected_before_any_other_settings_writes(self):
        redis = mock.Mock()
        scope = load({"update_settings"}, {**globals(), "redis_client": redis})
        payload = SimpleNamespace(model_dump=lambda **kwargs: {"clear_webui_password": True, "username": "ignored"})
        with self.assertRaises(HTTPException) as result:
            scope["update_settings"](payload, Response())
        self.assertEqual(result.exception.status_code, 400)
        self.assertEqual(redis.mock_calls, [])

    def test_push_snapshot_preserves_native_temperature_and_environment_history(self):
        redis = mock.MagicMock()
        redis.hmget.return_value = [b"C", b"20"]
        transaction = redis.pipeline.return_value.__enter__.return_value
        snapshot = {
            "provider": "ecowitt", "source_id": "ecowitt:station", "sample_time": 1734000000,
            "readings": [{"key": "tempf", "category": "temperature", "unit": "F", "value": 68, "display": "68 F"}],
        }
        store_environment_snapshot(redis, snapshot)
        key, blob = transaction.set.call_args.args
        self.assertEqual(key, "environment:latest:ecowitt")
        saved = json.loads(blob)
        row, = saved["readings"]
        self.assertEqual((row["value"], row["unit"], row["native_value"], row["native_unit"]), (20, "C", 68, "F"))
        self.assertEqual(saved["sample_time"], snapshot["sample_time"])
        transaction.set.assert_has_calls([mock.call("environment:latest", blob), mock.call(key, blob)])
        transaction.hset.assert_called_once_with("environment:sources", "ecowitt:station", blob)
        transaction.lpush.assert_called_once_with("environment:history", blob)
        transaction.ltrim.assert_called_once_with("environment:history", 0, 19)
        transaction.execute.assert_called_once()


class AdministratorToolOptionsTests(unittest.TestCase):
    def test_only_registered_tools_with_installed_source_are_options(self):
        from tater.extensions import verbas
        from tater.extensions.loader import load_verbas_from_directory

        with TemporaryDirectory() as directory:
            installed = Path(directory) / "installed.py"
            removed = Path(directory) / "removed.py"
            for source, declared_name in ((installed, "custom_tool"), (removed, "old_tool")):
                source.write_text(
                    f"from tater.extensions.base import ToolVerba\nverba = ToolVerba()\nverba.name = {declared_name!r}\n",
                    encoding="utf-8",
                )
            registered = load_verbas_from_directory(directory)
            removed.unlink()
            scope = load({"_advanced_settings_payload"}, {
                **globals(),
                "verba_registry_module": verbas,
                "redis_client": mock.Mock(),
                "get_admin_only_plugins": lambda client: {"old_tool", "custom_tool"},
                "DEFAULT_ADMIN_ONLY_PLUGINS": {"old_tool", "default_missing"},
                "_load_tater_api_settings": lambda **kwargs: {},
                "_normalize_tater_api_mode": lambda value: "direct",
                "satellite_developer_api": mock.Mock(public_settings=lambda client: {}),
            })
            with mock.patch.object(verbas, "get_verba_registry_snapshot", return_value=registered):
                payload = scope["_advanced_settings_payload"]()
            self.assertEqual(payload["admin_plugin_options"], ["custom_tool"])
            self.assertEqual(payload["admin_only_plugins"], ["custom_tool", "old_tool"])


class OpenAiApiCompatibilityTests(unittest.IsolatedAsyncioTestCase):
    async def test_openai_clients_keep_their_key_and_paired_link_authentication(self):
        settings = {"enabled": True, "api_key": "openai-secret"}
        scope = load({"_extract_tater_api_token", "_require_tater_api_request"}, {
            **globals(), "_load_tater_api_settings": lambda **kwargs: dict(settings),
            "_require_spud_link_server_enabled": lambda: {},
            "_find_spud_link_node_by_token": lambda token: {"role": "webui" if token == "paired-webui" else "other"},
            "_normalize_spud_link_mode": lambda value, **kwargs: value,
            "SPUD_LINK_MODE_DISABLED": "disabled", "SPUD_LINK_MODE_TATER_OPEN_WEBUI": "webui",
            "_spud_link_touch_node_from_request": mock.Mock(), "_spud_link_store_node": mock.Mock(),
            "_spud_link_sanitize_activity": lambda activity, **kwargs: activity,
            "_spud_link_data_owner": lambda node: "paired-installation-owner",
        })
        app = FastAPI()

        @app.get("/v1/models")
        def models(request: Request):
            scope["_require_tater_api_request"](request)
            return {"ok": True}

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://tater.test") as client:
            client.cookies.set(COOKIE, "valid")
            self.assertEqual((await client.get("/v1/models")).status_code, 401)
            self.assertEqual((await client.get("/v1/models", headers={"Authorization": "Bearer wrong"})).status_code, 401)
            self.assertEqual((await client.get("/v1/models", headers={"Authorization": "Bearer openai-secret"})).status_code, 200)
            settings["enabled"] = False
            self.assertEqual((await client.get("/v1/models", headers={"Authorization": "Bearer openai-secret"})).status_code, 404)
            self.assertEqual((await client.get("/v1/models", headers={"Authorization": "Bearer paired-webui"})).status_code, 200)


if __name__ == "__main__":
    unittest.main()
