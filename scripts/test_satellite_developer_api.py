"""Developer opt-in, secret handling, and fail-closed management boundaries."""

from __future__ import annotations

import ast
import hashlib
import json
from pathlib import Path
import unittest
from scripts.account_test_fixture import browser_auth_fixture
from unittest import mock

from fastapi import FastAPI, HTTPException, Request, Response
import httpx

from tater.web.schemas import AdvancedSettingsRequest, AppSettingsRequest
from tater_voice import developer_api


class MemoryRedis:
    def __init__(self):
        self.values = {}

    def hgetall(self, key):
        return dict(self.values.get(key, {}))

    def hset(self, key, *, mapping):
        self.values.setdefault(key, {}).update(mapping)


KEY = "test-only-satellite-developer-" + "a" * 48
REPLACEMENT_KEY = "test-only-satellite-developer-" + "b" * 48


class DeveloperApiSettingsTests(unittest.TestCase):
    def setUp(self):
        self.redis = MemoryRedis()

    def assert_denied(self, status, token=KEY):
        with self.assertRaises(HTTPException) as error:
            developer_api.require_command_access(token, self.redis)
        self.assertEqual(error.exception.status_code, status)

    def test_new_and_legacy_configurations_are_forced_off_until_explicit_opt_in(self):
        for legacy in ({}, {"enabled": "true", "API_AUTH_ENABLED": "true", "api_key": KEY}):
            self.redis.values[developer_api.SETTINGS_KEY] = legacy
            self.assertFalse(developer_api.public_settings(self.redis)[developer_api.ENABLED_SETTING])
            self.assert_denied(404)

    def test_enabling_requires_a_key_and_invalid_keys_do_not_write_settings(self):
        for key in ("", "too-short", "a" * 257):
            with self.assertRaises(HTTPException) as error:
                developer_api.save_settings({developer_api.ENABLED_SETTING: True, developer_api.KEY_SETTING: key}, self.redis)
            self.assertEqual(error.exception.status_code, 400)
            self.assertEqual(self.redis.values, {})

    def test_explicit_opt_in_survives_reload_and_disabling_blocks_the_saved_key(self):
        developer_api.save_settings({developer_api.ENABLED_SETTING: True, developer_api.KEY_SETTING: KEY}, self.redis)
        reloaded = MemoryRedis()
        reloaded.values = json.loads(json.dumps(self.redis.values))
        developer_api.require_command_access(KEY, reloaded)
        developer_api.save_settings({developer_api.ENABLED_SETTING: False}, self.redis)
        self.assert_denied(404)
        self.assertTrue(developer_api.public_settings(self.redis)["satellite_command_api_key_set"])

    def test_public_settings_and_storage_do_not_expose_the_developer_key(self):
        developer_api.save_settings({developer_api.KEY_SETTING: KEY}, self.redis)
        public = developer_api.public_settings(self.redis)
        self.assertEqual(public, {developer_api.ENABLED_SETTING: False, "satellite_command_api_key_set": True})
        self.assertNotIn(KEY, json.dumps(self.redis.values))
        self.assertNotIn(hashlib.sha256(KEY.encode()).hexdigest(), json.dumps(public))
        self.assert_denied(404)

    def test_key_rotation_and_empty_key_preservation(self):
        developer_api.save_settings({developer_api.ENABLED_SETTING: True, developer_api.KEY_SETTING: KEY}, self.redis)
        developer_api.save_settings({developer_api.KEY_SETTING: ""}, self.redis)
        developer_api.require_command_access(KEY, self.redis)
        developer_api.save_settings({developer_api.KEY_SETTING: REPLACEMENT_KEY}, self.redis)
        self.assert_denied(401)
        developer_api.require_command_access(REPLACEMENT_KEY, self.redis)

    def test_missing_key_configuration_and_storage_errors_never_allow_commands(self):
        self.redis.values[developer_api.SETTINGS_KEY] = {developer_api.ENABLED_FIELD: "true"}
        self.assert_denied(503)
        with mock.patch.object(self.redis, "hgetall", side_effect=RuntimeError("offline")):
            self.assert_denied(503)
        with mock.patch.object(self.redis, "hset", side_effect=RuntimeError("offline")):
            with self.assertRaises(HTTPException) as error:
                developer_api.save_settings({developer_api.KEY_SETTING: KEY}, self.redis)
            self.assertEqual(error.exception.status_code, 503)


class DeveloperApiWebUiTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = MemoryRedis()
        self.password_set = mock.Mock(return_value=True)
        self.session_valid = mock.Mock(side_effect=lambda token: token == "valid-session")
        self.update_other_settings = mock.Mock()
        source = Path(__file__).resolve().parents[1] / "tater/web/application.py"
        tree = ast.parse(source.read_text())
        nodes = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in {"update_advanced_settings", "_require_webui_session"}]
        for node in nodes:
            node.decorator_list = []
        scope = {
            **globals(), "Dict": dict, "Any": object,
            "satellite_developer_api": developer_api, "redis_client": self.redis,
            "_webui_password_is_set": self.password_set,
            "_webui_session_is_valid": self.session_valid,
            "WEBUI_AUTH_COOKIE_NAME": "tater_webui_session",
            "update_settings": self.update_other_settings,
            "_advanced_settings_payload": lambda: developer_api.public_settings(self.redis),
            "account_web": browser_auth_fixture(self.password_set, self.session_valid, "tater_webui_session"),
        }
        exec(compile(ast.fix_missing_locations(ast.Module(body=nodes, type_ignores=[])), str(source), "exec"), scope)
        app = FastAPI()
        # Deliberately no middleware: the sensitive update must authenticate
        # independently even if the ordinary WebUI middleware fails open.
        app.add_api_route("/api/settings/advanced", scope["update_advanced_settings"], methods=["POST"])
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://tater.test")
        self.addAsyncCleanup(self.client.aclose)

    async def enable(self):
        return await self.client.post("/api/settings/advanced", json={
            developer_api.ENABLED_SETTING: True, developer_api.KEY_SETTING: KEY,
        })

    async def test_only_a_logged_in_webui_can_enable_access(self):
        self.assertEqual((await self.enable()).status_code, 401)
        self.assertEqual(self.redis.values, {})
        self.update_other_settings.assert_not_called()
        self.client.cookies.set("tater_webui_session", "valid-session")
        response = await self.enable()
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json()[developer_api.ENABLED_SETTING])
        self.assertNotIn(KEY, response.text)
        developer_api.require_command_access(KEY, self.redis)

    async def test_unconfigured_webui_login_cannot_enable_developer_access(self):
        self.password_set.return_value = False
        self.assertEqual((await self.enable()).status_code, 401)
        self.assertEqual(self.redis.values, {})

    async def test_authentication_store_failures_block_changes_without_side_effects(self):
        self.client.cookies.set("tater_webui_session", "valid-session")
        for lookup in (self.password_set, self.session_valid):
            lookup.side_effect = RuntimeError("simulated authentication failure")
            self.assertEqual((await self.enable()).status_code, 503)
            self.assertEqual(self.redis.values, {})
            self.update_other_settings.assert_not_called()
            lookup.side_effect = None
            lookup.return_value = True

    async def test_ordinary_advanced_updates_do_not_require_the_developer_gate(self):
        self.password_set.side_effect = RuntimeError("must not be queried here")
        response = await self.client.post("/api/settings/advanced", json={"tater_api_mode": "direct"})
        self.assertEqual(response.status_code, 200)
        self.update_other_settings.assert_called_once()
        self.assertEqual(self.redis.values, {})


if __name__ == "__main__":
    unittest.main()
