"""Exercise the mobile QR invite and person link without a live Tater."""

import ast
import hashlib
import hmac
import secrets
import time
import unittest
import uuid
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import Mock

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.testclient import TestClient

from tater.web.schemas import SpudLinkPairingInvite, SpudLinkPairRequest


class PhonePairingTests(unittest.TestCase):
    def setUp(self):
        app = FastAPI()
        digest = lambda code: hashlib.sha256(code.encode()).hexdigest()
        self.code = "private-test-invite"
        self.settings = {
            "pairing_enabled": True,
            "allow_little_spuds": True,
            "allow_spudlets": True,
            "pairing_role": "little_spud",
            "pairing_code_hash": digest(self.code),
            "pairing_expires_at": time.time() + 60,
        }
        self.store_node = Mock(side_effect=lambda node: dict(node))
        self.people = Mock()
        redis = Mock()
        redis.hdel.side_effect = lambda key, *fields: [self.settings.pop(field, None) for field in fields]
        self.redis = redis
        source = Path(__file__).resolve().parents[1] / "tater/web/application.py"
        wanted = {
            "_spud_link_validated_invite_role", "spud_link_pairing_people", "pair_spud_link_node",
            "_little_spud_person_option", "_little_spud_attach_person", "_little_spud_people_options",
        }
        parsed = ast.parse(source.read_text(encoding="utf-8"), str(source))
        subset = ast.Module(body=[node for node in parsed.body if getattr(node, "name", None) in wanted], type_ignores=[])
        scope = {
            **globals(),
            "app": app, "redis_client": redis, "people_module": self.people,
            "SPUD_LINK_MODE_DISABLED": "disabled", "SPUD_LINK_MODE_HUB": "hub",
            "SPUD_LINK_MODE_LITTLE_SPUD": "little_spud", "SPUD_LINK_MODE_SPUDLET": "spudlet",
            "SPUD_LINK_MODE_TATER_OPEN_WEBUI": "tater_open_webui", "SPUD_LINK_SETTINGS_KEY": "settings",
            "SPUD_LINK_SERVER_MODE_CHOICES": {"server"},
            "_require_spud_link_server_enabled": lambda: self.settings,
            "_normalize_spud_link_mode": lambda role, *, default: role or default,
            "_normalize_spud_link_tater_mode": lambda mode: "server",
            "_spud_link_mode_label": lambda role: role,
            "_spud_link_token_digest": digest,
            "_spud_link_local_node_name": lambda: "Tater",
            "_spud_link_reuse_duplicate_node_slot": lambda node: node,
            "_spud_link_touch_node_from_request": lambda node, request: None,
            "_spud_link_store_node": self.store_node,
            "_tater_assistant_first_name": lambda: "Tater",
            "_as_bool_flag": lambda *args, **kwargs: False,
            "_dashboard_people_options": lambda: [{"value": "alex", "label": "Alex", "private_info": "not for pairing"}],
        }
        exec(compile(subset, str(source), "exec"), scope)
        self.client = TestClient(app)
        self.preview_path = "/api/spudlink/v1/pairing/people"

    def preview(self, code=None):
        return self.client.post(self.preview_path, json={"pairing_code": self.code if code is None else code})

    def pair(self, person_id=None, role="little_spud"):
        return self.client.post("/api/spudlink/pair", json={
            "pairing_code": self.code, "role": role, "node_name": "Test phone", "person_id": person_id,
        })

    def test_preview_exposes_only_names_and_ids_without_consuming_invite(self):
        for _ in range(2):
            response = self.preview()
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json(), {"people": [{"id": "alex", "name": "Alex"}]})
            self.assertEqual(response.headers["cache-control"], "no-store")
        self.store_node.assert_not_called()
        self.redis.hdel.assert_not_called()
        self.people.attach_alias.assert_not_called()
        self.assertEqual(self.pair().status_code, 200)
        self.people.attach_alias.assert_not_called()
        self.assertEqual(self.preview().status_code, 400)

    def test_preview_rejects_bad_expired_disabled_and_unscoped_invites(self):
        self.assertEqual(self.preview("wrong").status_code, 401)
        for role in ("spudlet", "tater_open_webui", "disabled"):
            with self.subTest(role=role):
                self.settings["pairing_role"] = role
                self.assertEqual(self.preview().status_code, 403)
        self.settings["pairing_role"] = "little_spud"
        self.settings["pairing_expires_at"] = time.time() - 1
        self.assertEqual(self.preview().status_code, 400)
        self.settings["pairing_expires_at"] = time.time() + 60
        self.settings["pairing_enabled"] = False
        self.assertEqual(self.preview().status_code, 403)

    def test_link_during_pairing_and_allow_retry_if_person_was_removed(self):
        self.assertEqual(self.pair("missing").status_code, 404)
        self.store_node.assert_not_called()
        self.redis.hdel.assert_not_called()
        response = self.pair("alex")
        self.assertEqual(response.status_code, 200)
        node = response.json()["node"]
        self.assertEqual(node["linked_person_id"], "alex")
        self.assertEqual(node["linked_person_name"], "Alex")
        self.assertEqual(self.people.attach_alias.call_args.kwargs["external_id"], f"spud_link:{node['id']}")

    def test_other_clients_cannot_link_people_during_pairing(self):
        self.settings["pairing_role"] = "spudlet"
        self.assertEqual(self.pair("alex", "spudlet").status_code, 403)
        self.store_node.assert_not_called()
        self.people.attach_alias.assert_not_called()


if __name__ == "__main__":
    unittest.main()
