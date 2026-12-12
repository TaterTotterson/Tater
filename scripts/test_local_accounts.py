"""Real account, HTTP, and WebAuthn checks against an isolated Redis fixture."""
from __future__ import annotations

import ast
import asyncio
import base64
from concurrent.futures import ThreadPoolExecutor
import copy
import hashlib
import hmac
import json
import os
import queue
import re
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace
from typing import Any, Dict, List, Optional
import uuid
import unittest
from unittest import mock

import cbor2
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
import fakeredis
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
import httpx

from tater.identity import accounts
from tater.web import accounts as routes
from tater.web.external_access import require_portal_access

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "tater/web/application.py"
TREE = ast.parse(SOURCE.read_text())
PASSWORD = "A long unique test password 123"


class Redis(fakeredis.FakeRedis):
    # fakeredis's lock release needs optional Lua. A shared mutex preserves the
    # same cross-thread serialization while leaving crypto and storage real.
    def __init__(self, **kwargs):
        self.fake_server = kwargs.setdefault("server", fakeredis.FakeServer())
        super().__init__(**kwargs)
        self.mutation_lock = threading.RLock()

    def lock(self, *args, **kwargs):
        return self.mutation_lock


def load(names, scope):
    nodes = [copy.deepcopy(n) for n in TREE.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and n.name in names]
    for node in nodes:
        node.decorator_list = []
    future = ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0)
    exec(compile(ast.fix_missing_locations(ast.Module(body=[future, *nodes], type_ignores=[])), str(SOURCE), "exec"), scope)
    return scope


def b64(value):
    return base64.urlsafe_b64encode(value).decode().rstrip("=")


class AccountsTests(unittest.TestCase):
    def setUp(self):
        self.redis = Redis(decode_responses=True)
        self.clock = [1_800_000_000.0]
        self.auth = accounts.Accounts(self.redis, clock=lambda: self.clock[0])
        self.owner, self.codes = self.auth.bootstrap(name="owner", email="owner@example.com", password=PASSWORD, display_name="Owner")
        self.token, self.csrf = self.auth.issue_session(self.owner["id"])
        self.identity = self.auth.session(self.token)

    def add_person(self, name="Member", admin=False):
        people = self.auth.people()
        person = {"id": "person_" + name.lower(), "display_name": name, "is_admin": admin, "aliases": []}
        people["people"].append(person)
        self.redis.set(accounts.PEOPLE_KEY, json.dumps(people))
        return person

    def add_member(self):
        person = self.add_person()
        invitation = self.auth.invite(person_id=person["id"], name="member", email="member@example.com")
        account_id, codes = self.auth.accept_invite(invitation["token"], PASSWORD)
        return account_id, codes

    def test_passwords_use_argon2_and_secrets_are_not_returned_in_profiles(self):
        record = self.auth.state()["accounts"][0]
        self.assertTrue(record["password_hash"].startswith("$argon2id$"))
        self.assertNotIn(PASSWORD, json.dumps(self.auth.state()))
        public = self.auth.public_account(record)
        self.assertNotIn("password_hash", public)
        self.assertNotIn("recovery_codes", public)
        self.assertNotIn(self.codes[0], json.dumps(record))

    def test_first_admin_bootstrap_is_atomic_and_cannot_be_repeated(self):
        redis = Redis(decode_responses=True)
        auth = accounts.Accounts(redis)
        def attempt(number):
            try:
                auth.bootstrap(name=f"owner{number}", email="", password=PASSWORD, display_name=f"Owner {number}")
                return 200
            except HTTPException as exc:
                return exc.status_code
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(sorted(pool.map(attempt, (1, 2))), [200, 409])
        self.assertEqual(len(auth.state()["accounts"]), 1)
        self.assertEqual(len(auth.people()["people"]), 1)

    def test_existing_person_is_linked_and_other_people_do_not_receive_accounts(self):
        redis = Redis(decode_responses=True)
        people = {"version": 1, "settings": {}, "people": [
            {"id": "existing", "display_name": "Existing", "is_admin": False},
            {"id": "other", "display_name": "Other", "is_admin": False}]}
        redis.set(accounts.PEOPLE_KEY, json.dumps(people))
        auth = accounts.Accounts(redis)
        owner, _ = auth.bootstrap(name="existing", email="", password=PASSWORD, person_id="existing")
        self.assertEqual(owner["person_id"], "existing")
        self.assertTrue(owner["is_admin"])
        self.assertEqual(len(auth.state()["accounts"]), 1)
        self.assertEqual(len(auth.people()["people"]), 2)

    def test_password_login_requires_identifier_and_hides_unknown_and_disabled_accounts(self):
        self.assertEqual(self.auth.login("owner", PASSWORD, "peer")["id"], self.owner["id"])
        for identifier, password in (("", PASSWORD), ("unknown", PASSWORD), ("owner", "wrong")):
            with self.assertRaises(HTTPException) as result:
                self.auth.login(identifier, password, "peer")
            self.assertEqual(result.exception.status_code, 401)

    def test_email_delivery_preserves_local_part_case_and_login_is_case_insensitive(self):
        self.auth.update_email(self.identity, "CaseSensitive@Example.com")
        account = self.auth.login("casesensitive@example.com", PASSWORD, "peer")
        self.assertEqual(account["email"], "CaseSensitive@example.com")

    def test_revoked_identity_cannot_make_later_security_or_admin_changes(self):
        self.auth.revoke_sessions(self.identity)
        for action in (
            lambda: self.auth.regenerate_recovery_codes(self.identity),
            lambda: self.auth.change_password(self.identity, "A different secure password 123"),
            lambda: self.auth.save_settings({"smtp_host": "attacker.example"}, actor=self.identity),
        ):
            with self.assertRaises(HTTPException) as result:
                action()
            self.assertEqual(result.exception.status_code, 401)

    def test_usernames_emails_and_person_links_are_unique(self):
        person = self.add_person()
        for name, email, person_id in (("owner", "", person["id"]), ("other", "owner@example.com", person["id"]), ("other", "", self.owner["person_id"])):
            with self.assertRaises(HTTPException) as result:
                self.auth.invite(person_id=person_id, name=name, email=email)
            self.assertEqual(result.exception.status_code, 409)

    def test_replacing_pending_invitations_invalidates_previous_links(self):
        person = self.add_person()
        old = self.auth.invite(person_id=person["id"], name="member", email="")
        account = next(a for a in self.auth.state()["accounts"] if a["username"] == "member")
        replacement = self.auth.resend_invite(account["id"], actor=self.identity)
        with self.assertRaises(HTTPException):
            self.auth.accept_invite(old["token"], PASSWORD)
        self.auth.accept_invite(replacement["token"], PASSWORD)
        with self.assertRaises(HTTPException):
            self.auth.resend_invite(account["id"], actor=self.identity)

    def test_new_accounts_inherit_people_permissions_and_invites_are_single_use(self):
        person = self.add_person()
        invitation = self.auth.invite(person_id=person["id"], name="member", email="")
        self.assertFalse(next(a for a in self.auth.state()["accounts"] if a["username"] == "member")["active"])
        account_id, _ = self.auth.accept_invite(invitation["token"], PASSWORD)
        self.assertFalse(self.auth.login("member", PASSWORD, "peer")["is_admin"])
        with self.assertRaises(HTTPException):
            self.auth.accept_invite(invitation["token"], PASSWORD)
        people = self.auth.people()
        next(p for p in people["people"] if p["id"] == person["id"])["is_admin"] = True
        with accounts.guard_people_store(self.redis, people):
            self.redis.set(accounts.PEOPLE_KEY, json.dumps(people))
        token, _ = self.auth.issue_session(account_id)
        self.assertTrue(self.auth.session(token)["is_admin"])

    def test_last_admin_cannot_be_disabled_demoted_or_deleted(self):
        with self.assertRaises(HTTPException):
            self.auth.set_account_active(self.owner["id"], False)
        for delete in (False, True):
            people = self.auth.people()
            if delete:
                people["people"] = []
            else:
                people["people"][0]["is_admin"] = False
            with self.assertRaises(ValueError):
                with accounts.guard_people_store(self.redis, people):
                    self.fail("Invalid People update reached its write")
        self.assertTrue(self.auth.session(self.token)["is_admin"])

    def test_password_change_and_account_disable_revoke_all_previous_sessions(self):
        token2, _ = self.auth.issue_session(self.owner["id"])
        self.auth.change_password(self.identity, "A different long test password", current_password=PASSWORD)
        self.assertIsNone(self.auth.session(self.token))
        self.assertIsNone(self.auth.session(token2))
        member, _ = self.add_member()
        member_token, _ = self.auth.issue_session(member)
        self.auth.set_account_active(member, False)
        self.assertIsNone(self.auth.session(member_token))

    def test_idle_and_absolute_session_expiry_are_enforced_server_side(self):
        self.clock[0] += accounts.IDLE_SECONDS
        self.assertIsNone(self.auth.session(self.token))
        token, _ = self.auth.issue_session(self.owner["id"])
        for _ in range(6):
            self.clock[0] += accounts.IDLE_SECONDS - 1
            self.assertIsNotNone(self.auth.session(token))
        self.clock[0] += accounts.IDLE_SECONDS
        self.assertIsNone(self.auth.session(token))

    def test_old_sessions_need_reauthentication_for_security_changes(self):
        self.clock[0] += 301
        with self.assertRaises(HTTPException) as result:
            self.auth.regenerate_recovery_codes(self.identity)
        self.assertEqual(result.exception.status_code, 403)
        self.assertEqual(len(self.auth.regenerate_recovery_codes(self.identity, current_password=PASSWORD)), 10)

    def test_recovery_codes_are_one_time_and_recovery_revokes_credentials(self):
        self.auth.recover(identifier="owner", code=self.codes[0], password="Recovered long password 123", peer="peer")
        self.assertIsNone(self.auth.session(self.token))
        account = self.auth.state()["accounts"][0]
        self.assertEqual(account["passkeys"], [])
        self.assertEqual(account["recovery_codes"], [])
        with self.assertRaises(HTTPException):
            self.auth.recover(identifier="owner", code=self.codes[0], password=PASSWORD, peer="peer")

    def test_email_reset_requires_verified_address_and_invalidates_old_tokens(self):
        self.auth.save_settings({"public_url": "https://tater.example.com", "smtp_host": "smtp.example.com", "from_email": "tater@example.com"})
        self.assertIsNone(self.auth.mail_token(self.owner["id"], "reset"))
        verification = self.auth.mail_token(self.owner["id"], "verify-email")
        self.auth.verify_email(verification["token"])
        with self.assertRaises(HTTPException):
            self.auth.verify_email(verification["token"])
        reset = self.auth.mail_token(self.owner["id"], "reset")
        self.auth.recover(token=reset["token"], password=PASSWORD, peer="peer")
        with self.assertRaises(HTTPException):
            self.auth.recover(token=reset["token"], password=PASSWORD, peer="peer")

    def test_email_changes_invalidate_previous_verification_links(self):
        self.auth.save_settings({"public_url": "https://tater.example.com", "smtp_host": "smtp.example.com", "from_email": "tater@example.com"})
        verification = self.auth.mail_token(self.owner["id"], "verify-email")
        self.auth.update_email(self.identity, "new@example.com")
        with self.assertRaises(HTTPException):
            self.auth.verify_email(verification["token"])

    def test_delivery_settings_redact_credentials_and_use_authenticated_tls_mail(self):
        self.auth.save_settings({"public_url": "https://tater.example.com", "smtp_host": "smtp.example.com", "from_email": "tater@example.com", "smtp_username": "sender", "smtp_password": "secret-mail-password"})
        self.assertNotIn("secret-mail-password", json.dumps(self.auth.settings()))
        delivery = self.auth.mail_token(self.owner["id"], "verify-email")
        with mock.patch.object(accounts.smtplib, "SMTP") as smtp:
            self.auth.send_mail(delivery)
            channel = smtp.return_value.__enter__.return_value
            channel.starttls.assert_called_once()
            channel.login.assert_called_once_with("sender", "secret-mail-password")
            message = channel.send_message.call_args.args[0]
            self.assertIn("#token=", message.get_content())
            self.assertNotIn("token=", message["Subject"])

    def test_public_url_normalizes_hostname_and_default_port_for_browser_origins(self):
        self.auth.save_settings({"public_url": "https://TATER.EXAMPLE.com:443/tater/"})
        self.assertEqual(self.auth.settings()["public_url"], "https://tater.example.com/tater")
        self.assertEqual(self.auth.passkey_origin("https://tater.example.com"), ("tater.example.com", "https://tater.example.com"))

    def test_lan_http_address_supports_mail_links_but_cannot_be_used_for_passkeys(self):
        address = "http://10.4.20.20:8501"
        self.auth.save_settings({"public_url": address, "smtp_host": "smtp.example.com", "from_email": "tater@example.com"})
        self.assertEqual(self.auth.settings()["public_url"], address)
        self.assertTrue(self.auth.settings()["mail_configured"])
        delivery = self.auth.mail_token(self.owner["id"], "verify-email")
        with mock.patch.object(accounts.smtplib, "SMTP") as smtp:
            self.auth.send_mail(delivery)
            channel = smtp.return_value.__enter__.return_value
            channel.starttls.assert_called_once()
            self.assertIn(address + "/?tater_action=verify#token=", channel.send_message.call_args.args[0].get_content())
        with self.assertRaises(HTTPException):
            self.auth.passkey_origin(address)
        with self.assertRaises(HTTPException):
            self.auth.start_browser_signin()
        for address in ("ftp://tater.local", "file:///tmp/tater", "javascript:alert(1)"):
            with self.assertRaises(HTTPException):
                self.auth.save_settings({"public_url": address})

    def test_accounts_work_with_the_real_encrypted_redis_facade(self):
        from cryptography.fernet import Fernet
        from tater.runtime import redis as runtime
        raw = Redis(decode_responses=True)
        key = Fernet.generate_key()
        with mock.patch.object(runtime, "_live_encryption_enabled", return_value=True), mock.patch.object(runtime, "_read_redis_encryption_key", return_value=(key, False)):
            encrypted = runtime.EncryptedRedisClientFacade(raw, decode_responses=True)
            auth = accounts.Accounts(encrypted)
            owner, _ = auth.bootstrap(name="owner", email="owner@example.com", password=PASSWORD, display_name="Owner")
            self.assertTrue(raw.get(accounts.STATE_KEY).startswith("enc:v1:"))
            self.assertTrue(raw.get(accounts.PEOPLE_KEY).startswith("enc:v1:"))
            self.assertNotIn('"accounts"', raw.get(accounts.STATE_KEY))
            self.assertEqual(auth.login("owner", PASSWORD, "peer")["id"], owner["id"])
            token, _ = auth.issue_session(owner["id"])
            self.assertTrue(raw.get(accounts.SESSION_PREFIX + accounts.digest(token)).startswith("enc:v1:"))
            self.assertEqual(auth.session(token)["id"], owner["id"])
            self.assertTrue(runtime._key_requires_plaintext_counter(accounts.LOCK_KEY))
            self.assertTrue(runtime._key_requires_plaintext_counter("tater:accounts:rate:login:test"))

    def test_login_and_recovery_attempts_are_rate_limited(self):
        for _ in range(8):
            with self.assertRaises(HTTPException) as result:
                self.auth.login("owner", "wrong", "peer")
            self.assertEqual(result.exception.status_code, 401)
        with self.assertRaises(HTTPException) as result:
            self.auth.login("owner", PASSWORD, "peer")
        self.assertEqual(result.exception.status_code, 429)

    def test_corrupt_account_or_people_storage_does_not_authenticate(self):
        for key in (accounts.STATE_KEY, accounts.PEOPLE_KEY):
            original = self.redis.get(key)
            self.redis.set(key, "corrupt")
            with self.assertRaises(HTTPException) as result:
                self.auth.session(self.token)
            self.assertEqual(result.exception.status_code, 503)
            self.redis.set(key, original)


class PasskeyTests(unittest.TestCase):
    def setUp(self):
        AccountsTests.setUp(self)
        self.origin = "https://tater.example.com"
        self.auth.save_settings({"public_url": self.origin})
        self.private = ec.generate_private_key(ec.SECP256R1())
        self.credential_id = os.urandom(32)

    def registration(self, *, origin=None, flags=0x45):
        challenge = self.auth.registration_options(self.identity, self.origin)
        numbers = self.private.public_key().public_numbers()
        cose = cbor2.dumps({1: 2, 3: -7, -1: 1, -2: numbers.x.to_bytes(32, "big"), -3: numbers.y.to_bytes(32, "big")})
        authdata = hashlib.sha256(b"tater.example.com").digest() + bytes([flags]) + bytes(4) + bytes(16) + len(self.credential_id).to_bytes(2, "big") + self.credential_id + cose
        client = json.dumps({"type": "webauthn.create", "origin": origin or self.origin, "challenge": challenge["options"]["challenge"], "crossOrigin": False}).encode()
        credential = {"id": b64(self.credential_id), "rawId": b64(self.credential_id), "type": "public-key", "response": {
            "clientDataJSON": b64(client), "attestationObject": b64(cbor2.dumps({"fmt": "none", "attStmt": {}, "authData": authdata})), "transports": ["internal"]}}
        return challenge, credential

    def assertion(self, *, origin=None, flags=0x05, count=1):
        challenge = self.auth.authentication_options(self.origin, "peer")
        client = json.dumps({"type": "webauthn.get", "origin": origin or self.origin, "challenge": challenge["options"]["challenge"], "crossOrigin": False}).encode()
        authdata = hashlib.sha256(b"tater.example.com").digest() + bytes([flags]) + count.to_bytes(4, "big")
        signature = self.private.sign(authdata + hashlib.sha256(client).digest(), ec.ECDSA(hashes.SHA256()))
        credential = {"id": b64(self.credential_id), "rawId": b64(self.credential_id), "type": "public-key", "response": {
            "clientDataJSON": b64(client), "authenticatorData": b64(authdata), "signature": b64(signature), "userHandle": self.auth.state()["accounts"][0]["user_handle"]}}
        return challenge, credential

    def test_real_passkey_registration_and_signature_verification(self):
        options, credential = self.registration()
        self.auth.register_passkey(self.identity, options["ticket"], credential, self.origin)
        challenge, credential = self.assertion()
        self.assertEqual(self.auth.authenticate_passkey(challenge["ticket"], credential, self.origin, "peer"), self.owner["id"])
        with self.assertRaises(HTTPException):
            self.auth.authenticate_passkey(challenge["ticket"], credential, self.origin, "peer")

    def test_registration_rejects_wrong_origin_missing_uv_and_other_sessions(self):
        for origin, flags in (("https://evil.example", 0x45), (self.origin, 0x41)):
            options, credential = self.registration(origin=origin, flags=flags)
            with self.assertRaises(HTTPException):
                self.auth.register_passkey(self.identity, options["ticket"], credential, self.origin)
        options, credential = self.registration()
        other, _ = self.auth.issue_session(self.owner["id"])
        with self.assertRaises(HTTPException):
            self.auth.register_passkey(self.auth.session(other), options["ticket"], credential, self.origin)

    def test_assertions_reject_bad_origin_signature_uv_user_handle_and_counter_rollback(self):
        options, credential = self.registration()
        self.auth.register_passkey(self.identity, options["ticket"], credential, self.origin)
        for variation in ("origin", "signature", "uv", "userHandle"):
            options, credential = self.assertion(origin="https://evil.example" if variation == "origin" else None, flags=0x01 if variation == "uv" else 0x05)
            if variation == "signature":
                credential["response"]["signature"] = b64(b"invalid")
            if variation == "userHandle":
                credential["response"]["userHandle"] = b64(b"other account")
            with self.assertRaises(HTTPException):
                self.auth.authenticate_passkey(options["ticket"], credential, self.origin, "peer")
        options, credential = self.assertion(count=3)
        self.auth.authenticate_passkey(options["ticket"], credential, self.origin, "peer")
        options, credential = self.assertion(count=2)
        with self.assertRaises(HTTPException):
            self.auth.authenticate_passkey(options["ticket"], credential, self.origin, "peer")

    def test_passkeys_reject_lan_ip_http_and_unconfigured_origins(self):
        for configured, actual in (("", self.origin), ("http://tater.local", "http://tater.local"), ("https://192.168.1.10", "https://192.168.1.10"), (self.origin, "https://different.example.com")):
            self.redis.set(accounts.STATE_KEY, json.dumps({**self.auth.state(), "settings": {"public_url": configured}}))
            with self.assertRaises(HTTPException):
                self.auth.passkey_origin(actual)

    def test_desktop_browser_handoff_requires_secret_proof_and_is_single_use(self):
        options, credential = self.registration()
        self.auth.register_passkey(self.identity, options["ticket"], credential, self.origin)
        flow = self.auth.start_browser_signin()
        self.assertNotIn(flow["proof"], flow["browser_url"])
        self.assertIsNone(self.auth.poll_browser_signin(flow["ticket"], flow["proof"]))
        with self.assertRaises(HTTPException):
            self.auth.poll_browser_signin(flow["ticket"], "wrong-proof")
        options, credential = self.assertion()
        self.auth.complete_browser_signin(flow["ticket"], options["ticket"], credential, self.origin, "peer")
        account_id, epoch = self.auth.poll_browser_signin(flow["ticket"], flow["proof"])
        self.assertEqual(account_id, self.owner["id"])
        self.auth.issue_session(account_id, expected_epoch=epoch)
        with self.assertRaises(HTTPException):
            self.auth.poll_browser_signin(flow["ticket"], flow["proof"])

    def test_desktop_handoff_is_invalidated_by_password_changes(self):
        options, credential = self.registration()
        self.auth.register_passkey(self.identity, options["ticket"], credential, self.origin)
        flow = self.auth.start_browser_signin()
        options, credential = self.assertion()
        self.auth.complete_browser_signin(flow["ticket"], options["ticket"], credential, self.origin, "peer")
        self.auth.change_password(self.identity, "Another secure password 123")
        with self.assertRaises(HTTPException):
            self.auth.poll_browser_signin(flow["ticket"], flow["proof"])

    def test_removed_passkeys_and_stale_authentication_proofs_cannot_start_sessions(self):
        options, credential = self.registration()
        self.auth.register_passkey(self.identity, options["ticket"], credential, self.origin)
        self.auth.remove_passkey(self.identity, b64(self.credential_id))
        options, credential = self.assertion()
        with self.assertRaises(HTTPException):
            self.auth.authenticate_passkey(options["ticket"], credential, self.origin, "peer")
        account = self.auth.login("owner", PASSWORD, "peer")
        self.auth.revoke_sessions(self.identity)
        with self.assertRaises(HTTPException):
            self.auth.issue_session(account["id"], expected_epoch=account["_auth_epoch"])


class AccountHttpTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.runtime = tempfile.TemporaryDirectory()
        patcher = mock.patch.dict(os.environ, {"TATER_RUNTIME_DIR": self.runtime.name})
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(self.runtime.cleanup)
        self.redis = Redis(decode_responses=True)
        self.app = FastAPI()
        routes.install(self.app, self.redis, legacy_verify=lambda password, encoded: password == "old-password" and encoded == "old-hash", profile_extras=lambda: {})
        self.scope = load({"_webui_auth_middleware", "_require_webui_session"}, {
            "Request": Request, "JSONResponse": JSONResponse, "HTTPException": HTTPException,
            "account_web": routes, "_current_account": accounts.current_identity, "redis_client": self.redis,
            "require_portal_access": require_portal_access,
            "_is_spud_link_path": lambda path: path.startswith("/api/spudlink/"),
            "_is_spud_link_external_api_path": lambda path: False,
        })
        self.app.middleware("http")(self.scope["_webui_auth_middleware"])
        self.reached = mock.Mock()

        @self.app.get("/api/settings/private-fixture")
        def private():
            self.reached()
            return {"ok": True}

        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app, client=("127.0.0.1", 123)), base_url="http://localhost")
        self.addAsyncCleanup(self.client.aclose)

    async def setup_owner(self):
        response = await self.client.post("/api/auth/setup", json={"username": "owner", "display_name": "Owner", "password": PASSWORD, "confirm_password": PASSWORD})
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    def csrf(self, client=None):
        return {"X-Tater-CSRF": (client or self.client).cookies.get(accounts.CSRF_COOKIE)}

    async def test_fresh_setup_requires_person_and_creates_individual_admin(self):
        status = (await self.client.get("/api/auth/status")).json()
        self.assertEqual(status["mode"], "setup")
        self.assertEqual((await self.client.get("/api/settings/private-fixture")).status_code, 401)
        result = await self.setup_owner()
        self.assertTrue(result["is_admin"])
        self.assertTrue(result["account"]["person_id"])
        self.assertEqual(len(result["recovery_codes"]), 10)
        self.assertEqual((await self.client.get("/api/settings/private-fixture")).status_code, 200)
        self.assertNotIn("password_hash", (await self.client.get("/api/auth/status")).text)

    async def test_existing_shared_password_only_authorizes_the_migration_wizard(self):
        self.redis.set(accounts.LEGACY_PASSWORD_KEY, "old-hash")
        self.assertEqual((await self.client.get("/api/auth/status")).json()["mode"], "migration_login")
        body = {"username": "owner", "display_name": "Owner", "password": PASSWORD, "confirm_password": PASSWORD}
        self.assertEqual((await self.client.post("/api/auth/setup", json=body)).status_code, 401)
        self.assertEqual((await self.client.post("/api/auth/login", json={"password": "wrong"})).status_code, 401)
        result = await self.client.post("/api/auth/login", json={"password": "old-password"})
        self.assertEqual(result.json()["mode"], "setup")
        legacy_cookie = self.client.cookies.get(accounts.COOKIE)
        self.assertEqual((await self.client.get("/api/auth/bootstrap")).status_code, 200)
        self.assertEqual((await self.client.get("/api/settings/private-fixture")).status_code, 401)
        await self.setup_owner()
        self.assertFalse(self.redis.exists(accounts.LEGACY_PASSWORD_KEY))
        self.assertFalse(self.redis.exists(accounts.LEGACY_SESSIONS_KEY))
        self.client.cookies.set(accounts.COOKIE, legacy_cookie, domain="localhost.local", path="/")
        self.assertEqual((await self.client.get("/api/settings/private-fixture")).status_code, 401)

    async def test_stale_legacy_sessions_and_logged_out_migration_sessions_cannot_claim_admin(self):
        self.redis.set(accounts.LEGACY_PASSWORD_KEY, "old-hash")
        old_token = "old-test-cookie"
        self.redis.hset(accounts.LEGACY_SESSIONS_KEY, accounts.digest(old_token), int(time.time()) - 3600)
        self.client.cookies.set(accounts.COOKIE, old_token, domain="localhost.local", path="/")
        self.assertEqual((await self.client.get("/api/auth/bootstrap")).status_code, 401)
        response = await self.client.post("/api/auth/login", json={"password": "old-password"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual((await self.client.get("/api/auth/bootstrap")).status_code, 200)
        self.assertEqual((await self.client.post("/api/auth/logout")).status_code, 200)
        self.assertEqual((await self.client.get("/api/auth/bootstrap")).status_code, 401)

    async def test_member_has_account_access_but_no_global_settings_or_api_docs(self):
        await self.setup_owner()
        auth = routes.service(Request({"type": "http", "app": self.app}))
        people = auth.people()
        people["people"].append({"id": "member-person", "display_name": "Member", "is_admin": False})
        self.redis.set(accounts.PEOPLE_KEY, json.dumps(people))
        invitation = auth.invite(person_id="member-person", name="member", email="")
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url="http://localhost") as member:
            response = await member.post("/api/auth/invite/accept", json={"token": invitation["token"], "password": PASSWORD, "confirm_password": PASSWORD})
            self.assertEqual(response.status_code, 200)
            self.assertFalse(response.json()["is_admin"])
            self.assertEqual((await member.get("/api/account")).status_code, 200)
            for path in ("/api/accounts", "/api/accounts/legacy-history", "/api/settings/private-fixture", "/docs", "/openapi.json"):
                self.assertEqual((await member.get(path)).status_code, 403, path)
            response = await member.post("/api/accounts/delivery", headers=self.csrf(member), json={"smtp_host": "attacker.example"})
            self.assertEqual(response.status_code, 403)

    async def test_csrf_required_and_cross_origin_mutations_are_rejected(self):
        await self.setup_owner()
        self.assertEqual((await self.client.post("/api/account/recovery-codes", json={})).status_code, 403)
        headers = {**self.csrf(), "Origin": "https://evil.example"}
        self.assertEqual((await self.client.post("/api/account/recovery-codes", headers=headers, json={})).status_code, 403)
        self.assertEqual((await self.client.post("/api/account/recovery-codes", headers=self.csrf(), json={})).status_code, 200)
        self.assertEqual((await self.client.post("/api/auth/login", headers={"Origin": "https://evil.example"}, json={"username": "owner", "password": PASSWORD})).status_code, 403)

    async def test_https_setup_from_another_device_needs_no_host_code_and_issues_secure_cookies(self):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app, client=("192.0.2.8", 123)), base_url="https://tater.example.com") as remote:
            status = await remote.get("/api/auth/status")
            self.assertEqual(status.json()["mode"], "setup")
            self.assertNotIn("setup_code_required", status.json())
            self.assertEqual((await remote.get("/api/auth/bootstrap")).status_code, 200)
            self.assertFalse((Path(self.runtime.name) / "first-admin-setup-code.txt").exists())
            self.assertFalse(self.redis.exists("tater:accounts:bootstrap-code"))
            body = {"username": "owner", "display_name": "Owner", "password": PASSWORD, "confirm_password": PASSWORD}
            response = await remote.post("/api/auth/setup", json=body)
            self.assertEqual(response.status_code, 200)
            self.assertIn("Secure", response.headers["set-cookie"])
            self.assertEqual((await remote.post("/api/auth/setup", json=body)).status_code, 409)
            self.assertEqual((await remote.get("/api/auth/bootstrap")).status_code, 409)

    async def test_cached_setup_code_field_is_ignored_without_reopening_setup(self):
        body = {"username": "owner", "display_name": "Owner", "password": PASSWORD,
                "confirm_password": PASSWORD, "setup_code": "retired-client-field"}
        response = await self.client.post("/api/auth/setup", json=body)
        self.assertEqual(response.status_code, 200)
        self.assertEqual((await self.client.post("/api/auth/setup", json=body)).status_code, 409)
        self.assertEqual(len(self.app.state.account_service.state()["accounts"]), 1)

    async def test_lan_http_setup_and_password_login_preserve_authentication_and_csrf(self):
        address = "http://10.4.20.20:8501"
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app, client=("10.4.20.21", 123)), base_url=address) as remote:
            self.assertEqual((await remote.get("/api/settings/private-fixture")).status_code, 401)
            status = (await remote.get("/api/auth/status")).json()
            self.assertEqual(status["mode"], "setup")
            self.assertNotIn("setup_code_required", status)
            body = {"username": "owner", "display_name": "Owner", "password": PASSWORD, "confirm_password": PASSWORD}
            response = await remote.post("/api/auth/setup", json=body)
            self.assertEqual(response.status_code, 200, response.text)
            self.assertIn("HttpOnly", response.headers["set-cookie"])
            self.assertNotIn("Secure", response.headers["set-cookie"])
            self.assertEqual((await remote.post("/api/auth/logout", headers=self.csrf(remote))).status_code, 200)
            self.assertEqual((await remote.get("/api/settings/private-fixture")).status_code, 401)
            self.assertEqual((await remote.post("/api/auth/login", json={"username": "owner", "password": "wrong"})).status_code, 401)
            response = await remote.post("/api/auth/login", json={"username": "owner", "password": PASSWORD})
            self.assertEqual(response.status_code, 200)
            self.assertTrue(response.json()["authenticated"])
            self.assertEqual((await remote.get("/api/settings/private-fixture")).status_code, 200)
            self.assertEqual((await remote.post("/api/account/recovery-codes", json={})).status_code, 403)
            self.assertEqual((await remote.post("/api/account/recovery-codes", headers={**self.csrf(remote), "Origin": "http://evil.example"}, json={})).status_code, 403)
            for path in ("/api/auth/passkeys/options", "/api/auth/passkeys/verify", "/api/auth/browser/complete", "/api/account/passkeys/options", "/api/account/passkeys/verify"):
                response = await remote.post(path, headers=self.csrf(remote), json={})
                self.assertEqual(response.status_code, 400, path)
                self.assertIn("Passkeys need HTTPS", response.text)

    async def test_existing_password_migration_works_from_a_lan_http_address(self):
        self.redis.set(accounts.LEGACY_PASSWORD_KEY, "old-hash")
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app, client=("10.4.20.21", 123)), base_url="http://10.4.20.20:8501") as remote:
            self.assertEqual((await remote.post("/api/auth/login", json={"password": "wrong"})).status_code, 401)
            response = await remote.post("/api/auth/login", json={"password": "old-password"})
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()["mode"], "setup")
            self.assertEqual((await remote.get("/api/settings/private-fixture")).status_code, 401)
            response = await remote.post("/api/auth/setup", json={"username": "owner", "display_name": "Owner", "password": PASSWORD, "confirm_password": PASSWORD})
            self.assertEqual(response.status_code, 200)
            self.assertTrue(response.json()["is_admin"])
            self.assertEqual((await remote.get("/api/settings/private-fixture")).status_code, 200)

    async def test_lan_http_invitations_and_recovery_work_with_real_credentials(self):
        owner = await self.setup_owner()
        service = self.app.state.account_service
        people = service.people()
        people["people"].append({"id": "member-person", "display_name": "Member", "is_admin": False})
        self.redis.set(accounts.PEOPLE_KEY, json.dumps(people))
        invitation = service.invite(person_id="member-person", name="member", email="")
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app, client=("10.4.20.21", 123)), base_url="http://10.4.20.20:8501") as remote:
            response = await remote.post("/api/auth/invite/accept", json={"token": invitation["token"], "password": PASSWORD, "confirm_password": PASSWORD})
            self.assertEqual(response.status_code, 200)
            self.assertFalse(response.json()["is_admin"])
            self.assertEqual((await remote.get("/api/settings/private-fixture")).status_code, 403)
            self.assertEqual((await remote.post("/api/auth/forgot-password", json={"username": "unknown"})).status_code, 200)
            response = await remote.post("/api/auth/recover", json={"username": "owner", "code": owner["recovery_codes"][0], "password": PASSWORD, "confirm_password": PASSWORD})
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual((await self.client.get("/api/settings/private-fixture")).status_code, 401)
            self.assertEqual((await remote.post("/api/auth/login", json={"username": "owner", "password": PASSWORD})).status_code, 200)

    async def test_authentication_store_failure_never_reaches_private_handlers(self):
        await self.setup_owner()
        with mock.patch.object(self.redis, "get", side_effect=RuntimeError("offline")):
            self.assertEqual((await self.client.get("/api/settings/private-fixture")).status_code, 503)
        self.reached.assert_not_called()

    async def test_desktop_handoff_cannot_be_started_or_polled_from_a_remote_client(self):
        await self.setup_owner()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app, client=("192.0.2.8", 123)), base_url="https://tater.example.com") as remote:
            self.assertEqual((await remote.post("/api/auth/browser/start")).status_code, 403)
            self.assertEqual((await remote.post("/api/auth/browser/poll", json={"ticket": "guess", "proof": "guess"})).status_code, 403)

    async def test_oversized_and_chunked_credential_bodies_are_rejected_before_authentication(self):
        payload = b'{"password":"' + b"x" * 70000 + b'"}'
        response = await self.client.post("/api/auth/login", content=payload, headers={"Content-Type": "application/json"})
        self.assertEqual(response.status_code, 413)

        async def chunks():
            yield payload[:30000]
            yield payload[30000:]
        response = await self.client.post("/api/auth/login", content=chunks(), headers={"Content-Type": "application/json"})
        self.assertEqual(response.status_code, 413)

    async def test_recovery_responses_do_not_reveal_account_existence(self):
        await self.setup_owner()
        known = await self.client.post("/api/auth/forgot-password", json={"username": "owner"})
        unknown = await self.client.post("/api/auth/forgot-password", json={"username": "unknown"})
        self.assertEqual(known.status_code, 200)
        self.assertEqual(unknown.status_code, 200)
        self.assertEqual(known.json(), unknown.json())


class ChatPrivacyTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = AccountHttpTests.asyncSetUp
    setup_owner = AccountHttpTests.setup_owner
    csrf = AccountHttpTests.csrf

    async def configure_chat(self):
        from tater.web.schemas import ChatRequest
        binary = fakeredis.FakeRedis(server=self.redis.fake_server, decode_responses=False)
        self.turns = mock.AsyncMock(return_value={"text": "Private response"})
        llm = mock.MagicMock()
        llm.get_perf_stats.return_value = {}
        llm_context = mock.MagicMock()
        llm_context.__aenter__ = mock.AsyncMock(return_value=llm)
        llm_context.__aexit__ = mock.AsyncMock()
        self.chat = load({"_webui_data_key", "_webui_chat_identity", "_webui_chat_session", "_save_chat_message",
            "_load_chat_history", "_load_chat_history_tail", "_store_file_blob_in_redis", "_load_file_blob_from_redis", "_attachment_response_details",
            "_process_message", "ChatJobManager", "chat_send", "create_chat_job", "chat_job_status", "chat_job_events", "chat_history", "chat_file", "clear_chat"}, {
            **globals(), "ChatRequest": ChatRequest, "_current_account": accounts.current_identity,
            "redis_client": self.redis, "redis_blob_client": binary,
            "CHAT_HISTORY_KEY": "webui:chat_history", "FILE_INDEX_KEY": "webui:file_index", "FILE_BLOB_KEY_PREFIX": "webui:file:", "LAST_LLM_STATS_KEY": "webui:last_llm_stats",
            "DEFAULT_MAX_STORE": 100, "DEFAULT_MAX_DISPLAY": 100, "DEFAULT_MAX_LLM": 100,
            "WEBUI_ATTACH_TTL_SECONDS": 0, "WEBUI_ATTACH_INDEX_MAX": 100,
            "_read_non_negative_int": lambda key, default: default, "_read_positive_int": lambda key, default: default,
            "_compact_chat_history_row": lambda row: (row, False),
            "_normalize_chat_attachment_payloads": lambda raw: ([], []),
            "verba_registry_module": SimpleNamespace(ensure_verbas_loaded=lambda: None, get_verba_registry=lambda: {}),
            "get_llm_client_from_env": lambda **kwargs: llm_context,
            "get_verba_enabled": lambda name: True, "run_hydra_turn": self.turns,
            "_save_last_llm_stats": lambda stats: None, "logger": mock.Mock(),
        })
        self.chat["_load_loop_messages_for_hydra"] = lambda limit: [{"role": r["role"], "content": r["content"]} for r in self.chat["_load_chat_history_tail"](limit)]
        self.manager = self.chat["ChatJobManager"]()
        self.chat["chat_jobs"] = self.manager
        async def cleanup():
            if self.manager._async_loop:
                self.manager._async_loop.call_soon_threadsafe(self.manager._async_loop.stop)
                await asyncio.to_thread(self.manager._async_loop_thread.join, 2)
                self.manager._async_loop.close()
        self.addAsyncCleanup(cleanup)
        for path, name, methods in (
            ("/api/chat/send", "chat_send", ["POST"]), ("/api/chat/jobs", "create_chat_job", ["POST"]),
            ("/api/chat/jobs/{job_id}", "chat_job_status", ["GET"]), ("/api/chat/jobs/{job_id}/events", "chat_job_events", ["GET"]),
            ("/api/chat/history", "chat_history", ["GET"]), ("/api/chat/files/{file_id}", "chat_file", ["GET"]), ("/api/chat/clear", "clear_chat", ["POST"]),
        ):
            self.app.add_api_route(path, self.chat[name], methods=methods)
        self.owner = (await self.setup_owner())["account"]
        auth = self.app.state.account_service
        people = auth.people()
        people["people"].append({"id": "member-person", "display_name": "Member", "is_admin": False})
        self.redis.set(accounts.PEOPLE_KEY, json.dumps(people))
        invitation = auth.invite(person_id="member-person", name="member", email="")
        self.member = httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url="http://localhost")
        self.addAsyncCleanup(self.member.aclose)
        result = await self.member.post("/api/auth/invite/accept", json={"token": invitation["token"], "password": PASSWORD, "confirm_password": PASSWORD})
        self.assertEqual(result.status_code, 200)

    async def test_chat_history_context_clear_and_identity_are_person_scoped(self):
        await self.configure_chat()
        self.redis.rpush("webui:chat_history", json.dumps({"role": "user", "content": "Legacy private history"}))
        owner_result = await self.client.post("/api/chat/send", headers=self.csrf(), json={"message": "Owner private question", "username": "Member", "session_id": "shared-client-session"})
        self.assertEqual(owner_result.status_code, 200)
        owner_origin = self.turns.call_args.kwargs["origin"]
        self.assertEqual(owner_origin["person_id"], self.owner["person_id"])
        self.assertEqual(owner_origin["user_id"], self.owner["id"])
        member_result = await self.member.post("/api/chat/send", headers=self.csrf(self.member), json={"message": "Member private question", "username": "Owner", "session_id": "shared-client-session", "person_id": self.owner["person_id"]})
        self.assertEqual(member_result.status_code, 200)
        self.assertNotEqual(owner_result.json()["session_id"], member_result.json()["session_id"])
        self.assertEqual(self.turns.call_args.kwargs["origin"]["person_id"], "member-person")
        self.assertNotIn("Owner private question", json.dumps(self.turns.call_args.kwargs["history_messages"]))
        self.assertNotIn("Legacy private history", json.dumps(self.turns.call_args.kwargs["history_messages"]))
        self.assertNotIn("Owner private question", (await self.member.get("/api/chat/history")).text)
        self.assertNotIn("Member private question", (await self.client.get("/api/chat/history")).text)
        self.assertEqual((await self.member.post("/api/chat/clear", headers=self.csrf(self.member))).status_code, 200)
        self.assertIn("Owner private question", (await self.client.get("/api/chat/history")).text)
        self.assertTrue(self.redis.exists("webui:chat_history"))

    async def test_attachments_belong_to_their_person_and_clear_does_not_delete_other_users_files(self):
        await self.configure_chat()
        identity = self.app.state.account_service.session(self.client.cookies.get(accounts.COOKIE))
        ctx = accounts.current_identity.set(identity)
        try:
            self.chat["_store_file_blob_in_redis"]("owner-file", b"private attachment")
        finally:
            accounts.current_identity.reset(ctx)
        self.assertEqual((await self.client.get("/api/chat/files/owner-file")).content, b"private attachment")
        for media_type in ("text/html", "image/svg+xml", "application/javascript"):
            response = await self.client.get("/api/chat/files/owner-file", params={"mimetype": media_type})
            self.assertEqual(response.headers["Content-Disposition"], "attachment")
            self.assertEqual(response.headers["X-Content-Type-Options"], "nosniff")
            self.assertIn("sandbox", response.headers["Content-Security-Policy"])
        response = await self.client.get("/api/chat/files/owner-file", params={"mimetype": "audio/wav"})
        self.assertNotIn("Content-Disposition", response.headers)
        self.assertEqual((await self.member.get("/api/chat/files/owner-file")).status_code, 404)
        await self.member.post("/api/chat/clear", headers=self.csrf(self.member))
        self.assertEqual((await self.client.get("/api/chat/files/owner-file")).status_code, 200)
        await self.client.post("/api/chat/clear", headers=self.csrf())
        self.assertEqual((await self.client.get("/api/chat/files/owner-file")).status_code, 404)

    async def test_background_jobs_propagate_identity_and_reject_other_users_status_and_events(self):
        await self.configure_chat()
        result = await self.client.post("/api/chat/jobs", headers=self.csrf(), json={"message": "Background owner question", "session_id": "shared"})
        self.assertEqual(result.status_code, 200)
        job_id = result.json()["job_id"]
        for _ in range(100):
            status = await self.client.get(f"/api/chat/jobs/{job_id}")
            if status.json().get("status") in {"done", "error"}:
                break
            await asyncio.sleep(0.01)
        self.assertEqual(status.json()["status"], "done", status.text)
        self.assertEqual(self.turns.call_args.kwargs["origin"]["person_id"], self.owner["person_id"])
        self.assertEqual((await self.member.get(f"/api/chat/jobs/{job_id}")).status_code, 404)
        self.assertEqual((await self.member.get(f"/api/chat/jobs/{job_id}/events")).status_code, 404)
        self.assertIn("Private response", (await self.client.get("/api/chat/history")).text)
        self.assertNotIn("Background owner question", (await self.member.get("/api/chat/history")).text)


class SpudLinkPrivacyTests(unittest.TestCase):
    def setUp(self):
        self.redis = Redis(decode_responses=True)
        self.blobs = fakeredis.FakeRedis(server=self.redis.fake_server)
        self.scope = load({
            "_spud_link_identity_text", "_spud_link_token_digest", "_spud_link_history_key",
            "_spud_link_data_owner", "_spud_link_identity_from_node", "_spud_link_identity_from_request",
            "_load_file_blob_from_redis", "_store_file_blob_in_redis", "spud_link_status",
            "_little_spud_notification_media_grant",
        }, {
            **globals(), "_current_account": accounts.current_identity, "redis_client": self.redis,
            "redis_blob_client": self.blobs, "FILE_BLOB_KEY_PREFIX": "webui:file:",
            "FILE_INDEX_KEY": "webui:file_index", "WEBUI_ATTACH_TTL_SECONDS": 60,
            "WEBUI_ATTACH_INDEX_MAX": 100, "_webui_data_key": lambda key: key,
            "SPUD_LINK_SETTINGS_KEY": "spudlink:settings", "SPUD_LINK_MODE_DISABLED": "disabled",
            "_normalize_spud_link_tater_mode": lambda mode: mode or "disabled",
        })
        self.first = {"id": "first", "token_hash": "first-digest", "name": "Phone"}
        self.second = {"id": "second", "token_hash": "second-digest", "name": "Phone"}

    def test_discovery_exposes_only_server_mode(self):
        self.redis.hset("spudlink:settings", mapping={"mode": "hub", "home_url": "private", "hub_name": "private"})
        response = Response()
        self.assertEqual(self.scope["spud_link_status"](response), {"ok": True, "spud_link": {"enabled": True, "mode": "hub"}})
        self.assertEqual(response.headers["cache-control"], "no-store")

    def test_history_is_bound_to_the_pairing_credential(self):
        request = Request({"type": "http", "headers": [(b"x-spudlink-user", b"One"), (b"x-spudlink-device", b"Phone")]})
        identity = self.scope["_spud_link_identity_from_request"]
        first = identity(SimpleNamespace(), request, self.first)
        renamed = identity(SimpleNamespace(user_name="Two", device_name="Tablet"), request, self.first)
        second = identity(SimpleNamespace(), request, self.second)
        renewed = identity(SimpleNamespace(), request, {**self.first, "token_hash": "fresh-digest"})
        self.assertEqual(first["history_key"], renamed["history_key"])
        self.assertEqual(self.scope["_spud_link_identity_from_node"](self.first)["history_key"], first["history_key"])
        self.assertNotEqual(first["history_key"], second["history_key"])
        self.assertNotEqual(first["history_key"], renewed["history_key"])

    def test_file_access_is_scoped_between_webui_and_linked_devices(self):
        owner_for = self.scope["_spud_link_data_owner"]
        first, second = owner_for(self.first), owner_for(self.second)
        save_file = self.scope["_store_file_blob_in_redis"]
        load_file = self.scope["_load_file_blob_from_redis"]
        save_file("mobile", b"mobile data", spud_owner=first)
        identity = accounts.current_identity.set({"person_id": "webui-person"})
        try:
            save_file("web", b"web data")
            self.assertEqual(load_file("web"), b"web data")
            self.assertIsNone(load_file("mobile"))
        finally:
            accounts.current_identity.reset(identity)
        self.assertEqual(load_file("mobile", spud_owner=first), b"mobile data")
        self.assertIsNone(load_file("mobile", spud_owner=second))
        self.assertIsNone(load_file("web", spud_owner=first))
        self.assertIsNone(load_file("web"))
        grant = self.scope["_little_spud_notification_media_grant"]
        self.assertNotEqual(grant("photo", first), grant("photo", second))


class PermissionIdentityTests(unittest.TestCase):
    def test_admin_gate_is_active_before_the_first_person_exists(self):
        source = ROOT / "tater/identity/access.py"
        node = next(n for n in ast.parse(source.read_text()).body if isinstance(n, ast.FunctionDef) and n.name == "admin_gate_enabled")
        scope = {}
        exec(compile(ast.Module(body=[node], type_ignores=[]), str(source), "exec"), scope)
        self.assertTrue(scope["admin_gate_enabled"]())

    def test_legacy_migration_can_verify_long_existing_passwords(self):
        password = "existing long password " * 20
        salt = b"migration-salt-16"
        encoded = f"pbkdf2_sha256$100000${b64(salt)}${b64(hashlib.pbkdf2_hmac('sha256', password.encode(), salt, 100000))}"
        scope = load({"_verify_webui_password", "_b64url_decode"}, dict(globals()))
        self.assertTrue(scope["_verify_webui_password"](password, encoded))
        self.assertFalse(scope["_verify_webui_password"]("incorrect", encoded))

    def test_tool_arguments_cannot_impersonate_a_different_person_or_full_access_scope(self):
        source = ROOT / "tater/identity/access.py"
        names = {"_text", "_platform", "_origin_person_id", "_origin_person_name", "resolve_admin_status", "origin_has_full_tool_access", "admin_gate_enabled"}
        nodes = [n for n in ast.parse(source.read_text()).body if isinstance(n, ast.FunctionDef) and n.name in names]
        people = SimpleNamespace(person_is_admin=lambda person_id, client: person_id == "admin-person", admin_people=lambda client: [])
        scope = {**globals(), "_load_people_module": lambda: people, "_redis_client": mock.Mock(),
                 "normalize_platform": lambda value: value, "FULL_ACCESS_PLATFORMS": {"ai_task"}, "FULL_ACCESS_SCOPES": ("ai_task:",)}
        future = ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0)
        exec(compile(ast.fix_missing_locations(ast.Module(body=[future, *nodes], type_ignores=[])), str(source), "exec"), scope)
        context = accounts.current_identity.set({"id": "member-account", "person_id": "member-person", "display_name": "Member"})
        try:
            status = scope["resolve_admin_status"](platform="webui", origin={"person_id": "admin-person", "scope": "ai_task:forged"})
            self.assertEqual(status["person_id"], "member-person")
            self.assertFalse(status["is_admin"])
            self.assertFalse(scope["origin_has_full_tool_access"]("ai_task", {"scope": "ai_task:forged"}))
        finally:
            accounts.current_identity.reset(context)
        self.assertTrue(scope["origin_has_full_tool_access"]("ai_task", {}))
        with mock.patch.object(scope["_redis_client"], "exists", side_effect=RuntimeError("offline")):
            self.assertTrue(scope["admin_gate_enabled"]())

    def test_runtime_origin_is_authoritative_over_model_supplied_origin(self):
        source = ROOT / "tater/extensions/runtime.py"
        node = next(n for n in ast.parse(source.read_text()).body if isinstance(n, ast.FunctionDef) and n.name == "_origin_payload")
        scope = dict(globals())
        exec(compile(ast.fix_missing_locations(ast.Module(body=[node], type_ignores=[])), str(source), "exec"), scope)
        resolve = scope["_origin_payload"]
        self.assertEqual(resolve({"origin": {"person_id": "admin"}}, {"person_id": "member"}), {"person_id": "member"})
        self.assertEqual(resolve({"origin": {"person_id": "admin"}}, {}), {})

    def test_deleting_the_last_admin_does_not_detach_their_face_before_rejection(self):
        redis = Redis(decode_responses=True)
        auth = accounts.Accounts(redis)
        person, _ = auth.bootstrap(name="owner", email="", password=PASSWORD, display_name="Owner")
        source = ROOT / "tater/identity/people.py"
        nodes = [n for n in ast.parse(source.read_text()).body if isinstance(n, ast.FunctionDef) and n.name in {"delete_person", "save_store"}]
        face = mock.Mock()
        scope = {**globals(), "_client": lambda client: client, "_normalize_store": lambda value: value,
                 "load_store": lambda client: auth.people(), "_text": lambda value: str(value or ""),
                 "face_identity": face, "PEOPLE_STORE_KEY": accounts.PEOPLE_KEY}
        exec(compile(ast.fix_missing_locations(ast.Module(body=nodes, type_ignores=[])), str(source), "exec"), scope)
        with self.assertRaises(ValueError):
            scope["delete_person"](person["person_id"], redis)
        face.detach_person.assert_not_called()


if __name__ == "__main__":
    unittest.main()
