"""Local accounts linked to People; credentials stay in encrypted Redis.

Mutations share a Redis lock, and account/People changes commit in one Redis
transaction. Browser sessions and one-time challenges have independent TTLs.
Nothing in this module starts models, sends mail, or changes data on import.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
import base64
import hashlib
import hmac
import ipaddress
import json
import logging
import re
import secrets
import smtplib
import ssl
import threading
import time
from email.message import EmailMessage
from urllib.parse import urlsplit, urlunsplit

from fastapi import HTTPException

STATE_KEY = "tater:accounts:v1"
PEOPLE_KEY = "tater:people:v1"
LOCK_KEY = "tater:accounts:mutation-lock"
SESSION_PREFIX = "tater:accounts:session:"
TOKEN_PREFIX = "tater:accounts:token:"
LEGACY_PASSWORD_KEY = "tater:webui_auth:password_hash"
LEGACY_SESSIONS_KEY = "tater:webui_auth:sessions"
COOKIE = "tater_webui_session"
CSRF_COOKIE = "tater_webui_csrf"
SESSION_SECONDS = 7 * 24 * 3600
IDLE_SECONDS = 24 * 3600
PASSWORD_MIN = 15
PASSWORD_MAX = 128
current_identity: ContextVar[dict | None] = ContextVar("tater_account_identity", default=None)
logger = logging.getLogger(__name__)
_hasher = None
_dummy_hash = None
_hash_slots = threading.BoundedSemaphore(2)


@contextmanager
def _hash_capacity():
    # Argon2 deliberately uses memory. Limit concurrent attempts so a login
    # burst cannot consume the memory needed by satellite and voice services.
    if not _hash_slots.acquire(blocking=False):
        raise HTTPException(429, "Sign-in is busy. Please try again shortly.")
    try:
        yield
    finally:
        _hash_slots.release()


def digest(value: str) -> str:
    return hashlib.sha256(str(value).encode()).hexdigest()


def _password_hasher():
    global _hasher
    if _hasher is None:
        from pwdlib import PasswordHash
        _hasher = PasswordHash.recommended()
    return _hasher


def password_hash(password: str) -> str:
    if not PASSWORD_MIN <= len(password) <= PASSWORD_MAX:
        raise HTTPException(400, f"Choose a password between {PASSWORD_MIN} and {PASSWORD_MAX} characters.")
    with _hash_capacity():
        return _password_hasher().hash(password)


def password_matches(password: str, encoded: str) -> bool:
    global _dummy_hash
    with _hash_capacity():
        if _dummy_hash is None:
            _dummy_hash = _password_hasher().hash(secrets.token_urlsafe(32))
        try:
            return bool(_password_hasher().verify(password[:PASSWORD_MAX + 1], encoded or _dummy_hash)) and bool(encoded)
        except Exception:
            return False


def username(value: str) -> str:
    value = str(value or "").strip().lower()
    if not re.fullmatch(r"[a-z0-9][a-z0-9_.-]{2,63}", value):
        raise HTTPException(400, "Username must be 3–64 letters, numbers, dots, underscores, or hyphens.")
    return value


def email_address(value: str) -> str:
    if not str(value or "").strip():
        return ""
    from email_validator import validate_email, EmailNotValidError
    try:
        return validate_email(str(value).strip(), check_deliverability=False).normalized
    except EmailNotValidError as exc:
        raise HTTPException(400, "Enter a valid email address.") from exc


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _unb64(value: str) -> bytes:
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def _read(client, key, default=None):
    raw = client.get(key)
    if raw is None:
        return default
    try:
        result = json.loads(raw)
    except (ValueError, TypeError) as exc:
        raise HTTPException(503, "Account storage is unavailable.") from exc
    if not isinstance(result, dict):
        raise HTTPException(503, "Account storage is unavailable.")
    return result


def _admin_count(state: dict, people: dict) -> int:
    admins = {p["id"] for p in people.get("people", []) if p.get("is_admin")}
    return sum(1 for a in state.get("accounts", []) if a.get("active") and a.get("person_id") in admins)


@contextmanager
def guard_people_store(client, people: dict):
    """Keep People edits from deleting a login identity or the last admin."""
    with client.lock(LOCK_KEY, timeout=30, blocking_timeout=5):
        state = _read(client, STATE_KEY, {})
        if state.get("initialized"):
            ids = {p["id"] for p in people.get("people", [])}
            if any(a.get("active") and a.get("person_id") not in ids for a in state.get("accounts", [])):
                raise ValueError("Disable this person's login account before deleting the Person.")
            if not _admin_count(state, people):
                raise ValueError("Keep at least one active administrator with a login account.")
        yield


class Accounts:
    def __init__(self, client, *, clock=time.time):
        self.client = client
        self.now = clock

    def state(self) -> dict:
        state = _read(self.client, STATE_KEY, {"initialized": False, "accounts": [], "settings": {}})
        if not isinstance(state.get("accounts"), list) or not isinstance(state.get("settings"), dict):
            raise HTTPException(503, "Account storage is unavailable.")
        if bool(state.get("accounts")) != bool(state.get("initialized")):
            raise HTTPException(503, "Account storage is unavailable.")
        return state

    def people(self) -> dict:
        people = _read(self.client, PEOPLE_KEY, {"version": 1, "settings": {}, "people": []})
        if not isinstance(people.get("people"), list):
            raise HTTPException(503, "People storage is unavailable.")
        for person in people["people"]:
            if not isinstance(person, dict) or not person.get("id"):
                raise HTTPException(503, "People storage is unavailable.")
            person["display_name"] = str(person.get("display_name") or person.get("name") or "Person")
            person["is_admin"] = str(person.get("is_admin", False)).lower() in {"true", "1", "yes", "on"}
        return people

    @contextmanager
    def locked(self):
        with self.client.lock(LOCK_KEY, timeout=30, blocking_timeout=5):
            yield self.state()

    def save(self, state, people=None):
        pipeline = self.client.pipeline(transaction=True)
        pipeline.set(STATE_KEY, json.dumps(state))
        if people is not None:
            pipeline.set(PEOPLE_KEY, json.dumps(people))
        pipeline.execute()

    def rate_limit(self, action, subject, *, limit=8, seconds=900):
        key = f"tater:accounts:rate:{action}:{digest(str(subject))}"
        count = self.client.incr(key)
        if count == 1 or self.client.ttl(key) < 0:
            self.client.expire(key, seconds)
        if count > limit:
            raise HTTPException(429, "Too many attempts. Please try again later.")

    def public_account(self, account, people=None):
        person = next((p for p in (people or self.people())["people"] if p["id"] == account["person_id"]), None)
        if person is None:
            if account.get("active"):
                raise HTTPException(403, "The Person linked to this account is unavailable.")
            person = {"id": account["person_id"], "display_name": "Removed Person", "is_admin": False}
        return {
            "id": account["id"], "person_id": person["id"], "username": account["username"],
            "display_name": person["display_name"], "is_admin": bool(person.get("is_admin")),
            "email": account.get("email", ""), "email_verified": bool(account.get("email_verified")),
            "active": bool(account.get("active")),
            "invitation_pending": not bool(account.get("password_hash")),
        }

    def _unique(self, state, name, email, person_id, *, excluding=""):
        for account in state["accounts"]:
            if account["id"] == excluding:
                continue
            if account["username"] == name or (email and account.get("email", "").casefold() == email.casefold()) or account["person_id"] == person_id:
                raise HTTPException(409, "That username, email, or Person already has an account.")

    def _new_account(self, state, *, name, email, person_id, encoded, active=True):
        self._unique(state, name, email, person_id)
        account = {
            "id": secrets.token_hex(16), "person_id": person_id, "username": name,
            "email": email, "email_verified": False, "password_hash": encoded,
            "active": active, "epoch": 1, "created_at": self.now(),
            "user_handle": _b64(secrets.token_bytes(32)), "passkeys": [], "recovery_codes": [],
        }
        state["accounts"].append(account)
        return account

    def bootstrap(self, *, name, email, password, person_id="", display_name=""):
        name, email, encoded = username(name), email_address(email), password_hash(password)
        with self.locked() as state:
            if state["initialized"]:
                raise HTTPException(409, "The first administrator has already been configured.")
            people = self.people()
            if person_id:
                person = next((p for p in people["people"] if p["id"] == person_id), None)
                if person is None:
                    raise HTTPException(400, "Choose an existing Person or create a new Person.")
            else:
                display_name = str(display_name or "").strip()[:160]
                if not display_name:
                    raise HTTPException(400, "Enter the first administrator's name.")
                if any(p["display_name"].casefold() == display_name.casefold() for p in people["people"]):
                    raise HTTPException(409, "That Person already exists. Select them instead.")
                person = {"id": "person_" + secrets.token_hex(12), "display_name": display_name,
                          "is_admin": True, "instructions": "", "aliases": [],
                          "created_ts": self.now(), "updated_ts": self.now()}
                people["people"].append(person)
            person["is_admin"] = True
            person["updated_ts"] = self.now()
            account = self._new_account(state, name=name, email=email, person_id=person["id"], encoded=encoded)
            codes = self._recovery_codes(account)
            state["initialized"] = True
            self.save(state, people)
            self.client.delete(LEGACY_PASSWORD_KEY, LEGACY_SESSIONS_KEY, "tater:accounts:bootstrap-code")
            return {**self.public_account(account, people), "_auth_epoch": account["epoch"]}, codes

    def login(self, identifier, password, peer):
        identifier = str(identifier or "").strip().casefold()[:254]
        self.rate_limit("login-person", identifier)
        self.rate_limit("login-peer", peer, limit=60)
        state = self.state()
        account = next((a for a in state["accounts"] if identifier and identifier in {a["username"], a.get("email", "").casefold()}), None)
        valid = password_matches(password, account.get("password_hash", "") if account else "")
        if not valid or not account or not account["active"]:
            raise HTTPException(401, "Invalid username/email or password.")
        return {**self.public_account(account), "_auth_epoch": account["epoch"]}

    def issue_session(self, account_id, *, expected_epoch=None):
        state = self.state()
        account = next((a for a in state["accounts"] if a["id"] == account_id and a["active"]), None)
        if not account:
            raise HTTPException(401, "This account is unavailable.")
        if expected_epoch is not None and account["epoch"] != expected_epoch:
            raise HTTPException(401, "Account security changed. Please sign in again.")
        token, csrf = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
        session = {"id": digest(token), "account_id": account_id, "epoch": account["epoch"], "created_at": self.now(),
                   "last_seen": self.now(), "expires_at": self.now() + SESSION_SECONDS,
                   "recent_auth_at": self.now(), "csrf_hash": digest(csrf)}
        self.client.set(SESSION_PREFIX + digest(token), json.dumps(session), ex=SESSION_SECONDS)
        return token, csrf

    def session(self, token):
        if not token or len(token) > 256:
            return None
        session = _read(self.client, SESSION_PREFIX + digest(token))
        if not session:
            return None
        now = self.now()
        if now >= session.get("expires_at", 0) or now - session.get("last_seen", 0) >= IDLE_SECONDS:
            self.client.delete(SESSION_PREFIX + digest(token))
            return None
        account = next((a for a in self.state()["accounts"] if a["id"] == session.get("account_id") and a["active"]), None)
        if not account or session.get("epoch") != account["epoch"]:
            return None
        public = self.public_account(account)
        if now - session["last_seen"] >= 60:
            session["last_seen"] = now
            self.client.set(SESSION_PREFIX + digest(token), json.dumps(session), ex=max(1, int(session["expires_at"] - now)))
        return {**public, "session": session}

    def logout(self, token):
        if token:
            self.client.delete(SESSION_PREFIX + digest(token))
            self.client.hdel(LEGACY_SESSIONS_KEY, digest(token))

    def recent_auth(self, identity, password=""):
        account = self._identity_account(self.state(), identity)
        if password:
            self.rate_limit("reauth", identity["id"])
            if not password_matches(password, account["password_hash"]):
                raise HTTPException(401, "Current password is incorrect.")
        elif self.now() - identity["session"].get("recent_auth_at", 0) > 300:
            raise HTTPException(403, "Sign in again or enter your current password before changing account security.")
        return account

    def _identity_account(self, state, identity):
        account = next((a for a in state["accounts"] if a["id"] == identity["id"] and a["active"]), None)
        if not account or account["epoch"] != identity["session"]["epoch"]:
            raise HTTPException(401, "Account security changed. Please sign in again.")
        return account

    def _admin_actor(self, state, identity):
        if identity is not None:
            account = self._identity_account(state, identity)
            if not self.public_account(account)["is_admin"]:
                raise HTTPException(403, "Administrator access required.")

    def change_password(self, identity, password, *, current_password=""):
        self.recent_auth(identity, current_password)
        encoded = password_hash(password)
        with self.locked() as state:
            account = self._identity_account(state, identity)
            account["password_hash"] = encoded
            account["epoch"] += 1
            self.save(state)

    def _recovery_codes(self, account):
        raw_codes = [secrets.token_hex(16) for _ in range(10)]
        codes = ["-".join(raw[i:i+4] for i in range(0, 32, 4)) for raw in raw_codes]
        account["recovery_codes"] = [digest(c) for c in codes]
        return codes

    def regenerate_recovery_codes(self, identity, *, current_password=""):
        self.recent_auth(identity, current_password)
        with self.locked() as state:
            account = self._identity_account(state, identity)
            codes = self._recovery_codes(account)
            self.save(state)
            return codes

    def revoke_sessions(self, identity, *, current_password=""):
        self.recent_auth(identity, current_password)
        with self.locked() as state:
            account = self._identity_account(state, identity)
            account["epoch"] += 1
            self.save(state)

    def _token(self, account, purpose, *, seconds=1800, **extra):
        token = secrets.token_urlsafe(32)
        self.client.set(TOKEN_PREFIX + digest(token), json.dumps({"account_id": account["id"],
            "epoch": account["epoch"], "purpose": purpose, **extra}), ex=seconds)
        return token

    def _take_token(self, token, purpose):
        if not token or len(token) > 256:
            raise HTTPException(400, "This link or challenge is invalid or expired.")
        key = TOKEN_PREFIX + digest(token)
        data = _read(self.client, key)
        if not data or data.get("purpose") != purpose:
            raise HTTPException(400, "This link or challenge is invalid or expired.")
        self.client.delete(key)
        return data

    def _token_account(self, state, data):
        account = next((a for a in state["accounts"] if a["id"] == data.get("account_id") and a["active"]), None)
        if not account or account["epoch"] != data.get("epoch"):
            raise HTTPException(400, "This link or challenge is invalid or expired.")
        return account

    def recover(self, *, token="", identifier="", code="", password, peer):
        self.rate_limit("recover", peer, limit=10)
        encoded = password_hash(password)
        with self.locked() as state:
            if token:
                data = self._take_token(token, "reset")
                account = self._token_account(state, data)
                if not account.get("email_verified") or account.get("email") != data.get("email"):
                    raise HTTPException(400, "This recovery link is no longer valid.")
            else:
                identifier = str(identifier).strip().casefold()
                account = next((a for a in state["accounts"] if identifier and identifier in {a["username"], a.get("email", "").casefold()} and a["active"]), None)
                supplied = digest(str(code).strip().lower())
                if not account or not any(hmac.compare_digest(supplied, stored) for stored in account["recovery_codes"]):
                    raise HTTPException(400, "Invalid username or recovery code.")
            account["password_hash"] = encoded
            account["epoch"] += 1
            account["passkeys"] = []
            account["recovery_codes"] = []
            self.save(state)

    def update_email(self, identity, email, *, current_password=""):
        self.recent_auth(identity, current_password)
        email = email_address(email)
        with self.locked() as state:
            account = self._identity_account(state, identity)
            self._unique(state, account["username"], email, account["person_id"], excluding=account["id"])
            if account.get("email") != email:
                account["email"] = email
                account["email_verified"] = False
            self.save(state)

    def verify_email(self, token):
        with self.locked() as state:
            data = self._take_token(token, "verify-email")
            account = self._token_account(state, data)
            if account["email"] != data.get("email"):
                raise HTTPException(400, "This email verification link is no longer valid.")
            account["email_verified"] = True
            self.save(state)

    def settings(self, *, private=False):
        settings = self.state()["settings"]
        if private:
            return settings
        return {**{k: settings.get(k, "") for k in ("public_url", "smtp_host", "smtp_port", "smtp_username", "smtp_security", "from_email")},
                "smtp_password_set": bool(settings.get("smtp_password")), "mail_configured": self.mail_configured(settings)}

    @staticmethod
    def mail_configured(settings):
        return bool(settings.get("smtp_host") and settings.get("from_email") and settings.get("public_url"))

    def save_settings(self, values, *, actor=None):
        with self.locked() as state:
            self._admin_actor(state, actor)
            settings = state["settings"]
            for key in ("public_url", "smtp_host", "smtp_username", "smtp_security", "from_email"):
                if key in values:
                    settings[key] = str(values[key] or "").strip()
            url = urlsplit(settings.get("public_url", ""))
            if settings.get("public_url") and url.scheme not in {"http", "https"}:
                raise HTTPException(400, "Use an HTTP address for your local network, or an HTTPS address for secure access.")
            if settings.get("public_url") and (not url.hostname or url.username or url.password or url.query or url.fragment):
                raise HTTPException(400, "Enter a public URL without credentials, query, or fragment.")
            if url.hostname:
                try:
                    host = url.hostname.encode("idna").decode().lower()
                    port = url.port
                    if any(character.isspace() or character in "\\%" for character in host):
                        raise ValueError("Invalid hostname")
                    if port is not None and not 1 <= port <= 65535:
                        raise ValueError("Invalid port")
                    netloc = f"[{host}]" if ":" in host else host
                    if port and (url.scheme, port) not in {("https", 443), ("http", 80)}:
                        netloc += f":{port}"
                    settings["public_url"] = urlunsplit((url.scheme, netloc, url.path.rstrip("/"), "", ""))
                except (ValueError, UnicodeError) as exc:
                    raise HTTPException(400, "Enter a valid public hostname and port.") from exc
            else:
                settings["public_url"] = ""
            if settings.get("from_email"):
                settings["from_email"] = email_address(settings["from_email"])
            settings["smtp_security"] = settings.get("smtp_security") or "starttls"
            if settings["smtp_security"] not in {"starttls", "ssl"}:
                raise HTTPException(400, "SMTP must use STARTTLS or SSL.")
            settings["smtp_port"] = int(values.get("smtp_port") or settings.get("smtp_port") or 587)
            if not 1 <= settings["smtp_port"] <= 65535:
                raise HTTPException(400, "SMTP port must be between 1 and 65535.")
            if values.get("smtp_password"):
                settings["smtp_password"] = str(values["smtp_password"])
            if values.get("clear_smtp_password"):
                settings.pop("smtp_password", None)
            self.save(state)

    def mail_token(self, account_id, purpose):
        with self.locked() as state:
            account = next((a for a in state["accounts"] if a["id"] == account_id and a["active"]), None)
            if not account or not account.get("email") or not self.mail_configured(state["settings"]):
                return None
            if purpose == "reset" and not account.get("email_verified"):
                return None
            token = self._token(account, purpose, email=account["email"])
            return {"email": account["email"], "token": token, "purpose": purpose}

    def send_password_recovery(self, identifier):
        # Do lookup and token creation after the generic HTTP response, so
        # account existence cannot change the response's lookup/mail timing.
        try:
            account = next((a for a in self.state()["accounts"] if identifier and identifier in {a["username"], a.get("email", "").casefold()}), None)
            if account:
                self.send_mail(self.mail_token(account["id"], "reset"))
        except Exception:
            logger.error("Account recovery email could not be queued; check account storage and mail settings.")

    def send_mail(self, delivery):
        if not delivery:
            return
        settings = self.settings(private=True)
        action = {"reset": "reset", "verify-email": "verify", "invite": "invite"}[delivery["purpose"]]
        link = f"{settings['public_url']}/?tater_action={action}#token={delivery['token']}"
        message = EmailMessage()
        message["From"], message["To"] = settings["from_email"], delivery["email"]
        message["Subject"] = {"reset": "Recover your Tater account", "verify-email": "Verify your Tater email", "invite": "Your Tater account invitation"}[delivery["purpose"]]
        message.set_content(f"Open this link to continue:\n\n{link}\n\nThis link expires and can only be used once. If you did not request it, ignore this email.")
        try:
            smtp_type = smtplib.SMTP_SSL if settings["smtp_security"] == "ssl" else smtplib.SMTP
            kwargs = {"timeout": 10}
            if smtp_type is smtplib.SMTP_SSL:
                kwargs["context"] = ssl.create_default_context()
            with smtp_type(settings["smtp_host"], settings["smtp_port"], **kwargs) as smtp:
                if settings["smtp_security"] == "starttls":
                    smtp.starttls(context=ssl.create_default_context())
                if settings.get("smtp_username"):
                    smtp.login(settings["smtp_username"], settings.get("smtp_password", ""))
                smtp.send_message(message)
        except Exception:
            # Do not log credentials, token URLs, message bodies, or addresses.
            logger.error("Account email delivery failed; check the configured mail service.")

    def invite(self, *, person_id, name, email, actor=None):
        name, email = username(name), email_address(email)
        with self.locked() as state:
            self._admin_actor(state, actor)
            if not any(p["id"] == person_id for p in self.people()["people"]):
                raise HTTPException(400, "Choose the Person for this account.")
            account = self._new_account(state, name=name, email=email, person_id=person_id, encoded="", active=False)
            token = self._token(account, "invite", seconds=24 * 3600, email=email)
            self.save(state)
            return {"email": email, "token": token, "purpose": "invite"}

    def accept_invite(self, token, password, *, with_epoch=False):
        encoded = password_hash(password)
        with self.locked() as state:
            data = self._take_token(token, "invite")
            account = next((a for a in state["accounts"] if a["id"] == data["account_id"] and a["epoch"] == data["epoch"] and not a["active"]), None)
            if not account or account.get("password_hash"):
                raise HTTPException(400, "This invitation is no longer valid.")
            account["active"], account["email_verified"], account["password_hash"] = True, False, encoded
            codes = self._recovery_codes(account)
            self.save(state)
            return (account["id"], codes, account["epoch"]) if with_epoch else (account["id"], codes)

    def resend_invite(self, account_id, *, actor=None):
        with self.locked() as state:
            self._admin_actor(state, actor)
            account = next((a for a in state["accounts"] if a["id"] == account_id), None)
            if not account or account.get("password_hash") or account.get("active"):
                raise HTTPException(400, "Only pending account invitations can be replaced.")
            if not any(p["id"] == account["person_id"] for p in self.people()["people"]):
                raise HTTPException(400, "This invitation's Person no longer exists.")
            account["epoch"] += 1
            token = self._token(account, "invite", seconds=24 * 3600, email=account["email"])
            self.save(state)
            return {"email": account["email"], "token": token, "purpose": "invite"}

    def passkey_origin(self, request_origin):
        configured = self.settings(private=True).get("public_url", "")
        url = urlsplit(configured)
        origin = f"{url.scheme}://{url.netloc}"
        if not url.hostname or url.username or url.password or origin != str(request_origin or "").rstrip("/"):
            raise HTTPException(400, "Open Tater at its configured public URL to use passkeys.")
        if url.scheme != "https" and not (url.scheme == "http" and url.hostname == "localhost"):
            raise HTTPException(400, "Passkeys need HTTPS, or localhost in a compatible browser.")
        try:
            ipaddress.ip_address(url.hostname)
        except ValueError:
            pass
        else:
            raise HTTPException(400, "Passkeys need a hostname rather than an IP address.")
        return url.hostname, origin

    def registration_options(self, identity, request_origin, *, current_password=""):
        from webauthn import generate_registration_options, options_to_json
        from webauthn.helpers.structs import AuthenticatorSelectionCriteria, ResidentKeyRequirement, UserVerificationRequirement, PublicKeyCredentialDescriptor
        self.recent_auth(identity, current_password)
        rp_id, origin = self.passkey_origin(request_origin)
        with self.locked() as state:
            account = self._identity_account(state, identity)
            if len(account["passkeys"]) >= 20:
                raise HTTPException(400, "This account already has 20 passkeys.")
            options = generate_registration_options(
                rp_id=rp_id, rp_name="Tater", user_id=_unb64(account["user_handle"]),
                user_name=account["username"], user_display_name=identity["display_name"],
                authenticator_selection=AuthenticatorSelectionCriteria(
                    resident_key=ResidentKeyRequirement.REQUIRED,
                    user_verification=UserVerificationRequirement.REQUIRED),
                exclude_credentials=[PublicKeyCredentialDescriptor(id=_unb64(p["id"])) for p in account["passkeys"]],
            )
            ticket = self._token(account, "register-passkey", seconds=300,
                challenge=_b64(options.challenge), rp_id=rp_id, origin=origin,
                session_id=identity["session"]["id"])
            return {"ticket": ticket, "options": json.loads(options_to_json(options))}

    def register_passkey(self, identity, ticket, credential, request_origin, *, label="Passkey"):
        from webauthn import verify_registration_response
        with self.locked() as state:
            data = self._take_token(ticket, "register-passkey")
            account = self._token_account(state, data)
            if account["id"] != identity["id"] or data["session_id"] != identity["session"]["id"] or data["origin"] != request_origin:
                raise HTTPException(400, "This passkey challenge belongs to another session or origin.")
            if len(account["passkeys"]) >= 20:
                raise HTTPException(400, "This account already has 20 passkeys.")
            # Recheck configured RP/origin so an intervening URL change cannot
            # enroll credentials for an origin no longer trusted by the owner.
            self.passkey_origin(request_origin)
            try:
                verified = verify_registration_response(
                    credential=credential, expected_challenge=_unb64(data["challenge"]),
                    expected_rp_id=data["rp_id"], expected_origin=data["origin"], require_user_verification=True)
            except Exception as exc:
                raise HTTPException(400, "Passkey verification failed.") from exc
            credential_id = _b64(verified.credential_id)
            if any(p["id"] == credential_id for a in state["accounts"] for p in a["passkeys"]):
                raise HTTPException(409, "This passkey is already registered.")
            account["passkeys"].append({"id": credential_id, "public_key": _b64(verified.credential_public_key),
                "sign_count": verified.sign_count, "label": str(label or "Passkey")[:80], "created_at": self.now()})
            self.save(state)

    def authentication_options(self, request_origin, peer):
        from webauthn import generate_authentication_options, options_to_json
        from webauthn.helpers.structs import UserVerificationRequirement
        self.rate_limit("passkey-options", peer, limit=60)
        rp_id, origin = self.passkey_origin(request_origin)
        options = generate_authentication_options(rp_id=rp_id, user_verification=UserVerificationRequirement.REQUIRED)
        ticket = secrets.token_urlsafe(32)
        self.client.set(TOKEN_PREFIX + digest(ticket), json.dumps({"purpose": "login-passkey",
            "challenge": _b64(options.challenge), "rp_id": rp_id, "origin": origin}), ex=300)
        return {"ticket": ticket, "options": json.loads(options_to_json(options))}

    def authenticate_passkey(self, ticket, credential, request_origin, peer, *, with_epoch=False):
        from webauthn import verify_authentication_response
        self.rate_limit("passkey-login", peer, limit=30)
        with self.locked() as state:
            data = self._take_token(ticket, "login-passkey")
            self.passkey_origin(request_origin)
            credential_id = str(credential.get("id") or "")
            match = next(((a, p) for a in state["accounts"] if a["active"] for p in a["passkeys"] if p["id"] == credential_id), None)
            if not match or data["origin"] != request_origin:
                raise HTTPException(401, "Passkey sign-in failed.")
            account, passkey = match
            response = credential.get("response")
            if not isinstance(response, dict) or response.get("userHandle") != account["user_handle"]:
                raise HTTPException(401, "Passkey sign-in failed.")
            try:
                verified = verify_authentication_response(
                    credential=credential, expected_challenge=_unb64(data["challenge"]),
                    expected_rp_id=data["rp_id"], expected_origin=data["origin"],
                    credential_public_key=_unb64(passkey["public_key"]),
                    credential_current_sign_count=passkey["sign_count"], require_user_verification=True)
            except Exception as exc:
                raise HTTPException(401, "Passkey sign-in failed.") from exc
            passkey["sign_count"] = verified.new_sign_count
            passkey["last_used_at"] = self.now()
            self.save(state)
            return (account["id"], account["epoch"]) if with_epoch else account["id"]

    def start_browser_signin(self):
        base = self.settings(private=True).get("public_url", "")
        parsed = urlsplit(base)
        if not self.state()["initialized"] or parsed.scheme != "https" or not parsed.hostname:
            raise HTTPException(400, "Configure Tater's HTTPS public URL before using browser passkey sign-in.")
        ticket, proof = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
        self.client.set(TOKEN_PREFIX + digest(ticket), json.dumps({"purpose": "browser-signin", "proof_hash": digest(proof),
            "expires_at": self.now() + 600, "account_id": ""}), ex=600)
        return {"ticket": ticket, "proof": proof, "browser_url": f"{base}/?tater_action=browser#ticket={ticket}"}

    def complete_browser_signin(self, flow_ticket, passkey_ticket, credential, request_origin, peer):
        account_id, epoch = self.authenticate_passkey(passkey_ticket, credential, request_origin, peer, with_epoch=True)
        with self.locked() as state:
            flow = _read(self.client, TOKEN_PREFIX + digest(flow_ticket))
            if not flow or flow.get("purpose") != "browser-signin" or flow.get("account_id") or self.now() >= flow["expires_at"]:
                raise HTTPException(400, "This desktop sign-in request is invalid or expired.")
            flow.update(account_id=account_id, epoch=epoch)
            self.client.set(TOKEN_PREFIX + digest(flow_ticket), json.dumps(flow), ex=max(1, int(flow["expires_at"] - self.now())))

    def poll_browser_signin(self, ticket, proof):
        with self.locked() as state:
            key = TOKEN_PREFIX + digest(ticket)
            flow = _read(self.client, key)
            if not flow or flow.get("purpose") != "browser-signin" or self.now() >= flow["expires_at"] or not hmac.compare_digest(flow["proof_hash"], digest(proof)):
                raise HTTPException(400, "This desktop sign-in request is invalid or expired.")
            if not flow.get("account_id"):
                return None
            self.client.delete(key)
            self._token_account(state, flow)
            return flow["account_id"], flow["epoch"]

    def remove_passkey(self, identity, credential_id, *, current_password=""):
        self.recent_auth(identity, current_password)
        with self.locked() as state:
            account = self._identity_account(state, identity)
            account["passkeys"] = [p for p in account["passkeys"] if p["id"] != credential_id]
            self.save(state)

    def set_account_active(self, account_id, active, *, actor=None):
        with self.locked() as state:
            self._admin_actor(state, actor)
            account = next((a for a in state["accounts"] if a["id"] == account_id), None)
            if not account:
                raise HTTPException(404, "Account not found.")
            if active and not account.get("password_hash"):
                raise HTTPException(400, "This person must accept their invitation first.")
            if active and not any(p["id"] == account["person_id"] for p in self.people()["people"]):
                raise HTTPException(400, "This account's linked Person has been removed.")
            account["active"] = bool(active)
            account["epoch"] += 1
            if not _admin_count(state, self.people()):
                raise HTTPException(409, "Keep at least one active administrator with a login account.")
            self.save(state)
