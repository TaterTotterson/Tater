"""Browser account routes and the default-deny WebUI permission boundary."""
from __future__ import annotations

import hmac
import ipaddress
import json
import logging
import os
import secrets
from urllib.parse import urlsplit

from fastapi import APIRouter, BackgroundTasks, FastAPI, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from tater.identity.accounts import Accounts, COOKIE, CSRF_COOKIE, SESSION_SECONDS, STATE_KEY, LEGACY_PASSWORD_KEY, LEGACY_SESSIONS_KEY, digest

logger = logging.getLogger(__name__)
PUBLIC_AUTH_PATHS = {
    "/api/auth/status", "/api/auth/bootstrap", "/api/auth/setup", "/api/auth/login", "/api/auth/logout",
    "/api/auth/forgot-password", "/api/auth/recover", "/api/auth/verify-email", "/api/auth/invite/accept",
    "/api/auth/passkeys/options", "/api/auth/passkeys/verify",
    "/api/auth/browser/start", "/api/auth/browser/complete", "/api/auth/browser/poll",
}
MEMBER_PATHS = {"/api/chat/history", "/api/chat/profile", "/api/chat/stats", "/api/chat/send", "/api/chat/jobs", "/api/chat/clear",
                "/api/speech/transcribe", "/api/speech/tts"}


class AccountBodyLimit:
    """Bound public credential JSON before parsing, including chunked bodies."""
    def __init__(self, app, max_bytes=65536):
        self.app, self.max_bytes = app, max_bytes

    async def __call__(self, scope, receive, send):
        path = str(scope.get("path") or "")
        root = str(scope.get("root_path") or "").rstrip("/")
        if root and path.startswith(root + "/"):
            path = path[len(root):]
        if scope["type"] != "http" or not path.startswith(("/api/auth/", "/api/account", "/api/accounts")):
            return await self.app(scope, receive, send)
        from fastapi.responses import JSONResponse
        length = dict(scope.get("headers") or []).get(b"content-length", b"0")
        try:
            oversized = int(length) > self.max_bytes
        except ValueError:
            oversized = True
        if oversized:
            return await JSONResponse({"detail": "Account request is too large."}, status_code=413, headers={"Cache-Control": "no-store"})(scope, receive, send)
        total = 0

        async def bounded_receive():
            nonlocal total
            message = await receive()
            if message["type"] == "http.request":
                total += len(message.get("body", b""))
                if total > self.max_bytes:
                    raise HTTPException(413, "Account request is too large.")
            return message
        await self.app(scope, bounded_receive, send)


class AccountInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    username: str = Field(default="", max_length=254)
    email: str = Field(default="", max_length=254)
    password: str = Field(default="", max_length=128)
    confirm_password: str = Field(default="", max_length=128)
    current_password: str = Field(default="", max_length=128)
    person_id: str = Field(default="", max_length=100)
    display_name: str = Field(default="", max_length=160)
    setup_code: str = Field(default="", max_length=256)
    token: str = Field(default="", max_length=256)
    code: str = Field(default="", max_length=128)
    ticket: str = Field(default="", max_length=256)
    flow_ticket: str = Field(default="", max_length=256)
    proof: str = Field(default="", max_length=256)
    credential: dict = Field(default_factory=dict)
    credential_id: str = Field(default="", max_length=2048)
    label: str = Field(default="Passkey", max_length=80)
    active: bool = False


class DeliveryInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    public_url: str = Field(default="", max_length=2048)
    smtp_host: str = Field(default="", max_length=254)
    smtp_port: int = Field(default=587, ge=1, le=65535)
    smtp_username: str = Field(default="", max_length=254)
    smtp_password: str = Field(default="", max_length=512)
    clear_smtp_password: bool = False
    smtp_security: str = Field(default="starttls", pattern="^(starttls|ssl)$")
    from_email: str = Field(default="", max_length=254)
    current_password: str = Field(default="", max_length=128)


class LoginInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    username: str = Field(default="", max_length=254)
    # Existing shared passwords had no 128-character ceiling. Accept them for
    # the migration proof; new account passwords still enforce their own cap.
    password: str = Field(default="", max_length=4096)


def service(request: Request) -> Accounts:
    return request.app.state.account_service


def origin(request: Request) -> str:
    url = request.url
    return f"{url.scheme}://{url.netloc}"


def peer(request):
    return request.client.host if request.client else "unknown"


def local_request(request):
    try:
        return ipaddress.ip_address(peer(request)).is_loopback and (request.url.hostname in {"localhost", "127.0.0.1", "::1"})
    except ValueError:
        return False


def require_passkey_transport(request):
    if request.url.scheme != "https" and not local_request(request):
        raise HTTPException(400, "Passkeys need HTTPS, or localhost in a compatible browser. You can sign in with your password on your local network.")


def check_origin(request):
    supplied = str(request.headers.get("origin") or "").rstrip("/")
    if supplied and supplied != origin(request):
        raise HTTPException(403, "This account request must come from Tater's own page.")
    if request.headers.get("sec-fetch-site") == "cross-site":
        raise HTTPException(403, "Cross-site account requests are not allowed.")


def require_webui_access(request: Request, *, admin=False):
    identity = service(request).session(request.cookies.get(COOKIE))
    if identity is None:
        raise HTTPException(401, "WebUI login required.")
    request.state.account = identity
    if admin and not identity["is_admin"]:
        raise HTTPException(403, "Administrator access required.")
    if request.method.upper() not in {"GET", "HEAD", "OPTIONS"}:
        check_origin(request)
        supplied = str(request.headers.get("x-tater-csrf") or "")
        if not supplied or not hmac.compare_digest(digest(supplied), identity["session"]["csrf_hash"]):
            raise HTTPException(403, "Refresh Tater before submitting this request.")
    return identity


def authorize_webui(request, path):
    identity = require_webui_access(request)
    if identity["is_admin"]:
        return identity
    permitted = path in MEMBER_PATHS or path == "/api/account" or path.startswith("/api/account/")
    permitted = permitted or path.startswith(("/api/chat/jobs/", "/api/chat/files/"))
    if not permitted:
        raise HTTPException(403, "Administrator access required.")
    return identity


def _legacy_session(request):
    token = request.cookies.get(COOKIE)
    if not token:
        return False
    raw = service(request).client.hget(LEGACY_SESSIONS_KEY, digest(token))
    try:
        return raw is not None and 0 <= service(request).now() - float(raw) < 900
    except (ValueError, TypeError):
        return False


def _bootstrap_code(accounts):
    key = "tater:accounts:bootstrap-code"
    if accounts.client.get(key):
        return
    code = secrets.token_urlsafe(24)
    if accounts.client.set(key, digest(code), nx=True, ex=3600):
        from tater_paths import runtime_dir
        folder = runtime_dir()
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / "first-admin-setup-code.txt"
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0), 0o600)
        with os.fdopen(fd, "w") as stream:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(code + "\n")
        logger.warning("First-admin setup from another device requires the one-time code in %s", path)


def require_bootstrap(request, code=""):
    accounts = service(request)
    if accounts.state()["initialized"]:
        raise HTTPException(409, "The first administrator is already configured.")
    if accounts.client.get(LEGACY_PASSWORD_KEY):
        if not _legacy_session(request):
            raise HTTPException(401, "Sign in with the existing WebUI password before setting up accounts.")
    elif not local_request(request):
        expected = accounts.client.get("tater:accounts:bootstrap-code")
        if not expected or not code or not hmac.compare_digest(str(expected), digest(code)):
            raise HTTPException(403, "Enter the one-time setup code from the Tater host.")


def _issue(request, response, account_id, *, expected_epoch=None):
    accounts = service(request)
    accounts.logout(request.cookies.get(COOKIE))
    token, csrf = accounts.issue_session(account_id, expected_epoch=expected_epoch)
    secure = request.url.scheme == "https"
    for name, value, http_only in ((COOKIE, token, True), (CSRF_COOKIE, csrf, False)):
        response.set_cookie(name, value, max_age=SESSION_SECONDS, httponly=http_only, secure=secure, samesite="lax", path="/")
    return accounts.session(token)


def _profile(request, identity=None):
    accounts = service(request)
    state = accounts.state()
    configured = bool(state["initialized"])
    legacy_password = bool(accounts.client.get(LEGACY_PASSWORD_KEY)) if not configured else False
    authorized_setup = not configured and (_legacy_session(request) if legacy_password else local_request(request))
    mode = "ready" if identity else ("login" if configured else "setup" if authorized_setup or not legacy_password else "migration_login")
    public = {k: v for k, v in (identity or {}).items() if k != "session"}
    result = {"authenticated": bool(identity), "password_set": configured or legacy_password,
              "accounts_initialized": configured, "mode": mode, "account": public,
              "username": public.get("display_name", "User"), "user_avatar": "", "is_admin": bool(public.get("is_admin")),
              "password_min_length": 15, "mail_configured": accounts.mail_configured(state["settings"]),
              "public_url": state["settings"].get("public_url", ""), "setup_code_required": not configured and not legacy_password and not local_request(request)}
    result.update(request.app.state.account_profile_extras())
    return result


def install(app: FastAPI, client, *, legacy_verify, profile_extras):
    app.add_middleware(AccountBodyLimit)
    app.state.account_service = Accounts(client)
    app.state.account_profile_extras = profile_extras
    router = APIRouter()

    @router.get("/api/auth/status")
    def status(request: Request, response: Response):
        response.headers["Cache-Control"] = "no-store"
        accounts = service(request)
        if not accounts.state()["initialized"] and not accounts.client.get(LEGACY_PASSWORD_KEY):
            _bootstrap_code(accounts)
        return _profile(request, accounts.session(request.cookies.get(COOKIE)))

    @router.get("/api/auth/bootstrap")
    def bootstrap_options(request: Request):
        require_bootstrap(request, request.headers.get("x-tater-setup-code", ""))
        return {"people": [{"id": p["id"], "display_name": p["display_name"]} for p in service(request).people()["people"]]}

    @router.post("/api/auth/setup")
    def setup(payload: AccountInput, request: Request, response: Response):
        check_origin(request)
        require_bootstrap(request, payload.setup_code)
        if payload.password != payload.confirm_password:
            raise HTTPException(400, "Passwords do not match.")
        accounts = service(request)
        accounts.rate_limit("setup", peer(request), limit=10)
        account, codes = accounts.bootstrap(name=payload.username, email=payload.email, password=payload.password,
            person_id=payload.person_id, display_name=payload.display_name)
        identity = _issue(request, response, account["id"], expected_epoch=account["_auth_epoch"])
        return {**_profile(request, identity), "recovery_codes": codes}

    @router.post("/api/auth/login")
    def login(payload: LoginInput, request: Request, response: Response):
        check_origin(request)
        accounts = service(request)
        if not accounts.state()["initialized"]:
            accounts.rate_limit("migration-login", peer(request))
            encoded = str(accounts.client.get(LEGACY_PASSWORD_KEY) or "")
            if not encoded or not legacy_verify(payload.password, encoded):
                raise HTTPException(401, "Invalid WebUI password.")
            token = secrets.token_urlsafe(32)
            # Old sessions are accepted only by the migration wizard, never
            # by the new WebUI authorization boundary.
            accounts.client.hset(LEGACY_SESSIONS_KEY, digest(token), int(accounts.now()))
            accounts.client.expire(LEGACY_SESSIONS_KEY, 900)
            response.set_cookie(COOKIE, token, max_age=900, httponly=True, secure=request.url.scheme == "https", samesite="lax", path="/")
            return {**_profile(request), "mode": "setup", "authenticated": False}
        account = accounts.login(payload.username, payload.password, peer(request))
        return _profile(request, _issue(request, response, account["id"], expected_epoch=account["_auth_epoch"]))

    @router.post("/api/auth/logout")
    def logout(request: Request, response: Response):
        if service(request).session(request.cookies.get(COOKIE)):
            require_webui_access(request)
        check_origin(request)
        service(request).logout(request.cookies.get(COOKIE))
        for name in (COOKIE, CSRF_COOKIE):
            response.delete_cookie(name, path="/")
        return _profile(request)

    @router.post("/api/auth/forgot-password")
    def forgot(payload: AccountInput, request: Request, background: BackgroundTasks):
        check_origin(request)
        accounts = service(request)
        identifier = payload.username.strip().casefold()
        accounts.rate_limit("forgot-peer", peer(request), limit=10)
        accounts.rate_limit("forgot-person", identifier, limit=3)
        background.add_task(accounts.send_password_recovery, identifier)
        return {"ok": True, "message": "If this account has a verified recovery email and mail is configured, a recovery link will be sent."}

    @router.post("/api/auth/recover")
    def recover(payload: AccountInput, request: Request, response: Response):
        check_origin(request)
        if payload.password != payload.confirm_password:
            raise HTTPException(400, "Passwords do not match.")
        service(request).recover(token=payload.token, identifier=payload.username, code=payload.code,
                                 password=payload.password, peer=peer(request))
        service(request).logout(request.cookies.get(COOKIE))
        for name in (COOKIE, CSRF_COOKIE):
            response.delete_cookie(name, path="/")
        return {"ok": True, "message": "Account recovered. Sign in with your new password, then add passkeys and generate new recovery codes."}

    @router.post("/api/auth/verify-email")
    def verify_email(payload: AccountInput, request: Request):
        check_origin(request)
        service(request).rate_limit("verify-email", peer(request), limit=20)
        service(request).verify_email(payload.token)
        return {"ok": True, "message": "Your email is verified."}

    @router.post("/api/auth/invite/accept")
    def accept_invite(payload: AccountInput, request: Request, response: Response):
        check_origin(request)
        service(request).rate_limit("accept-invite", peer(request), limit=10)
        if payload.password != payload.confirm_password:
            raise HTTPException(400, "Passwords do not match.")
        account_id, codes, epoch = service(request).accept_invite(payload.token, payload.password, with_epoch=True)
        return {**_profile(request, _issue(request, response, account_id, expected_epoch=epoch)), "recovery_codes": codes}

    @router.post("/api/auth/passkeys/options")
    def passkey_options(request: Request):
        require_passkey_transport(request)
        check_origin(request)
        return service(request).authentication_options(origin(request), peer(request))

    @router.post("/api/auth/passkeys/verify")
    def passkey_login(payload: AccountInput, request: Request, response: Response):
        require_passkey_transport(request)
        check_origin(request)
        account_id, epoch = service(request).authenticate_passkey(payload.ticket, payload.credential, origin(request), peer(request), with_epoch=True)
        return _profile(request, _issue(request, response, account_id, expected_epoch=epoch))

    @router.post("/api/auth/browser/start")
    def browser_start(request: Request):
        check_origin(request)
        if not local_request(request):
            raise HTTPException(403, "Start desktop sign-in from Tater on its host.")
        service(request).rate_limit("browser-start", peer(request), limit=20)
        return service(request).start_browser_signin()

    @router.post("/api/auth/browser/complete")
    def browser_complete(payload: AccountInput, request: Request):
        require_passkey_transport(request)
        check_origin(request)
        service(request).complete_browser_signin(payload.flow_ticket, payload.ticket, payload.credential, origin(request), peer(request))
        return {"ok": True, "message": "Signed in. Return to your Tater desktop window."}

    @router.post("/api/auth/browser/poll")
    def browser_poll(payload: AccountInput, request: Request, response: Response):
        check_origin(request)
        if not local_request(request):
            raise HTTPException(403, "Complete desktop sign-in from Tater on its host.")
        result = service(request).poll_browser_signin(payload.ticket, payload.proof)
        if result is None:
            return {"pending": True}
        account_id, epoch = result
        return _profile(request, _issue(request, response, account_id, expected_epoch=epoch))

    @router.get("/api/account")
    def account_profile(request: Request):
        identity = require_webui_access(request)
        account = next(a for a in service(request).state()["accounts"] if a["id"] == identity["id"])
        return {"account": {k: v for k, v in identity.items() if k != "session"},
            "passkeys": [{k: p.get(k) for k in ("id", "label", "created_at", "last_used_at")} for p in account["passkeys"]],
            "recovery_codes_remaining": len(account["recovery_codes"]), "mail_configured": service(request).settings()["mail_configured"],
            "public_url": service(request).settings().get("public_url", "")}

    @router.post("/api/account/password")
    def change_password(payload: AccountInput, request: Request, response: Response):
        identity = require_webui_access(request)
        if payload.password != payload.confirm_password:
            raise HTTPException(400, "Passwords do not match.")
        service(request).change_password(identity, payload.password, current_password=payload.current_password)
        return _profile(request, _issue(request, response, identity["id"], expected_epoch=identity["session"]["epoch"] + 1))

    @router.post("/api/account/email")
    def change_email(payload: AccountInput, request: Request):
        identity = require_webui_access(request)
        service(request).update_email(identity, payload.email, current_password=payload.current_password)
        return {"ok": True}

    @router.post("/api/account/email/verify")
    def send_verification(request: Request, background: BackgroundTasks):
        identity = require_webui_access(request)
        accounts = service(request)
        accounts.rate_limit("send-verification", identity["id"], limit=3)
        delivery = accounts.mail_token(identity["id"], "verify-email")
        if not delivery:
            raise HTTPException(400, "Set an email address and configure outgoing mail first.")
        background.add_task(accounts.send_mail, delivery)
        return {"ok": True, "message": "Verification email queued."}

    @router.post("/api/account/recovery-codes")
    def recovery_codes(payload: AccountInput, request: Request):
        identity = require_webui_access(request)
        return {"recovery_codes": service(request).regenerate_recovery_codes(identity, current_password=payload.current_password)}

    @router.post("/api/account/sessions/revoke")
    def revoke_sessions(payload: AccountInput, request: Request, response: Response):
        identity = require_webui_access(request)
        service(request).revoke_sessions(identity, current_password=payload.current_password)
        return _profile(request, _issue(request, response, identity["id"], expected_epoch=identity["session"]["epoch"] + 1))

    @router.post("/api/account/passkeys/options")
    def register_options(payload: AccountInput, request: Request):
        identity = require_webui_access(request)
        require_passkey_transport(request)
        return service(request).registration_options(identity, origin(request), current_password=payload.current_password)

    @router.post("/api/account/passkeys/verify")
    def register_passkey(payload: AccountInput, request: Request):
        identity = require_webui_access(request)
        require_passkey_transport(request)
        service(request).register_passkey(identity, payload.ticket, payload.credential, origin(request), label=payload.label)
        return {"ok": True}

    @router.post("/api/account/passkeys/remove")
    def remove_passkey(payload: AccountInput, request: Request):
        identity = require_webui_access(request)
        service(request).remove_passkey(identity, payload.credential_id, current_password=payload.current_password)
        return {"ok": True}

    @router.get("/api/accounts")
    def account_list(request: Request):
        require_webui_access(request, admin=True)
        accounts = service(request)
        people = accounts.people()
        return {"accounts": [accounts.public_account(a, people) for a in accounts.state()["accounts"]],
                "people": [{"id": p["id"], "display_name": p["display_name"], "is_admin": bool(p.get("is_admin"))} for p in people["people"]],
                "delivery": accounts.settings()}

    @router.post("/api/accounts/invite")
    def invite(payload: AccountInput, request: Request, background: BackgroundTasks):
        identity = require_webui_access(request, admin=True)
        accounts = service(request)
        accounts.recent_auth(identity, payload.current_password)
        delivery = accounts.invite(person_id=payload.person_id, name=payload.username, email=payload.email, actor=identity)
        if delivery["email"] and accounts.settings()["mail_configured"]:
            background.add_task(accounts.send_mail, delivery)
        base = accounts.settings().get("public_url") or str(request.base_url).rstrip("/")
        return {"ok": True, "activation_url": f"{base}/?tater_action=invite#token={delivery['token']}"}

    @router.get("/api/accounts/legacy-history")
    def legacy_history(request: Request):
        require_webui_access(request, admin=True)
        rows = service(request).client.lrange("webui:chat_history", -1000, -1)
        messages = []
        for row in rows:
            try:
                messages.append(json.loads(row))
            except (TypeError, ValueError):
                continue
        return {"messages": messages}

    @router.post("/api/accounts/{account_id}/active")
    def set_active(account_id: str, payload: AccountInput, request: Request):
        identity = require_webui_access(request, admin=True)
        service(request).recent_auth(identity, payload.current_password)
        service(request).set_account_active(account_id, payload.active, actor=identity)
        return {"ok": True}

    @router.post("/api/accounts/{account_id}/invite")
    def resend_invite(account_id: str, payload: AccountInput, request: Request, background: BackgroundTasks):
        identity = require_webui_access(request, admin=True)
        accounts = service(request)
        accounts.recent_auth(identity, payload.current_password)
        accounts.rate_limit("resend-invite", account_id, limit=3)
        delivery = accounts.resend_invite(account_id, actor=identity)
        if delivery["email"] and accounts.settings()["mail_configured"]:
            background.add_task(accounts.send_mail, delivery)
        base = accounts.settings().get("public_url") or str(request.base_url).rstrip("/")
        return {"ok": True, "activation_url": f"{base}/?tater_action=invite#token={delivery['token']}"}

    @router.post("/api/accounts/delivery")
    def save_delivery(payload: DeliveryInput, request: Request):
        identity = require_webui_access(request, admin=True)
        service(request).recent_auth(identity, payload.current_password)
        values = payload.model_dump(exclude={"current_password"})
        service(request).save_settings(values, actor=identity)
        return {"ok": True, "delivery": service(request).settings()}

    app.include_router(router)
