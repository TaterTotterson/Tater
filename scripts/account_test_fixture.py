"""Small browser-principal fixture for device/extension unit tests.

The real account service, cookies, CSRF, migration, and roles are exercised in
test_local_accounts. These focused tests substitute only that boundary.
"""
from types import SimpleNamespace
from fastapi import HTTPException
from tater.web.accounts import PUBLIC_AUTH_PATHS


def browser_auth_fixture(configured, valid_session, cookie):
    def require(request, *, admin=False):
        if not configured() or not valid_session(request.cookies.get(cookie)):
            raise HTTPException(401, "WebUI login required.")
        return {"id": "test-account", "person_id": "test-person", "display_name": "Test admin", "is_admin": True}
    return SimpleNamespace(PUBLIC_AUTH_PATHS=PUBLIC_AUTH_PATHS, require_webui_access=require,
                           authorize_webui=lambda request, path: require(request))
