"""
Tests for ARTPARK single sign-on (Keycloak) in DataIO.

No Keycloak or database is needed:
- tokens are signed with a test RSA key, and the key lookup is faked;
- Keycloak's token endpoint is faked with a stub for `requests.post`;
- the router tests swap WebAuthService for small stubs (same style as test_web_oauth_router.py).

Covers:
- login and logout links (silent login adds prompt=none),
- ID token checks (signature, audience, issuer, expiry) and logout token checks,
- the Keycloak login service (verified email only, no passkey screen, sid kept),
- logout giving Keycloak's logout page only for SSO sessions,
- start: silent shortcut when already logged in, unsafe `next` values,
- callback: silent failure, bad state and errors never show an error page,
- back-channel logout ends only the matching Keycloak session.
"""

from __future__ import annotations

import importlib
import logging
import os
import time
from urllib.parse import urlencode

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import HTTPException
from fastapi.testclient import TestClient

os.environ.setdefault("DB_HOST", "localhost")
os.environ.setdefault("DB_PORT", "5432")
os.environ.setdefault("DB_USER", "postgres")
os.environ.setdefault("DB_PASSWORD", "password")
os.environ.setdefault("DB_NAME", "catalogue")
os.environ.setdefault("JWT_SECRET_KEY", "test-secret")
os.environ.setdefault("FRONTEND_URL", "http://localhost:3000")

app = importlib.import_module("dataio.api").app
web = importlib.import_module("dataio.api.routers.web")
keycloak = importlib.import_module("dataio.api.auth.keycloak")
auth_service_module = importlib.import_module("dataio.api.services.web_auth_service")
WebAuthService = web.WebAuthService

client = TestClient(app)

KC_URL = "http://keycloak.test"
ISSUER = f"{KC_URL}/realms/artpark"
CLIENT_ID = "dataio"
FRONTEND = os.environ["FRONTEND_URL"]
LOGOUT_EVENT = "http://schemas.openid.net/event/backchannel-logout"

PRIVATE_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
OTHER_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)


class FakeSigningKey:
    key = PRIVATE_KEY.public_key()


class FakeKeyClient:
    """Stands in for jwt.PyJWKClient: always returns the test public key."""

    def get_signing_key_from_jwt(self, token):
        return FakeSigningKey()


def make_token(key=PRIVATE_KEY, **overrides) -> str:
    """A Keycloak-style ID token signed with `key`."""
    now = int(time.time())
    claims = {
        "iss": ISSUER,
        "aud": CLIENT_ID,
        "sub": "kc-user-1",
        "iat": now,
        "exp": now + 300,
        "email": "Ravi@ArtPark.in",
        "email_verified": True,
        "sid": "kc-session-1",
        "nonce": "nonce-1",
    }
    claims.update(overrides)
    claims = {k: v for k, v in claims.items() if v is not None}
    return jwt.encode(claims, key, algorithm="RS256")


def make_logout_token(**overrides) -> str:
    """A Keycloak-style back-channel logout token (no exp, no email, has the logout event)."""
    claims = {"exp": None, "email": None, "email_verified": None, "nonce": None, "events": {LOGOUT_EVENT: {}}}
    claims.update(overrides)
    return make_token(**claims)


@pytest.fixture(autouse=True)
def keycloak_settings(monkeypatch):
    """Turn the ARTPARK login on with test values, and reset app state after each test."""
    monkeypatch.setattr(keycloak, "KEYCLOAK_URL", KC_URL)
    monkeypatch.setattr(keycloak, "KEYCLOAK_REALM", "artpark")
    monkeypatch.setattr(keycloak, "KEYCLOAK_CLIENT_ID", CLIENT_ID)
    monkeypatch.setattr(keycloak, "KEYCLOAK_CLIENT_SECRET", "secret")
    monkeypatch.setattr(keycloak, "KEYCLOAK_REDIRECT_URI", "http://api.test/callback")
    monkeypatch.setattr(keycloak, "FRONTEND_URL", FRONTEND)
    monkeypatch.setattr(keycloak, "_key_client", lambda: FakeKeyClient())
    yield
    app.dependency_overrides.clear()
    client.cookies.clear()


class FakeResponse:
    def __init__(self, status_code=200, payload=None):
        self.status_code = status_code
        self.ok = status_code < 400
        self._payload = payload

    def json(self):
        if self._payload is None:
            raise ValueError("not json")
        return self._payload


def fake_token_endpoint(monkeypatch, response):
    """Make Keycloak's token endpoint answer with `response`. Returns the list of calls."""
    calls = []

    def post(url, data=None, timeout=None):
        calls.append({"url": url, "data": data})
        return response

    monkeypatch.setattr(keycloak.requests, "post", post)
    return calls


def bare_service() -> WebAuthService:
    """A WebAuthService without its email set-up (not needed here)."""
    service = WebAuthService.__new__(WebAuthService)
    service.logger = logging.getLogger("test")
    return service


# --- Links ---------------------------------------------------------------


def test_providers_show_artpark_login_when_configured():
    assert client.get("/api/v1/web/auth/providers").json()["keycloak"] is True


def test_providers_hide_artpark_login_when_not_configured(monkeypatch):
    monkeypatch.setattr(keycloak, "KEYCLOAK_CLIENT_SECRET", None)
    assert client.get("/api/v1/web/auth/providers").json()["keycloak"] is False


def test_authorize_url_normal_login_has_no_prompt():
    url = keycloak.authorize_url("state-1", "nonce-1")
    assert url.startswith(f"{ISSUER}/protocol/openid-connect/auth?")
    assert "client_id=dataio" in url and "state=state-1" in url
    assert "nonce=nonce-1" in url
    assert "prompt=" not in url


def test_authorize_url_silent_login_adds_prompt_none():
    assert "prompt=none" in keycloak.authorize_url("state-1", "nonce-1", silent=True)


def test_authorize_url_not_configured_is_503(monkeypatch):
    monkeypatch.setattr(keycloak, "KEYCLOAK_URL", "")
    with pytest.raises(HTTPException) as exc:
        keycloak.authorize_url("state-1", "nonce-1")
    assert exc.value.status_code == 503


def test_logout_url_returns_to_dataio():
    url = keycloak.logout_url()
    assert url.startswith(f"{ISSUER}/protocol/openid-connect/logout?")
    assert "client_id=dataio" in url
    # Read from the module: a local .env can set its own FRONTEND_URL.
    assert urlencode({"post_logout_redirect_uri": f"{keycloak.FRONTEND_URL}/"}) in url


# --- ID token -----------------------------------------------------------


def test_exchange_code_returns_checked_claims(monkeypatch):
    calls = fake_token_endpoint(monkeypatch, FakeResponse(payload={"id_token": make_token()}))
    claims = keycloak.exchange_code("code-1", "nonce-1")
    assert claims["sub"] == "kc-user-1"
    assert claims["sid"] == "kc-session-1"
    assert calls[0]["data"]["code"] == "code-1"
    assert calls[0]["data"]["client_secret"] == "secret"


@pytest.mark.parametrize(
    "response",
    [
        FakeResponse(status_code=400, payload={"error": "invalid_grant"}),
        FakeResponse(payload={"access_token": "no-id-token"}),
        FakeResponse(payload=None),
    ],
    ids=["keycloak-error", "no-id-token", "not-json"],
)
def test_exchange_code_bad_reply_is_400(monkeypatch, response):
    fake_token_endpoint(monkeypatch, response)
    with pytest.raises(HTTPException) as exc:
        keycloak.exchange_code("code-1", "nonce-1")
    assert exc.value.status_code == 400


def test_exchange_code_keycloak_down_is_400(monkeypatch):
    def post(*args, **kwargs):
        raise keycloak.requests.ConnectionError("down")

    monkeypatch.setattr(keycloak.requests, "post", post)
    with pytest.raises(HTTPException) as exc:
        keycloak.exchange_code("code-1", "nonce-1")
    assert exc.value.status_code == 400


@pytest.mark.parametrize(
    "token",
    [
        make_token(key=OTHER_KEY),
        make_token(aud="another-app"),
        make_token(iss="http://evil.test/realms/artpark"),
        make_token(exp=int(time.time()) - 60),  # beyond the 30s leeway
        make_token(sub=None),
        make_token(nonce=None),
        make_token(nonce="other-nonce"),
        make_token(sid=None),
        make_token(sid=""),
    ],
    ids=[
        "wrong-signature", "wrong-audience", "wrong-issuer", "expired", "no-sub", "no-nonce", "wrong-nonce",
        "no-sid", "empty-sid",
    ],
)
def test_exchange_code_rejects_bad_id_tokens(monkeypatch, token):
    fake_token_endpoint(monkeypatch, FakeResponse(payload={"id_token": token}))
    with pytest.raises(HTTPException) as exc:
        keycloak.exchange_code("code-1", "nonce-1")
    assert exc.value.status_code == 400


def test_exchange_code_allows_small_clock_difference(monkeypatch):
    # Keycloak's clock 5s ahead: the token's iat is in the future, still accepted.
    token = make_token(iat=int(time.time()) + 5)
    fake_token_endpoint(monkeypatch, FakeResponse(payload={"id_token": token}))
    assert keycloak.exchange_code("code-1", "nonce-1")["sub"] == "kc-user-1"


# --- Logout token -------------------------------------------------------


def test_verify_logout_token_returns_sid():
    assert keycloak.verify_logout_token(make_logout_token()) == "kc-session-1"


@pytest.mark.parametrize(
    "token",
    [
        make_logout_token(events=None),
        make_logout_token(events={"other-event": {}}),
        make_logout_token(nonce="n-1"),
        make_logout_token(sid=None),
        make_logout_token(key=OTHER_KEY),
        make_logout_token(aud="another-app"),
    ],
    ids=["no-events", "wrong-event", "has-nonce", "no-sid", "wrong-signature", "wrong-audience"],
)
def test_verify_logout_token_rejects_bad_tokens(token):
    with pytest.raises(HTTPException) as exc:
        keycloak.verify_logout_token(token)
    assert exc.value.status_code == 400


# --- Login service ------------------------------------------------------


def test_complete_keycloak_oauth_skips_passkey_and_keeps_sid(monkeypatch):
    monkeypatch.setattr(keycloak, "exchange_code", lambda code, nonce: {
        "sub": "kc-user-1", "email": "Ravi@ArtPark.in", "email_verified": True, "sid": "kc-session-1",
    })
    seen = {}

    def finalize(**kwargs):
        seen.update(kwargs)
        return {"access_token": "a", "refresh_token": "r", "needs_passkey": True}

    service = bare_service()
    monkeypatch.setattr(service, "_finalize_oauth_login", finalize)
    result = service.complete_keycloak_oauth(code="code-1", nonce="nonce-1")

    assert result["needs_passkey"] is False
    assert seen["provider"] == "keycloak"
    assert seen["provider_user_id"] == "kc-user-1"
    assert seen["candidate_emails"] == [("ravi@artpark.in", True)]
    assert seen["keycloak_sid"] == "kc-session-1"


@pytest.mark.parametrize("claims", [
    {"sub": "kc-user-1", "email": "ravi@artpark.in", "email_verified": False},
    {"sub": "kc-user-1", "email": "ravi@artpark.in"},
    {"sub": "kc-user-1", "email_verified": True},
], ids=["unverified", "no-verified-claim", "no-email"])
def test_complete_keycloak_oauth_needs_a_verified_email(monkeypatch, claims):
    monkeypatch.setattr(keycloak, "exchange_code", lambda code, nonce: claims)
    with pytest.raises(HTTPException) as exc:
        bare_service().complete_keycloak_oauth(code="code-1", nonce="nonce-1")
    assert exc.value.status_code == 400


class FakeSession:
    def __init__(self, keycloak_sid, revoked_at=None):
        self.keycloak_sid = keycloak_sid
        self.id = "session-1"
        self.user_email = "ravi@artpark.in"
        self.revoked_at = revoked_at


@pytest.mark.parametrize(
    "current, has_logout_url",
    [(FakeSession("kc-session-1"), True), (FakeSession(None), False), (None, False)],
    ids=["sso-session", "otp-session", "no-session"],
)
def test_logout_gives_keycloak_page_only_for_sso_sessions(monkeypatch, current, has_logout_url):
    monkeypatch.setattr(auth_service_module, "find_session_for_logout", lambda refresh, access=None: current)
    monkeypatch.setattr(auth_service_module, "revoke_session", lambda token: True)
    monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kwargs: None)
    result = bare_service().logout("refresh-token")
    assert result["logged_out"] is True
    assert ("logout_url" in result) is has_logout_url


def test_logout_without_cookie_still_gives_keycloak_page(monkeypatch):
    seen = {}

    def find(refresh, access=None):
        seen["args"] = (refresh, access)
        return FakeSession("kc-session-1")

    revoked = []
    monkeypatch.setattr(auth_service_module, "find_session_for_logout", find)
    monkeypatch.setattr(auth_service_module, "revoke_session", lambda token: revoked.append(token))
    monkeypatch.setattr(auth_service_module, "revoke_session_record", lambda email, sid: True)
    monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kwargs: None)
    result = bare_service().logout(None, access_token="access-token")
    assert "logout_url" in result
    assert seen["args"] == (None, "access-token")
    assert revoked == []


def test_logout_with_only_access_token_revokes_that_session(monkeypatch):
    by_id = []
    monkeypatch.setattr(auth_service_module, "find_session_for_logout", lambda refresh, access=None: FakeSession(None))
    monkeypatch.setattr(auth_service_module, "revoke_session", lambda token: pytest.fail("no refresh token to revoke"))
    monkeypatch.setattr(
        auth_service_module, "revoke_session_record", lambda email, sid: by_id.append((email, sid)) or True
    )
    monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kwargs: None)
    assert bare_service().logout(None, access_token="access-token") == {"logged_out": True}
    assert by_id == [("ravi@artpark.in", "session-1")]


def test_logout_falls_back_to_session_id_when_refresh_revoke_fails(monkeypatch):
    by_id = []
    monkeypatch.setattr(auth_service_module, "find_session_for_logout", lambda refresh, access=None: FakeSession(None))
    monkeypatch.setattr(auth_service_module, "revoke_session", lambda token: False)
    monkeypatch.setattr(
        auth_service_module, "revoke_session_record", lambda email, sid: by_id.append((email, sid)) or True
    )
    monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kwargs: None)
    bare_service().logout("expired-refresh", access_token="access-token")
    assert by_id == [("ravi@artpark.in", "session-1")]


def test_logout_skips_revoke_for_already_ended_session(monkeypatch):
    monkeypatch.setattr(
        auth_service_module, "find_session_for_logout", lambda refresh, access=None: FakeSession(None, revoked_at="t")
    )
    monkeypatch.setattr(auth_service_module, "revoke_session_record", lambda email, sid: pytest.fail("already revoked"))
    monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kwargs: None)
    assert bare_service().logout(None, access_token="access-token") == {"logged_out": True}


def test_logout_keycloak_session_revokes_by_sid(monkeypatch):
    revoked = []
    monkeypatch.setattr(auth_service_module, "revoke_sessions_by_keycloak_sid", lambda sid: revoked.append(sid) or 2)
    monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kwargs: None)
    assert bare_service().logout_keycloak_session("kc-session-1") == {"revoked_sessions": 2}
    assert revoked == ["kc-session-1"]


# --- Start route --------------------------------------------------------


class StartStub:
    def __init__(self, sso_session=False):
        self.calls = []
        self.sso_session = sso_session
        self.nonces = []

    def has_active_keycloak_session(self, refresh_token):
        return bool(refresh_token) and self.sso_session

    def get_oauth_authorize_url(self, provider, state, silent=False, nonce=None):
        self.calls.append({"provider": provider, "silent": silent})
        self.nonces.append(nonce)
        return "https://keycloak.test/login"


def use_stub(stub):
    app.dependency_overrides[WebAuthService] = lambda: stub
    return stub


def test_silent_start_when_logged_in_goes_straight_to_the_page():
    stub = use_stub(StartStub(sso_session=True))
    client.cookies.set(web.REFRESH_COOKIE_NAME, "refresh-token")

    response = client.get(
        "/api/v1/web/auth/oauth/keycloak/start?silent=1&next=%2Fdataset%3Fid%3D7",
        follow_redirects=False,
    )

    assert response.status_code == 302
    assert response.headers["location"] == f"{FRONTEND}/dataset?id=7&login=oauth"
    assert stub.calls == []


def test_silent_start_with_a_non_sso_session_still_asks_keycloak():
    # An OTP/Google/GitHub session may be another person on a shared machine.
    stub = use_stub(StartStub(sso_session=False))
    client.cookies.set(web.REFRESH_COOKIE_NAME, "refresh-token")
    response = client.get("/api/v1/web/auth/oauth/keycloak/start?silent=1", follow_redirects=False)
    assert response.headers["location"] == "https://keycloak.test/login"
    assert stub.calls == [{"provider": "keycloak", "silent": True}]


def test_silent_start_when_logged_out_asks_keycloak_silently():
    stub = use_stub(StartStub())

    response = client.get(
        "/api/v1/web/auth/oauth/keycloak/start?silent=1&next=%2Fdatasets",
        follow_redirects=False,
    )

    assert response.status_code == 302
    assert response.headers["location"] == "https://keycloak.test/login"
    assert stub.calls == [{"provider": "keycloak", "silent": True}]
    cookies = response.headers.get("set-cookie", "")
    assert "oauth_state_keycloak=" in cookies
    assert f"oauth_nonce_keycloak={stub.nonces[0]}" in cookies


def test_normal_start_is_not_silent():
    stub = use_stub(StartStub())
    client.get("/api/v1/web/auth/oauth/keycloak/start", follow_redirects=False)
    assert stub.calls == [{"provider": "keycloak", "silent": False}]


@pytest.mark.parametrize("bad_next", ["//evil.test/x", "https://evil.test/", "/\\evil.test", "datasets"])
def test_start_replaces_unsafe_next(bad_next):
    use_stub(StartStub(sso_session=True))
    client.cookies.set(web.REFRESH_COOKIE_NAME, "refresh-token")
    response = client.get(
        "/api/v1/web/auth/oauth/keycloak/start",
        params={"silent": "1", "next": bad_next},
        follow_redirects=False,
    )
    assert response.headers["location"] == f"{FRONTEND}/datasets?login=oauth"


@pytest.mark.parametrize(
    "path, expected",
    [
        ("/datasets", "/datasets?login=oauth"),
        ("/dataset?id=7", "/dataset?id=7&login=oauth"),
        ("/dataset?id=7#schema", "/dataset?id=7&login=oauth#schema"),
        ("/login", "/login?login=oauth"),
    ],
    ids=["plain", "with-query", "with-fragment", "login"],
)
def test_login_marker_keeps_query_and_fragment(path, expected):
    assert web._with_login_marker(path) == expected


# --- Callback route -----------------------------------------------------


class CallbackStub:
    def __init__(self, result=None, error=None):
        self.result = result
        self.error = error
        self.calls = 0

    def complete_keycloak_oauth(self, code, nonce, user_agent=None, ip_address=None):
        self.calls += 1
        self.nonce = nonce
        if self.error:
            raise self.error
        return self.result


def start_trip(next_page="/dataset?id=7"):
    client.cookies.set("oauth_state_keycloak", "state-1")
    client.cookies.set("oauth_next_keycloak", next_page)
    client.cookies.set("oauth_nonce_keycloak", "nonce-1")


@pytest.mark.parametrize(
    "query",
    ["error=login_required&state=state-1", "state=state-1", "code=c-1&state=wrong", "code=c-1"],
    ids=["silent-failed", "no-code", "wrong-state", "no-state"],
)
def test_callback_problems_open_the_wanted_page_logged_out(query):
    stub = use_stub(CallbackStub())
    start_trip()
    response = client.get(f"/api/v1/web/auth/oauth/keycloak/callback?{query}", follow_redirects=False)
    assert response.status_code == 302
    assert response.headers["location"] == f"{FRONTEND}/dataset?id=7"
    assert stub.calls == 0
    assert web.REFRESH_COOKIE_NAME not in response.headers.get("set-cookie", "")


def test_callback_success_logs_in_and_opens_the_page():
    use_stub(CallbackStub(result={"access_token": "a", "refresh_token": "r", "needs_passkey": False}))
    start_trip()
    response = client.get("/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False)
    assert response.headers["location"] == f"{FRONTEND}/dataset?id=7&login=oauth"
    assert f"{web.REFRESH_COOKIE_NAME}=r" in response.headers.get("set-cookie", "")


def test_callback_pending_user_sees_the_pending_message():
    use_stub(CallbackStub(result={"verification_status": "pending", "verification_message": "Waiting"}))
    start_trip()
    response = client.get("/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False)
    assert response.headers["location"].startswith(f"{FRONTEND}/login?login=oauth#")
    assert "verification_status=pending" in response.headers["location"]


def test_callback_service_error_shows_reason_on_login_page():
    use_stub(CallbackStub(error=HTTPException(status_code=403, detail="Account suspended")))
    start_trip()
    response = client.get("/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False)
    assert response.headers["location"] == (
        f"{FRONTEND}/login#" + urlencode({"error": "Account suspended", "next": "/dataset?id=7"})
    )


def test_callback_unexpected_error_goes_to_login_page_not_500():
    use_stub(CallbackStub(error=RuntimeError("database down")))
    start_trip()
    response = client.get("/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False)
    assert response.status_code == 302
    assert response.headers["location"] == (
        f"{FRONTEND}/login#" + urlencode({"error": "ARTPARK login failed", "next": "/dataset?id=7"})
    )


def test_callback_without_nonce_cookie_opens_the_page_logged_out():
    stub = use_stub(CallbackStub())
    start_trip()
    client.cookies.delete("oauth_nonce_keycloak")
    response = client.get("/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False)
    assert response.headers["location"] == f"{FRONTEND}/dataset?id=7"
    assert stub.calls == 0


def test_callback_passes_the_nonce_to_the_service():
    stub = use_stub(CallbackStub(result={"access_token": "a", "refresh_token": "r", "needs_passkey": False}))
    start_trip()
    client.get("/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False)
    assert stub.nonce == "nonce-1"


def test_google_callback_still_needs_code_and_state():
    client.cookies.set("oauth_state_google", "state-1")
    response = client.get("/api/v1/web/auth/oauth/google/callback?state=state-1", follow_redirects=False)
    assert response.status_code == 400


# --- Back-channel logout -------------------------------------------------


class LogoutStub:
    def __init__(self):
        self.sids = []

    def logout_keycloak_session(self, keycloak_sid):
        self.sids.append(keycloak_sid)
        return {"revoked_sessions": 1}


def test_backchannel_logout_ends_the_keycloak_session():
    stub = use_stub(LogoutStub())
    response = client.post(
        "/api/v1/web/auth/oauth/keycloak/backchannel-logout",
        data={"logout_token": make_logout_token()},
    )
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    assert stub.sids == ["kc-session-1"]


@pytest.mark.parametrize("data", [{"logout_token": "not-a-token"}, {}], ids=["bad-token", "missing"])
def test_backchannel_logout_rejects_bad_requests(data):
    stub = use_stub(LogoutStub())
    response = client.post("/api/v1/web/auth/oauth/keycloak/backchannel-logout", data=data)
    assert response.status_code in (400, 422)
    assert stub.sids == []


def test_logout_route_passes_on_keycloak_logout_url():
    class Stub:
        def logout(self, refresh_token, access_token=None):
            return {"logged_out": True, "logout_url": "https://keycloak.test/logout"}

    use_stub(Stub())
    client.cookies.set(web.REFRESH_COOKIE_NAME, "refresh-token")
    response = client.post("/api/v1/web/auth/logout", json={})
    assert response.json() == {"logged_out": True, "logout_url": "https://keycloak.test/logout"}


def test_logout_route_without_cookie_uses_the_access_token():
    seen = {}

    class Stub:
        def logout(self, refresh_token, access_token=None):
            seen["args"] = (refresh_token, access_token)
            return {"logged_out": True, "logout_url": "https://keycloak.test/logout"}

    use_stub(Stub())
    response = client.post(
        "/api/v1/web/auth/logout", json={}, headers={"Authorization": "Bearer access-token"}
    )
    assert response.json()["logout_url"] == "https://keycloak.test/logout"
    assert seen["args"] == (None, "access-token")
