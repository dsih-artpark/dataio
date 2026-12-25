"""
Tests for ARTPARK single sign-on (Keycloak) in DataIO.

No Keycloak or database is needed:
- the real python-keycloak client is used with its network calls faked
  (`FakeKeycloak`), so its token checks run for real;
- tokens are signed with test RSA keys listed by the fake certs endpoint;
- the router tests swap WebAuthService for small stubs (same style as test_web_oauth_router.py).

Covers:
- set-up: the login is off without the client secret,
- login and logout links (silent login adds prompt=none, values URL-encoded),
- ID token checks (signature, audience, issuer, expiry, nonce, sid) and logout token checks,
- a user Keycloak has not approved gets the "pending approval" message,
- the Keycloak login service (verified email only, no passkey screen, sid kept,
  Keycloak refresh token handed to the router for its cookie, never saved),
- SSO approval: Keycloak-approved users skip DataIO's email-domain check;
  rejected and suspended users stay blocked,
- token refresh asks Keycloak: ended session or disabled user is logged out,
  Keycloak down keeps the session,
- logout ends the Keycloak session from the server and gives Keycloak's logout
  page only for SSO sessions,
- the Keycloak refresh token lives in an HttpOnly cookie: set on login, sent on
  refresh and logout, cleared on logout, never in a JSON reply,
- start: silent shortcut when already logged in, unsafe `next` values,
- callback: silent failure, bad state and errors never show an error page,
- sign-in email: sent for a new login, not when a link only continues the same session,
- callback: only a cancel (access_denied) keeps the session; any other error ends it,
- back-channel logout ends only the matching Keycloak session.
"""

from __future__ import annotations

import importlib
import inspect
import json
import logging
import os
import time
from unittest.mock import MagicMock
from urllib.parse import urlencode

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import HTTPException
from fastapi.testclient import TestClient
from jwcrypto import jwk
from keycloak import KeycloakOpenID
from keycloak.exceptions import KeycloakConnectionError, KeycloakPostError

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
jwt_module = importlib.import_module("dataio.api.auth.jwt")
WebAuthService = web.WebAuthService

client = TestClient(app)

KC_URL = "http://keycloak.test"
ISSUER = f"{KC_URL}/realms/artpark"
CLIENT_ID = "dataio"
FRONTEND = os.environ["FRONTEND_URL"]
LOGOUT_EVENT = "http://schemas.openid.net/event/backchannel-logout"

PRIVATE_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
OTHER_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
KID = "test-key"


def public_jwk(private_key, kid: str) -> dict:
    """The public half of `private_key` as Keycloak's certs endpoint lists it."""
    key = jwk.JWK.from_pyca(private_key.public_key())
    return {**key.export_public(as_dict=True), "kid": kid, "alg": "RS256", "use": "sig"}


def keycloak_error(status: int, error: str = "", description: str = "") -> KeycloakPostError:
    """An error like python-keycloak raises for a refused reply from Keycloak."""
    body = json.dumps({"error": error, "error_description": description}).encode()
    return KeycloakPostError(error_message=body, response_code=status, response_body=body)


class FakeKeycloak(KeycloakOpenID):
    """
    The real python-keycloak client with its network calls faked.

    `decode_token` (signature and claim checks) is the library's own code.
    Set `token_reply` / `refresh_reply` / `logout_reply` to a dict to answer,
    or to an exception to raise it.
    """

    def __init__(self):
        super().__init__(
            server_url=f"{KC_URL}/", realm_name="artpark", client_id=CLIENT_ID, client_secret_key="secret"
        )
        self.keys = [public_jwk(PRIVATE_KEY, KID)]
        self.certs_calls = 0
        self.calls = []
        self.token_reply = {"id_token": make_token(), "refresh_token": "kc-refresh-1"}
        self.refresh_reply = {
            "refresh_token": "kc-refresh-2",
            "access_token": keycloak_access_token("kc-session-1"),
        }
        self.logout_reply = {}

    def certs(self):
        self.certs_calls += 1
        return {"keys": list(self.keys)}

    def _answer(self, reply):
        if isinstance(reply, Exception):
            raise reply
        return reply

    def token(self, **kwargs):
        self.calls.append(("token", kwargs))
        return self._answer(self.token_reply)

    def refresh_token(self, refresh_token, grant_type="refresh_token"):
        self.calls.append(("refresh", refresh_token))
        return self._answer(self.refresh_reply)

    def logout(self, refresh_token):
        self.calls.append(("logout", refresh_token))
        return self._answer(self.logout_reply)


def keycloak_access_token(sid: str) -> str:
    """A Keycloak-style access token; DataIO only reads its `sid` from a refresh reply."""
    return jwt.encode({"sid": sid, "sub": "kc-user-1"}, PRIVATE_KEY, algorithm="RS256")


def make_token(key=PRIVATE_KEY, kid=KID, **overrides) -> str:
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
    return jwt.encode(claims, key, algorithm="RS256", headers={"kid": kid})


def make_logout_token(**overrides) -> str:
    """A Keycloak-style back-channel logout token (no exp, no email, has the logout event)."""
    claims = {"exp": None, "email": None, "email_verified": None, "nonce": None, "events": {LOGOUT_EVENT: {}}}
    claims.update(overrides)
    return make_token(**claims)


@pytest.fixture(autouse=True)
def fake_kc(monkeypatch):
    """Turn the ARTPARK login on with test values and a faked Keycloak; reset state after each test."""
    monkeypatch.setattr(keycloak, "KEYCLOAK_URL", KC_URL)
    monkeypatch.setattr(keycloak, "KEYCLOAK_REALM", "artpark")
    monkeypatch.setattr(keycloak, "KEYCLOAK_CLIENT_ID", CLIENT_ID)
    monkeypatch.setattr(keycloak, "KEYCLOAK_CLIENT_SECRET", "secret")
    monkeypatch.setattr(keycloak, "KEYCLOAK_REDIRECT_URI", "http://api.test/callback")
    monkeypatch.setattr(keycloak, "FRONTEND_URL", FRONTEND)
    fake = FakeKeycloak()
    monkeypatch.setattr(keycloak, "_client", lambda: fake)
    yield fake
    app.dependency_overrides.clear()
    client.cookies.clear()


def bare_service() -> WebAuthService:
    """A WebAuthService without its email set-up (not needed here)."""
    service = WebAuthService.__new__(WebAuthService)
    service.logger = logging.getLogger("test")
    return service


# --- Set-up and links ---------------------------------------------------


def test_providers_show_artpark_login_when_configured():
    assert client.get("/api/v1/web/auth/providers").json()["keycloak"] is True


@pytest.mark.parametrize("name", ["KEYCLOAK_URL", "KEYCLOAK_CLIENT_SECRET"])
def test_providers_hide_artpark_login_when_not_configured(monkeypatch, name):
    monkeypatch.setattr(keycloak, name, None)
    assert client.get("/api/v1/web/auth/providers").json()["keycloak"] is False


def test_authorize_url_normal_login_has_no_prompt():
    url = keycloak.authorize_url("state-1", "nonce-1")
    assert url.startswith(f"{ISSUER}/protocol/openid-connect/auth?")
    assert "client_id=dataio" in url and "state=state-1" in url
    assert "nonce=nonce-1" in url
    assert "prompt=" not in url


def test_authorize_url_encodes_its_values():
    url = keycloak.authorize_url("state-1", "nonce-1")
    assert "scope=openid+email+profile" in url
    assert " " not in url
    assert urlencode({"redirect_uri": "http://api.test/callback"}) in url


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
    assert "id_token_hint" not in url  # no ID token is kept (same as VBD)
    # Read from the module: a local .env can set its own FRONTEND_URL.
    assert urlencode({"post_logout_redirect_uri": f"{keycloak.FRONTEND_URL}/"}) in url


# --- ID token -----------------------------------------------------------


def test_exchange_code_returns_checked_claims_and_tokens(fake_kc):
    login = keycloak.exchange_code("code-1", "nonce-1")
    assert login.claims["sub"] == "kc-user-1"
    assert login.claims["sid"] == "kc-session-1"
    assert login.refresh_token == "kc-refresh-1"
    name, kwargs = fake_kc.calls[0]
    assert name == "token"
    assert kwargs["grant_type"] == "authorization_code"
    assert kwargs["code"] == "code-1"
    assert kwargs["redirect_uri"] == "http://api.test/callback"


@pytest.mark.parametrize(
    "reply",
    [
        keycloak_error(400, "invalid_grant", "Code not valid"),
        {"access_token": "no-id-token"},
        KeycloakConnectionError("Can't connect to server"),
        keycloak_error(500, "unknown_error"),
        TypeError("Unexpected response type"),
    ],
    ids=["bad-code", "no-id-token", "keycloak-down", "keycloak-500", "not-json"],
)
def test_exchange_code_bad_reply_is_400(fake_kc, reply):
    fake_kc.token_reply = reply
    with pytest.raises(HTTPException) as exc:
        keycloak.exchange_code("code-1", "nonce-1")
    assert exc.value.status_code == 400
    assert exc.value.detail == keycloak.LOGIN_FAILED


def test_exchange_code_non_json_reply_is_400(fake_kc):
    fake_kc.token_reply = b"<html>proxy error</html>"
    with pytest.raises(HTTPException) as exc:
        keycloak.exchange_code("code-1", "nonce-1")
    assert exc.value.status_code == 400


@pytest.mark.parametrize(
    "reply, logged",
    [
        (keycloak_error(401, "unauthorized_client", "Invalid client credentials"), "HTTP 401"),
        (keycloak_error(403, "forbidden"), "HTTP 403"),
        (keycloak_error(404, "not_found"), "HTTP 404"),
        (keycloak_error(503, "unavailable"), "HTTP 503"),
        (KeycloakConnectionError("Can't connect to server"), "KeycloakConnectionError"),
        (TypeError("Unexpected response type"), "unexpected reply"),
        (b"<html>proxy error</html>", "not JSON"),
    ],
    ids=["wrong-secret", "forbidden", "wrong-realm-or-url", "keycloak-503", "unreachable", "odd-reply", "not-json"],
)
def test_exchange_code_setup_or_keycloak_problem_is_logged(fake_kc, caplog, reply, logged):
    # The user only sees "login failed": without a log line a wrong secret is hard to find.
    fake_kc.token_reply = reply
    with caplog.at_level(logging.WARNING, logger=keycloak.__name__):
        with pytest.raises(HTTPException) as exc:
            keycloak.exchange_code("code-1", "nonce-1")
    assert exc.value.detail == keycloak.LOGIN_FAILED
    assert len(caplog.records) == 1
    assert logged in caplog.text


def test_exchange_code_log_names_the_settings_but_never_the_values(fake_kc, caplog, monkeypatch):
    monkeypatch.setattr(keycloak, "KEYCLOAK_CLIENT_SECRET", "top-secret-value")
    fake_kc.token_reply = keycloak_error(401, "unauthorized_client", "Invalid client credentials")
    with caplog.at_level(logging.DEBUG, logger=keycloak.__name__):
        with pytest.raises(HTTPException):
            keycloak.exchange_code("private-code", "nonce-1")
    assert "KEYCLOAK_CLIENT_SECRET" in caplog.text
    assert "top-secret-value" not in caplog.text
    assert "private-code" not in caplog.text


@pytest.mark.parametrize("description", ["Code not valid", "User disabled"])
def test_exchange_code_refused_for_the_user_is_not_logged_as_setup_problem(fake_kc, caplog, description):
    fake_kc.token_reply = keycloak_error(400, "invalid_grant", description)
    with caplog.at_level(logging.WARNING, logger=keycloak.__name__):
        with pytest.raises(HTTPException):
            keycloak.exchange_code("code-1", "nonce-1")
    assert caplog.records == []


@pytest.mark.parametrize("description", ["User disabled", "Account is not enabled", "User not approved"])
def test_exchange_code_not_approved_user_gets_pending_message(fake_kc, description):
    fake_kc.token_reply = keycloak_error(400, "invalid_grant", description)
    with pytest.raises(HTTPException) as exc:
        keycloak.exchange_code("code-1", "nonce-1")
    assert exc.value.status_code == 403
    assert exc.value.detail == keycloak.PENDING_APPROVAL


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
        make_token(kid="unknown-key"),
        jwt.encode({"iss": ISSUER, "aud": CLIENT_ID, "sub": "x"}, "hmac-secret", algorithm="HS256"),
        "not-a-token",
    ],
    ids=[
        "wrong-signature", "wrong-audience", "wrong-issuer", "expired", "no-sub", "no-nonce", "wrong-nonce",
        "no-sid", "empty-sid", "unknown-key", "hs256", "garbage",
    ],
)
def test_exchange_code_rejects_bad_id_tokens(fake_kc, token):
    fake_kc.token_reply = {"id_token": token, "refresh_token": "kc-refresh-1"}
    with pytest.raises(HTTPException) as exc:
        keycloak.exchange_code("code-1", "nonce-1")
    assert exc.value.status_code == 400


def test_exchange_code_allows_small_clock_difference(fake_kc):
    # Keycloak's clock 5s ahead: the token's iat is in the future, still accepted.
    fake_kc.token_reply = {"id_token": make_token(iat=int(time.time()) + 5)}
    assert keycloak.exchange_code("code-1", "nonce-1").claims["sub"] == "kc-user-1"



def test_signing_keys_come_from_keycloak(fake_kc):
    keycloak.exchange_code("code-1", "nonce-1")
    assert fake_kc.certs_calls == 1

# --- Refresh and server logout -----------------------------------------


def test_refresh_returns_new_tokens(fake_kc):
    fresh = keycloak.refresh("kc-refresh-1")
    assert fresh == "kc-refresh-2"
    assert fake_kc.calls == [("refresh", "kc-refresh-1")]


@pytest.mark.parametrize(
    "reply",
    [
        keycloak_error(400, "invalid_grant", "Session not active"),
        keycloak_error(400, "invalid_grant", "User disabled"),
    ],
    ids=["logged-out", "user-disabled"],
)
def test_refresh_refused_means_session_ended(fake_kc, reply):
    fake_kc.refresh_reply = reply
    with pytest.raises(keycloak.KeycloakSessionEnded):
        keycloak.refresh("kc-refresh-1")


@pytest.mark.parametrize(
    "reply",
    [
        KeycloakConnectionError("Can't connect to server"),
        keycloak_error(503, "unavailable"),
        {"access_token": "no-refresh-token"},
        TypeError("Unexpected response type"),
        b"<html>maintenance</html>",
        keycloak_error(401, "unauthorized_client", "Invalid client secret"),
        keycloak_error(403, "forbidden"),
        keycloak_error(404, "not_found"),
        keycloak_error(429, "too_many_requests"),
        keycloak_error(400, "invalid_request"),
        KeycloakPostError(error_message=b"oops", response_code=400, response_body=b"<html>proxy</html>"),
    ],
    ids=[
        "unreachable", "keycloak-503", "no-refresh-token", "odd-reply", "not-json",
        "wrong-client-secret", "forbidden", "wrong-realm-or-url", "rate-limited",
        "400-not-invalid-grant", "400-not-json",
    ],
)
def test_refresh_keycloak_trouble_is_unavailable(fake_kc, reply):
    fake_kc.refresh_reply = reply
    with pytest.raises(keycloak.KeycloakUnavailable):
        keycloak.refresh("kc-refresh-1")


@pytest.mark.parametrize(
    "reply, ended",
    [
        ({}, True),
        (keycloak_error(400, "invalid_grant", "Session not active"), True),
        (KeycloakConnectionError("Can't connect to server"), False),
        (keycloak_error(502, "bad_gateway"), False),
        (keycloak_error(401, "unauthorized_client"), False),
    ],
    ids=["ended", "already-ended", "unreachable", "keycloak-502", "bad-client-secret"],
)
def test_end_session_never_raises(fake_kc, reply, ended):
    fake_kc.logout_reply = reply
    assert keycloak.end_session("kc-refresh-1") is ended


def test_refresh_keeps_the_same_keycloak_session(fake_kc):
    assert keycloak.refresh("kc-refresh-1", expected_sid="kc-session-1") == "kc-refresh-2"


def test_refresh_with_another_keycloak_sessions_token_is_refused(fake_kc):
    fake_kc.refresh_reply["access_token"] = keycloak_access_token("someone-elses-session")
    with pytest.raises(keycloak.KeycloakSessionMismatch):
        keycloak.refresh("kc-refresh-1", expected_sid="kc-session-1")


def test_refresh_reads_session_state_when_tokens_have_no_sid(fake_kc):
    fake_kc.refresh_reply = {"refresh_token": "kc-refresh-2", "session_state": "someone-elses-session"}
    with pytest.raises(keycloak.KeycloakSessionMismatch):
        keycloak.refresh("kc-refresh-1", expected_sid="kc-session-1")


def test_refresh_without_any_session_id_is_not_refused(fake_kc, caplog):
    fake_kc.refresh_reply = {"refresh_token": "kc-refresh-2", "access_token": "not-a-jwt"}
    with caplog.at_level(logging.WARNING, logger=keycloak.__name__):
        assert keycloak.refresh("kc-refresh-1", expected_sid="kc-session-1") == "kc-refresh-2"
    assert "no session id" in caplog.text


def test_refresh_refused_for_a_setup_problem_is_logged(fake_kc, caplog):
    fake_kc.refresh_reply = keycloak_error(401, "unauthorized_client")
    with caplog.at_level(logging.WARNING, logger=keycloak.__name__):
        with pytest.raises(keycloak.KeycloakUnavailable):
            keycloak.refresh("kc-refresh-1")
    assert "HTTP 401" in caplog.text


def test_refresh_refused_for_the_user_is_not_logged_as_setup_problem(fake_kc, caplog):
    fake_kc.refresh_reply = keycloak_error(400, "invalid_grant", "Session not active")
    with caplog.at_level(logging.WARNING, logger=keycloak.__name__):
        with pytest.raises(keycloak.KeycloakSessionEnded):
            keycloak.refresh("kc-refresh-1")
    assert "check the DataIO client set-up" not in caplog.text


def test_end_session_without_token_does_not_call_keycloak(fake_kc):
    assert keycloak.end_session(None) is False
    assert fake_kc.calls == []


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


def login_result(claims: dict) -> keycloak.LoginResult:
    return keycloak.LoginResult(claims=claims, refresh_token="kc-refresh-1")


def test_complete_keycloak_oauth_skips_passkey_and_keeps_sid(monkeypatch):
    monkeypatch.setattr(keycloak, "exchange_code", lambda code, nonce: login_result({
        "sub": "kc-user-1", "email": "Ravi@ArtPark.in", "email_verified": True, "sid": "kc-session-1",
    }))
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
    # Keycloak approved the user: DataIO's email-domain check is skipped.
    assert seen["approved_upstream"] is True
    # Keycloak's refresh token goes back to the router (for its cookie), not to the database.
    assert result["keycloak_refresh_token"] == "kc-refresh-1"
    assert "keycloak_refresh_token" not in seen


def test_complete_keycloak_oauth_gives_no_keycloak_token_without_a_dataio_session(monkeypatch):
    monkeypatch.setattr(keycloak, "exchange_code", lambda code, nonce: login_result({
        "sub": "kc-user-1", "email": "ravi@artpark.in", "email_verified": True, "sid": "kc-session-1",
    }))
    service = bare_service()
    monkeypatch.setattr(
        service, "_finalize_oauth_login", lambda **kwargs: {"verification_status": "pending"}
    )
    result = service.complete_keycloak_oauth(code="code-1", nonce="nonce-1")
    assert "keycloak_refresh_token" not in result


@pytest.mark.parametrize("claims", [
    {"sub": "kc-user-1", "email": "ravi@artpark.in", "email_verified": False},
    {"sub": "kc-user-1", "email": "ravi@artpark.in"},
    {"sub": "kc-user-1", "email_verified": True},
], ids=["unverified", "no-verified-claim", "no-email"])
def test_complete_keycloak_oauth_needs_a_verified_email(monkeypatch, claims):
    monkeypatch.setattr(keycloak, "exchange_code", lambda code, nonce: login_result(claims))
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


def test_end_browser_session_revokes_and_records_the_reason(monkeypatch):
    revoked, events = [], []
    monkeypatch.setattr(auth_service_module, "revoke_session", lambda token: revoked.append(token) or True)
    monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kw: events.append(kw))
    bare_service().end_browser_session("old-session", reason="replaced_by_artpark_login")
    assert revoked == ["old-session"]
    assert events[0]["details"] == {"reason": "replaced_by_artpark_login"}


def test_end_browser_session_never_raises(monkeypatch):
    def broken(token):
        raise RuntimeError("database down")

    monkeypatch.setattr(auth_service_module, "revoke_session", broken)
    bare_service().end_browser_session("old-session", reason="artpark_login_failed")
    bare_service().end_browser_session(None, reason="artpark_login_failed")


def test_logout_ends_keycloak_session_from_the_server(monkeypatch, fake_kc):
    monkeypatch.setattr(
        auth_service_module, "find_session_for_logout", lambda refresh, access=None: FakeSession("kc-session-1")
    )
    monkeypatch.setattr(auth_service_module, "revoke_session", lambda token: True)
    monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kwargs: None)
    result = bare_service().logout("refresh-token", keycloak_refresh_token="kc-refresh-1")
    assert ("logout", "kc-refresh-1") in fake_kc.calls
    assert result["logout_url"] == keycloak.logout_url()


def test_sso_logout_without_keycloak_cookie_still_gives_keycloak_page(monkeypatch, fake_kc):
    monkeypatch.setattr(
        auth_service_module, "find_session_for_logout", lambda refresh, access=None: FakeSession("kc-session-1")
    )
    monkeypatch.setattr(auth_service_module, "revoke_session", lambda token: True)
    monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kwargs: None)
    result = bare_service().logout("refresh-token")
    assert fake_kc.calls == []
    assert result["logout_url"] == keycloak.logout_url()


def test_logout_still_gives_keycloak_page_when_keycloak_is_down(monkeypatch, fake_kc):
    fake_kc.logout_reply = KeycloakConnectionError("Can't connect to server")
    monkeypatch.setattr(
        auth_service_module, "find_session_for_logout", lambda refresh, access=None: FakeSession("kc-session-1")
    )
    monkeypatch.setattr(auth_service_module, "revoke_session", lambda token: True)
    monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kwargs: None)
    result = bare_service().logout("refresh-token", keycloak_refresh_token="kc-refresh-1")
    assert result["logged_out"] is True
    assert result["logout_url"] == keycloak.logout_url()


def test_otp_session_logout_does_not_call_keycloak(monkeypatch, fake_kc):
    monkeypatch.setattr(auth_service_module, "find_session_for_logout", lambda refresh, access=None: FakeSession(None))
    monkeypatch.setattr(auth_service_module, "revoke_session", lambda token: True)
    monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kwargs: None)
    result = bare_service().logout("refresh-token", keycloak_refresh_token="stale-kc-cookie")
    assert result == {"logged_out": True}
    assert fake_kc.calls == []


# --- Token refresh checks Keycloak ---------------------------------------


class RefreshHarness:
    """Runs `refresh_tokens` with the database parts faked. Records what happened."""

    def __init__(self, monkeypatch, db_session):
        self.revoked = []
        self.renewed = []
        self.events = []
        user = auth_service_module.User(email="ravi@artpark.in", verification_status="verified", is_group=False)
        users = MagicMock()
        users.query.return_value.filter.return_value.first.return_value = user
        monkeypatch.setattr(auth_service_module, "enforce_rate_limit", lambda *a, **k: None)
        monkeypatch.setattr(auth_service_module, "validate_refresh_token", lambda token: db_session)
        monkeypatch.setattr(auth_service_module, "DBSession", lambda: users)
        monkeypatch.setattr(auth_service_module, "has_passkey", lambda email: True)
        monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kw: self.events.append(kw))
        monkeypatch.setattr(
            auth_service_module, "revoke_session_record", lambda email, sid: self.revoked.append(sid) or True
        )

        def renew(session_id, jti, expires_at, previous, user_agent=None, ip_address=None):
            self.renewed.append(session_id)
            return True

        monkeypatch.setattr(auth_service_module, "renew_session", renew)

    def run(self, keycloak_cookie="kc-refresh-1", **kwargs):
        return bare_service().refresh_tokens(
            "dataio-refresh-token", keycloak_refresh_token=keycloak_cookie, **kwargs
        )


def test_refresh_gives_keycloak_new_token_for_the_cookie(monkeypatch, fake_kc):
    harness = RefreshHarness(monkeypatch, FakeSession("kc-session-1"))
    result = harness.run()
    assert result["access_token"]
    assert fake_kc.calls == [("refresh", "kc-refresh-1")]
    assert result["keycloak_refresh_token"] == "kc-refresh-2"
    assert harness.renewed == ["session-1"]
    assert harness.revoked == []


@pytest.mark.parametrize(
    "reply",
    [keycloak_error(400, "invalid_grant", "Session not active"), keycloak_error(400, "invalid_grant", "User disabled")],
    ids=["logged-out-in-keycloak", "disabled-in-keycloak"],
)
def test_refresh_ends_dataio_session_when_keycloak_says_ended(monkeypatch, fake_kc, reply):
    fake_kc.refresh_reply = reply
    harness = RefreshHarness(monkeypatch, FakeSession("kc-session-1"))
    with pytest.raises(HTTPException) as exc:
        harness.run()
    assert exc.value.status_code == 401
    # A code the web app uses to show "Your ARTPARK session has ended" on the login page.
    assert exc.value.detail["code"] == "artpark_session_ended"
    assert harness.revoked == ["session-1"]
    assert harness.renewed == []
    assert harness.events[-1]["details"] == {"reason": "keycloak_session_ended"}


def test_refresh_ends_dataio_session_when_cookie_is_from_another_keycloak_session(monkeypatch, fake_kc):
    fake_kc.refresh_reply["access_token"] = keycloak_access_token("someone-elses-session")
    harness = RefreshHarness(monkeypatch, FakeSession("kc-session-1"))
    with pytest.raises(HTTPException) as exc:
        harness.run()
    assert exc.value.status_code == 401
    assert harness.revoked == ["session-1"]
    assert harness.renewed == []
    assert harness.events[-1]["details"] == {"reason": "keycloak_session_mismatch"}


def test_refresh_keeps_session_when_keycloak_is_down(monkeypatch, fake_kc):
    fake_kc.refresh_reply = KeycloakConnectionError("Can't connect to server")
    harness = RefreshHarness(monkeypatch, FakeSession("kc-session-1"))
    result = harness.run()
    assert result["access_token"]
    assert harness.revoked == []
    assert "keycloak_refresh_token" not in result  # the cookie is kept as it is


def test_refresh_ends_sso_session_without_keycloak_cookie(monkeypatch, fake_kc):
    harness = RefreshHarness(monkeypatch, FakeSession("kc-session-1"))
    with pytest.raises(HTTPException) as exc:
        harness.run(keycloak_cookie=None)
    assert exc.value.status_code == 401
    assert harness.revoked == ["session-1"]
    assert fake_kc.calls == []
    assert harness.events[-1]["details"] == {"reason": "no_keycloak_token"}


def test_refresh_of_otp_session_does_not_call_keycloak(monkeypatch, fake_kc):
    harness = RefreshHarness(monkeypatch, FakeSession(None))
    result = harness.run(keycloak_cookie="stale-kc-cookie")
    assert result["access_token"]
    assert fake_kc.calls == []
    assert "keycloak_refresh_token" not in result


def test_refresh_keeps_session_when_keycloak_refuses_for_a_setup_problem(monkeypatch, fake_kc):
    # A wrong client secret must not log every ARTPARK user out.
    fake_kc.refresh_reply = keycloak_error(401, "unauthorized_client", "Invalid client secret")
    harness = RefreshHarness(monkeypatch, FakeSession("kc-session-1"))
    result = harness.run()
    assert result["access_token"]
    assert harness.revoked == []


def test_refresh_that_lost_a_race_says_so(monkeypatch, fake_kc):
    harness = RefreshHarness(monkeypatch, FakeSession(None))
    monkeypatch.setattr(auth_service_module, "renew_session", lambda *a, **k: False)
    with pytest.raises(HTTPException) as exc:
        harness.run(keycloak_cookie=None)
    assert exc.value.status_code == 401
    assert exc.value.detail["code"] == "refresh_superseded"


class RefusedRefresh:
    """Runs `refresh_tokens` for a token `validate_refresh_token` refuses."""

    def __init__(self, monkeypatch, why, row=None):
        self.events = []
        monkeypatch.setattr(auth_service_module, "enforce_rate_limit", lambda *a, **k: None)
        monkeypatch.setattr(auth_service_module, "validate_refresh_token", lambda token: None)
        monkeypatch.setattr(auth_service_module, "explain_refresh_failure", lambda token: (why, row))
        monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kw: self.events.append(kw))

    def run(self):
        with pytest.raises(HTTPException) as exc:
            bare_service().refresh_tokens("old-refresh-token")
        assert exc.value.status_code == 401
        return exc.value.detail


def test_refresh_of_sso_session_ended_by_artpark_logout_says_artpark(monkeypatch):
    # The back-channel logout revoked the row; the user should hear why.
    refused = RefusedRefresh(
        monkeypatch, jwt_module.REFRESH_REVOKED, FakeSession("kc-session-1", revoked_at="now")
    )
    assert refused.run() == auth_service_module.ARTPARK_SESSION_ENDED
    assert refused.events[-1]["details"]["why"] == "revoked"


def test_refresh_of_revoked_otp_session_gets_the_plain_message(monkeypatch):
    refused = RefusedRefresh(monkeypatch, jwt_module.REFRESH_REVOKED, FakeSession(None, revoked_at="now"))
    assert refused.run() == "Invalid or expired refresh token"


def test_refresh_with_a_replaced_token_says_superseded(monkeypatch):
    refused = RefusedRefresh(monkeypatch, jwt_module.REFRESH_SUPERSEDED)
    assert refused.run()["code"] == "refresh_superseded"


def test_refresh_with_a_bad_token_gets_the_plain_message(monkeypatch):
    refused = RefusedRefresh(monkeypatch, jwt_module.REFRESH_INVALID)
    assert refused.run() == "Invalid or expired refresh token"


# --- SSO approval (Keycloak approves, DataIO domain rule skipped) ---------


class FakeQuery:
    """`query(...).filter(...).first()` returns the given value."""

    def __init__(self, result):
        self.result = result

    def filter(self, *args):
        return self

    def first(self):
        return self.result


class FakeDB:
    """A tiny stand-in for a SQLAlchemy session: no OAuth link yet, maybe one user."""

    def __init__(self, user=None):
        self.user = user
        self.commits = 0

    def query(self, model):
        if model is auth_service_module.OAuthIdentity:
            return FakeQuery(None)
        return FakeQuery(self.user)

    def add(self, obj):
        self.user = obj

    def commit(self):
        self.commits += 1

    def refresh(self, obj):
        pass

    def close(self):
        pass


def resolve(monkeypatch, db, email, approved_upstream):
    events = []
    monkeypatch.setattr(auth_service_module, "DBSession", lambda: db)
    monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kw: events.append(kw))
    user, _, message = bare_service()._resolve_oauth_user(
        provider="keycloak",
        provider_user_id="kc-user-1",
        candidate_emails=[(email, True)],
        source="keycloak_oauth",
        approved_upstream=approved_upstream,
    )
    return user, message, events


@pytest.mark.parametrize("email", ["ravi@gmail.com", "ravi@who.int", "ravi@artpark.in"])
def test_new_sso_user_starts_verified_whatever_the_domain(monkeypatch, email):
    user, message, _ = resolve(monkeypatch, FakeDB(), email, approved_upstream=True)
    assert user.verification_status == "verified"
    assert user.verified_by == auth_service_module.SSO_APPROVER
    assert user.verified_at is not None
    assert message is None


def test_new_non_sso_user_with_personal_email_is_still_pending(monkeypatch):
    user, message, _ = resolve(monkeypatch, FakeDB(), "ravi@gmail.com", approved_upstream=False)
    assert user.verification_status == "pending"
    assert user.verified_by is None
    assert message


def test_sso_login_verifies_an_existing_pending_user(monkeypatch):
    db = FakeDB(user=auth_service_module.User(email="ravi@gmail.com", verification_status="pending"))
    user, message, events = resolve(monkeypatch, db, "ravi@gmail.com", approved_upstream=True)
    assert user.verification_status == "verified"
    assert user.verified_by == auth_service_module.SSO_APPROVER
    assert db.commits == 1
    assert message is None
    assert events[-1]["event_type"] == "user.sso_approve"


def test_non_sso_login_leaves_a_pending_user_pending(monkeypatch):
    db = FakeDB(user=auth_service_module.User(email="ravi@gmail.com", verification_status="pending"))
    user, _, _ = resolve(monkeypatch, db, "ravi@gmail.com", approved_upstream=False)
    assert user.verification_status == "pending"
    assert db.commits == 0


def test_sso_login_does_not_undo_a_rejection(monkeypatch):
    db = FakeDB(user=auth_service_module.User(email="ravi@gmail.com", verification_status="rejected"))
    user, _, events = resolve(monkeypatch, db, "ravi@gmail.com", approved_upstream=True)
    assert user.verification_status == "rejected"
    assert db.commits == 0
    assert events == []


def test_sso_login_keeps_suspended_user_blocked(monkeypatch):
    # Even once SSO has verified them, a suspended user may not log in.
    suspended = auth_service_module.User(
        email="ravi@gmail.com", verification_status="verified", suspended_at="2026-01-01", is_group=False
    )
    service = bare_service()
    monkeypatch.setattr(service, "_resolve_oauth_user", lambda **kw: (suspended, "ravi@gmail.com", None))
    monkeypatch.setattr(service, "_upsert_oauth_identity", lambda **kw: None)
    monkeypatch.setattr(service, "_create_auth_payload", lambda **kw: pytest.fail("no session for a suspended user"))
    db = MagicMock()
    db.query.return_value.filter.return_value.first.return_value = suspended
    monkeypatch.setattr(auth_service_module, "DBSession", lambda: db)
    monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kw: None)
    with pytest.raises(HTTPException) as exc:
        service._finalize_oauth_login(
            provider="keycloak",
            provider_user_id="kc-user-1",
            candidate_emails=[("ravi@gmail.com", True)],
            provider_email="ravi@gmail.com",
            approved_upstream=True,
        )
    assert exc.value.status_code == 403

# --- Start route --------------------------------------------------------


class StartStub:
    def __init__(self):
        self.calls = []
        self.nonces = []

    def get_oauth_authorize_url(self, provider, state, silent=False, nonce=None):
        self.calls.append({"provider": provider, "silent": silent})
        self.nonces.append(nonce)
        return "https://keycloak.test/login"


def use_stub(stub):
    app.dependency_overrides[WebAuthService] = lambda: stub
    return stub


def test_silent_start_with_any_session_still_asks_keycloak():
    # Only Keycloak knows who is logged in to ARTPARK now. An old DataIO session
    # (ARTPARK or not) may be another person, or a Keycloak session that ended.
    stub = use_stub(StartStub())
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
    use_stub(StartStub())
    response = client.get(
        "/api/v1/web/auth/oauth/keycloak/start",
        params={"silent": "1", "next": bad_next},
        follow_redirects=False,
    )
    next_cookie = [c for c in response.headers.get_list("set-cookie") if c.startswith("oauth_next_keycloak=")]
    assert next_cookie and next_cookie[0].startswith('oauth_next_keycloak="/datasets";')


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
        self.ended = []
        self.end_reasons = []

    def end_browser_session(self, refresh_token, reason):
        self.ended.append(refresh_token)
        self.end_reasons.append(reason)

    def complete_keycloak_oauth(
        self, code, nonce, user_agent=None, ip_address=None, current_refresh_token=None
    ):
        self.calls += 1
        self.nonce = nonce
        self.current_refresh_token = current_refresh_token
        if self.error:
            raise self.error
        return self.result


def start_trip(next_page="/dataset?id=7"):
    client.cookies.set("oauth_state_keycloak", "state-1")
    client.cookies.set("oauth_next_keycloak", next_page)
    client.cookies.set("oauth_nonce_keycloak", "nonce-1")


def set_cookies(response) -> list[str]:
    return response.headers.get_list("set-cookie")


def cleared(response, name) -> bool:
    return any(c.startswith(f"{name}=") and "max-age=0" in c.lower() for c in set_cookies(response))


def test_callback_cancelled_opens_the_wanted_page_and_keeps_the_session():
    stub = use_stub(CallbackStub())
    start_trip()
    client.cookies.set(web.REFRESH_COOKIE_NAME, "someones-session")
    response = client.get(
        "/api/v1/web/auth/oauth/keycloak/callback?error=access_denied&state=state-1", follow_redirects=False
    )
    assert response.status_code == 302
    assert response.headers["location"] == f"{FRONTEND}/dataset?id=7"
    assert stub.calls == 0
    assert stub.ended == []
    assert not cleared(response, web.REFRESH_COOKIE_NAME)
    assert not cleared(response, web.KEYCLOAK_COOKIE_NAME)


def assert_failed_login(response, stub):
    """The login page with the general error, and nobody logged in any more."""
    assert response.status_code == 302
    assert response.headers["location"] == (
        f"{FRONTEND}/login?login=oauth#" + urlencode({"error": "artpark_login_failed", "next": "/dataset?id=7"})
    )
    assert stub.calls == 0
    assert stub.ended == ["someone-elses-session"]
    assert stub.end_reasons == ["artpark_login_failed"]
    for name in (web.REFRESH_COOKIE_NAME, web.KEYCLOAK_COOKIE_NAME, "oauth_state_keycloak", "oauth_nonce_keycloak"):
        assert cleared(response, name), name


@pytest.mark.parametrize(
    "query, logged",
    [
        ("error=server_error", "server_error"),
        ("error=temporarily_unavailable", "temporarily_unavailable"),
        ("error=invalid_request", "invalid_request"),
        ("error=unauthorized_client", "unauthorized_client"),
        ("error=invalid_scope", "invalid_scope"),
        ("error=never_seen_before", "never_seen_before"),
        ("error=server_error&code=c-1", "server_error"),
        ("", "missing code"),
        ("code=", "missing code"),
    ],
    ids=[
        "server-error", "unavailable", "invalid-request", "unauthorized-client", "invalid-scope",
        "unknown-error", "error-with-code", "no-code", "empty-code",
    ],
)
def test_callback_failed_login_ends_the_session_and_says_so(caplog, query, logged):
    # Only access_denied is a cancel. After any other error the session in this
    # browser may be another person's, so it must not simply go on.
    stub = use_stub(CallbackStub())
    start_trip()
    client.cookies.set(web.REFRESH_COOKIE_NAME, "someone-elses-session")
    with caplog.at_level(logging.WARNING, logger=web.__name__):
        response = client.get(
            f"/api/v1/web/auth/oauth/keycloak/callback?state=state-1&{query}", follow_redirects=False
        )
    assert_failed_login(response, stub)
    assert logged in caplog.text


def test_callback_error_text_cannot_fake_or_flood_the_log(caplog):
    use_stub(CallbackStub())
    start_trip()
    with caplog.at_level(logging.WARNING, logger=web.__name__):
        client.get(
            "/api/v1/web/auth/oauth/keycloak/callback",
            params={"state": "state-1", "error": "x\nFAKE LOG LINE" + "y" * 5000},
            follow_redirects=False,
        )
    messages = [r.getMessage() for r in caplog.records if r.name == web.__name__]
    assert len(messages) == 1
    assert "\n" not in messages[0]
    assert len(messages[0]) < 250


def test_callback_success_ends_the_session_this_browser_had():
    # A silent link from another ARTPARK app logs in again each time. The old
    # DataIO session must end, or one more active session is left per click.
    stub = use_stub(CallbackStub(result={"access_token": "a", "refresh_token": "new-r", "needs_passkey": False}))
    start_trip()
    client.cookies.set(web.REFRESH_COOKIE_NAME, "old-session")
    response = client.get("/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False)
    assert stub.ended == ["old-session"]
    assert stub.end_reasons == ["replaced_by_artpark_login"]
    assert f"{web.REFRESH_COOKIE_NAME}=new-r" in response.headers.get("set-cookie", "")


def test_callback_without_a_new_session_keeps_the_old_one():
    # No new session (for example a pending result): nothing takes over, so nothing ends.
    stub = use_stub(CallbackStub(result={"verification_status": "pending", "needs_passkey": False}))
    start_trip()
    client.cookies.set(web.REFRESH_COOKIE_NAME, "old-session")
    client.get("/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False)
    assert stub.ended == []


@pytest.mark.parametrize("error", ["login_required", "interaction_required"])
def test_failed_silent_login_ends_the_session_in_this_browser(error):
    # The browser may hold another person's session: show nobody instead.
    stub = use_stub(CallbackStub())
    start_trip()
    client.cookies.set(web.REFRESH_COOKIE_NAME, "otp-session-of-someone-else")
    response = client.get(
        f"/api/v1/web/auth/oauth/keycloak/callback?error={error}&state=state-1", follow_redirects=False
    )
    assert response.headers["location"] == f"{FRONTEND}/dataset?id=7&login=oauth"
    assert stub.ended == ["otp-session-of-someone-else"]
    assert cleared(response, web.REFRESH_COOKIE_NAME)
    assert cleared(response, web.KEYCLOAK_COOKIE_NAME)
    assert stub.calls == 0


@pytest.mark.parametrize("query", ["code=c-1&state=tab-a-state", "code=c-1", "error=login_required&state=x"],
                         ids=["other-tabs-state", "no-state", "silent-error-wrong-state"])
def test_callback_for_another_login_trip_leaves_everything_alone(query):
    # Two tabs: tab B's start replaced the state cookie, so tab A's callback does
    # not match. Tab B's login cookies and the session must survive.
    stub = use_stub(CallbackStub())
    start_trip()
    client.cookies.set(web.REFRESH_COOKIE_NAME, "someones-session")
    response = client.get(f"/api/v1/web/auth/oauth/keycloak/callback?{query}", follow_redirects=False)
    assert response.status_code == 302
    assert response.headers["location"] == f"{FRONTEND}/datasets"
    assert set_cookies(response) == []
    assert stub.calls == 0
    assert stub.ended == []


def test_callback_success_logs_in_and_opens_the_page():
    use_stub(CallbackStub(result={"access_token": "a", "refresh_token": "r", "needs_passkey": False}))
    start_trip()
    response = client.get("/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False)
    assert response.headers["location"] == f"{FRONTEND}/dataset?id=7&login=oauth"
    assert f"{web.REFRESH_COOKIE_NAME}=r" in response.headers.get("set-cookie", "")


def test_callback_success_puts_keycloak_token_in_an_httponly_cookie():
    use_stub(CallbackStub(result={
        "access_token": "a", "refresh_token": "r", "keycloak_refresh_token": "kc-r", "needs_passkey": False,
    }))
    start_trip()
    response = client.get("/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False)
    cookies = response.headers.get_list("set-cookie")
    keycloak_cookie = [c for c in cookies if c.startswith(f"{web.KEYCLOAK_COOKIE_NAME}=")]
    assert len(keycloak_cookie) == 1
    assert keycloak_cookie[0].startswith(f"{web.KEYCLOAK_COOKIE_NAME}=kc-r;")
    assert "httponly" in keycloak_cookie[0].lower()
    assert "kc-r" not in response.headers["location"]


def test_callback_pending_user_sees_the_pending_message():
    use_stub(CallbackStub(result={"verification_status": "pending", "verification_message": "Waiting"}))
    start_trip()
    response = client.get("/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False)
    assert response.headers["location"].startswith(f"{FRONTEND}/login?login=oauth#")
    assert "verification_status=pending" in response.headers["location"]


@pytest.mark.parametrize(
    "detail, code",
    [
        (keycloak.PENDING_APPROVAL, "artpark_pending_approval"),
        ("This account has been suspended. Please contact an administrator.", "account_suspended"),
        ("Your account approval request was rejected. Please contact support.", "account_rejected"),
        ("ARTPARK account must have a verified email", "artpark_email_unverified"),
        ("Some text we never planned for", "artpark_login_failed"),
        ({"code": "x"}, "artpark_login_failed"),
    ],
    ids=["pending", "suspended", "rejected", "email-unverified", "unknown-text", "not-text"],
)
def test_callback_service_error_sends_a_code_to_the_login_page(detail, code):
    # Only a code goes in the link; the login page has its own text for each.
    stub = use_stub(CallbackStub(error=HTTPException(status_code=403, detail=detail)))
    start_trip()
    client.cookies.set(web.REFRESH_COOKIE_NAME, "someone-elses-session")
    response = client.get("/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False)
    assert response.headers["location"] == (
        f"{FRONTEND}/login?login=oauth#" + urlencode({"error": code, "next": "/dataset?id=7"})
    )
    # Whoever was logged in before must not stay logged in.
    assert stub.ended == ["someone-elses-session"]
    assert cleared(response, web.REFRESH_COOKIE_NAME)


def test_callback_unexpected_error_goes_to_login_page_not_500():
    use_stub(CallbackStub(error=RuntimeError("database down")))
    start_trip()
    response = client.get("/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False)
    assert response.status_code == 302
    assert response.headers["location"] == (
        f"{FRONTEND}/login?login=oauth#" + urlencode({"error": "artpark_login_failed", "next": "/dataset?id=7"})
    )
    assert cleared(response, web.REFRESH_COOKIE_NAME)


def test_every_login_error_code_has_a_message_on_the_login_page():
    from pathlib import Path

    login_form = (
        Path(__file__).resolve().parents[4] / "web/src/components/auth/LoginForm.tsx"
    ).read_text()
    for code in [*web._LOGIN_ERROR_CODES.values(), web.LOGIN_ERROR_FALLBACK]:
        assert f"{code}:" in login_form, code


def test_callback_without_nonce_cookie_is_a_failed_login(caplog):
    stub = use_stub(CallbackStub())
    start_trip()
    client.cookies.delete("oauth_nonce_keycloak")
    client.cookies.set(web.REFRESH_COOKIE_NAME, "someone-elses-session")
    with caplog.at_level(logging.WARNING, logger=web.__name__):
        response = client.get(
            "/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False
        )
    assert_failed_login(response, stub)
    assert "missing nonce cookie" in caplog.text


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
    seen = {}

    class Stub:
        def logout(self, refresh_token, access_token=None, keycloak_refresh_token=None):
            seen["keycloak_refresh_token"] = keycloak_refresh_token
            return {"logged_out": True, "logout_url": "https://keycloak.test/logout"}

    use_stub(Stub())
    client.cookies.set(web.REFRESH_COOKIE_NAME, "refresh-token")
    client.cookies.set(web.KEYCLOAK_COOKIE_NAME, "kc-refresh-1")
    response = client.post("/api/v1/web/auth/logout", json={})
    assert response.json() == {"logged_out": True, "logout_url": "https://keycloak.test/logout"}
    # The Keycloak cookie is sent to the service, then cleared with the DataIO one.
    assert seen["keycloak_refresh_token"] == "kc-refresh-1"
    cleared = " ".join(response.headers.get_list("set-cookie"))
    assert f'{web.KEYCLOAK_COOKIE_NAME}=""' in cleared
    assert f'{web.REFRESH_COOKIE_NAME}=""' in cleared


def test_logout_route_without_cookie_uses_the_access_token():
    seen = {}

    class Stub:
        def logout(self, refresh_token, access_token=None, keycloak_refresh_token=None):
            seen["args"] = (refresh_token, access_token)
            return {"logged_out": True, "logout_url": "https://keycloak.test/logout"}

    use_stub(Stub())
    response = client.post(
        "/api/v1/web/auth/logout", json={}, headers={"Authorization": "Bearer access-token"}
    )
    assert response.json()["logout_url"] == "https://keycloak.test/logout"
    assert seen["args"] == (None, "access-token")


# --- Refresh route --------------------------------------------------------


class RefreshStub:
    def __init__(self, result):
        self.result = result
        self.seen = {}

    def refresh_tokens(self, refresh_token, user_agent=None, ip_address=None, keycloak_refresh_token=None):
        self.seen = {"refresh_token": refresh_token, "keycloak_refresh_token": keycloak_refresh_token}
        return self.result


def test_refresh_route_sends_and_renews_the_keycloak_cookie():
    stub = use_stub(RefreshStub(
        {"access_token": "a", "refresh_token": "r2", "keycloak_refresh_token": "kc-r2"}
    ))
    client.cookies.set(web.REFRESH_COOKIE_NAME, "r1")
    client.cookies.set(web.KEYCLOAK_COOKIE_NAME, "kc-r1")
    response = client.post("/api/v1/web/auth/refresh", json={})
    assert stub.seen == {"refresh_token": "r1", "keycloak_refresh_token": "kc-r1"}
    # Tokens go in cookies only, never in the JSON reply.
    assert response.json() == {"access_token": "a"}
    cookies = " ".join(response.headers.get_list("set-cookie"))
    assert f"{web.KEYCLOAK_COOKIE_NAME}=kc-r2" in cookies
    assert f"{web.REFRESH_COOKIE_NAME}=r2" in cookies


def test_refresh_route_keeps_keycloak_cookie_when_no_new_one():
    use_stub(RefreshStub({"access_token": "a", "refresh_token": "r2"}))
    client.cookies.set(web.REFRESH_COOKIE_NAME, "r1")
    client.cookies.set(web.KEYCLOAK_COOKIE_NAME, "kc-r1")
    response = client.post("/api/v1/web/auth/refresh", json={})
    assert web.KEYCLOAK_COOKIE_NAME not in " ".join(response.headers.get_list("set-cookie"))


# --- Revoking this browser's session (Account > Sessions) --------------------


class RevokeHarness:
    """Runs `revoke_session_by_id` with the database parts faked."""

    def __init__(self, monkeypatch, current):
        self.revoked = []
        monkeypatch.setattr(auth_service_module, "get_current_session", lambda token: current)
        monkeypatch.setattr(
            auth_service_module, "revoke_session_record", lambda email, sid: self.revoked.append(sid) or True
        )
        monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kwargs: None)

    def run(self, session_id="session-1", keycloak_cookie="kc-refresh-1"):
        return bare_service().revoke_session_by_id(
            "ravi@artpark.in",
            session_id,
            current_refresh_token="dataio-refresh-token",
            keycloak_refresh_token=keycloak_cookie,
        )


def test_revoking_this_browsers_sso_session_ends_keycloak_session(monkeypatch, fake_kc):
    harness = RevokeHarness(monkeypatch, FakeSession("kc-session-1"))
    assert harness.run()["revoked"] is True
    assert harness.revoked == ["session-1"]
    assert fake_kc.calls == [("logout", "kc-refresh-1")]


@pytest.mark.parametrize(
    "current, session_id, keycloak_cookie",
    [
        (FakeSession("kc-session-1"), "another-device", "kc-refresh-1"),
        (FakeSession(None), "session-1", "stale-kc-cookie"),
        (FakeSession("kc-session-1"), "session-1", None),
    ],
    ids=["another-device", "otp-session", "no-keycloak-cookie"],
)
def test_revoking_other_sessions_does_not_call_keycloak(monkeypatch, fake_kc, current, session_id, keycloak_cookie):
    harness = RevokeHarness(monkeypatch, current)
    harness.run(session_id=session_id, keycloak_cookie=keycloak_cookie)
    assert harness.revoked == [session_id]
    assert fake_kc.calls == []


def test_revoke_route_passes_both_cookies_and_clears_them():
    seen = {}

    class Stub:
        def list_sessions(self, email, current_refresh_token=None):
            return {"sessions": [{"id": "session-1", "current": True}]}

        def revoke_session_by_id(self, email, session_id, current_refresh_token=None, keycloak_refresh_token=None):
            seen.update(current=current_refresh_token, keycloak=keycloak_refresh_token)
            return {"revoked": True, "session_id": session_id}

    use_stub(Stub())
    app.dependency_overrides[web.get_current_web_user] = lambda: auth_service_module.User(
        email="ravi@artpark.in", is_group=False
    )
    client.cookies.set(web.REFRESH_COOKIE_NAME, "refresh-token")
    client.cookies.set(web.KEYCLOAK_COOKIE_NAME, "kc-refresh-1")
    response = client.delete("/api/v1/web/auth/sessions/session-1")
    assert response.status_code == 200
    assert seen == {"current": "refresh-token", "keycloak": "kc-refresh-1"}
    cleared = " ".join(response.headers.get_list("set-cookie"))
    assert f'{web.KEYCLOAK_COOKIE_NAME}=""' in cleared


# --- Routes that call Keycloak run in a thread --------------------------------


@pytest.mark.parametrize(
    "route",
    ["refresh_tokens", "logout", "revoke_auth_session", "oauth_callback", "keycloak_backchannel_logout"],
)
def test_routes_that_call_keycloak_do_not_block_the_server(route):
    # A plain `def` route runs in FastAPI's thread pool; an `async def` one would
    # hold up every other request while it waits for Keycloak.
    assert not inspect.iscoroutinefunction(getattr(web, route))


# --- Sign-in alert --------------------------------------------------------------


def sign_in_alerts(monkeypatch, browser_session, keycloak_sid="kc-session-1", provider="keycloak"):
    """Runs one OAuth login for ravi@artpark.in and returns the methods named in the emails sent."""
    user = auth_service_module.User(email="ravi@artpark.in", verification_status="verified", is_group=False)
    alerts = []
    service = bare_service()
    users = MagicMock()
    users.query.return_value.filter.return_value.first.return_value = user
    monkeypatch.setattr(service, "_resolve_oauth_user", lambda **kwargs: (user, user.email, None))
    monkeypatch.setattr(auth_service_module, "DBSession", lambda: users)
    monkeypatch.setattr(service, "_upsert_oauth_identity", lambda **kwargs: None)
    monkeypatch.setattr(service, "_create_auth_payload", lambda **kwargs: {"access_token": "a"})
    monkeypatch.setattr(service, "_send_sign_in_alert", lambda **kwargs: alerts.append(kwargs["method"]))
    monkeypatch.setattr(auth_service_module, "record_auth_event", lambda **kwargs: None)
    result = service._finalize_oauth_login(
        provider=provider,
        provider_user_id="kc-user-1",
        candidate_emails=[(user.email, True)],
        provider_email=user.email,
        keycloak_sid=keycloak_sid,
        approved_upstream=True,
        browser_session=browser_session,
    )
    assert result["access_token"] == "a"  # the login itself always goes on
    return alerts


def test_sign_in_alert_says_artpark(monkeypatch):
    assert sign_in_alerts(monkeypatch, browser_session=None) == ["ARTPARK SSO"]


def test_no_sign_in_alert_when_the_login_continues_the_same_session(monkeypatch):
    # A link from another ARTPARK app: same user, same browser, same Keycloak session.
    assert sign_in_alerts(monkeypatch, FakeSession("kc-session-1")) == []


def test_sign_in_alert_for_another_keycloak_session(monkeypatch):
    # The user logged out of ARTPARK and in again.
    assert sign_in_alerts(monkeypatch, FakeSession("kc-session-0")) == ["ARTPARK SSO"]


def test_sign_in_alert_when_the_browser_had_another_users_session(monkeypatch):
    other = FakeSession("kc-session-1")
    other.user_email = "mina@artpark.in"
    assert sign_in_alerts(monkeypatch, other) == ["ARTPARK SSO"]


def test_sign_in_alert_when_the_browser_had_a_non_sso_session(monkeypatch):
    assert sign_in_alerts(monkeypatch, FakeSession(None)) == ["ARTPARK SSO"]


def test_missing_session_ids_never_count_as_the_same_session(monkeypatch):
    # Google and GitHub logins have no Keycloak session id: two Nones are not a match.
    assert sign_in_alerts(monkeypatch, FakeSession(None), keycloak_sid=None, provider="google") == ["Google SSO"]


def test_complete_keycloak_oauth_looks_up_the_browsers_session(monkeypatch):
    monkeypatch.setattr(keycloak, "exchange_code", lambda code, nonce: login_result({
        "sub": "kc-user-1", "email": "ravi@artpark.in", "email_verified": True, "sid": "kc-session-1",
    }))
    current = FakeSession("kc-session-1")
    monkeypatch.setattr(
        auth_service_module, "get_current_session", lambda token: current if token == "old-refresh" else None
    )
    seen = []
    service = bare_service()
    monkeypatch.setattr(
        service, "_finalize_oauth_login", lambda **kwargs: seen.append(kwargs["browser_session"]) or {}
    )
    service.complete_keycloak_oauth(code="c", nonce="n", current_refresh_token="old-refresh")
    service.complete_keycloak_oauth(code="c", nonce="n")
    assert seen == [current, None]


def test_callback_passes_the_browsers_refresh_cookie_to_the_service():
    stub = use_stub(CallbackStub(result={"access_token": "a", "refresh_token": "r", "needs_passkey": False}))
    start_trip()
    client.cookies.set(web.REFRESH_COOKIE_NAME, "old-refresh")
    client.get("/api/v1/web/auth/oauth/keycloak/callback?code=c-1&state=state-1", follow_redirects=False)
    assert stub.current_refresh_token == "old-refresh"
