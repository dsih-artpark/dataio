"""
Tests for the session check on access tokens (immediate logout).

The access token carries its session row id (`sid`). Every request checks that
row, so a logout or revoke (including a Keycloak back-channel logout) stops an
open tab on its next request, not when the 15-minute token expires.

No database is needed: a small fake database answers the user and session lookups.

Covers:
- the access token carries `sid`, and `verify_token` reads it,
- an active session lets the request in,
- a revoked or expired session, or a bad `sid`, gives 401 "Session has ended",
- an older token without `sid` still works until it expires,
- a new login creates a session row and puts its id in the access token,
- a token refresh keeps the same row (renewed in place, nothing revoked),
- a refresh that loses a race with logout gives 401,
- a refresh only renews the row if it still holds the old refresh token,
- logout finds the session even when it is expired or the cookie is missing,
- a refused refresh is explained as invalid, revoked or superseded (lost a race).
"""

from __future__ import annotations

import importlib
import logging
import os
import uuid
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from fastapi.security import HTTPAuthorizationCredentials

os.environ.setdefault("DB_HOST", "localhost")
os.environ.setdefault("DB_PORT", "5432")
os.environ.setdefault("DB_USER", "postgres")
os.environ.setdefault("DB_PASSWORD", "password")
os.environ.setdefault("DB_NAME", "catalogue")
os.environ.setdefault("JWT_SECRET_KEY", "test-secret")

jwt_module = importlib.import_module("dataio.api.auth.jwt")
service_module = importlib.import_module("dataio.api.services.web_auth_service")
User = importlib.import_module("dataio.api.database.models").User

EMAIL = "someone@example.org"
SESSION_ID = str(uuid.uuid4())


class FakeQuery:
    """Returns `result` from `.first()`. Filter conditions are saved in `seen` as SQL text."""

    def __init__(self, result, seen):
        self.result = result
        self.seen = seen

    def filter(self, *args):
        self.seen.extend(str(condition) for condition in args)
        return self

    def first(self):
        return self.result


class FakeDB:
    """
    Answers `query(User)` with the user, and the session lookup with `session_row`.

    The session lookup's filter conditions are kept in `session_filters`, so tests
    can check that the real query asks for a session that is not revoked or expired.
    """

    def __init__(self, user, session_row):
        self.user = user
        self.session_row = session_row
        self.session_filters = []

    def query(self, model):
        if model is User:
            return FakeQuery(self.user, [])
        return FakeQuery(self.session_row, self.session_filters)

    def expunge(self, obj):
        pass

    def close(self):
        pass


def make_user():
    return SimpleNamespace(
        email=EMAIL, is_admin=False, is_group=False, email_verified=True, display_name="Someone",
        verification_status="verified",
    )


@pytest.fixture
def fake_db(monkeypatch):
    """Use a fake database. Set `.session_row` to None to act as a revoked or expired session."""
    db = FakeDB(make_user(), session_row=(SESSION_ID,))
    monkeypatch.setattr(jwt_module, "DBSession", lambda: db)
    monkeypatch.setattr(jwt_module, "ensure_user_can_authenticate", lambda user: None)
    return db


def call_with(token: str):
    creds = HTTPAuthorizationCredentials(scheme="Bearer", credentials=token)
    return jwt_module.get_current_web_user(creds)


# --- Token ---------------------------------------------------------------


def test_access_token_carries_the_session_id():
    token = jwt_module.create_access_token(EMAIL, session_id=SESSION_ID)
    assert jwt_module.verify_token(token).sid == SESSION_ID


def test_access_token_without_session_id_has_no_sid():
    token = jwt_module.create_access_token(EMAIL)
    assert jwt_module.verify_token(token).sid is None


# --- Request check -------------------------------------------------------


def test_active_session_lets_the_request_in(fake_db):
    user = call_with(jwt_module.create_access_token(EMAIL, session_id=SESSION_ID))
    assert user.email == EMAIL


def test_ended_session_is_rejected_at_once(fake_db):
    fake_db.session_row = None  # revoked or expired
    with pytest.raises(HTTPException) as exc:
        call_with(jwt_module.create_access_token(EMAIL, session_id=SESSION_ID))
    assert exc.value.status_code == 401
    assert exc.value.detail.endswith("Session has ended")


def test_session_check_asks_for_not_revoked_and_not_expired(fake_db):
    # The fake database ignores filters, so check the conditions the real query sends.
    call_with(jwt_module.create_access_token(EMAIL, session_id=SESSION_ID))
    assert "sessions.revoked_at IS NULL" in fake_db.session_filters
    assert any(f.startswith("sessions.expires_at >") for f in fake_db.session_filters)


@pytest.mark.parametrize("bad_sid", ["not-a-uuid", ""], ids=["garbage", "empty"])
def test_bad_session_id_is_rejected(fake_db, bad_sid):
    token = jwt_module.jwt.encode(
        {"sub": EMAIL, "exp": 9999999999, "type": "access", "sid": bad_sid},
        jwt_module.JWT_SECRET_KEY,
        algorithm=jwt_module.JWT_ALGORITHM,
    )
    with pytest.raises(HTTPException) as exc:
        call_with(token)
    assert exc.value.status_code == 401


def test_old_token_without_sid_still_works_until_it_expires(fake_db):
    fake_db.session_row = None  # not looked at for old tokens
    assert call_with(jwt_module.create_access_token(EMAIL)).email == EMAIL


def test_refresh_token_is_not_accepted_as_access_token(fake_db):
    refresh_token, _, _ = jwt_module.create_refresh_token(EMAIL)
    with pytest.raises(HTTPException) as exc:
        call_with(refresh_token)
    assert exc.value.status_code == 401


# --- Login and refresh ---------------------------------------------------


def bare_service():
    service = service_module.WebAuthService.__new__(service_module.WebAuthService)
    service.logger = logging.getLogger("test")
    return service


@pytest.fixture
def session_calls(monkeypatch):
    """Record create_session and renew_session calls instead of using the database."""
    calls = {"created": [], "renewed": [], "renew_result": True}

    def fake_create_session(**kwargs):
        calls["created"].append(kwargs)
        return SimpleNamespace(id=uuid.UUID(SESSION_ID))

    def fake_renew_session(
        session_id, jti, expires_at, previous_refresh_token, user_agent=None, ip_address=None
    ):
        calls["renewed"].append(session_id)
        calls["client"] = (user_agent, ip_address)
        calls["previous"] = previous_refresh_token
        return calls["renew_result"]

    monkeypatch.setattr(service_module, "create_session", fake_create_session)
    monkeypatch.setattr(service_module, "renew_session", fake_renew_session)
    monkeypatch.setattr(service_module, "has_passkey", lambda email: True)
    return calls


def test_new_login_puts_the_new_session_id_in_the_access_token(session_calls):
    payload = bare_service()._create_auth_payload(make_user(), keycloak_sid="kc-1")
    assert len(session_calls["created"]) == 1
    assert session_calls["created"][0]["keycloak_sid"] == "kc-1"
    assert session_calls["renewed"] == []
    assert jwt_module.verify_token(payload["access_token"]).sid == SESSION_ID


def test_refresh_keeps_the_same_session_row(monkeypatch, session_calls):
    # A non-SSO row: the Keycloak check on refresh is covered in test_keycloak_sso.py.
    row = SimpleNamespace(id=uuid.UUID(SESSION_ID), user_email=EMAIL, keycloak_sid=None)
    monkeypatch.setattr(service_module, "enforce_rate_limit", lambda *a, **k: None)
    monkeypatch.setattr(service_module, "validate_refresh_token", lambda token: row)
    monkeypatch.setattr(service_module, "DBSession", lambda: FakeDB(make_user(), None))
    monkeypatch.setattr(service_module, "ensure_user_can_authenticate", lambda user: None)
    monkeypatch.setattr(service_module, "record_auth_event", lambda **kwargs: None)
    revoked = []
    monkeypatch.setattr(service_module, "revoke_session", lambda token: revoked.append(token))

    payload = bare_service().refresh_tokens(
        "old-refresh-token", user_agent="NewBrowser/2", ip_address="10.0.0.2"
    )

    assert session_calls["created"] == []
    assert session_calls["renewed"] == [row.id]
    assert session_calls["previous"] == "old-refresh-token"
    # The session list must show the browser and IP used now.
    assert session_calls["client"] == ("NewBrowser/2", "10.0.0.2")
    assert revoked == []
    assert jwt_module.verify_token(payload["access_token"]).sid == SESSION_ID
    assert payload["refresh_token"] != "old-refresh-token"


def test_refresh_after_logout_in_the_meantime_gives_401(session_calls):
    session_calls["renew_result"] = False
    with pytest.raises(HTTPException) as exc:
        bare_service()._create_auth_payload(make_user(), session_id=uuid.UUID(SESSION_ID))
    assert exc.value.status_code == 401


# --- Refresh race (compare-and-swap) --------------------------------------


class RecordingUpdateDB:
    """Records the filters given to the renew UPDATE and returns `updated` rows."""

    def __init__(self, updated):
        self.updated = updated
        self.filters = []
        self.values = {}

    def query(self, model):
        return self

    def filter(self, *args):
        self.filters.extend(args)
        return self

    def update(self, values, synchronize_session=False):
        self.values = values
        return self.updated

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


def test_renew_only_updates_the_row_holding_the_old_refresh_token(monkeypatch):
    db = RecordingUpdateDB(updated=1)
    monkeypatch.setattr(jwt_module, "DBSession", lambda: db)
    old_token, old_jti, _ = jwt_module.create_refresh_token(EMAIL)

    assert jwt_module.renew_session(SESSION_ID, "new-jti", jwt_module.datetime.now(), old_token) is True
    bound = [v for f in db.filters for v in f.compile().params.values()]
    assert jwt_module.hash_refresh_token_jti(old_jti) in bound


def test_renew_saves_the_current_browser_and_ip(monkeypatch):
    db = RecordingUpdateDB(updated=1)
    monkeypatch.setattr(jwt_module, "DBSession", lambda: db)
    old_token, _, _ = jwt_module.create_refresh_token(EMAIL)
    jwt_module.renew_session(
        SESSION_ID, "new-jti", jwt_module.datetime.now(), old_token, user_agent="NewBrowser/2", ip_address="10.0.0.2"
    )
    assert db.values["user_agent"] == "NewBrowser/2"
    assert db.values["ip_address"] == "10.0.0.2"


def test_renew_loses_the_race_when_the_row_was_already_renewed(monkeypatch):
    monkeypatch.setattr(jwt_module, "DBSession", lambda: RecordingUpdateDB(updated=0))
    old_token, _, _ = jwt_module.create_refresh_token(EMAIL)
    assert jwt_module.renew_session(SESSION_ID, "new-jti", jwt_module.datetime.now(), old_token) is False


def test_renew_with_a_bad_old_token_does_nothing(monkeypatch):
    monkeypatch.setattr(jwt_module, "DBSession", lambda: pytest.fail("no database call expected"))
    assert jwt_module.renew_session(SESSION_ID, "new-jti", jwt_module.datetime.now(), "garbage") is False


# --- Logout lookup ---------------------------------------------------------


def test_logout_lookup_finds_an_expired_refresh_token(monkeypatch):
    row = SimpleNamespace(keycloak_sid="kc-1")
    monkeypatch.setattr(jwt_module, "DBSession", lambda: FakeDB(make_user(), row))
    expired = jwt_module.jwt.encode(
        {"sub": EMAIL, "exp": 1, "type": "refresh", "jti": "j-1"},
        jwt_module.JWT_SECRET_KEY,
        algorithm=jwt_module.JWT_ALGORITHM,
    )
    assert jwt_module.find_session_for_logout(expired) is row


def test_logout_lookup_uses_the_access_token_when_no_cookie(monkeypatch):
    row = SimpleNamespace(keycloak_sid="kc-1")
    monkeypatch.setattr(jwt_module, "DBSession", lambda: FakeDB(make_user(), row))
    access = jwt_module.create_access_token(EMAIL, session_id=SESSION_ID)
    assert jwt_module.find_session_for_logout(None, access) is row


@pytest.mark.parametrize("refresh, access", [("garbage", None), (None, "garbage"), (None, None)])
def test_logout_lookup_ignores_bad_tokens(monkeypatch, refresh, access):
    monkeypatch.setattr(jwt_module, "DBSession", lambda: FakeDB(make_user(), SimpleNamespace()))
    assert jwt_module.find_session_for_logout(refresh, access) is None


# --- Why a refresh was refused ----------------------------------------------


@pytest.mark.parametrize(
    "row, expected",
    [
        (None, jwt_module.REFRESH_SUPERSEDED),
        (SimpleNamespace(revoked_at="now", keycloak_sid="kc-1"), jwt_module.REFRESH_REVOKED),
        (SimpleNamespace(revoked_at=None, keycloak_sid=None), jwt_module.REFRESH_SUPERSEDED),
    ],
    ids=["no-row-holds-it", "revoked", "renewed-meanwhile"],
)
def test_explain_refresh_failure_for_a_real_token(monkeypatch, row, expected):
    monkeypatch.setattr(jwt_module, "DBSession", lambda: FakeDB(make_user(), row))
    token, _, _ = jwt_module.create_refresh_token(EMAIL)
    why, found = jwt_module.explain_refresh_failure(token)
    assert why == expected
    assert found is row


def test_explain_refresh_failure_for_an_expired_token(monkeypatch):
    monkeypatch.setattr(jwt_module, "DBSession", lambda: pytest.fail("no database call expected"))
    expired = jwt_module.jwt.encode(
        {"sub": EMAIL, "exp": 1, "type": "refresh", "jti": "j-1"},
        jwt_module.JWT_SECRET_KEY,
        algorithm=jwt_module.JWT_ALGORITHM,
    )
    assert jwt_module.explain_refresh_failure(expired) == (jwt_module.REFRESH_INVALID, None)


@pytest.mark.parametrize("token", [None, "", "garbage"])
def test_explain_refresh_failure_for_no_or_bad_token(monkeypatch, token):
    monkeypatch.setattr(jwt_module, "DBSession", lambda: pytest.fail("no database call expected"))
    assert jwt_module.explain_refresh_failure(token) == (jwt_module.REFRESH_INVALID, None)


def test_explain_refresh_failure_for_an_access_token(monkeypatch):
    monkeypatch.setattr(jwt_module, "DBSession", lambda: pytest.fail("no database call expected"))
    access = jwt_module.create_access_token(EMAIL, session_id=SESSION_ID)
    assert jwt_module.explain_refresh_failure(access) == (jwt_module.REFRESH_INVALID, None)
