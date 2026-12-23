"""
ARTPARK login (Keycloak) for single sign-on with VBD-ModelBench.

Keycloak is the shared ARTPARK login. A user logged in there (for example on
VBD-ModelBench) can open DataIO without logging in again. Keycloak also decides
who may log in: a user it lets in is approved.

This module only talks to Keycloak, through the `python-keycloak` library:
- builds the login and logout links,
- swaps the login code for tokens and checks the ID token,
- checks the logout token Keycloak sends when the user logs out elsewhere,
- refreshes the Keycloak session, so a user disabled or logged out in Keycloak
  is logged out of DataIO too,
- ends the Keycloak session from the server when the user logs out of DataIO.

The Keycloak refresh token lives in an HttpOnly browser cookie (see routers/web.py),
not in the database.

Turned on only when KEYCLOAK_URL, KEYCLOAK_CLIENT_ID and KEYCLOAK_CLIENT_SECRET are set.
"""

import base64
import hmac
import json
import logging
import os
from dataclasses import dataclass
from functools import lru_cache
from typing import Optional
from urllib.parse import urlencode

from fastapi import HTTPException
from jwcrypto.common import JWException
from keycloak import KeycloakOpenID
from keycloak.exceptions import KeycloakConnectionError, KeycloakError

logger = logging.getLogger(__name__)

KEYCLOAK_URL = os.getenv("KEYCLOAK_URL", "").rstrip("/")
# ARTPARK realms: "artpark-labs" (production) and "artpark-labs-staging" (staging).
KEYCLOAK_REALM = os.getenv("KEYCLOAK_REALM", "artpark-labs")
KEYCLOAK_CLIENT_ID = os.getenv("KEYCLOAK_CLIENT_ID", "dataio")
KEYCLOAK_CLIENT_SECRET = os.getenv("KEYCLOAK_CLIENT_SECRET")
KEYCLOAK_REDIRECT_URI = os.getenv(
    "KEYCLOAK_REDIRECT_URI",
    f"{os.getenv('WEB_API_BASE_URL', 'http://localhost:8000')}/api/v1/web/auth/oauth/keycloak/callback",
)
FRONTEND_URL = os.getenv("FRONTEND_URL", "http://localhost:3000")

# The "events" claim a back-channel logout token must carry (OpenID spec).
BACKCHANNEL_LOGOUT_EVENT = "http://schemas.openid.net/event/backchannel-logout"
TIMEOUT_SECONDS = 10
# Allowed clock difference between Keycloak and DataIO.
CLOCK_LEEWAY_SECONDS = 30

LOGIN_FAILED = "ARTPARK login failed"
PENDING_APPROVAL = (
    "Your ARTPARK account is pending approval. "
    "You will get an email once it is approved."
)
# Words in Keycloak's `error_description` when the account exists but may not log in yet.
_NOT_APPROVED_HINTS = ("disabled", "not approved", "not enabled")


@dataclass(frozen=True)
class LoginResult:
    """What a finished ARTPARK login gives back: the ID token's claims and the refresh token."""

    claims: dict
    refresh_token: Optional[str]


class KeycloakSessionEnded(Exception):
    """Keycloak refused the refresh: the user logged out, was disabled, or the session expired."""


class KeycloakSessionMismatch(KeycloakSessionEnded):
    """The Keycloak token refreshed fine, but it belongs to another Keycloak session."""


class KeycloakUnavailable(Exception):
    """Keycloak could not be reached or failed. Says nothing about the user's session."""


# --- Set-up ----------------------------------------------------------------


def is_configured() -> bool:
    """True when the ARTPARK login is set up in the environment."""
    return bool(KEYCLOAK_URL and KEYCLOAK_CLIENT_ID and KEYCLOAK_CLIENT_SECRET)


def _realm_url() -> str:
    return f"{KEYCLOAK_URL}/realms/{KEYCLOAK_REALM}"


def _check_configured() -> None:
    if not is_configured():
        raise HTTPException(status_code=503, detail="ARTPARK login is not configured")


@lru_cache(maxsize=1)
def _client() -> KeycloakOpenID:
    """The python-keycloak client for this realm and app."""
    return KeycloakOpenID(
        server_url=f"{KEYCLOAK_URL}/",
        realm_name=KEYCLOAK_REALM,
        client_id=KEYCLOAK_CLIENT_ID,
        client_secret_key=KEYCLOAK_CLIENT_SECRET,
        timeout=TIMEOUT_SECONDS,
    )


# --- Links -------------------------------------------------------------------


def authorize_url(state: str, nonce: str, silent: bool = False) -> str:
    """
    Link to Keycloak's login page.

    `nonce` is a random value Keycloak copies into the ID token. The callback
    checks it, so an ID token only works for the login attempt that asked for it.

    silent=True adds prompt=none: Keycloak never shows a form. It sends the user
    straight back, logged in if they already have a Keycloak session, or with
    an error if not.

    Built here, not with the library's `auth_url()`, because that one does not
    URL-encode its values (the spaces in `scope`, for example).
    """
    _check_configured()
    params = {
        "client_id": KEYCLOAK_CLIENT_ID,
        "redirect_uri": KEYCLOAK_REDIRECT_URI,
        "response_type": "code",
        "scope": "openid email profile",
        "state": state,
        "nonce": nonce,
    }
    if silent:
        params["prompt"] = "none"
    return f"{_realm_url()}/protocol/openid-connect/auth?{urlencode(params)}"


def logout_url() -> str:
    """
    Keycloak's logout page. Clears Keycloak's own cookie, then comes back to DataIO.

    Usually the user does not see a question here: `end_session()` has already
    ended the Keycloak session from the server, so Keycloak sends the browser
    straight back. Keycloak asks "Do you want to log out?" only when that could
    not happen: the server call failed, or the browser had no Keycloak cookie
    (no ID token is kept to skip the question; same as VBD).
    The library has no helper for this link.
    """
    params = {
        "client_id": KEYCLOAK_CLIENT_ID,
        "post_logout_redirect_uri": f"{FRONTEND_URL}/",
    }
    return f"{_realm_url()}/protocol/openid-connect/logout?{urlencode(params)}"


# --- Token checks --------------------------------------------------------------


def _decode(token: str, required: list[str]) -> dict:
    """
    Check the token's signature (RS256 only), issuer, audience and expiry, and
    that every `required` claim is there. Returns its claims.

    The library fetches Keycloak's public keys for the check. It does not check
    issuer or audience on its own, so they are passed to jwcrypto as `check_claims`.
    A claim given as None only has to be present.
    """
    check_claims = {"iss": _realm_url(), "aud": KEYCLOAK_CLIENT_ID}
    check_claims.update({name: None for name in required if name not in check_claims})
    try:
        return _client().decode_token(
            token,
            algs=["RS256"],
            leeway=CLOCK_LEEWAY_SECONDS,
            check_claims=check_claims,
        )
    except (KeycloakError, JWException, ValueError, TypeError, KeyError) as exc:
        raise HTTPException(status_code=400, detail=LOGIN_FAILED) from exc


# --- Keycloak errors -------------------------------------------------------------


def _is_user_not_approved(exc: KeycloakError) -> bool:
    """
    True when Keycloak refused because the account may not log in yet
    (`invalid_grant` with "User disabled" and similar: pending approval or rejected).
    """
    try:
        body = json.loads(exc.response_body or b"{}")
    except (ValueError, TypeError):
        return False
    if not isinstance(body, dict) or body.get("error") != "invalid_grant":
        return False
    description = str(body.get("error_description") or "").lower()
    return any(hint in description for hint in _NOT_APPROVED_HINTS)


def _is_session_ended(exc: KeycloakError) -> bool:
    """
    True only when Keycloak says the user's session or token is no longer valid:
    HTTP 400 with `invalid_grant` (logged out, expired, user disabled).

    Any other refusal (401 wrong client secret, 403, 404 wrong realm or URL,
    429 rate limit) is a set-up or network problem, not the user's session.
    """
    if exc.response_code != 400:
        return False
    try:
        body = json.loads(exc.response_body or b"{}")
    except (ValueError, TypeError):
        return False
    return isinstance(body, dict) and body.get("error") == "invalid_grant"


def _is_keycloak_down(exc: KeycloakError) -> bool:
    """True when the error says nothing about the user: Keycloak unreachable or failing."""
    return isinstance(exc, KeycloakConnectionError) or (exc.response_code or 0) >= 500


def _warn_if_not_user_error(exc: KeycloakError, action: str) -> None:
    """
    Log a Keycloak refusal that is not about the user's session (anything but 400),
    for example 401 after the client secret changed. Without this, a set-up problem
    would look like every user's session ending.
    """
    if exc.response_code != 400:
        logger.warning(
            "Keycloak refused to %s with HTTP %s; check the DataIO client set-up "
            "(KEYCLOAK_URL, KEYCLOAK_REALM, KEYCLOAK_CLIENT_ID, KEYCLOAK_CLIENT_SECRET)",
            action,
            exc.response_code,
        )


def _unverified_claims(token: object) -> dict:
    """
    Read a JWT's claims without checking its signature.

    Only for tokens DataIO has just received from Keycloak itself, over HTTPS
    and with the client secret: the channel already proves they come from
    Keycloak. Returns {} for anything that is not a readable JWT.
    """
    if not isinstance(token, str) or token.count(".") != 2:
        return {}
    payload = token.split(".")[1]
    try:
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    except (ValueError, TypeError):
        return {}
    return claims if isinstance(claims, dict) else {}


def _session_id(tokens: dict) -> Optional[str]:
    """The Keycloak session id (sid) of a token reply, or None if Keycloak did not send one."""
    for name in ("access_token", "refresh_token"):
        sid = _unverified_claims(tokens.get(name)).get("sid")
        if isinstance(sid, str) and sid:
            return sid
    sid = tokens.get("session_state")
    return sid if isinstance(sid, str) and sid else None


# --- Login, refresh, logout ---------------------------------------------------------


def exchange_code(code: str, nonce: str) -> LoginResult:
    """
    Swap the login code for Keycloak's tokens.

    Returns the ID token's checked claims (sub, email, email_verified, name, sid, ...)
    and the refresh token, which the browser keeps in a cookie so DataIO can refresh
    and end the Keycloak session later. The ID token itself is only checked, not kept.

    The token's `nonce` must match the one sent in `authorize_url`.

    Raises:
        HTTPException 403: Keycloak says the account is not approved yet.
        HTTPException 400: Any other failure.
    """
    _check_configured()
    try:
        tokens = _client().token(
            grant_type="authorization_code",
            code=code,
            redirect_uri=KEYCLOAK_REDIRECT_URI,
        )
    except KeycloakError as exc:
        if _is_user_not_approved(exc):
            raise HTTPException(status_code=403, detail=PENDING_APPROVAL) from exc
        # The user only sees "login failed", so the log must say why.
        if _is_keycloak_down(exc):
            logger.warning(
                "Keycloak not reachable or failing, could not log a user in: %s (HTTP %s)",
                type(exc).__name__,
                exc.response_code,
            )
        else:
            _warn_if_not_user_error(exc, "log a user in")
        raise HTTPException(status_code=400, detail=LOGIN_FAILED) from exc
    except (TypeError, ValueError) as exc:
        logger.warning("Could not log a user in: unexpected reply from Keycloak; check KEYCLOAK_URL")
        raise HTTPException(status_code=400, detail=LOGIN_FAILED) from exc
    if not isinstance(tokens, dict):
        # The library hands back raw bytes for a reply that is not JSON (a proxy error page).
        logger.warning("Could not log a user in: Keycloak's reply was not JSON; check KEYCLOAK_URL")
        raise HTTPException(status_code=400, detail=LOGIN_FAILED)

    id_token = tokens.get("id_token")
    if not isinstance(id_token, str) or not id_token:
        raise HTTPException(status_code=400, detail=LOGIN_FAILED)
    # `sid` is required: ARTPARK logout finds DataIO sessions by it, so a session
    # saved without one could never be ended from another ARTPARK app.
    claims = _decode(id_token, ["sub", "exp", "iat", "nonce", "sid"])
    if not nonce or not hmac.compare_digest(str(claims["nonce"]), nonce):
        raise HTTPException(status_code=400, detail=LOGIN_FAILED)
    if not isinstance(claims["sid"], str) or not claims["sid"].strip():
        raise HTTPException(status_code=400, detail=LOGIN_FAILED)

    refresh_token = tokens.get("refresh_token")
    return LoginResult(
        claims=claims,
        refresh_token=refresh_token if isinstance(refresh_token, str) and refresh_token else None,
    )


def refresh(refresh_token: str, expected_sid: Optional[str] = None) -> str:
    """
    Refresh the Keycloak session with its refresh token. Returns the new refresh token.

    `expected_sid` is the Keycloak session id saved on the DataIO session. The
    refreshed token must belong to that same Keycloak session, so a valid token
    from another login cannot keep this DataIO session alive.

    Raises:
        KeycloakSessionEnded: Keycloak said `invalid_grant` (logged out, disabled, expired).
        KeycloakSessionMismatch: The token belongs to another Keycloak session.
        KeycloakUnavailable: Keycloak could not be reached, failed, or refused for
            a reason that is not about the user (for example a wrong client secret).
    """
    try:
        tokens = _client().refresh_token(refresh_token)
    except KeycloakError as exc:
        if _is_session_ended(exc):
            raise KeycloakSessionEnded(f"HTTP {exc.response_code}") from exc
        if not _is_keycloak_down(exc):
            # A set-up problem must not log every ARTPARK user out: keep the
            # session going, but leave a trace in the logs.
            logger.warning(
                "Keycloak refused to refresh a session with HTTP %s; check the DataIO "
                "client set-up (KEYCLOAK_URL, KEYCLOAK_REALM, KEYCLOAK_CLIENT_ID, "
                "KEYCLOAK_CLIENT_SECRET)",
                exc.response_code,
            )
        raise KeycloakUnavailable(f"HTTP {exc.response_code}") from exc
    except (TypeError, ValueError) as exc:
        raise KeycloakUnavailable("unexpected reply") from exc
    if not isinstance(tokens, dict):
        # The library hands back raw bytes for a reply that is not JSON (a proxy error page).
        raise KeycloakUnavailable("reply was not JSON")

    new_refresh = tokens.get("refresh_token")
    if not isinstance(new_refresh, str) or not new_refresh:
        raise KeycloakUnavailable("reply had no refresh token")

    if expected_sid:
        sid = _session_id(tokens)
        if sid is None:
            logger.warning("Keycloak refresh reply has no session id; session check skipped")
        elif not hmac.compare_digest(sid.encode(), expected_sid.encode()):
            raise KeycloakSessionMismatch("token belongs to another Keycloak session")
    return new_refresh


def end_session(refresh_token: Optional[str]) -> bool:
    """
    End the Keycloak session from the server (logs the user out of every ARTPARK app).

    Never raises. Returns True when Keycloak ended the session or it had already ended.
    """
    if not refresh_token or not is_configured():
        return False
    try:
        _client().logout(refresh_token)
        return True
    except KeycloakError as exc:
        if _is_keycloak_down(exc):
            logger.warning("Could not end the Keycloak session: %s", type(exc).__name__)
            return False
        if exc.response_code != 400:
            _warn_if_not_user_error(exc, "end a session")
            return False
        # 400: the refresh token is no longer valid, so the session has already ended.
        return True
    except (TypeError, ValueError):
        return False


def verify_logout_token(token: str) -> str:
    """
    Check a back-channel logout token from Keycloak.

    Returns the Keycloak session id (sid) to end. Raises 400 if the token is not valid.
    """
    _check_configured()
    try:
        claims = _decode(token, ["iat", "sid"])
    except HTTPException as exc:
        raise HTTPException(status_code=400, detail="Invalid logout token") from exc
    events = claims.get("events")
    if not isinstance(events, dict) or BACKCHANNEL_LOGOUT_EVENT not in events or "nonce" in claims:
        raise HTTPException(status_code=400, detail="Invalid logout token")
    return claims["sid"]

