"""
ARTPARK login (Keycloak) for single sign-on with VBD-ModelBench.

Keycloak is the shared ARTPARK login. A user logged in there (for example on
VBD-ModelBench) can open DataIO without logging in again.

This module only talks to Keycloak:
- builds the login and logout links,
- swaps the login code for an ID token and checks it,
- checks the logout token Keycloak sends when the user logs out elsewhere.

Turned on only when KEYCLOAK_URL, KEYCLOAK_CLIENT_ID and KEYCLOAK_CLIENT_SECRET are set.
"""

import hmac
import os
from functools import lru_cache
from urllib.parse import urlencode

import jwt
import requests
from fastapi import HTTPException

KEYCLOAK_URL = os.getenv("KEYCLOAK_URL", "").rstrip("/")
KEYCLOAK_REALM = os.getenv("KEYCLOAK_REALM", "artpark")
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


def is_configured() -> bool:
    """True when the ARTPARK login is set up in the environment."""
    return bool(KEYCLOAK_URL and KEYCLOAK_CLIENT_ID and KEYCLOAK_CLIENT_SECRET)


def _realm_url() -> str:
    return f"{KEYCLOAK_URL}/realms/{KEYCLOAK_REALM}"


def _check_configured() -> None:
    if not is_configured():
        raise HTTPException(status_code=503, detail="ARTPARK login is not configured")


def authorize_url(state: str, nonce: str, silent: bool = False) -> str:
    """
    Link to Keycloak's login page.

    `nonce` is a random value Keycloak copies into the ID token. The callback
    checks it, so an ID token only works for the login attempt that asked for it.

    silent=True adds prompt=none: Keycloak never shows a form. It sends the user
    straight back, logged in if they already have a Keycloak session, or with
    an error if not.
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
    """Keycloak's logout page. Ends the Keycloak session, then comes back to DataIO."""
    params = {
        "client_id": KEYCLOAK_CLIENT_ID,
        "post_logout_redirect_uri": f"{FRONTEND_URL}/",
    }
    return f"{_realm_url()}/protocol/openid-connect/logout?{urlencode(params)}"


@lru_cache(maxsize=1)
def _key_client() -> jwt.PyJWKClient:
    """Fetches (and caches) Keycloak's public signing keys."""
    return jwt.PyJWKClient(f"{_realm_url()}/protocol/openid-connect/certs", timeout=TIMEOUT_SECONDS)


def _decode(token: str, required: list[str]) -> dict:
    """Check the token's signature, audience and issuer. Returns its claims."""
    try:
        key = _key_client().get_signing_key_from_jwt(token).key
        return jwt.decode(
            token,
            key,
            algorithms=["RS256"],
            audience=KEYCLOAK_CLIENT_ID,
            issuer=_realm_url(),
            leeway=30,  # allow up to 30s clock difference between Keycloak and DataIO
            options={"require": required},
        )
    except (jwt.PyJWKClientError, jwt.InvalidTokenError) as exc:
        raise HTTPException(status_code=400, detail="ARTPARK login failed") from exc


def exchange_code(code: str, nonce: str) -> dict:
    """
    Swap the login code for an ID token and return its checked claims
    (sub, email, email_verified, name, sid, ...).

    The token's `nonce` must match the one sent in `authorize_url`.
    """
    _check_configured()
    try:
        response = requests.post(
            f"{_realm_url()}/protocol/openid-connect/token",
            data={
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": KEYCLOAK_REDIRECT_URI,
                "client_id": KEYCLOAK_CLIENT_ID,
                "client_secret": KEYCLOAK_CLIENT_SECRET,
            },
            timeout=TIMEOUT_SECONDS,
        )
        id_token = response.json().get("id_token") if response.ok else None
    except (requests.RequestException, ValueError):
        id_token = None
    if not id_token:
        raise HTTPException(status_code=400, detail="ARTPARK login failed")
    # `sid` is required: ARTPARK logout finds DataIO sessions by it, so a session
    # saved without one could never be ended from another ARTPARK app.
    claims = _decode(id_token, ["sub", "exp", "iat", "nonce", "sid"])
    if not nonce or not hmac.compare_digest(str(claims["nonce"]), nonce):
        raise HTTPException(status_code=400, detail="ARTPARK login failed")
    if not isinstance(claims["sid"], str) or not claims["sid"].strip():
        raise HTTPException(status_code=400, detail="ARTPARK login failed")
    return claims


def verify_logout_token(token: str) -> str:
    """
    Check a back-channel logout token from Keycloak.

    Returns the Keycloak session id (sid) to end. Raises 400 if the token is not valid.
    """
    _check_configured()
    claims = _decode(token, ["iat", "sid"])
    events = claims.get("events")
    if not isinstance(events, dict) or BACKCHANNEL_LOGOUT_EVENT not in events or "nonce" in claims:
        raise HTTPException(status_code=400, detail="Invalid logout token")
    return claims["sid"]
