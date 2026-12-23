"""
Web router for browser-based authentication and user interface.

Provides endpoints for:
- Email OTP and Passkey authentication
- User profile and API key management
- Dataset browsing and downloading
- Admin user and group management
"""

import logging
import json
import os
import secrets
import time
from datetime import datetime
from typing import List, Literal, Optional
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from fastapi import (
    APIRouter,
    Depends,
    File,
    Form,
    HTTPException,
    Query,
    Request,
    Response,
    UploadFile,
)
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, ConfigDict, EmailStr, Field, ValidationError, model_validator

from dataio.api.database.enums import VersionType
from dataio.api.database.models import User
from dataio.api.auth import keycloak
from dataio.api.auth.jwt import REFRESH_COOKIE_NAME, get_current_web_user
from dataio.api.auth.security import (
    BLOCKED_GROUP,
    BLOCKED_PENDING,
    BLOCKED_REJECTED,
    BLOCKED_SUSPENDED,
    get_client_ip,
)
from dataio.api.models import (
    ClassifyColumnsRequest,
    DatasetCreate,
    DatasetDocumentationUpdate,
    DatasetUpdate,
    ManifestDraftEdit,
    ManifestDraftFlagField,
    ManifestDraftImportRequest,
    ManifestDraftInfoYamlRequest,
    ManifestDraftReject,
    RawDatasetCreate,
    RawDatasetUpdate,
)
from dataio.api.services.dataset_changes import DatasetChangeInput
from dataio.api.services.draft_review_service import parse_curator_input_json
from dataio.api.services.web_auth_service import WebAuthService
from dataio.api.services.public_catalogue_service import PublicCatalogueService
from dataio.api.services.web_admin_service import WebAdminService
from dataio.api.services.web_user_service import WebUserService
from dataio.validate import DatasetKind

logger = logging.getLogger(__name__)

web_router = APIRouter(prefix="/api/v1/web")


# =============================================================================
# Request/Response Models
# =============================================================================


class LoginInitiateRequest(BaseModel):
    email: EmailStr


class LoginVerifyRequest(BaseModel):
    email: EmailStr
    code: str


class RefreshRequest(BaseModel):
    refresh_token: Optional[str] = None


class LogoutRequest(BaseModel):
    refresh_token: Optional[str] = None


class PasskeyRegisterRequest(BaseModel):
    credential: dict
    device_name: Optional[str] = None


class PasskeyAuthRequest(BaseModel):
    email: Optional[EmailStr] = None
    credential: dict


class PasskeyOptionsRequest(BaseModel):
    email: Optional[EmailStr] = None


class UpdateProfileRequest(BaseModel):
    display_name: Optional[str] = None


class CreateAPIKeyRequest(BaseModel):
    name: str
    expires_at: Optional[datetime] = None


class InviteUserRequest(BaseModel):
    email: EmailStr
    display_name: Optional[str] = None
    is_admin: bool = False
    groups: Optional[List[str]] = None


class UpdateUserRequest(BaseModel):
    display_name: Optional[str] = None
    is_admin: Optional[bool] = None


class CreateGroupRequest(BaseModel):
    email: EmailStr
    display_name: Optional[str] = None


class AddGroupMemberRequest(BaseModel):
    user_email: EmailStr


class RegisterInitiateRequest(BaseModel):
    email: EmailStr


class RegisterVerifyRequest(BaseModel):
    email: EmailStr
    code: Optional[str] = None
    magic_token: Optional[str] = None


class AccountDeleteVerifyRequest(BaseModel):
    code: str


class DatasetDeleteVerifyRequest(BaseModel):
    code: str
    confirmation_dataset_id: str


class ReserveDatasetIdRequest(BaseModel):
    # Format is checked by WebAdminService.reserve_dataset_id, which returns a
    # readable 400 (a model pattern would return a 422 the UI can't show).
    ds_id: str
    collection_id: Optional[str] = None
    note: Optional[str] = None


class AcceptInvitationRequest(BaseModel):
    token: str


class OAuthCallbackRequest(BaseModel):
    code: str
    state: str


class AuthProvidersResponse(BaseModel):
    google: bool
    github: bool
    keycloak: bool
    passkey: bool


class SessionInfoResponse(BaseModel):
    id: str
    created_at: str
    last_seen_at: str
    expires_at: str
    ip_address: Optional[str] = None
    user_agent: Optional[str] = None
    current: bool


# =============================================================================
# Helper Functions
# =============================================================================


def get_client_info(request: Request) -> tuple[Optional[str], Optional[str]]:
    """Extract user agent and IP address from request."""
    return request.headers.get("user-agent"), get_client_ip(request)


def set_refresh_cookie(response: Response, refresh_token: str) -> None:
    response.set_cookie(
        key=REFRESH_COOKIE_NAME,
        value=refresh_token,
        httponly=True,
        secure=os.getenv("COOKIE_SECURE", "false").lower() == "true",
        samesite=os.getenv("COOKIE_SAMESITE", "lax"),
        max_age=7 * 24 * 60 * 60,
        path="/",
    )


# ARTPARK SSO only: Keycloak's refresh token, kept by the browser (not in the database).
# Sent back on refresh (to ask Keycloak if the session may go on) and on logout
# (to end the Keycloak session). HttpOnly, so page scripts cannot read it.
KEYCLOAK_COOKIE_NAME = os.getenv("KEYCLOAK_COOKIE_NAME", "dataio_keycloak_refresh")


def set_keycloak_cookie(response: Response, keycloak_refresh_token: str) -> None:
    response.set_cookie(
        key=KEYCLOAK_COOKIE_NAME,
        value=keycloak_refresh_token,
        httponly=True,
        secure=os.getenv("COOKIE_SECURE", "false").lower() == "true",
        samesite=os.getenv("COOKIE_SAMESITE", "lax"),
        max_age=7 * 24 * 60 * 60,
        path="/",
    )


def clear_refresh_cookie(response: Response) -> None:
    """Clear the refresh cookie, and the ARTPARK one that only lives with it."""
    response.delete_cookie(key=REFRESH_COOKIE_NAME, path="/")
    response.delete_cookie(key=KEYCLOAK_COOKIE_NAME, path="/")


# =============================================================================
# Authentication Endpoints
# =============================================================================


@web_router.get("/auth/providers", tags=["auth"], response_model=AuthProvidersResponse)
async def get_auth_providers():
    """Return which login providers are configured and should be shown in the UI."""
    return {
        "google": bool(
            os.getenv("GOOGLE_OAUTH_CLIENT_ID") and os.getenv("GOOGLE_OAUTH_CLIENT_SECRET")
        ),
        "github": bool(
            os.getenv("GITHUB_OAUTH_CLIENT_ID") and os.getenv("GITHUB_OAUTH_CLIENT_SECRET")
        ),
        "keycloak": keycloak.is_configured(),
        "passkey": True,
    }


@web_router.post("/auth/login/initiate", tags=["auth"])
async def initiate_login(
    body: LoginInitiateRequest,
    request: Request,
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Initiate login by sending an OTP code to the user's email.

    No authentication required.
    """
    user_agent, ip_address = get_client_info(request)
    return auth_service.initiate_login(
        body.email,
        user_agent=user_agent,
        ip_address=ip_address,
    )


@web_router.post("/auth/login/verify", tags=["auth"])
async def verify_login(
    body: LoginVerifyRequest,
    request: Request,
    response: Response,
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Verify OTP code and create session.

    Returns access token, refresh token, and user info.
    Also indicates if passkey setup is needed.
    """
    user_agent, ip_address = get_client_info(request)
    result = auth_service.verify_login(
        email=body.email,
        code=body.code,
        user_agent=user_agent,
        ip_address=ip_address,
    )
    if result.get("refresh_token"):
        set_refresh_cookie(response, result["refresh_token"])
    return {k: v for k, v in result.items() if k != "refresh_token"}


@web_router.post("/auth/refresh", tags=["auth"])
def refresh_tokens(
    body: RefreshRequest,
    request: Request,
    response: Response,
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Refresh access token using refresh token.

    Returns new access token and refresh token.

    A plain `def` on purpose: it may call Keycloak over the network, so FastAPI runs it
    in a thread and other requests are not held up.
    """
    user_agent, ip_address = get_client_info(request)
    refresh_token = body.refresh_token or request.cookies.get(REFRESH_COOKIE_NAME)
    if not refresh_token:
        raise HTTPException(status_code=401, detail="Missing refresh token")
    result = auth_service.refresh_tokens(
        refresh_token=refresh_token,
        user_agent=user_agent,
        ip_address=ip_address,
        keycloak_refresh_token=request.cookies.get(KEYCLOAK_COOKIE_NAME),
    )
    if result.get("refresh_token"):
        set_refresh_cookie(response, result["refresh_token"])
    if result.get("keycloak_refresh_token"):
        set_keycloak_cookie(response, result["keycloak_refresh_token"])
    return {
        k: v for k, v in result.items() if k not in ("refresh_token", "keycloak_refresh_token")
    }


@web_router.post("/auth/logout", tags=["auth"])
def logout(
    body: Optional[LogoutRequest] = None,
    request: Request = None,
    response: Response = None,
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Logout by revoking the current session.

    For an ARTPARK SSO session the reply also has `logout_url` (Keycloak's
    logout page). The browser opens it to log out of every ARTPARK app.
    The access token (if sent) is only used to find the session when the
    refresh cookie is missing.

    A plain `def` on purpose: it may call Keycloak over the network, so FastAPI runs it
    in a thread and other requests are not held up.
    """
    refresh_token = (body.refresh_token if body else None) or (
        request.cookies.get(REFRESH_COOKIE_NAME) if request else None
    )
    auth_header = request.headers.get("authorization", "") if request else ""
    access_token = auth_header[7:].strip() if auth_header.lower().startswith("bearer ") else None
    result = {"logged_out": True}
    if refresh_token or access_token:
        result = auth_service.logout(
            refresh_token,
            access_token=access_token,
            keycloak_refresh_token=request.cookies.get(KEYCLOAK_COOKIE_NAME) if request else None,
        )
    if response:
        clear_refresh_cookie(response)
    return result


@web_router.post("/auth/logout-all", tags=["auth"])
async def logout_all(
    user: User = Depends(get_current_web_user),
    response: Response = None,
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Logout from all sessions.

    Requires authentication.
    """
    if response:
        clear_refresh_cookie(response)
    return auth_service.logout_all_sessions(user.email)


@web_router.get("/auth/sessions", tags=["auth"])
async def list_auth_sessions(
    request: Request,
    user: User = Depends(get_current_web_user),
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    List the user's active browser sessions.

    Requires authentication.
    """
    return auth_service.list_sessions(
        user.email,
        current_refresh_token=request.cookies.get(REFRESH_COOKIE_NAME),
    )


@web_router.delete("/auth/sessions/{session_id}", tags=["auth"])
def revoke_auth_session(
    session_id: str,
    request: Request,
    response: Response,
    user: User = Depends(get_current_web_user),
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Revoke one active browser session.

    Requires authentication. Revoking this browser's own ARTPARK SSO session
    also ends its Keycloak session.

    A plain `def` on purpose: it may call Keycloak over the network, so FastAPI runs it
    in a thread and other requests are not held up.
    """
    current_refresh_token = request.cookies.get(REFRESH_COOKIE_NAME)
    current_session = auth_service.list_sessions(
        user.email,
        current_refresh_token=current_refresh_token,
    )
    result = auth_service.revoke_session_by_id(
        user.email,
        session_id,
        current_refresh_token=current_refresh_token,
        keycloak_refresh_token=request.cookies.get(KEYCLOAK_COOKIE_NAME),
    )
    if any(session["id"] == session_id and session["current"] for session in current_session["sessions"]):
        clear_refresh_cookie(response)
    return result


# =============================================================================
# Registration Endpoints
# =============================================================================


@web_router.post("/auth/register/initiate", tags=["auth"])
async def initiate_registration(
    body: RegisterInitiateRequest,
    request: Request,
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Initiate registration by sending a verification email.

    Validates email domain against allowed institutional patterns.
    Sends both OTP code and magic link for verification.

    No authentication required.
    """
    user_agent, ip_address = get_client_info(request)
    return auth_service.initiate_registration(
        body.email,
        user_agent=user_agent,
        ip_address=ip_address,
    )


@web_router.post("/auth/register/verify", tags=["auth"])
async def verify_registration(
    body: RegisterVerifyRequest,
    request: Request,
    response: Response,
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Complete registration by verifying OTP code or magic link token.

    Creates user account and returns session tokens.

    No authentication required.
    """
    user_agent, ip_address = get_client_info(request)
    result = auth_service.verify_registration(
        email=body.email,
        code=body.code,
        magic_token=body.magic_token,
        user_agent=user_agent,
        ip_address=ip_address,
    )
    if result.get("refresh_token"):
        set_refresh_cookie(response, result["refresh_token"])
    return {k: v for k, v in result.items() if k != "refresh_token"}


def _safe_next(next: Optional[str]) -> str:
    """Only paths on this site are allowed after login; anything else goes to /datasets."""
    if next and next.startswith("/") and not next.startswith("//") and "\\" not in next:
        return next
    return "/datasets"


# Query flag the frontend reads on arrival: "the refresh cookie was just set by an
# OAuth login, ignore any access token kept in this tab". Without it, a tab that
# was logged in as someone else keeps acting as that person (web/src/lib/api.ts).
OAUTH_LOGIN_MARKER = ("login", "oauth")


def _with_login_marker(path: str) -> str:
    """Add the OAuth login flag to a site path, keeping its query and #fragment."""
    parts = urlsplit(path)
    query = parse_qsl(parts.query, keep_blank_values=True)
    query.append(OAUTH_LOGIN_MARKER)
    return urlunsplit(("", "", parts.path, urlencode(query), parts.fragment))


@web_router.get("/auth/oauth/{provider}/start", tags=["auth"])
async def start_oauth(
    provider: str,
    request: Request,
    next: Optional[str] = None,
    silent: bool = False,
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Start an OAuth login (Google, GitHub or ARTPARK/Keycloak).

    `silent=true` (ARTPARK only) is used by links from other ARTPARK apps. It
    always asks Keycloak without showing a form (prompt=none), even when this
    browser already has a DataIO session: only Keycloak knows who is logged in
    to ARTPARK right now, and an old DataIO session may belong to someone else
    or to a Keycloak session that has ended.
    """
    state = secrets.token_urlsafe(24)
    nonce = None
    if provider == "keycloak":
        nonce = secrets.token_urlsafe(24)
        redirect_url = auth_service.get_oauth_authorize_url(provider, state, silent=silent, nonce=nonce)
    else:
        redirect_url = auth_service.get_oauth_authorize_url(provider, state)
    response = RedirectResponse(url=redirect_url, status_code=302)
    _set_oauth_cookie(response, f"oauth_state_{provider}", state)
    _set_oauth_cookie(response, f"oauth_next_{provider}", _safe_next(next))
    if nonce:
        _set_oauth_cookie(response, f"oauth_nonce_{provider}", nonce)
    return response


def _set_oauth_cookie(response: Response, key: str, value: str) -> None:
    """Short-lived cookie that lives only for one login trip (10 minutes)."""
    response.set_cookie(
        key=key,
        value=value,
        httponly=True,
        secure=os.getenv("COOKIE_SECURE", "false").lower() == "true",
        samesite="lax",
        max_age=600,
        path="/",
    )


def _clear_oauth_cookies(response: Response, provider: str) -> None:
    response.delete_cookie(key=f"oauth_state_{provider}", path="/")
    response.delete_cookie(key=f"oauth_next_{provider}", path="/")
    response.delete_cookie(key=f"oauth_nonce_{provider}", path="/")


def _keycloak_redirect(url: str) -> RedirectResponse:
    """Redirect that also clears the ARTPARK login trip cookies."""
    response = RedirectResponse(url=url, status_code=302)
    _clear_oauth_cookies(response, "keycloak")
    return response


# Errors Keycloak only sends back for a silent login (prompt=none): nobody is
# logged in to ARTPARK in this browser, or Keycloak needs the user to act.
_SILENT_LOGIN_ERRORS = {
    "login_required",
    "interaction_required",
    "consent_required",
    "account_selection_required",
}

# The user said no on Keycloak's page. The only error that leaves the session alone.
_LOGIN_CANCELLED_ERROR = "access_denied"

# The login page gets a short code in `#error=`, never the text itself: it shows
# only its own message for each code, so a crafted link cannot put words on the
# page (web/src/components/auth/LoginForm.tsx).
_LOGIN_ERROR_CODES = {
    keycloak.PENDING_APPROVAL: "artpark_pending_approval",
    BLOCKED_PENDING: "account_pending",
    BLOCKED_SUSPENDED: "account_suspended",
    BLOCKED_REJECTED: "account_rejected",
    BLOCKED_GROUP: "group_account",
    "ARTPARK account must have a verified email": "artpark_email_unverified",
}
LOGIN_ERROR_FALLBACK = "artpark_login_failed"


def _artpark_login_failed(
    frontend_base: str,
    error_code: str,
    next_page: str,
    refresh_token: Optional[str],
    auth_service: WebAuthService,
) -> RedirectResponse:
    """
    Send the user to the login page with an error code, logged out.

    Any DataIO session in this browser is ended: it may be another person's.
    The login marker makes the page drop the access token this tab kept.
    """
    auth_service.end_browser_session(refresh_token, reason="artpark_login_failed")
    fragment = urlencode({"error": error_code, "next": next_page})
    response = _keycloak_redirect(f"{frontend_base}{_with_login_marker('/login')}#{fragment}")
    clear_refresh_cookie(response)
    return response


@web_router.get("/auth/oauth/{provider}/callback", tags=["auth"])
def oauth_callback(
    provider: str,
    request: Request,
    code: Optional[str] = None,
    state: Optional[str] = None,
    error: Optional[str] = None,
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Finish an OAuth login (Google, GitHub or ARTPARK/Keycloak).

    A plain `def` on purpose: it may call Keycloak over the network, so FastAPI runs it
    in a thread and other requests are not held up.
    """
    frontend_base = os.getenv('FRONTEND_URL', 'http://localhost:3000')
    expected_state = request.cookies.get(f"oauth_state_{provider}")

    if provider == "keycloak":
        # The ARTPARK login never shows an error page.
        if not expected_state or not state or not secrets.compare_digest(expected_state, state):
            # Not this login trip: the cookies may belong to a login another tab
            # has started, so leave them alone. Their `next` is that tab's too.
            return RedirectResponse(url=f"{frontend_base}{_safe_next(None)}", status_code=302)
        next_page = _safe_next(request.cookies.get("oauth_next_keycloak"))
        nonce = request.cookies.get("oauth_nonce_keycloak")
        if error in _SILENT_LOGIN_ERRORS:
            # A silent login found nobody logged in to ARTPARK. Open the wanted
            # page logged out, ending any session this browser still has.
            auth_service.end_browser_session(
                request.cookies.get(REFRESH_COOKIE_NAME), reason="artpark_login_failed"
            )
            response = _keycloak_redirect(f"{frontend_base}{_with_login_marker(next_page)}")
            clear_refresh_cookie(response)
            return response
        if error == _LOGIN_CANCELLED_ERROR:
            # A cancelled login: open the wanted page, the session is left as it is.
            return _keycloak_redirect(f"{frontend_base}{next_page}")
        if error or not code or not nonce:
            # Anything else is a failed login (Keycloak trouble, a wrong set-up, a
            # lost cookie). The session here may be another person's, so end it and
            # say the login failed. `error` comes from the link: %r and the length
            # limit keep it from faking or flooding log lines.
            reason = error[:100] if error else ("missing code" if not code else "missing nonce cookie")
            logger.warning("ARTPARK login failed before the code swap: %r", reason)
            return _artpark_login_failed(
                frontend_base,
                LOGIN_ERROR_FALLBACK,
                next_page,
                request.cookies.get(REFRESH_COOKIE_NAME),
                auth_service,
            )

    if not code:
        raise HTTPException(status_code=400, detail="Missing OAuth code")
    if not expected_state or expected_state != state:
        raise HTTPException(status_code=400, detail="Invalid OAuth state")

    user_agent, ip_address = get_client_info(request)
    if provider == "keycloak":
        try:
            result = auth_service.complete_keycloak_oauth(
                code=code,
                nonce=nonce,
                user_agent=user_agent,
                ip_address=ip_address,
                current_refresh_token=request.cookies.get(REFRESH_COOKIE_NAME),
            )
        except HTTPException as exc:
            # For example a blocked account: show the reason on the login page.
            # `next` is kept so the user still lands on the wanted page after
            # logging in another way.
            return _artpark_login_failed(
                frontend_base,
                _LOGIN_ERROR_CODES.get(exc.detail, LOGIN_ERROR_FALLBACK)
                if isinstance(exc.detail, str)
                else LOGIN_ERROR_FALLBACK,
                next_page,
                request.cookies.get(REFRESH_COOKIE_NAME),
                auth_service,
            )
        except Exception:
            # Anything unexpected (for example a database error): never show a
            # raw 500 page, send the user to the login page with a plain message.
            logger.exception("ARTPARK login failed in the callback")
            return _artpark_login_failed(
                frontend_base,
                LOGIN_ERROR_FALLBACK,
                next_page,
                request.cookies.get(REFRESH_COOKIE_NAME),
                auth_service,
            )
    elif provider == "google":
        result = auth_service.complete_google_oauth(
            code=code,
            user_agent=user_agent,
            ip_address=ip_address,
        )
    elif provider == "github":
        result = auth_service.complete_github_oauth(
            code=code,
            user_agent=user_agent,
            ip_address=ip_address,
        )
    else:
        raise HTTPException(status_code=404, detail="Unsupported OAuth provider")

    next_target = _safe_next(request.cookies.get(f"oauth_next_{provider}"))

    params = {}
    if result.get("needs_passkey"):
        params["needs_passkey"] = "true"
    if result.get("verification_status"):
        params["verification_status"] = result["verification_status"]
    if result.get("verification_message"):
        params["verification_message"] = result["verification_message"]

    if result.get("needs_passkey") or result.get("verification_status") == "pending":
        params["oauth"] = "success"
        params["next"] = next_target
        redirect_target = f"{frontend_base}{_with_login_marker('/login')}#{urlencode(params)}"
    else:
        redirect_target = f"{frontend_base}{_with_login_marker(next_target)}"

    if provider == "keycloak" and result.get("refresh_token"):
        # The new ARTPARK session takes over this browser: end the one it had,
        # or each silent link from another ARTPARK app would leave one behind.
        auth_service.end_browser_session(
            request.cookies.get(REFRESH_COOKIE_NAME), reason="replaced_by_artpark_login"
        )

    response = RedirectResponse(url=redirect_target, status_code=302)
    _clear_oauth_cookies(response, provider)
    if result.get("refresh_token"):
        set_refresh_cookie(response, result["refresh_token"])
    if result.get("keycloak_refresh_token"):
        set_keycloak_cookie(response, result["keycloak_refresh_token"])
    return response


@web_router.post("/auth/oauth/keycloak/backchannel-logout", tags=["auth"])
def keycloak_backchannel_logout(
    response: Response,
    logout_token: str = Form(...),
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Keycloak calls this (server to server) when the user logs out on any ARTPARK app.

    Ends only the DataIO sessions made from that Keycloak session. Other DataIO
    sessions of the same user (OTP, passkey, Google, GitHub) stay logged in.

    A plain `def` on purpose: checking the token can fetch Keycloak's keys over
    the network, so FastAPI runs it in a thread and other requests are not held up.
    """
    response.headers["Cache-Control"] = "no-store"
    keycloak_sid = keycloak.verify_logout_token(logout_token)
    return auth_service.logout_keycloak_session(keycloak_sid)


# =============================================================================
# Invitation Endpoints
# =============================================================================


@web_router.post("/auth/accept-invite", tags=["auth"])
async def accept_invitation(
    body: AcceptInvitationRequest,
    request: Request,
    response: Response,
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Accept an invitation by verifying the magic link token.

    Creates a session and returns tokens for the invited user.
    Invitation links expire after 48 hours.

    No authentication required.
    """
    user_agent, ip_address = get_client_info(request)
    result = auth_service.accept_invitation(
        token=body.token,
        user_agent=user_agent,
        ip_address=ip_address,
    )
    if result.get("refresh_token"):
        set_refresh_cookie(response, result["refresh_token"])
    return {k: v for k, v in result.items() if k != "refresh_token"}


# =============================================================================
# Account Deletion Endpoints
# =============================================================================


@web_router.post("/account/delete/initiate", tags=["account"])
async def initiate_account_deletion(
    user: User = Depends(get_current_web_user),
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Initiate account deletion by sending a verification code.

    Requires authentication.
    """
    return auth_service.initiate_account_deletion(user.email)


@web_router.post("/account/delete/verify", tags=["account"])
async def verify_account_deletion(
    body: AccountDeleteVerifyRequest,
    user: User = Depends(get_current_web_user),
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Complete account deletion after OTP verification.

    This action is permanent and cannot be undone.
    Deletes user account, API keys, passkeys, and all sessions.

    Requires authentication.
    """
    return auth_service.verify_account_deletion(user.email, body.code)


# =============================================================================
# Passkey Endpoints
# =============================================================================


@web_router.post("/auth/passkey/register/options", tags=["passkey"])
async def get_passkey_registration_options(
    user: User = Depends(get_current_web_user),
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Get WebAuthn registration options for passkey setup.

    Requires authentication.
    """
    return auth_service.get_passkey_registration_options(user.email)


@web_router.post("/auth/passkey/register/verify", tags=["passkey"])
async def verify_passkey_registration(
    body: PasskeyRegisterRequest,
    user: User = Depends(get_current_web_user),
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Verify and store a new passkey.

    Requires authentication.
    """
    return auth_service.verify_passkey_registration(
        user_email=user.email,
        credential=body.credential,
        device_name=body.device_name,
    )


@web_router.post("/auth/passkey/login/options", tags=["passkey"])
async def get_passkey_login_options(
    body: PasskeyOptionsRequest,
    request: Request,
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Get WebAuthn authentication options for passkey login.

    No authentication required.
    """
    user_agent, ip_address = get_client_info(request)
    return auth_service.get_passkey_authentication_options(
        body.email,
        user_agent=user_agent,
        ip_address=ip_address,
    )


@web_router.post("/auth/passkey/login/verify", tags=["passkey"])
async def verify_passkey_login(
    body: PasskeyAuthRequest,
    request: Request,
    response: Response,
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Verify passkey authentication and create session.

    Returns access token, refresh token, and user info.
    """
    user_agent, ip_address = get_client_info(request)
    result = auth_service.verify_passkey_authentication(
        email=body.email,
        credential=body.credential,
        user_agent=user_agent,
        ip_address=ip_address,
    )
    if result.get("refresh_token"):
        set_refresh_cookie(response, result["refresh_token"])
    return {k: v for k, v in result.items() if k != "refresh_token"}


@web_router.get("/passkeys", tags=["passkey"])
async def list_passkeys(
    user: User = Depends(get_current_web_user),
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    List all passkeys for the current user.

    Requires authentication.
    """
    return auth_service.list_user_passkeys(user.email)


@web_router.delete("/passkeys/{passkey_id}", tags=["passkey"])
async def delete_passkey(
    passkey_id: str,
    user: User = Depends(get_current_web_user),
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Delete a passkey.

    Requires authentication.
    """
    return auth_service.remove_passkey(user.email, passkey_id)


# =============================================================================
# User Profile Endpoints
# =============================================================================


@web_router.get("/me", tags=["profile"])
async def get_current_user(
    user: User = Depends(get_current_web_user),
    user_service: WebUserService = Depends(WebUserService),
):
    """
    Get the current user's profile.

    Requires authentication.
    """
    return user_service.get_current_user_profile(user)


@web_router.put("/me", tags=["profile"])
async def update_current_user(
    body: UpdateProfileRequest,
    user: User = Depends(get_current_web_user),
    user_service: WebUserService = Depends(WebUserService),
):
    """
    Update the current user's profile.

    Requires authentication.
    """
    return user_service.update_user_profile(user, display_name=body.display_name)


# =============================================================================
# API Key Endpoints
# =============================================================================


@web_router.get("/api-keys", tags=["api-keys"])
async def list_api_keys(
    user: User = Depends(get_current_web_user),
    user_service: WebUserService = Depends(WebUserService),
):
    """
    List all API keys for the current user.

    Requires authentication.
    """
    return user_service.list_api_keys(user)


@web_router.post("/api-keys", tags=["api-keys"])
async def create_api_key(
    body: CreateAPIKeyRequest,
    user: User = Depends(get_current_web_user),
    user_service: WebUserService = Depends(WebUserService),
):
    """
    Create a new API key.

    The full key is only returned once. Store it securely.

    Requires authentication.
    """
    return user_service.create_api_key(
        user, name=body.name, expires_at=body.expires_at
    )


@web_router.delete("/api-keys/{key_id}", tags=["api-keys"])
async def revoke_api_key(
    key_id: str,
    user: User = Depends(get_current_web_user),
    user_service: WebUserService = Depends(WebUserService),
):
    """
    Revoke an API key.

    Requires authentication.
    """
    return user_service.revoke_api_key(user, key_id)


# =============================================================================
# Public Dataset Endpoints (No Authentication Required)
# =============================================================================


@web_router.get("/public/datasets", tags=["public"])
async def get_public_datasets(
    search: Optional[str] = None,
    collection_id: Optional[List[str]] = Query(None),
    category_id: Optional[List[str]] = Query(None),
    region_id: Optional[List[str]] = Query(None),
    spatial_resolution: Optional[List[str]] = Query(None),
    temporal_resolution: Optional[List[str]] = Query(None),
    year_from: Optional[int] = Query(None, ge=1800, le=2200),
    year_to: Optional[int] = Query(None, ge=1800, le=2200),
    access_level: Optional[List[str]] = Query(None),
    data_owner_id: Optional[List[str]] = Query(None),
    dataset_kind: Optional[List[str]] = Query(None),
    licence: Optional[List[str]] = Query(None),
    sort: str = "relevance",
    limit: int = 20,
    offset: int = 0,
    catalogue: PublicCatalogueService = Depends(PublicCatalogueService),
):
    """
    Search and filter the public catalogue.

    Lists every dataset as metadata whatever its access level (DOWNLOAD,
    VIEW or NONE); never includes download links. No authentication required.

    List filters accept repeated parameters or comma-separated values
    (``?access_level=DOWNLOAD,VIEW``). ``region_id`` matches those regions and
    every region inside them (``country_IN`` matches all-India datasets only). ``search`` must match every word (ignoring words
    like "data" or "for") in the title, description, ID, collection, theme,
    source, coverage area, tags or column names; a year such as 2015 also
    matches datasets covering that year. ``sort`` is one of relevance,
    updated, newest, span or title.
    """
    return catalogue.list_datasets(
        search=search,
        collection_ids=collection_id,
        category_ids=category_id,
        region_id=region_id,
        spatial_resolutions=spatial_resolution,
        temporal_resolutions=temporal_resolution,
        year_from=year_from,
        year_to=year_to,
        access_levels=access_level,
        data_owner_ids=data_owner_id,
        dataset_kinds=dataset_kind,
        licences=licence,
        sort=sort,
        limit=limit,
        offset=offset,
    )


# /public/stats is the same for everyone, so it is kept briefly: [time, result].
PUBLIC_STATS_CACHE_SECONDS = 60
_public_stats_cache: list = []


@web_router.get("/public/stats", tags=["public"])
async def get_public_stats(
    catalogue: PublicCatalogueService = Depends(PublicCatalogueService),
):
    """
    Live catalogue counts for the public site: totals, sources, year range,
    datasets per theme, access level and data type, and per state/UT.

    No authentication required. The counts are kept for a minute, since every
    landing-page load asks for them and they run several queries.
    """
    now = time.monotonic()
    cached = _public_stats_cache
    if cached and now - cached[0] < PUBLIC_STATS_CACHE_SECONDS:
        return cached[1]
    stats = catalogue.get_stats()
    _public_stats_cache[:] = [now, stats]
    return stats


@web_router.get("/public/datasets/{dataset_id}", tags=["public"])
async def get_public_dataset(
    dataset_id: str,
    catalogue: PublicCatalogueService = Depends(PublicCatalogueService),
):
    """
    Get the public page data for one dataset.

    Includes tables and column names at every access level. README,
    manifest and data dictionary files are left out for Restricted (NONE)
    datasets. Never includes download links. No authentication required.
    """
    return catalogue.get_dataset(dataset_id)


@web_router.get("/public/collections", tags=["public"])
async def get_public_collections(
    user_service: WebUserService = Depends(WebUserService),
):
    """
    Get all collections for filtering public datasets.

    No authentication required.
    """
    return user_service.get_collections()


@web_router.get("/public/data-owners", tags=["public"])
async def get_public_data_owners(
    user_service: WebUserService = Depends(WebUserService),
):
    """
    Get all data owners for filtering public datasets.

    No authentication required.
    """
    return user_service.get_data_owners()


@web_router.get("/public/regions", tags=["public"])
async def get_public_regions(
    parent_id: str = Query(..., min_length=1, max_length=64, description="e.g. country_IN or state_29"),
    catalogue: PublicCatalogueService = Depends(PublicCatalogueService),
):
    """
    Regions directly inside a parent region, A–Z (states of India, districts
    of a state). For the place pickers on the public site. No authentication.
    """
    return catalogue.list_child_regions(parent_id)


# Per-IP limits for signed-out actions (decisions 2, 3 and 8 in the redesign plan).
# Chat answers are streamed. nginx holds back a proxied response until it ends
# unless the response opts out, so the answer would appear all at once.
STREAM_HEADERS = {"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"}

# Signed-out downloads of Open datasets ask visitors to accept the Terms of
# Use and Privacy Policy, so they stay off until those are approved.
PUBLIC_DOWNLOADS_ENABLED = os.getenv("PUBLIC_DOWNLOADS_ENABLED", "false").strip().lower() == "true"
SIGN_IN_TO_DOWNLOAD = "sign_in_to_download"
PUBLIC_DOWNLOADS_PER_HOUR = int(os.getenv("PUBLIC_DOWNLOADS_PER_HOUR", "30"))
PUBLIC_PREVIEWS_PER_HOUR = int(os.getenv("PUBLIC_PREVIEWS_PER_HOUR", "120"))
PUBLIC_ACCESS_REQUESTS_PER_HOUR = int(os.getenv("PUBLIC_ACCESS_REQUESTS_PER_HOUR", "5"))
PUBLIC_CHAT_MESSAGES_PER_DAY = int(os.getenv("PUBLIC_CHAT_MESSAGES_PER_DAY", "30"))
# All signed-out visitors together, so a few IPs can't run up the model bill.
PUBLIC_CHAT_MESSAGES_PER_DAY_TOTAL = int(os.getenv("PUBLIC_CHAT_MESSAGES_PER_DAY_TOTAL", "200"))
# Model calls per signed-out message: enough to search, open one dataset and answer.
PUBLIC_CHAT_MAX_MODEL_CALLS = int(os.getenv("PUBLIC_CHAT_MAX_MODEL_CALLS", "3"))
PUBLIC_CHAT_HISTORY_MESSAGES = 10
PUBLIC_CHAT_MESSAGE_CHARS = 2000


PUBLIC_DOWNLOAD_CODES_PER_HOUR = int(os.getenv("PUBLIC_DOWNLOAD_CODES_PER_HOUR", "10"))
PUBLIC_DOWNLOAD_CODES_PER_IP_PER_DAY = int(os.getenv("PUBLIC_DOWNLOAD_CODES_PER_IP_PER_DAY", "20"))


class PublicDownloadRequest(BaseModel):
    # First download from this browser: email + accept_terms + the code emailed
    # to that address. Later ones: the visitor_id from the dataio_visitor cookie
    # is enough.
    email: Optional[EmailStr] = None
    visitor_id: Optional[str] = Field(None, max_length=64)
    accept_terms: bool = False
    code: Optional[str] = Field(None, max_length=12)


class PublicDownloadCodeRequest(BaseModel):
    email: EmailStr
    accept_terms: bool = False


@web_router.post("/public/datasets/{dataset_id}/download-code", tags=["public"])
async def send_public_download_code(dataset_id: str, body: PublicDownloadCodeRequest, request: Request):
    """
    Email a code that confirms the visitor's address before their first
    signed-out download of an Open dataset.

    403 for datasets that aren't Open download, 400 without accept_terms,
    429 when asked again too soon for the same address or too often from one
    IP. Off (403 ``sign_in_to_download``) while PUBLIC_DOWNLOADS_ENABLED is.
    """
    from dataio.api.auth.security import enforce_ip_rate_limit
    from dataio.api.services.public_access_service import PublicAccessService

    if not PUBLIC_DOWNLOADS_ENABLED:
        raise HTTPException(status_code=403, detail=SIGN_IN_TO_DOWNLOAD)
    enforce_ip_rate_limit(request, "download_code", PUBLIC_DOWNLOAD_CODES_PER_HOUR, 3600)
    enforce_ip_rate_limit(
        request, "download_code_day", PUBLIC_DOWNLOAD_CODES_PER_IP_PER_DAY, 86400, block_seconds=3600
    )
    return PublicAccessService().send_download_code(dataset_id, str(body.email), body.accept_terms)


@web_router.post("/public/datasets/{dataset_id}/download-urls", tags=["public"])
async def get_public_download_urls(dataset_id: str, body: PublicDownloadRequest, request: Request):
    """
    Presigned download links for an Open download dataset, without signing in.

    Only for datasets with access level DOWNLOAD (403 otherwise). The visitor
    gives an email, accepts the terms and sends the code emailed by
    ``download-code`` (or sends the visitor ID they got the first time);
    otherwise 428, or 400 for a missing or wrong code. POST so the email stays out of URLs and logs.
    Links are short-lived. Rate-limited per IP; each download is logged with
    the email, visitor ID and IP (access channel PUBLIC).

    While PUBLIC_DOWNLOADS_ENABLED is off: 403 with detail
    ``sign_in_to_download``, before anything is read or logged.
    """
    from dataio.api.auth.security import enforce_ip_rate_limit
    from dataio.api.services.public_access_service import PublicAccessService

    if not PUBLIC_DOWNLOADS_ENABLED:
        raise HTTPException(status_code=403, detail=SIGN_IN_TO_DOWNLOAD)
    enforce_ip_rate_limit(request, "download", PUBLIC_DOWNLOADS_PER_HOUR, 3600)
    user_agent, ip_address = get_client_info(request)
    return PublicAccessService().get_open_download_urls(
        dataset_id,
        ip_address,
        user_agent,
        email=str(body.email) if body.email else None,
        visitor_id=body.visitor_id,
        accept_terms=body.accept_terms,
        code=body.code,
    )


@web_router.get("/public/datasets/{dataset_id}/preview", tags=["public"])
async def get_public_dataset_preview(dataset_id: str, request: Request):
    """
    First rows of the dataset's first table for the dataset page.

    ``mode`` is ``real`` (Open download), ``synthetic`` (View only: made-up
    rows from the data dictionary, no real values), ``none`` (Restricted) or
    ``unavailable`` (no CSV table, or no typed data dictionary for View only).
    """
    from dataio.api.auth.security import enforce_ip_rate_limit
    from dataio.api.services.public_access_service import PublicAccessService

    enforce_ip_rate_limit(request, "preview", PUBLIC_PREVIEWS_PER_HOUR, 3600)
    return PublicAccessService().get_preview(dataset_id)


class AccessRequestCreate(BaseModel):
    dataset_id: str = Field(..., min_length=1, max_length=64)
    full_name: str = Field(..., min_length=1, max_length=200)
    email: EmailStr
    organisation: str = Field(..., min_length=1, max_length=300)
    organisation_type: str = Field(..., min_length=1, max_length=100)
    organisation_type_other: Optional[str] = Field(None, max_length=200)
    purpose: str = Field(..., min_length=1, max_length=4000)
    consent: bool
    # Honeypot: hidden on the form, so only bots fill it in.
    website: Optional[str] = Field(None, max_length=500)


@web_router.post("/public/access-requests", tags=["public"])
async def create_access_request(body: AccessRequestCreate, request: Request):
    """
    "Request access" form for View only and Restricted datasets.

    Saves the request for review in the admin panel, emails the team and
    sends the requester a receipt. Rate-limited per IP. No sign-in needed.
    """
    from dataio.api.auth.security import enforce_ip_rate_limit
    from dataio.api.services.public_access_service import PublicAccessService

    enforce_ip_rate_limit(request, "access-request", PUBLIC_ACCESS_REQUESTS_PER_HOUR, 3600)
    user_agent, ip_address = get_client_info(request)
    return PublicAccessService().submit_access_request(
        dataset_id=body.dataset_id,
        full_name=body.full_name,
        email=str(body.email),
        organisation=body.organisation,
        organisation_type=body.organisation_type,
        organisation_type_other=body.organisation_type_other,
        purpose=body.purpose,
        consent=body.consent,
        ip_address=ip_address,
        user_agent=user_agent,
        honeypot=body.website,
    )


class PublicChatText(BaseModel):
    model_config = ConfigDict(extra="forbid")

    text: str = Field(..., max_length=PUBLIC_CHAT_MESSAGE_CHARS)


class PublicChatTurn(BaseModel):
    # Plain text only: no tool calls or tool results can be slipped into the history.
    model_config = ConfigDict(extra="forbid")

    role: Literal["user", "assistant"]
    content: List[PublicChatText] = Field(..., min_length=1, max_length=1)


class PublicChatRequest(BaseModel):
    message: str = Field(..., min_length=1, max_length=PUBLIC_CHAT_MESSAGE_CHARS)
    history: List[PublicChatTurn] = Field(default_factory=list, max_length=PUBLIC_CHAT_HISTORY_MESSAGES)

    @model_validator(mode="after")
    def _turns_alternate(self) -> "PublicChatRequest":
        # The model needs user, assistant, user, ... ending with an answer, so
        # that the new message is the next user turn.
        for index, turn in enumerate(self.history):
            if turn.role != ("user" if index % 2 == 0 else "assistant"):
                raise ValueError("history must alternate user and assistant turns, starting with the user")
        if len(self.history) % 2:
            raise ValueError("history must end with an assistant turn")
        return self


# Not a real account (no "@"), so the assistant's tools treat the visitor as a
# user with no grants: Open datasets only, and never any download links.
ANONYMOUS_CHAT_USER = "anonymous-visitor"


@web_router.post("/public/chat/stream", tags=["public"])
async def public_chat_stream(body: PublicChatRequest, request: Request):
    """
    The data assistant for signed-out visitors (floating button on the public site).

    Same Server-Sent Events as /chat/stream, on the server's default model,
    nothing saved. Limited per IP per day, for all visitors together per day,
    and to PUBLIC_CHAT_MAX_MODEL_CALLS model calls per message.
    """
    from fastapi.responses import StreamingResponse
    from dataio.api.auth.security import enforce_ip_rate_limit, enforce_rate_limit
    from dataio.api.services.chat_service import ChatService

    try:
        enforce_ip_rate_limit(request, "chat", PUBLIC_CHAT_MESSAGES_PER_DAY, 86400)
    except HTTPException as exc:
        if exc.status_code != 429:
            raise
        raise HTTPException(
            status_code=429,
            detail="You’ve reached today’s limit for Mitra. Please try again tomorrow, or sign in.",
        ) from exc
    try:
        enforce_rate_limit(
            action="public:chat-all",
            subject="all-visitors",
            limit=PUBLIC_CHAT_MESSAGES_PER_DAY_TOTAL,
            window_seconds=86400,
            block_seconds=86400,
            fail_closed=True,
        )
    except HTTPException as exc:
        if exc.status_code != 429:
            raise
        raise HTTPException(
            status_code=429,
            detail="Mitra has had a lot of questions today. Please try again tomorrow, or sign in.",
        ) from exc
    chat_service = ChatService()

    async def generate():
        try:
            async for event in chat_service.chat_stream(
                user_message=body.message,
                conversation_history=[turn.model_dump() for turn in body.history],
                user_email=ANONYMOUS_CHAT_USER,
                max_model_calls=PUBLIC_CHAT_MAX_MODEL_CALLS,
            ):
                yield f"data: {json.dumps(event)}\n\n"
        except Exception:
            logger.exception("Error in public chat stream")
            yield f"data: {json.dumps({'type': 'error', 'message': 'Mitra is unavailable right now.'})}\n\n"

    return StreamingResponse(
        generate(),
        media_type="text/event-stream",
        headers=STREAM_HEADERS,
    )


# =============================================================================
# Admin: access requests
# =============================================================================


class AccessRequestReview(BaseModel):
    note: Optional[str] = Field(None, max_length=2000)


@web_router.get("/admin/access-requests", tags=["web-admin/access-requests"])
async def admin_list_access_requests(
    status: Optional[str] = None,
    limit: int = 100,
    offset: int = 0,
    user: User = Depends(get_current_web_user),
):
    """List "Request access" submissions, newest first. Admin only."""
    from dataio.api.services.public_access_service import PublicAccessService

    if not user.is_admin:
        raise HTTPException(status_code=403, detail="Admin access required")
    return PublicAccessService().list_access_requests(status=status, limit=limit, offset=offset)


@web_router.post("/admin/access-requests/{request_id}/approve", tags=["web-admin/access-requests"])
async def admin_approve_access_request(
    request_id: str,
    body: AccessRequestReview,
    user: User = Depends(get_current_web_user),
):
    """Approve: give the requester DOWNLOAD on the dataset (inviting them if they have no account)."""
    from dataio.api.services.public_access_service import PublicAccessService

    return PublicAccessService().review_access_request(user, request_id, approve=True, note=body.note)


@web_router.post("/admin/access-requests/{request_id}/reject", tags=["web-admin/access-requests"])
async def admin_reject_access_request(
    request_id: str,
    body: AccessRequestReview,
    user: User = Depends(get_current_web_user),
):
    """Reject a request; the requester gets a short email (with the note, if any)."""
    from dataio.api.services.public_access_service import PublicAccessService

    return PublicAccessService().review_access_request(user, request_id, approve=False, note=body.note)


# =============================================================================
# Dataset changelog (DIO-53)
# =============================================================================


@web_router.get("/admin/dataset-changes", tags=["web-admin/dataset-changes"])
async def admin_list_dataset_changes(
    status: Optional[str] = None,
    dataset_id: Optional[str] = None,
    limit: int = 100,
    offset: int = 0,
    user: User = Depends(get_current_web_user),
):
    """List changelog entries (drafts and published), newest first. Admin only."""
    from dataio.api.services.dataset_change_service import DatasetChangeService

    return DatasetChangeService().list_admin(user, status=status, dataset_id=dataset_id, limit=limit, offset=offset)


@web_router.post("/admin/datasets/{dataset_id}/changes", tags=["web-admin/dataset-changes"])
async def admin_create_dataset_change(
    dataset_id: str,
    body: DatasetChangeInput,
    user: User = Depends(get_current_web_user),
):
    """Record a changelog entry for a dataset as a draft. Admin only."""
    from dataio.api.services.dataset_change_service import DatasetChangeService

    return DatasetChangeService().create_draft(user, dataset_id, body)


@web_router.patch("/admin/dataset-changes/{change_id}", tags=["web-admin/dataset-changes"])
async def admin_update_dataset_change(
    change_id: str,
    body: DatasetChangeInput,
    user: User = Depends(get_current_web_user),
):
    """Edit a draft or correct a published entry. Admin only."""
    from dataio.api.services.dataset_change_service import DatasetChangeService

    return DatasetChangeService().update(user, change_id, body)


@web_router.post("/admin/dataset-changes/{change_id}/publish", tags=["web-admin/dataset-changes"])
async def admin_publish_dataset_change(
    change_id: str,
    user: User = Depends(get_current_web_user),
):
    """Publish a draft so it shows on the public site. Admin only."""
    from dataio.api.services.dataset_change_service import DatasetChangeService

    return DatasetChangeService().publish(user, change_id)


@web_router.delete("/admin/dataset-changes/{change_id}", tags=["web-admin/dataset-changes"])
async def admin_delete_dataset_change(
    change_id: str,
    user: User = Depends(get_current_web_user),
):
    """Delete a draft. Published entries can only be edited. Admin only."""
    from dataio.api.services.dataset_change_service import DatasetChangeService

    DatasetChangeService().delete_draft(user, change_id)
    return {"deleted": True, "id": change_id}


@web_router.get("/public/datasets/{dataset_id}/changes", tags=["public"])
async def get_public_dataset_changes(dataset_id: str):
    """A dataset's "Version history": its published changelog entries, newest
    first. Old/new values and notes are hidden for Restricted (NONE) datasets.
    No authentication required."""
    from dataio.api.services.dataset_change_service import DatasetChangeService

    return DatasetChangeService().list_public_for_dataset(dataset_id)


@web_router.get("/public/dataset-changes", tags=["public"])
async def get_public_dataset_change_list(
    dataset_id: Optional[str] = None,
    limit: int = 20,
    offset: int = 0,
):
    """All published changelog entries, newest first (20 per page by default,
    at most 100). Old/new values and notes are hidden for Restricted (NONE)
    datasets. No authentication required."""
    from dataio.api.services.dataset_change_service import DatasetChangeService

    return DatasetChangeService().list_public(dataset_id=dataset_id, limit=limit, offset=offset)


# =============================================================================
# Dataset Endpoints (Authenticated)
# =============================================================================


@web_router.get("/datasets", tags=["datasets"])
async def get_datasets(
    search: Optional[str] = None,
    collection_id: Optional[int] = None,
    data_owner_id: Optional[int] = None,
    limit: int = 100,
    offset: int = 0,
    user: User = Depends(get_current_web_user),
    user_service: WebUserService = Depends(WebUserService),
):
    """
    Get datasets accessible to the current user.

    Supports filtering by search term, collection, and data owner.

    Requires authentication.
    """
    return user_service.get_datasets(
        user,
        search=search,
        collection_id=collection_id,
        data_owner_id=data_owner_id,
        limit=limit,
        offset=offset,
    )


@web_router.get("/datasets/{dataset_id}", tags=["datasets"])
async def get_dataset(
    dataset_id: str,
    user: User = Depends(get_current_web_user),
    user_service: WebUserService = Depends(WebUserService),
):
    """
    Get details for a specific dataset.

    Requires authentication.
    """
    return user_service.get_dataset(user, dataset_id)


@web_router.get("/datasets/{dataset_id}/manifest", tags=["datasets"])
async def get_dataset_manifest(
    dataset_id: str,
    user: User = Depends(get_current_web_user),
    user_service: WebUserService = Depends(WebUserService),
):
    """
    Get the canonical manifest for a standardised dataset the user can view.

    Requires authentication and dataset view access.
    """
    return user_service.get_dataset_manifest(user, dataset_id)


@web_router.get("/datasets/{dataset_id}/download-urls", tags=["datasets"])
async def get_dataset_download_urls(
    dataset_id: str,
    request: Request,
    user: User = Depends(get_current_web_user),
    user_service: WebUserService = Depends(WebUserService),
):
    """
    Get presigned download URLs for all tables in a dataset.

    Returns URLs for tables and metadata files that can be used
    to create a zip file client-side.

    Requires authentication and download permission.
    """
    user_agent, ip_address = get_client_info(request)
    return user_service.get_dataset_download_urls(
        user,
        dataset_id,
        access_channel="WEB",
        ip_address=ip_address,
        user_agent=user_agent,
    )


@web_router.get("/collections", tags=["datasets"])
async def get_collections(
    user: User = Depends(get_current_web_user),
    user_service: WebUserService = Depends(WebUserService),
):
    """
    Get all collections for filtering.

    Requires authentication.
    """
    return user_service.get_collections()


@web_router.get("/data-owners", tags=["datasets"])
async def get_data_owners(
    user: User = Depends(get_current_web_user),
    user_service: WebUserService = Depends(WebUserService),
):
    """
    Get all data owners for filtering.

    Requires authentication.
    """
    return user_service.get_data_owners()


# =============================================================================
# Admin User Endpoints
# =============================================================================


@web_router.get("/admin/users", tags=["web-admin/users"])
async def admin_list_users(
    search: Optional[str] = None,
    include_groups: bool = False,
    limit: int = 100,
    offset: int = 0,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    List all users.

    Requires admin privileges.
    """
    return admin_service.list_users(
        user,
        search=search,
        include_groups=include_groups,
        limit=limit,
        offset=offset,
    )


# IMPORTANT: This route must come BEFORE /admin/users/{email} to avoid being matched as email="pending"
@web_router.get("/admin/users/pending", tags=["web-admin/users"])
async def admin_list_pending_users(
    limit: int = 50,
    offset: int = 0,
    user: User = Depends(get_current_web_user),
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    List users pending verification.

    Requires admin privileges.
    """
    # Use getattr to safely access is_admin in case of session issues
    if not getattr(user, 'is_admin', False):
        raise HTTPException(status_code=403, detail="Admin access required")
    return auth_service.get_pending_users(limit=limit, offset=offset)


@web_router.get("/admin/users/{email}", tags=["web-admin/users"])
async def admin_get_user(
    email: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Get detailed information about a user.

    Requires admin privileges.
    """
    return admin_service.get_user(user, email)


@web_router.post("/admin/users", tags=["web-admin/users"])
async def admin_invite_user(
    body: InviteUserRequest,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Invite a new user by sending them an invitation email.

    Requires admin privileges.
    """
    return admin_service.invite_user(
        user,
        email=body.email,
        display_name=body.display_name,
        is_admin=body.is_admin,
        groups=body.groups,
    )


@web_router.put("/admin/users/{email}", tags=["web-admin/users"])
async def admin_update_user(
    email: str,
    body: UpdateUserRequest,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Update a user's profile.

    Requires admin privileges.
    """
    return admin_service.update_user(
        user,
        email=email,
        display_name=body.display_name,
        is_admin=body.is_admin,
    )


# =============================================================================
# Admin Group Endpoints
# =============================================================================


@web_router.get("/admin/groups", tags=["web-admin/groups"])
async def admin_list_groups(
    search: Optional[str] = None,
    limit: int = 100,
    offset: int = 0,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    List all groups.

    Requires admin privileges.
    """
    return admin_service.list_groups(user, search=search, limit=limit, offset=offset)


@web_router.get("/admin/groups/{group_email}", tags=["web-admin/groups"])
async def admin_get_group(
    group_email: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Get detailed information about a group.

    Requires admin privileges.
    """
    return admin_service.get_group(user, group_email)


@web_router.post("/admin/groups", tags=["web-admin/groups"])
async def admin_create_group(
    body: CreateGroupRequest,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Create a new group.

    Requires admin privileges.
    """
    return admin_service.create_group(
        user, email=body.email, display_name=body.display_name
    )


@web_router.post("/admin/groups/{group_email}/members", tags=["web-admin/groups"])
async def admin_add_group_member(
    group_email: str,
    body: AddGroupMemberRequest,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Add a user to a group.

    Requires admin privileges.
    """
    return admin_service.add_user_to_group(user, group_email, body.user_email)


@web_router.delete("/admin/groups/{group_email}/members/{user_email}", tags=["web-admin/groups"])
async def admin_remove_group_member(
    group_email: str,
    user_email: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Remove a user from a group.

    Requires admin privileges.
    """
    return admin_service.remove_user_from_group(user, group_email, user_email)


# =============================================================================
# Admin User Verification Endpoints
# =============================================================================


@web_router.post("/admin/users/{email}/verify", tags=["web-admin/users"])
async def admin_verify_user(
    email: str,
    user: User = Depends(get_current_web_user),
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Verify (approve) a pending user.

    Requires admin privileges.
    """
    if not getattr(user, 'is_admin', False):
        raise HTTPException(status_code=403, detail="Admin access required")
    return auth_service.verify_user(email, user.email)


@web_router.post("/admin/users/{email}/reject", tags=["web-admin/users"])
async def admin_reject_user(
    email: str,
    user: User = Depends(get_current_web_user),
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Reject a pending user.

    Requires admin privileges.
    """
    if not getattr(user, 'is_admin', False):
        raise HTTPException(status_code=403, detail="Admin access required")
    return auth_service.reject_user(email, user.email)


@web_router.delete("/admin/users/{email}/invitation", tags=["web-admin/users"])
async def admin_revoke_invitation(
    email: str,
    user: User = Depends(get_current_web_user),
    auth_service: WebAuthService = Depends(WebAuthService),
):
    """
    Revoke a pending invitation.

    Invalidates the invitation token and deletes the unverified user.
    Can only be used for users who have not yet accepted their invitation.

    Requires admin privileges.
    """
    if not getattr(user, 'is_admin', False):
        raise HTTPException(status_code=403, detail="Admin access required")
    return auth_service.revoke_invitation(email, user.email)


@web_router.post("/admin/users/{email}/resend-invitation", tags=["web-admin/users"])
async def admin_resend_invitation(
    email: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Resend an invitation to a pending user.

    Generates a new invitation link (48-hour expiry) and sends a new email.
    Can only be used for users who have not yet accepted their invitation.

    Requires admin privileges.
    """
    return admin_service.resend_invitation(user, email)


@web_router.post("/admin/users/{email}/suspend", tags=["web-admin/users"])
async def admin_suspend_user(
    email: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Suspend a user.

    Requires admin privileges.
    """
    return admin_service.suspend_user(user, email)


@web_router.post("/admin/users/{email}/unsuspend", tags=["web-admin/users"])
async def admin_unsuspend_user(
    email: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Unsuspend a user.

    Requires admin privileges.
    """
    return admin_service.unsuspend_user(user, email)


@web_router.delete("/admin/users/{email}", tags=["web-admin/users"])
async def admin_delete_user(
    email: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Delete a user.

    Requires admin privileges.
    """
    return admin_service.delete_user(user, email)


class BulkInviteRequest(BaseModel):
    users: List[dict]


@web_router.post("/admin/users/bulk-invite", tags=["web-admin/users"])
async def admin_bulk_invite_users(
    body: BulkInviteRequest,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Bulk invite users from a list.

    Requires admin privileges.
    """
    return admin_service.bulk_invite_users(user, body.users)


class SetPermissionRequest(BaseModel):
    dataset_id: str
    permission: str  # 'VIEW', 'DOWNLOAD', or 'NONE'


class DocumentationSyncRequest(BaseModel):
    dataset_id: Optional[str] = None
    only_outdated: bool = True
    force: bool = False


@web_router.post("/admin/users/{email}/permissions", tags=["web-admin/users"])
async def admin_set_user_permission(
    email: str,
    body: SetPermissionRequest,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Set a user's permission for a dataset.

    Requires admin privileges.
    """
    return admin_service.set_user_dataset_permission(
        user, email, body.dataset_id, body.permission
    )


@web_router.delete("/admin/groups/{group_email}", tags=["web-admin/groups"])
async def admin_delete_group(
    group_email: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Delete a group.

    Requires admin privileges.
    """
    return admin_service.delete_group(user, group_email)


@web_router.post("/admin/groups/{group_email}/permissions", tags=["web-admin/groups"])
async def admin_set_group_permission(
    group_email: str,
    body: SetPermissionRequest,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Set a group's permission for a dataset.

    Requires admin privileges.
    """
    return admin_service.set_group_dataset_permission(
        user, group_email, body.dataset_id, body.permission
    )


@web_router.get("/admin/datasets", tags=["web-admin/datasets"])
async def admin_list_datasets(
    search: Optional[str] = None,
    limit: int = 50,
    offset: int = 0,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    List datasets for permission management.

    Requires admin privileges.
    """
    return admin_service.list_datasets_for_permissions(
        user, search=search, limit=limit, offset=offset
    )


@web_router.get("/admin/datasets/suggest-id", tags=["web-admin/datasets"])
async def admin_suggest_dataset_id(
    collection_id: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Suggest the next sequential dataset ID for a collection."""
    return admin_service.suggest_next_dataset_id(user, collection_id)


@web_router.get("/admin/datasets/next-id-number", tags=["web-admin/datasets"])
async def admin_get_next_dataset_id_number(
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """The next dataset ID number, catalogue-wide (independent of collection)."""
    return admin_service.get_next_dataset_id_number(user)


@web_router.get("/admin/raw-datasets/suggest-id", tags=["web-admin/datasets"])
async def admin_suggest_raw_dataset_id(
    collection_id: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Suggest the next sequential raw dataset ID for a collection."""
    return admin_service.suggest_next_raw_dataset_id(user, collection_id)


@web_router.get("/admin/raw-datasets/suggest-id-by-category", tags=["web-admin/datasets"])
async def admin_suggest_raw_dataset_id_by_category(
    category_id: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Suggest the next raw dataset ID for a category (shared across its collections)."""
    return admin_service.suggest_next_raw_dataset_id_for_category(user, category_id)


@web_router.get("/admin/dataset-id-reservations", tags=["web-admin/datasets"])
async def admin_list_reserved_dataset_ids(
    search: Optional[str] = None,
    limit: int = 100,
    offset: int = 0,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """List reserved dataset IDs."""
    return admin_service.list_reserved_dataset_ids(user, search=search, limit=limit, offset=offset)


@web_router.post("/admin/dataset-id-reservations", tags=["web-admin/datasets"])
async def admin_reserve_dataset_id(
    body: ReserveDatasetIdRequest,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Reserve a dataset ID for future use."""
    return admin_service.reserve_dataset_id(user, body.ds_id, body.collection_id, body.note)


@web_router.delete("/admin/dataset-id-reservations/{dataset_id}", tags=["web-admin/datasets"])
async def admin_delete_reserved_dataset_id(
    dataset_id: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Remove a dataset ID reservation."""
    return admin_service.delete_reserved_dataset_id(user, dataset_id)


@web_router.get("/admin/datasets/{dataset_id}", tags=["web-admin/datasets"])
async def admin_get_dataset_detail(
    dataset_id: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Get detailed dataset information for admin editing."""
    return admin_service.get_dataset_detail(user, dataset_id)


@web_router.post("/admin/datasets", tags=["web-admin/datasets"])
async def admin_create_dataset(
    body: DatasetCreate,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Create a dataset."""
    return admin_service.create_dataset(user, body)


@web_router.put("/admin/datasets/{dataset_id}", tags=["web-admin/datasets"])
async def admin_update_dataset(
    dataset_id: str,
    body: DatasetUpdate,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Update dataset metadata and raw dataset links."""
    return admin_service.update_dataset(user, dataset_id, body)


@web_router.put("/admin/datasets/{dataset_id}/documentation", tags=["web-admin/datasets"])
async def admin_update_dataset_documentation(
    dataset_id: str,
    body: DatasetDocumentationUpdate,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Update cached dataset README and data dictionary content."""
    return admin_service.update_dataset_documentation(user, dataset_id, body)


@web_router.post("/admin/datasets/import/preview", tags=["web-admin/datasets"])
def admin_preview_dataset_import(
    info_file: UploadFile = File(...),
    metadata_file: UploadFile = File(...),
    csv_files: List[UploadFile] = File(default=[]),
    dataset_override_json: Optional[str] = Form(default=None),
    raw_dataset_override_json: Optional[str] = Form(default=None),
    bucket_type: VersionType = Form(default=VersionType.STANDARDISED),
    replace_existing: bool = Form(default=False),
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Preview a dataset package import from info.yml, metadata.yml, and optional CSV files.
    With replace_existing, preview replacing an existing dataset instead."""
    dataset_override = json.loads(dataset_override_json) if dataset_override_json else None
    raw_dataset_override = json.loads(raw_dataset_override_json) if raw_dataset_override_json else None
    return admin_service.preview_dataset_package_import(
        user,
        info_file,
        metadata_file,
        csv_files=csv_files,
        dataset_override=dataset_override,
        raw_dataset_override=raw_dataset_override,
        replace_existing=replace_existing,
        bucket_type=bucket_type,
    )


@web_router.post("/admin/datasets/import/apply", tags=["web-admin/datasets"])
def admin_apply_dataset_import(
    info_file: UploadFile = File(...),
    metadata_file: UploadFile = File(...),
    csv_files: List[UploadFile] = File(...),
    dataset_override_json: Optional[str] = Form(default=None),
    raw_dataset_override_json: Optional[str] = Form(default=None),
    bucket_type: VersionType = Form(default=VersionType.STANDARDISED),
    replace_existing: bool = Form(default=False),
    changelog_json: Optional[str] = Form(default=None),
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Create a dataset from an uploaded package and upload the referenced CSV tables.
    With replace_existing, replace an existing dataset's files and details instead,
    archiving its old files first. A replace needs changelog_json (what changed:
    summary, reason, type, breaking, optional change rows); it is saved as a
    draft changelog entry."""
    dataset_override = json.loads(dataset_override_json) if dataset_override_json else None
    raw_dataset_override = json.loads(raw_dataset_override_json) if raw_dataset_override_json else None
    changelog = None
    if changelog_json:
        try:
            changelog = DatasetChangeInput.model_validate_json(changelog_json)
        except ValidationError as err:
            # Name the fields, so the admin sees what to fix, e.g. "summary: ...".
            problems = "; ".join(
                f"{'.'.join(str(part) for part in error['loc']) or 'entry'}: {error['msg']}"
                for error in err.errors(include_url=False)
            )
            raise HTTPException(
                status_code=422,
                detail={
                    "message": f"The changelog entry is not valid ({problems})",
                    "errors": err.errors(include_url=False),
                },
            ) from err
    return admin_service.import_dataset_package(
        user,
        info_file,
        metadata_file,
        csv_files=csv_files,
        dataset_override=dataset_override,
        raw_dataset_override=raw_dataset_override,
        bucket_type=bucket_type,
        replace_existing=replace_existing,
        changelog=changelog,
    )


@web_router.post("/admin/datasets/{dataset_id}/delete/initiate", tags=["web-admin/datasets"])
async def admin_initiate_dataset_deletion(
    dataset_id: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Send an email verification code before deleting a dataset."""
    return admin_service.initiate_dataset_deletion(user, dataset_id)


@web_router.post("/admin/datasets/{dataset_id}/delete/verify", tags=["web-admin/datasets"])
async def admin_verify_dataset_deletion(
    dataset_id: str,
    body: DatasetDeleteVerifyRequest,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Delete a dataset after OTP verification and explicit dataset-ID confirmation."""
    return admin_service.verify_dataset_deletion(
        user,
        dataset_id,
        body.code,
        body.confirmation_dataset_id,
    )


@web_router.get("/admin/raw-datasets", tags=["web-admin/datasets"])
async def admin_list_raw_datasets(
    search: Optional[str] = None,
    limit: int = 100,
    offset: int = 0,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """List raw datasets for admin editing."""
    return admin_service.list_raw_datasets(user, search=search, limit=limit, offset=offset)


@web_router.post("/admin/raw-datasets", tags=["web-admin/datasets"])
async def admin_create_raw_dataset(
    body: RawDatasetCreate,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Create a raw dataset."""
    return admin_service.create_raw_dataset(user, body)


@web_router.put("/admin/raw-datasets/{raw_dataset_id}", tags=["web-admin/datasets"])
async def admin_update_raw_dataset(
    raw_dataset_id: str,
    body: RawDatasetUpdate,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Update a raw dataset."""
    return admin_service.update_raw_dataset(user, raw_dataset_id, body)


@web_router.get("/admin/datasets/{dataset_id}/{bucket_type}/tables", tags=["web-admin/datasets"])
async def admin_list_dataset_tables(
    dataset_id: str,
    bucket_type: VersionType,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """List tables stored for a dataset/version."""
    return admin_service.list_dataset_tables(user, dataset_id, bucket_type)


@web_router.post("/admin/datasets/{dataset_id}/{bucket_type}/tables", tags=["web-admin/datasets"])
async def admin_create_dataset_table(
    dataset_id: str,
    bucket_type: VersionType,
    file: UploadFile = File(...),
    table_metadata_file: UploadFile = File(...),
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Upload a new table for a dataset/version."""
    return admin_service.create_dataset_table(
        user,
        dataset_id,
        bucket_type,
        file,
        table_metadata_file,
    )


@web_router.get("/admin/datasets/{dataset_id}/{bucket_type}/manifest", tags=["web-admin/datasets"])
async def admin_get_dataset_manifest(
    dataset_id: str,
    bucket_type: VersionType,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Get the canonical manifest for a dataset/version."""
    return admin_service.get_dataset_manifest(user, dataset_id, bucket_type)


@web_router.put("/admin/datasets/{dataset_id}/{bucket_type}/manifest", tags=["web-admin/datasets"])
async def admin_upsert_dataset_manifest(
    dataset_id: str,
    bucket_type: VersionType,
    manifest_file: UploadFile = File(...),
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Validate and persist the canonical manifest for a dataset/version."""
    return admin_service.upsert_dataset_manifest(
        user,
        dataset_id,
        bucket_type,
        manifest_file,
    )


@web_router.post("/admin/manifest-drafts/generate", tags=["web-admin/manifest-drafts"])
def web_generate_manifest_draft(
    csv_files: List[UploadFile] = File(...),
    category_id: str = Form(...),
    collection_id: str = Form(...),
    data_owner_name: str = Form(...),
    dataset_id: Optional[str] = Form(None),
    digitization_log_file: Optional[UploadFile] = File(None),
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    return admin_service.generate_manifest_draft(
        user,
        csv_files,
        category_id,
        collection_id,
        data_owner_name,
        dataset_id=dataset_id,
        digitization_log_file=digitization_log_file,
    )


@web_router.post(
    "/admin/manifest-drafts/generate-deterministic", tags=["web-admin/manifest-drafts"]
)
def web_generate_deterministic_manifest_draft(
    csv_files: List[UploadFile] = File(...),
    category_id: str = Form(...),
    collection_id: str = Form(...),
    data_owner_name: str = Form(...),
    curator_input: str = Form(...),
    dataset_id: Optional[str] = Form(None),
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    return admin_service.generate_deterministic_manifest_draft(
        user,
        csv_files,
        category_id,
        collection_id,
        data_owner_name,
        parse_curator_input_json(curator_input),
        dataset_id=dataset_id,
    )


@web_router.post("/admin/manifest-drafts/classify-columns", tags=["web-admin/manifest-drafts"])
async def web_classify_columns(
    body: ClassifyColumnsRequest,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    return admin_service.classify_columns(user, body.column_names)


@web_router.post("/admin/manifest-drafts/infer-coverage", tags=["web-admin/manifest-drafts"])
def web_infer_dataset_coverage(
    csv_files: List[UploadFile] = File(...),
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Suggests spatialCoverage/spatialResolution/temporalCoverage for the
    deterministic-draft intake form, from the CSVs' own profiled structure
    - a starting point the curator reviews and can edit, never silently
    trusted as final."""
    return admin_service.infer_dataset_coverage(user, csv_files)


@web_router.get("/admin/manifest-drafts", tags=["web-admin/manifest-drafts"])
async def web_list_manifest_drafts(
    status: Optional[str] = None,
    dataset_id: Optional[str] = None,
    limit: int = 50,
    offset: int = 0,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    return admin_service.list_manifest_drafts(user, status=status, dataset_id=dataset_id, limit=limit, offset=offset)


@web_router.get("/admin/manifest-drafts/{draft_id}", tags=["web-admin/manifest-drafts"])
async def web_get_manifest_draft(
    draft_id: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    return admin_service.get_manifest_draft(user, draft_id)


@web_router.delete("/admin/manifest-drafts/{draft_id}", tags=["web-admin/manifest-drafts"])
async def web_delete_manifest_draft(
    draft_id: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    admin_service.delete_manifest_draft(user, draft_id)
    return {"message": "Manifest draft deleted", "draft_id": draft_id}


@web_router.post("/admin/manifest-drafts/{draft_id}/validate", tags=["web-admin/manifest-drafts"])
def web_revalidate_manifest_draft(
    draft_id: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    return admin_service.revalidate_manifest_draft(user, draft_id)


@web_router.post("/admin/manifest-drafts/{draft_id}/approve", tags=["web-admin/manifest-drafts"])
async def web_approve_manifest_draft(
    draft_id: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    return admin_service.approve_manifest_draft(user, draft_id)


@web_router.post("/admin/manifest-drafts/{draft_id}/reject", tags=["web-admin/manifest-drafts"])
async def web_reject_manifest_draft(
    draft_id: str,
    body: ManifestDraftReject,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    return admin_service.reject_manifest_draft(user, draft_id, reason=body.reason)


@web_router.put("/admin/manifest-drafts/{draft_id}", tags=["web-admin/manifest-drafts"])
def web_update_manifest_draft(
    draft_id: str,
    body: ManifestDraftEdit,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    return admin_service.update_manifest_draft_content(user, draft_id, body.draft_yaml)


@web_router.post("/admin/manifest-drafts/{draft_id}/flag-field", tags=["web-admin/manifest-drafts"])
async def web_flag_manifest_draft_field(
    draft_id: str,
    body: ManifestDraftFlagField,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    return admin_service.flag_manifest_draft_field(user, draft_id, body.field_path, body.note)


@web_router.post("/admin/manifest-drafts/{draft_id}/regenerate", tags=["web-admin/manifest-drafts"])
def web_regenerate_manifest_draft(
    draft_id: str,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    return admin_service.regenerate_manifest_draft(user, draft_id)


@web_router.post(
    "/admin/manifest-drafts/{draft_id}/info-yaml", tags=["web-admin/manifest-drafts"]
)
async def web_generate_manifest_draft_info_yaml(
    draft_id: str,
    body: ManifestDraftInfoYamlRequest,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    return admin_service.generate_manifest_draft_info_yaml(user, draft_id, body.access_level.value)


@web_router.post(
    "/admin/manifest-drafts/{draft_id}/import", tags=["web-admin/manifest-drafts"]
)
def web_import_dataset_from_draft(
    draft_id: str,
    body: ManifestDraftImportRequest,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Publishes an approved draft straight to the catalog - the same
    import_dataset_package pipeline the Import Dataset Package tool uses,
    driven directly from the draft's own stored fields instead of a manual
    download/re-upload round-trip."""
    return admin_service.import_dataset_from_draft(user, draft_id, body.access_level.value, body.bucket_type)


@web_router.get("/admin/documentation-sync", tags=["web-admin/datasets"])
def admin_check_documentation_sync(
    dataset_id: Optional[str] = None,
    check_all: bool = False,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Check which datasets have documentation out of sync with filestore.
    Pass dataset_id for the interactive per-dataset check, or check_all=true
    for a summary count across every dataset (e.g. the admin overview).
    """
    return admin_service.check_dataset_documentation_sync(user, dataset_id, check_all=check_all)


@web_router.post("/admin/documentation-sync", tags=["web-admin/datasets"])
def admin_run_documentation_sync(
    body: DocumentationSyncRequest,
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Sync dataset documentation from filestore into cached database fields."""
    return admin_service.sync_dataset_documentation(
        user,
        dataset_id=body.dataset_id,
        only_outdated=body.only_outdated,
        force=body.force,
    )


@web_router.post("/admin/validate/tabular", tags=["web-admin/validate"])
async def admin_validate_tabular(
    manifest_file: UploadFile = File(...),
    table_file: UploadFile | None = File(None),
    table_name: str | None = Form(None),
    deep_check: bool = Form(False),
    extra_column_policy: str = Form("warn"),
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Validate a tabular manifest and optional data file."""
    return admin_service.validate_dataset(
        user,
        dataset_kind=DatasetKind.TABULAR,
        manifest_file=manifest_file,
        data_file=table_file,
        table_name=table_name,
        deep_check=deep_check,
        extra_column_policy=extra_column_policy,
    )


@web_router.post("/admin/validate/geojson", tags=["web-admin/validate"])
async def admin_validate_geojson(
    manifest_file: UploadFile = File(...),
    geojson_file: UploadFile | None = File(None),
    deep_check: bool = Form(False),
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """Validate a GeoJSON manifest and optional GeoJSON payload."""
    return admin_service.validate_dataset(
        user,
        dataset_kind=DatasetKind.GEOJSON,
        manifest_file=manifest_file,
        data_file=geojson_file,
        deep_check=deep_check,
    )


# =============================================================================
# Chat Endpoints (AI Assistant)
# =============================================================================


class ChatRequest(BaseModel):
    message: str
    session_id: Optional[str] = None
    history: Optional[List[dict]] = None
    provider: Optional[str] = None  # "bedrock" or "openrouter"


class ChatSessionCreate(BaseModel):
    title: Optional[str] = None


@web_router.post("/chat", tags=["chat"])
async def chat(
    body: ChatRequest,
    user: User = Depends(get_current_web_user),
):
    """
    Send a message to the AI assistant and get a response.

    This is a non-streaming endpoint that returns the complete response.
    For streaming responses, use the /chat/stream endpoint.

    The AI assistant can search datasets, get details, and help users
    discover data relevant to their needs.

    Supports optional `provider` parameter: "bedrock" (default) or "openrouter".
    """
    from dataio.api.services.chat_service import ChatService

    chat_service = ChatService(provider=body.provider)
    history = body.history or []

    result = await chat_service.chat(
        user_message=body.message,
        conversation_history=history,
        user_email=user.email,
    )

    return {
        "response": result["response"],
        "tool_calls": result["tool_calls"],
    }


@web_router.post("/chat/stream", tags=["chat"])
async def chat_stream(
    body: ChatRequest,
    user: User = Depends(get_current_web_user),
):
    """
    Send a message to the AI assistant and stream the response.

    Returns a Server-Sent Events (SSE) stream with the following event types:
    - text: Partial text content
    - tool_use: Tool being called
    - tool_result: Tool execution result
    - done: Stream complete
    - error: Error occurred

    The AI assistant can search datasets, get details, and help users
    discover data relevant to their needs.

    Supports optional `provider` parameter: "bedrock" (default) or "openrouter".
    """
    from fastapi.responses import StreamingResponse
    from dataio.api.services.chat_service import CHAT_ERROR_MESSAGE, ChatService
    import json

    chat_service = ChatService(provider=body.provider)
    history = body.history or []

    logger.info(f"Starting chat stream with provider: {body.provider}")

    async def generate():
        try:
            event_count = 0
            async for event in chat_service.chat_stream(
                user_message=body.message,
                conversation_history=history,
                user_email=user.email,
                session_id=body.session_id,
            ):
                event_count += 1
                logger.debug(f"Router yielding event #{event_count}: {event.get('type')}")
                yield f"data: {json.dumps(event)}\n\n"
            logger.info(f"Chat stream completed, yielded {event_count} events")
        except Exception as e:
            logger.exception(f"Error in chat stream generate: {e}")
            yield f"data: {json.dumps({'type': 'error', 'message': CHAT_ERROR_MESSAGE})}\n\n"

    return StreamingResponse(
        generate(),
        media_type="text/event-stream",
        headers=STREAM_HEADERS,
    )


@web_router.get("/chat/sessions", tags=["chat"])
async def list_chat_sessions(
    limit: int = 20,
    offset: int = 0,
    user: User = Depends(get_current_web_user),
):
    """
    List the user's chat sessions.
    """
    from dataio.api.services.chat_service import ChatHistoryService

    history_service = ChatHistoryService()
    sessions = await history_service.list_sessions(
        user_email=user.email,
        limit=limit,
        offset=offset,
    )
    return {"sessions": sessions}


@web_router.post("/chat/sessions", tags=["chat"])
async def create_chat_session(
    body: ChatSessionCreate,
    user: User = Depends(get_current_web_user),
):
    """
    Create a new chat session.
    """
    from dataio.api.services.chat_service import ChatHistoryService

    history_service = ChatHistoryService()
    session_id = await history_service.create_session(
        user_email=user.email,
        title=body.title,
    )
    return {"session_id": session_id}


@web_router.get("/chat/sessions/{session_id}", tags=["chat"])
async def get_chat_session(
    session_id: str,
    user: User = Depends(get_current_web_user),
):
    """
    Get chat history for a session.
    """
    from dataio.api.services.chat_service import ChatHistoryService

    history_service = ChatHistoryService()
    history = await history_service.get_session_history(
        session_id=session_id,
        user_email=user.email,
    )
    return {"session_id": session_id, "messages": history}


@web_router.delete("/chat/sessions/{session_id}", tags=["chat"])
async def delete_chat_session(
    session_id: str,
    user: User = Depends(get_current_web_user),
):
    """
    Delete a chat session.
    """
    from dataio.api.services.chat_service import ChatHistoryService

    history_service = ChatHistoryService()
    deleted = await history_service.delete_session(
        session_id=session_id,
        user_email=user.email,
    )
    return {"deleted": deleted}


# =============================================================================
# Admin Metrics & Analytics Endpoints
# =============================================================================


@web_router.get("/admin/metrics/downloads", tags=["web-admin/metrics"])
async def admin_get_download_metrics(
    search: Optional[str] = None,
    dataset_id: Optional[str] = None,
    user_email: Optional[str] = None,
    channel: Optional[str] = None,
    # The admin CSV export requests up to 100000 rows in one call
    limit: int = Query(100, ge=1, le=100000),
    offset: int = Query(0, ge=0),
    user: User = Depends(get_current_web_user),
    admin_service: WebAdminService = Depends(WebAdminService),
):
    """
    Get dataset download audit logs and analytics summary.

    Requires admin privileges.
    """
    return admin_service.get_download_metrics(
        user,
        search=search,
        dataset_id=dataset_id,
        user_email=user_email,
        channel=channel,
        limit=limit,
        offset=offset,
    )

