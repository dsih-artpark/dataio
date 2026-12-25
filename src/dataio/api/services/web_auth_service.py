"""
Web authentication service for handling login, logout, and session management.

Coordinates between OTP, JWT, and passkey authentication mechanisms.
"""

import os
import secrets
import logging
from urllib.parse import urlencode
from datetime import datetime, timezone, timedelta
from typing import Optional
from fastapi import HTTPException
import requests

from dataio.api.database.config import Session as DBSession
from dataio.api.database.models import (
    User,
    Session as WebSession,
    MagicLinkToken,
    OAuthIdentity,
    UserAPIKey,
    WebAuthnCredential,
)
from dataio.api.services.base_service import BaseService
from dataio.api.services.email_service import EmailService
from dataio.api.auth import keycloak
from dataio.api.auth.otp import create_otp, verify_otp
from dataio.api.auth.email_validator import validate_registration_email
from dataio.api.auth.security import (
    GENERIC_AUTH_INITIATE_MESSAGE,
    ensure_user_can_authenticate,
    enforce_rate_limit,
    get_auth_block_reason,
    normalize_email,
    record_auth_event,
)
from dataio.api.auth.jwt import (
    create_access_token,
    create_refresh_token,
    create_session,
    explain_refresh_failure,
    find_session_for_logout,
    get_current_session,
    revoke_session,
    revoke_session_by_id as revoke_session_record,
    revoke_all_user_sessions,
    revoke_sessions_by_keycloak_sid,
    renew_session,
    validate_refresh_token,
    REFRESH_REVOKED,
    REFRESH_SUPERSEDED,
)
from dataio.api.auth.passkey import (
    get_registration_options,
    verify_registration,
    get_authentication_options,
    verify_authentication,
    has_passkey,
    get_user_passkeys,
    delete_passkey,
)

# Magic link configuration
MAGIC_LINK_EXPIRY_MINUTES = int(os.getenv("MAGIC_LINK_EXPIRY_MINUTES", "30"))
INVITATION_LINK_EXPIRY_HOURS = int(os.getenv("INVITATION_LINK_EXPIRY_HOURS", "48"))
FRONTEND_URL = os.getenv("FRONTEND_URL", "http://localhost:3000")
WEB_API_BASE_URL = os.getenv("WEB_API_BASE_URL", "http://localhost:8000")
GOOGLE_OAUTH_CLIENT_ID = os.getenv("GOOGLE_OAUTH_CLIENT_ID")
GOOGLE_OAUTH_CLIENT_SECRET = os.getenv("GOOGLE_OAUTH_CLIENT_SECRET")
GOOGLE_OAUTH_REDIRECT_URI = os.getenv(
    "GOOGLE_OAUTH_REDIRECT_URI",
    f"{WEB_API_BASE_URL}/api/v1/web/auth/oauth/google/callback",
)
GITHUB_OAUTH_CLIENT_ID = os.getenv("GITHUB_OAUTH_CLIENT_ID")
GITHUB_OAUTH_CLIENT_SECRET = os.getenv("GITHUB_OAUTH_CLIENT_SECRET")
GITHUB_OAUTH_REDIRECT_URI = os.getenv(
    "GITHUB_OAUTH_REDIRECT_URI",
    f"{WEB_API_BASE_URL}/api/v1/web/auth/oauth/github/callback",
)

# Saved in `users.verified_by` when an ARTPARK SSO (Keycloak) login approved the
# user, instead of a DataIO admin.
SSO_APPROVER = "artpark-sso"

# 401 reply when Keycloak ended an ARTPARK SSO session. The `code` lets the web
# app show the message on the login page (web/src/lib/api.ts).
ARTPARK_SESSION_ENDED = {
    "code": "artpark_session_ended",
    "message": "Your ARTPARK session has ended. Please log in again.",
}

# 401 reply when a refresh token was replaced a moment ago, most often by another
# tab refreshing with the same cookie. Only this reply is worth one retry in the
# browser, which by then has the newer cookie (web/src/lib/api.ts).
REFRESH_SUPERSEDED_DETAIL = {
    "code": "refresh_superseded",
    "message": "Invalid or expired refresh token",
}

logger = logging.getLogger(__name__)


class WebAuthService(BaseService):
    """Service for web-based authentication operations."""

    def __init__(self):
        super().__init__()
        self.email_service = EmailService()

    @staticmethod
    def _ip_subject(ip_address: Optional[str]) -> str:
        return f"ip:{ip_address or 'unknown'}"

    @staticmethod
    def _email_subject(email: str) -> str:
        return f"email:{normalize_email(email)}"

    def _build_pending_response(self, user: User) -> dict:
        _, verification_status, status_message = validate_registration_email(user.email)
        return {
            "user": {
                "email": user.email,
                "display_name": user.display_name,
                "is_admin": user.is_admin,
                "email_verified": user.email_verified,
                "verification_status": verification_status,
            },
            "verification_status": verification_status,
            "verification_message": status_message if verification_status == "pending" else None,
            "needs_passkey": not has_passkey(user.email),
        }

    def _create_auth_payload(
        self,
        user: User,
        user_agent: Optional[str] = None,
        ip_address: Optional[str] = None,
        keycloak_sid: Optional[str] = None,
        session_id=None,
        previous_refresh_token: Optional[str] = None,
    ) -> dict:
        """
        Make the tokens for a user.

        A new login (no `session_id`) creates a session row. A token refresh
        passes its `session_id` and the refresh token it used, and the same row
        gets a new refresh token only if it still holds that old one.
        The access token carries the session id, so ending the session stops
        the access token at once.
        """
        refresh_token, refresh_jti, expires_at = create_refresh_token(user.email)
        if session_id is None:
            session_id = create_session(
                user_email=user.email,
                refresh_token=refresh_token,
                refresh_token_jti=refresh_jti,
                expires_at=expires_at,
                user_agent=user_agent,
                ip_address=ip_address,
                keycloak_sid=keycloak_sid,
            ).id
        elif not renew_session(
            session_id,
            refresh_jti,
            expires_at,
            previous_refresh_token,
            user_agent=user_agent,
            ip_address=ip_address,
        ):
            # Most often renewed by another request at the same time. The browser
            # may retry once with the newer cookie; a logged-out session then gets
            # the plain refusal.
            raise HTTPException(status_code=401, detail=REFRESH_SUPERSEDED_DETAIL)
        access_token = create_access_token(user.email, session_id=str(session_id))
        return {
            "access_token": access_token,
            "refresh_token": refresh_token,
            "token_type": "bearer",
            "user": {
                "email": user.email,
                "display_name": user.display_name,
                "is_admin": user.is_admin,
                "email_verified": user.email_verified,
                "verification_status": getattr(user, "verification_status", "verified"),
            },
            "needs_passkey": not has_passkey(user.email),
        }

    def _send_sign_in_alert(
        self,
        user_email: str,
        method: str,
        ip_address: Optional[str] = None,
        user_agent: Optional[str] = None,
    ) -> None:
        """Send a best-effort notification for successful interactive sign-ins."""
        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        try:
            self.email_service.send_sign_in_alert_email(
                to_email=user_email,
                method=method,
                timestamp=timestamp,
                ip_address=ip_address,
                user_agent=user_agent,
            )
        except Exception as exc:
            self.logger.warning(
                "Failed to send sign-in alert to %s: %s",
                user_email,
                exc,
            )

    def _get_or_create_user(
        self,
        email: str,
        session,
        email_verified: bool,
        source: str,
        approved_upstream: bool = False,
    ) -> tuple[User, str, Optional[str], bool]:
        """
        Find a user, or create one.

        A new user's status comes from the email domain (see email_validator).
        With `approved_upstream=True` (ARTPARK SSO) the domain check is skipped and
        the new user starts verified: Keycloak has already approved them.
        """
        user = session.query(User).filter(User.email == email).first()
        created = False
        if user:
            return user, user.verification_status, None, created

        if approved_upstream:
            verification_status, status_message = "verified", None
        else:
            _, verification_status, status_message = validate_registration_email(email)
        now = datetime.now(timezone.utc)
        user = User(
            email=email,
            is_group=False,
            is_admin=False,
            email_verified=email_verified,
            last_login=now if verification_status == "verified" else None,
            created_at=now,
            verification_status=verification_status,
            registered_at=now,
            verified_at=now if verification_status == "verified" else None,
            verified_by=SSO_APPROVER if approved_upstream else None,
        )
        session.add(user)
        session.commit()
        session.refresh(user)
        created = True
        record_auth_event(
            event_type="user.auto_provision",
            outcome="success",
            actor_email=email,
            target_email=email,
            details={"source": source, "verification_status": verification_status},
        )
        return user, verification_status, status_message, created

    def _upsert_oauth_identity(
        self,
        provider: str,
        provider_user_id: str,
        user_email: str,
        provider_email: Optional[str],
        provider_email_verified: bool,
    ) -> None:
        session = DBSession()
        try:
            identity = (
                session.query(OAuthIdentity)
                .filter(
                    OAuthIdentity.provider == provider,
                    OAuthIdentity.provider_user_id == provider_user_id,
                )
                .first()
            )
            now = datetime.now(timezone.utc)
            if not identity:
                identity = OAuthIdentity(
                    provider=provider,
                    provider_user_id=provider_user_id,
                    user_email=user_email,
                    provider_email=provider_email,
                    provider_email_verified=provider_email_verified,
                    created_at=now,
                    last_login_at=now,
                )
                session.add(identity)
            else:
                identity.user_email = user_email
                identity.provider_email = provider_email
                identity.provider_email_verified = provider_email_verified
                identity.last_login_at = now
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def initiate_login(
        self,
        email: str,
        user_agent: Optional[str] = None,
        ip_address: Optional[str] = None,
    ) -> dict:
        """
        Initiate login by sending OTP to email.

        Args:
            email: The user's email address

        Returns:
            dict: Response with status

        Raises:
            HTTPException: If rate limit exceeded or email sending fails
        """
        email = normalize_email(email)
        session = DBSession()
        try:
            enforce_rate_limit("login_initiate", self._ip_subject(ip_address), limit=20)
            enforce_rate_limit("login_initiate", self._email_subject(email), limit=5)

            user = session.query(User).filter(User.email == email).first()
            if user:
                try:
                    ensure_user_can_authenticate(user, reveal_reason=False)
                except HTTPException:
                    record_auth_event(
                        event_type="login.initiate",
                        outcome="blocked",
                        actor_email=email,
                        target_email=email,
                        ip_address=ip_address,
                        user_agent=user_agent,
                        details={"reason": "account_not_eligible"},
                    )
                    return {"sent": True, "message": GENERIC_AUTH_INITIATE_MESSAGE}

            # Generate OTP for both existing and first-time users to keep sign-in and sign-up unified
            try:
                otp_code, _ = create_otp(email, purpose="login")
            except ValueError as e:
                record_auth_event(
                    event_type="login.initiate",
                    outcome="rate_limited",
                    actor_email=email,
                    target_email=email,
                    ip_address=ip_address,
                    user_agent=user_agent,
                    details={"reason": str(e)},
                )
                raise HTTPException(status_code=429, detail=str(e))

            # Send OTP email
            if not self.email_service.send_otp_email(email, otp_code):
                self.logger.error(f"Failed to send OTP email to: {email}")
                record_auth_event(
                    event_type="login.initiate",
                    outcome="failed",
                    actor_email=email,
                    target_email=email,
                    ip_address=ip_address,
                    user_agent=user_agent,
                    details={"reason": "email_send_failed"},
                )
                raise HTTPException(
                    status_code=500,
                    detail="Failed to send login code. Please try again."
                )

            self.logger.info(f"OTP sent for login: {email}")
            record_auth_event(
                event_type="login.initiate",
                outcome="success",
                actor_email=email,
                target_email=email,
                ip_address=ip_address,
                user_agent=user_agent,
            )
            return {"sent": True, "message": GENERIC_AUTH_INITIATE_MESSAGE}
        except HTTPException:
            raise

        finally:
            session.close()

    def verify_login(
        self,
        email: str,
        code: str,
        user_agent: Optional[str] = None,
        ip_address: Optional[str] = None,
    ) -> dict:
        """
        Verify OTP and create session.

        Args:
            email: The user's email address
            code: The OTP code
            user_agent: Optional browser user agent
            ip_address: Optional client IP address

        Returns:
            dict: Response with tokens and user info

        Raises:
            HTTPException: If verification fails
        """
        email = normalize_email(email)
        enforce_rate_limit("login_verify", self._ip_subject(ip_address), limit=10)
        enforce_rate_limit("login_verify", self._email_subject(email), limit=10)
        session = DBSession()
        try:
            # Verify OTP
            if not verify_otp(email, code, purpose="login"):
                record_auth_event(
                    event_type="login.verify",
                    outcome="failed",
                    actor_email=email,
                    target_email=email,
                    ip_address=ip_address,
                    user_agent=user_agent,
                    details={"reason": "invalid_otp"},
                )
                raise HTTPException(
                    status_code=401,
                    detail="Invalid or expired code"
                )

            # Get user
            user = session.query(User).filter(User.email == email).first()
            status_message = None
            if not user:
                user, verification_status, status_message, _ = self._get_or_create_user(
                    email=email,
                    session=session,
                    email_verified=True,
                    source="otp_login",
                )
            else:
                verification_status = user.verification_status

            block_reason = get_auth_block_reason(user)
            if block_reason and verification_status != "pending":
                raise HTTPException(status_code=403, detail=block_reason)

            # Update last login and email verification
            if verification_status == "verified":
                user.last_login = datetime.now(timezone.utc)
            user.email_verified = True
            session.commit()
            if verification_status != "verified":
                self.logger.info(f"User pending approval after OTP sign-in: {email}")
                response = self._build_pending_response(user)
                record_auth_event(
                    event_type="login.verify",
                    outcome="pending",
                    actor_email=email,
                    target_email=email,
                    ip_address=ip_address,
                    user_agent=user_agent,
                    details={"verification_status": verification_status},
                )
                return response

            auth_payload = self._create_auth_payload(
                user=user,
                user_agent=user_agent,
                ip_address=ip_address,
            )

            self.logger.info(f"User logged in: {email}")
            self._send_sign_in_alert(
                user_email=email,
                method="Email code",
                ip_address=ip_address,
                user_agent=user_agent,
            )
            record_auth_event(
                event_type="login.verify",
                outcome="success",
                actor_email=email,
                target_email=email,
                ip_address=ip_address,
                user_agent=user_agent,
                details={"needs_passkey": auth_payload["needs_passkey"]},
            )
            return auth_payload

        except HTTPException:
            raise
        except Exception as e:
            session.rollback()
            self.logger.error(f"Login verification failed: {str(e)}")
            record_auth_event(
                event_type="login.verify",
                outcome="failed",
                actor_email=email,
                target_email=email,
                ip_address=ip_address,
                user_agent=user_agent,
                details={"reason": "unexpected_error"},
            )
            raise HTTPException(status_code=500, detail="Login failed")
        finally:
            session.close()

    def refresh_tokens(
        self,
        refresh_token: str,
        user_agent: Optional[str] = None,
        ip_address: Optional[str] = None,
        keycloak_refresh_token: Optional[str] = None,
    ) -> dict:
        """
        Refresh access token using refresh token.

        Args:
            refresh_token: The refresh token
            user_agent: Optional browser user agent
            ip_address: Optional client IP address
            keycloak_refresh_token: The Keycloak refresh token from its cookie
                (ARTPARK SSO sessions only)

        Returns:
            dict: Response with new tokens. For an ARTPARK SSO session it may also
            have `keycloak_refresh_token`, the new one for the cookie.

        Raises:
            HTTPException: If refresh fails
        """
        enforce_rate_limit("token_refresh", self._ip_subject(ip_address), limit=30)

        # Validate refresh token
        db_session = validate_refresh_token(refresh_token)
        if not db_session:
            why, ended = explain_refresh_failure(refresh_token)
            record_auth_event(
                event_type="token.refresh",
                outcome="failed",
                ip_address=ip_address,
                user_agent=user_agent,
                details={"reason": "invalid_refresh_token", "why": why},
            )
            if why == REFRESH_REVOKED and ended is not None and ended.keycloak_sid:
                # Ended from ARTPARK (for example logout on another ARTPARK app):
                # say so, like a refusal from Keycloak at refresh time.
                raise HTTPException(status_code=401, detail=ARTPARK_SESSION_ENDED)
            if why == REFRESH_SUPERSEDED:
                raise HTTPException(status_code=401, detail=REFRESH_SUPERSEDED_DETAIL)
            raise HTTPException(
                status_code=401,
                detail="Invalid or expired refresh token"
            )

        user_email = db_session.user_email
        session = DBSession()
        try:
            user = session.query(User).filter(User.email == user_email).first()
            if not user:
                raise HTTPException(status_code=401, detail="User not found")
            ensure_user_can_authenticate(user)
        finally:
            session.close()

        new_keycloak_token = None
        if db_session.keycloak_sid:
            new_keycloak_token = self._refresh_keycloak_session(
                db_session,
                keycloak_refresh_token,
                ip_address=ip_address,
                user_agent=user_agent,
            )

        # Same session row, new refresh token. Open tabs keep working, and the
        # Keycloak link (keycloak_sid) stays on the row.
        auth_payload = self._create_auth_payload(
            user=user,
            session_id=db_session.id,
            previous_refresh_token=refresh_token,
            user_agent=user_agent,
            ip_address=ip_address,
        )
        if new_keycloak_token:
            auth_payload["keycloak_refresh_token"] = new_keycloak_token

        self.logger.info(f"Tokens refreshed for user: {user_email}")
        record_auth_event(
            event_type="token.refresh",
            outcome="success",
            actor_email=user_email,
            target_email=user_email,
            ip_address=ip_address,
            user_agent=user_agent,
        )
        return auth_payload

    def _refresh_keycloak_session(
        self,
        db_session: WebSession,
        keycloak_refresh_token: Optional[str],
        ip_address: Optional[str] = None,
        user_agent: Optional[str] = None,
    ) -> Optional[str]:
        """
        Ask Keycloak if an ARTPARK SSO session may go on, at each DataIO token refresh.

        - Keycloak refuses (logged out elsewhere, user disabled, session expired),
          the cookie's token belongs to another Keycloak session, or the Keycloak
          cookie is missing: the DataIO session is ended, 401.
        - Keycloak cannot be reached: the session goes on this time (a Keycloak
          hiccup must not log everyone out); it is asked again next refresh.
        - Keycloak agrees: returns its new refresh token, for the cookie.

        Returns:
            The new Keycloak refresh token; None keeps the cookie as it is.
        """
        reason = "no_keycloak_token"
        if keycloak_refresh_token:
            try:
                return keycloak.refresh(
                    keycloak_refresh_token, expected_sid=db_session.keycloak_sid
                )
            except keycloak.KeycloakUnavailable as exc:
                self.logger.warning(
                    "Keycloak not reachable on token refresh, keeping the session: %s", exc
                )
                return None
            except keycloak.KeycloakSessionMismatch:
                reason = "keycloak_session_mismatch"
            except keycloak.KeycloakSessionEnded:
                reason = "keycloak_session_ended"

        revoke_session_record(db_session.user_email, str(db_session.id))
        record_auth_event(
            event_type="token.refresh",
            outcome="failed",
            actor_email=db_session.user_email,
            target_email=db_session.user_email,
            ip_address=ip_address,
            user_agent=user_agent,
            details={"reason": reason},
        )
        raise HTTPException(status_code=401, detail=ARTPARK_SESSION_ENDED)

    def logout(
        self,
        refresh_token: Optional[str],
        access_token: Optional[str] = None,
        keycloak_refresh_token: Optional[str] = None,
    ) -> dict:
        """
        Logout by revoking the session.

        Args:
            refresh_token: The refresh token to revoke (from the cookie)
            access_token: The access token, used only to find the session when
                the refresh cookie is missing
            keycloak_refresh_token: The Keycloak refresh token from its cookie,
                used to end the Keycloak session (ARTPARK SSO only)

        Returns:
            dict: Response with status. For an ARTPARK SSO session it also has
            `logout_url`, Keycloak's logout page, so the browser can log out of
            every ARTPARK app. The Keycloak session is also ended from the server.
            This works even if the DataIO session already
            ended (revoked elsewhere or expired), so the Keycloak session is
            never left behind.
        """
        current = find_session_for_logout(refresh_token, access_token)
        if refresh_token and revoke_session(refresh_token):
            self.logger.info("Session revoked successfully")
        elif current and current.revoked_at is None:
            # No usable refresh cookie, but the access token named the session:
            # end that session too, so its access token stops working now.
            if revoke_session_record(current.user_email, str(current.id)):
                self.logger.info("Session revoked via access token")
        record_auth_event(event_type="logout", outcome="success")
        if current and current.keycloak_sid and keycloak.is_configured():
            # End the Keycloak session from the server, so every ARTPARK app is
            # logged out even if the browser never reaches Keycloak's page.
            keycloak.end_session(keycloak_refresh_token)
            # The browser still visits Keycloak's logout page to clear Keycloak's own
            # cookie. The session has already ended, so Keycloak does not ask to confirm.
            return {"logged_out": True, "logout_url": keycloak.logout_url()}
        return {"logged_out": True}

    def end_browser_session(self, refresh_token: Optional[str], reason: str) -> None:
        """
        End the DataIO session whose refresh token this browser sent, around an ARTPARK login.

        Used when:
        - the ARTPARK login failed ("artpark_login_failed"): the browser may hold
          another person's session (OTP, passkey, Google, GitHub or an old
          ARTPARK one). Showing nobody is safer than showing the wrong person.
        - the ARTPARK login worked ("replaced_by_artpark_login"): the new session
          takes over this browser. Without this, every silent link from another
          ARTPARK app would leave one more active session behind.

        Only the DataIO session ends: the Keycloak session is not touched.
        Never raises: the login redirect must still happen.
        """
        if not refresh_token:
            return
        try:
            if revoke_session(refresh_token):
                record_auth_event(
                    event_type="session.revoke",
                    outcome="success",
                    details={"reason": reason},
                )
        except Exception:
            self.logger.exception("Could not end the browser's session (%s)", reason)

    def logout_keycloak_session(self, keycloak_sid: str) -> dict:
        """
        End the DataIO sessions made from one Keycloak session.

        Called when Keycloak reports a logout on another ARTPARK app.
        """
        count = revoke_sessions_by_keycloak_sid(keycloak_sid)
        record_auth_event(
            event_type="logout.keycloak_backchannel",
            outcome="success",
            details={"revoked_sessions": count},
        )
        return {"revoked_sessions": count}

    def logout_all_sessions(self, user_email: str) -> dict:
        """
        Logout from all sessions.

        Args:
            user_email: The user's email address

        Returns:
            dict: Response with count of revoked sessions
        """
        count = revoke_all_user_sessions(user_email)
        self.logger.info(f"Revoked {count} sessions for user: {user_email}")
        record_auth_event(
            event_type="logout_all",
            outcome="success",
            actor_email=user_email,
            target_email=user_email,
            details={"revoked_sessions": count},
        )
        return {"revoked_sessions": count}

    def list_sessions(
        self,
        user_email: str,
        current_refresh_token: Optional[str] = None,
    ) -> dict:
        """List active sessions for the user, marking the current browser session when possible."""
        current_session = get_current_session(current_refresh_token)
        session = DBSession()
        try:
            db_sessions = (
                session.query(WebSession)
                .filter(
                    WebSession.user_email == user_email,
                    WebSession.revoked_at.is_(None),
                )
                .order_by(
                    WebSession.last_seen_at.desc(),
                    WebSession.created_at.desc(),
                )
                .all()
            )
            active_sessions = []
            current_session_id = str(current_session.id) if current_session else None
            for db_session in db_sessions:
                active_sessions.append(
                    {
                        "id": str(db_session.id),
                        "created_at": db_session.created_at.isoformat(),
                        "last_seen_at": db_session.last_seen_at.isoformat(),
                        "expires_at": db_session.expires_at.isoformat(),
                        "ip_address": db_session.ip_address,
                        "user_agent": db_session.user_agent,
                        "current": str(db_session.id) == current_session_id,
                    }
                )
            return {"sessions": active_sessions}
        finally:
            session.close()

    def revoke_session_by_id(
        self,
        user_email: str,
        session_id: str,
        current_refresh_token: Optional[str] = None,
        keycloak_refresh_token: Optional[str] = None,
    ) -> dict:
        """
        Revoke one active session owned by the current user.

        When it is this browser's own ARTPARK SSO session (found from
        `current_refresh_token`), the Keycloak session is ended too, with the
        browser's Keycloak cookie. Otherwise the logout that follows could no
        longer do it, and Keycloak would ask "Do you want to log out?".
        """
        # Looked up before revoking: an ended session can no longer be found this way.
        current = get_current_session(current_refresh_token) if keycloak_refresh_token else None
        ends_keycloak = bool(
            current and str(current.id) == str(session_id) and current.keycloak_sid
        )
        revoked = revoke_session_record(user_email, session_id)
        if not revoked:
            raise HTTPException(status_code=404, detail="Session not found")
        if ends_keycloak and keycloak.is_configured():
            keycloak.end_session(keycloak_refresh_token)
        record_auth_event(
            event_type="session.revoke",
            outcome="success",
            actor_email=user_email,
            target_email=user_email,
            details={"session_id": session_id},
        )
        return {"revoked": True, "session_id": session_id}

    # Passkey methods

    def get_passkey_registration_options(self, user_email: str) -> dict:
        """
        Get WebAuthn registration options for passkey setup.

        Args:
            user_email: The user's email address

        Returns:
            dict: WebAuthn registration options
        """
        try:
            options = get_registration_options(user_email)
            return {"options": options}
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    def verify_passkey_registration(
        self,
        user_email: str,
        credential: dict,
        device_name: Optional[str] = None,
    ) -> dict:
        """
        Verify and store a new passkey.

        Args:
            user_email: The user's email address
            credential: The WebAuthn credential response
            device_name: Optional name for the passkey

        Returns:
            dict: Response with passkey info
        """
        try:
            db_credential = verify_registration(user_email, credential, device_name)

            # Send notification email
            self.email_service.send_passkey_added_email(
                user_email, db_credential.device_name
            )

            self.logger.info(f"Passkey registered for user: {user_email}")
            record_auth_event(
                event_type="passkey.register",
                outcome="success",
                actor_email=user_email,
                target_email=user_email,
                details={"device_name": db_credential.device_name},
            )
            return {
                "success": True,
                "passkey": {
                    "id": str(db_credential.id),
                    "device_name": db_credential.device_name,
                    "created_at": db_credential.created_at.isoformat(),
                },
            }
        except ValueError as e:
            record_auth_event(
                event_type="passkey.register",
                outcome="failed",
                actor_email=user_email,
                target_email=user_email,
                details={"reason": str(e)},
            )
            raise HTTPException(status_code=400, detail=str(e))

    def get_passkey_authentication_options(
        self,
        email: Optional[str],
        user_agent: Optional[str] = None,
        ip_address: Optional[str] = None,
    ) -> dict:
        """
        Get WebAuthn authentication options for passkey login.

        Args:
            email: The user's email address

        Returns:
            dict: WebAuthn authentication options
        """
        email = normalize_email(email) if email else None
        enforce_rate_limit("passkey_login_options", self._ip_subject(ip_address), limit=20)
        if email:
            enforce_rate_limit("passkey_login_options", self._email_subject(email), limit=10)
        session = DBSession()
        try:
            if email:
                user = session.query(User).filter(User.email == email).first()
                if not user:
                    raise HTTPException(
                        status_code=400,
                        detail="Passkey sign-in is not available for this account"
                    )
                ensure_user_can_authenticate(user, reveal_reason=False)

            options = get_authentication_options(email)
            return {"options": options}
        except HTTPException as exc:
            record_auth_event(
                event_type="passkey.login_options",
                outcome="blocked",
                target_email=email,
                ip_address=ip_address,
                user_agent=user_agent,
                details={"reason": exc.detail},
            )
            raise HTTPException(
                status_code=400,
                detail="Passkey sign-in is not available for this account"
            )
        except ValueError as e:
            record_auth_event(
                event_type="passkey.login_options",
                outcome="failed",
                target_email=email,
                ip_address=ip_address,
                user_agent=user_agent,
                details={"reason": str(e)},
            )
            raise HTTPException(
                status_code=400,
                detail="Passkey sign-in is not available for this account"
            )
        finally:
            session.close()

    def verify_passkey_authentication(
        self,
        email: Optional[str],
        credential: dict,
        user_agent: Optional[str] = None,
        ip_address: Optional[str] = None,
    ) -> dict:
        """
        Verify passkey authentication and create session.

        Args:
            email: The user's email address
            credential: The WebAuthn credential response
            user_agent: Optional browser user agent
            ip_address: Optional client IP address

        Returns:
            dict: Response with tokens and user info
        """
        email = normalize_email(email) if email else None
        enforce_rate_limit("passkey_login_verify", self._ip_subject(ip_address), limit=10)
        if email:
            enforce_rate_limit("passkey_login_verify", self._email_subject(email), limit=10)
        session = DBSession()
        try:
            # Verify passkey
            try:
                credential_record = verify_authentication(email, credential)
            except ValueError as e:
                record_auth_event(
                    event_type="passkey.login_verify",
                    outcome="failed",
                    actor_email=email,
                    target_email=email,
                    ip_address=ip_address,
                    user_agent=user_agent,
                    details={"reason": str(e)},
                )
                raise HTTPException(status_code=401, detail=str(e))

            # Get user
            user = session.query(User).filter(User.email == credential_record.user_email).first()
            if not user:
                raise HTTPException(status_code=401, detail="User not found")
            ensure_user_can_authenticate(user)

            # Update last login
            user.last_login = datetime.now(timezone.utc)
            session.commit()

            auth_payload = self._create_auth_payload(
                user=user,
                user_agent=user_agent,
                ip_address=ip_address,
            )

            self.logger.info(f"User logged in via passkey: {user.email}")
            self._send_sign_in_alert(
                user_email=user.email,
                method="Passkey",
                ip_address=ip_address,
                user_agent=user_agent,
            )
            record_auth_event(
                event_type="passkey.login_verify",
                outcome="success",
                actor_email=user.email,
                target_email=user.email,
                ip_address=ip_address,
                user_agent=user_agent,
            )
            return auth_payload

        except HTTPException:
            raise
        except Exception as e:
            session.rollback()
            self.logger.error(f"Passkey authentication failed: {str(e)}")
            raise HTTPException(status_code=500, detail="Authentication failed")
        finally:
            session.close()

    def list_user_passkeys(self, user_email: str) -> dict:
        """
        List all passkeys for a user.

        Args:
            user_email: The user's email address

        Returns:
            dict: Response with list of passkeys
        """
        passkeys = get_user_passkeys(user_email)
        return {"passkeys": passkeys}

    def remove_passkey(self, user_email: str, passkey_id: str) -> dict:
        """
        Remove a passkey.

        Args:
            user_email: The user's email address
            passkey_id: The ID of the passkey to remove

        Returns:
            dict: Response with status
        """
        deleted = delete_passkey(user_email, passkey_id)
        if not deleted:
            raise HTTPException(status_code=404, detail="Passkey not found")
        record_auth_event(
            event_type="passkey.remove",
            outcome="success",
            actor_email=user_email,
            target_email=user_email,
            details={"passkey_id": passkey_id},
        )
        return {"deleted": True}

    # =============================================================================
    # Registration Methods
    # =============================================================================

    def _create_magic_link_token(self, email: str, purpose: str) -> str:
        """Create a magic link token and store it in the database."""
        token = secrets.token_urlsafe(32)
        expires_at = datetime.now(timezone.utc) + timedelta(minutes=MAGIC_LINK_EXPIRY_MINUTES)

        session = DBSession()
        try:
            magic_link = MagicLinkToken(
                email=email,
                token=token,
                purpose=purpose,
                expires_at=expires_at,
            )
            session.add(magic_link)
            session.commit()
            return token
        finally:
            session.close()

    def _verify_magic_link_token(self, token: str, purpose: str) -> Optional[str]:
        """Verify a magic link token and return the email if valid."""
        session = DBSession()
        try:
            magic_link = session.query(MagicLinkToken).filter(
                MagicLinkToken.token == token,
                MagicLinkToken.purpose == purpose,
                MagicLinkToken.used_at.is_(None),
                MagicLinkToken.expires_at > datetime.now(timezone.utc),
            ).first()

            if not magic_link:
                return None

            # Mark as used
            magic_link.used_at = datetime.now(timezone.utc)
            session.commit()

            return magic_link.email
        finally:
            session.close()

    def initiate_registration(
        self,
        email: str,
        user_agent: Optional[str] = None,
        ip_address: Optional[str] = None,
    ) -> dict:
        """
        Initiate registration by validating email and sending verification.

        Args:
            email: The user's email address

        Returns:
            dict: Response with status and verification info
        """
        email = normalize_email(email)
        session = DBSession()
        try:
            enforce_rate_limit("register_initiate", self._ip_subject(ip_address), limit=20)
            enforce_rate_limit("register_initiate", self._email_subject(email), limit=5)
            # Check if user already exists
            existing_user = session.query(User).filter(User.email == email).first()
            if existing_user:
                raise HTTPException(
                    status_code=400,
                    detail="An account with this email already exists. Please sign in instead."
                )

            # Validate email domain
            is_valid, verification_status, message = validate_registration_email(email)
            if not is_valid:
                raise HTTPException(status_code=400, detail=message)

            # Generate OTP
            try:
                otp_code, _ = create_otp(email, purpose="registration")
            except ValueError as e:
                record_auth_event(
                    event_type="registration.initiate",
                    outcome="rate_limited",
                    target_email=email,
                    ip_address=ip_address,
                    user_agent=user_agent,
                    details={"reason": str(e)},
                )
                raise HTTPException(status_code=429, detail=str(e))

            # Generate magic link token
            magic_token = self._create_magic_link_token(email, purpose="registration")
            magic_link = f"{FRONTEND_URL}/verify-email?token={magic_token}&email={email}"

            # Send registration email with OTP and magic link
            if not self.email_service.send_registration_email(email, otp_code, magic_link):
                self.logger.error(f"Failed to send registration email to: {email}")
                record_auth_event(
                    event_type="registration.initiate",
                    outcome="failed",
                    target_email=email,
                    ip_address=ip_address,
                    user_agent=user_agent,
                    details={"reason": "email_send_failed"},
                )
                raise HTTPException(
                    status_code=500,
                    detail="Failed to send verification email. Please try again."
                )

            self.logger.info(f"Registration initiated for: {email} (status: {verification_status})")
            record_auth_event(
                event_type="registration.initiate",
                outcome="success",
                target_email=email,
                ip_address=ip_address,
                user_agent=user_agent,
                details={"verification_status": verification_status},
            )
            return {
                "sent": True,
                "message": "Verification email sent. Check your inbox.",
                "verification_status": verification_status,
            }

        except HTTPException:
            raise
        except Exception as e:
            self.logger.error(f"Registration initiation failed: {str(e)}")
            raise HTTPException(status_code=500, detail="Registration failed. Please try again.")
        finally:
            session.close()

    def verify_registration(
        self,
        email: str,
        code: Optional[str] = None,
        magic_token: Optional[str] = None,
        user_agent: Optional[str] = None,
        ip_address: Optional[str] = None,
    ) -> dict:
        """
        Complete registration by verifying OTP or magic link.

        Args:
            email: The user's email address
            code: The OTP code (if using OTP verification)
            magic_token: The magic link token (if using magic link)
            user_agent: Optional browser user agent
            ip_address: Optional client IP address

        Returns:
            dict: Response with tokens and user info
        """
        email = normalize_email(email)
        enforce_rate_limit("register_verify", self._ip_subject(ip_address), limit=10)
        enforce_rate_limit("register_verify", self._email_subject(email), limit=10)

        # Verify either OTP or magic link
        verified = False
        if code:
            verified = verify_otp(email, code, purpose="registration")
        elif magic_token:
            verified_email = self._verify_magic_link_token(magic_token, purpose="registration")
            verified = verified_email == email

        if not verified:
            record_auth_event(
                event_type="registration.verify",
                outcome="failed",
                target_email=email,
                ip_address=ip_address,
                user_agent=user_agent,
                details={"reason": "invalid_verification"},
            )
            raise HTTPException(
                status_code=401,
                detail="Invalid or expired verification code"
            )

        session = DBSession()
        try:
            # Check if user already exists (race condition protection)
            existing_user = session.query(User).filter(User.email == email).first()
            if existing_user:
                raise HTTPException(
                    status_code=400,
                    detail="Account already exists. Please sign in."
                )

            # Determine verification status based on email domain
            _, verification_status, status_message = validate_registration_email(email)

            # Create new user
            now = datetime.now(timezone.utc)
            user = User(
                email=email,
                is_group=False,
                is_admin=False,
                email_verified=True,
                last_login=now,
                created_at=now,
                verification_status=verification_status,
                registered_at=now,
                verified_at=now if verification_status == "verified" else None,
            )
            session.add(user)
            session.commit()

            self.logger.info(f"User registered: {email} (status: {verification_status})")
            response = {
                "user": {
                    "email": user.email,
                    "display_name": user.display_name,
                    "is_admin": user.is_admin,
                    "email_verified": user.email_verified,
                    "verification_status": user.verification_status,
                },
                "verification_status": verification_status,
                "verification_message": status_message if verification_status == "pending" else None,
            }
            if verification_status == "verified":
                auth_payload = self._create_auth_payload(
                    user=user,
                    user_agent=user_agent,
                    ip_address=ip_address,
                )
                response["access_token"] = auth_payload["access_token"]
                response["refresh_token"] = auth_payload["refresh_token"]
                response["token_type"] = auth_payload["token_type"]
                response["needs_passkey"] = auth_payload["needs_passkey"]
                self._send_sign_in_alert(
                    user_email=user.email,
                    method="Email verification",
                    ip_address=ip_address,
                    user_agent=user_agent,
                )

            record_auth_event(
                event_type="registration.verify",
                outcome="success",
                actor_email=email,
                target_email=email,
                ip_address=ip_address,
                user_agent=user_agent,
                details={"verification_status": verification_status},
            )
            return response

        except HTTPException:
            raise
        except Exception as e:
            session.rollback()
            self.logger.error(f"Registration failed: {str(e)}")
            record_auth_event(
                event_type="registration.verify",
                outcome="failed",
                target_email=email,
                ip_address=ip_address,
                user_agent=user_agent,
                details={"reason": "unexpected_error"},
            )
            raise HTTPException(status_code=500, detail="Registration failed")
        finally:
            session.close()

    # =============================================================================
    # Account Deletion Methods
    # =============================================================================

    def initiate_account_deletion(self, user_email: str) -> dict:
        """
        Initiate account deletion by sending verification code.

        Args:
            user_email: The user's email address

        Returns:
            dict: Response with status
        """
        session = DBSession()
        try:
            enforce_rate_limit("account_delete_initiate", self._email_subject(user_email), limit=3)
            user = session.query(User).filter(User.email == user_email).first()
            if not user:
                raise HTTPException(status_code=404, detail="User not found")

            # Generate OTP
            try:
                otp_code, _ = create_otp(user_email, purpose="account_deletion")
            except ValueError as e:
                raise HTTPException(status_code=429, detail=str(e))

            # Send deletion confirmation email
            if not self.email_service.send_account_deletion_email(user_email, otp_code):
                self.logger.error(f"Failed to send deletion email to: {user_email}")
                raise HTTPException(
                    status_code=500,
                    detail="Failed to send verification email. Please try again."
                )

            self.logger.info(f"Account deletion initiated for: {user_email}")
            record_auth_event(
                event_type="account.delete_initiate",
                outcome="success",
                actor_email=user_email,
                target_email=user_email,
            )
            return {
                "sent": True,
                "message": "Verification code sent. Check your email to confirm deletion.",
            }

        finally:
            session.close()

    def verify_account_deletion(self, user_email: str, code: str) -> dict:
        """
        Complete account deletion after OTP verification.

        Args:
            user_email: The user's email address
            code: The OTP code

        Returns:
            dict: Response with status
        """
        enforce_rate_limit("account_delete_verify", self._email_subject(user_email), limit=5)
        # Verify OTP
        if not verify_otp(user_email, code, purpose="account_deletion"):
            record_auth_event(
                event_type="account.delete_verify",
                outcome="failed",
                actor_email=user_email,
                target_email=user_email,
                details={"reason": "invalid_otp"},
            )
            raise HTTPException(
                status_code=401,
                detail="Invalid or expired verification code"
            )

        session = DBSession()
        try:
            user = session.query(User).filter(User.email == user_email).first()
            if not user:
                raise HTTPException(status_code=404, detail="User not found")

            # Delete all sessions (must delete, not just revoke, to avoid FK issues)
            from dataio.api.database.models import UserGroup, UserPermission, Session as SessionModel
            session.query(SessionModel).filter(SessionModel.user_email == user_email).delete()

            # Delete group memberships (no CASCADE on FK)
            session.query(UserGroup).filter(UserGroup.user_email == user_email).delete()

            # Delete permissions (no CASCADE on FK)
            session.query(UserPermission).filter(UserPermission.user_email == user_email).delete()

            # Delete API keys (CASCADE should handle this, but being explicit)
            session.query(UserAPIKey).filter(UserAPIKey.user_email == user_email).delete()

            # Delete passkeys (CASCADE should handle this, but being explicit)
            session.query(WebAuthnCredential).filter(WebAuthnCredential.user_email == user_email).delete()

            # Delete magic link tokens
            session.query(MagicLinkToken).filter(MagicLinkToken.email == user_email).delete()

            # Delete OTP tokens
            from dataio.api.database.models import OTPToken
            session.query(OTPToken).filter(OTPToken.email == user_email).delete()

            # Delete the user
            session.delete(user)
            session.commit()

            self.logger.info(f"Account deleted: {user_email}")
            record_auth_event(
                event_type="account.delete_verify",
                outcome="success",
                actor_email=user_email,
                target_email=user_email,
            )
            return {
                "deleted": True,
                "message": "Your account has been permanently deleted.",
            }

        except HTTPException:
            raise
        except Exception as e:
            session.rollback()
            self.logger.error(f"Account deletion failed: {str(e)}")
            raise HTTPException(status_code=500, detail="Account deletion failed")
        finally:
            session.close()

    # =============================================================================
    # Admin User Verification Methods
    # =============================================================================

    def get_pending_users(self, limit: int = 50, offset: int = 0) -> dict:
        """
        Get list of users pending verification.

        Args:
            limit: Maximum number of users to return
            offset: Number of users to skip

        Returns:
            dict: Response with list of pending users
        """
        session = DBSession()
        try:
            query = session.query(User).filter(
                User.verification_status == "pending",
                User.is_group == False,
            )

            total = query.count()
            users = query.order_by(User.registered_at.desc()).offset(offset).limit(limit).all()

            return {
                "users": [
                    {
                        "email": u.email,
                        "display_name": u.display_name,
                        "registered_at": u.registered_at.isoformat() if u.registered_at else None,
                        "verification_status": u.verification_status,
                    }
                    for u in users
                ],
                "total": total,
                "limit": limit,
                "offset": offset,
            }
        finally:
            session.close()

    def verify_user(self, user_email: str, admin_email: str) -> dict:
        """
        Verify (approve) a pending user.

        Args:
            user_email: The user to verify
            admin_email: The admin performing the verification

        Returns:
            dict: Response with status
        """
        session = DBSession()
        try:
            user = session.query(User).filter(User.email == user_email).first()
            if not user:
                raise HTTPException(status_code=404, detail="User not found")

            if user.verification_status == "verified":
                raise HTTPException(status_code=400, detail="User is already verified")

            user.verification_status = "verified"
            user.verified_at = datetime.now(timezone.utc)
            user.verified_by = admin_email
            session.commit()

            # Send notification email
            self.email_service.send_verification_approved_email(user_email)

            self.logger.info(f"User verified: {user_email} by {admin_email}")
            record_auth_event(
                event_type="admin.user_verify",
                outcome="success",
                actor_email=admin_email,
                target_email=user_email,
            )
            return {"verified": True, "email": user_email}

        except HTTPException:
            raise
        except Exception as e:
            session.rollback()
            self.logger.error(f"User verification failed: {str(e)}")
            raise HTTPException(status_code=500, detail="Verification failed")
        finally:
            session.close()

    def reject_user(self, user_email: str, admin_email: str) -> dict:
        """
        Reject a pending user.

        Args:
            user_email: The user to reject
            admin_email: The admin performing the rejection

        Returns:
            dict: Response with status
        """
        session = DBSession()
        try:
            user = session.query(User).filter(User.email == user_email).first()
            if not user:
                raise HTTPException(status_code=404, detail="User not found")

            if user.verification_status == "verified":
                raise HTTPException(status_code=400, detail="Cannot reject a verified user")

            user.verification_status = "rejected"
            user.verified_by = admin_email
            session.commit()

            # Send notification email
            self.email_service.send_verification_rejected_email(user_email)

            self.logger.info(f"User rejected: {user_email} by {admin_email}")
            record_auth_event(
                event_type="admin.user_reject",
                outcome="success",
                actor_email=admin_email,
                target_email=user_email,
            )
            return {"rejected": True, "email": user_email}

        except HTTPException:
            raise
        except Exception as e:
            session.rollback()
            self.logger.error(f"User rejection failed: {str(e)}")
            raise HTTPException(status_code=500, detail="Rejection failed")
        finally:
            session.close()

    # =============================================================================
    # Invitation Methods
    # =============================================================================

    def create_invitation_token(self, email: str, invited_by: str) -> str:
        """
        Create an invitation magic link token with 48-hour expiry.

        Args:
            email: The invited user's email
            invited_by: Email of admin who sent the invitation

        Returns:
            str: The invitation token
        """
        token = secrets.token_urlsafe(32)
        expires_at = datetime.now(timezone.utc) + timedelta(hours=INVITATION_LINK_EXPIRY_HOURS)

        session = DBSession()
        try:
            # Invalidate any existing unused invitation tokens for this email
            session.query(MagicLinkToken).filter(
                MagicLinkToken.email == email,
                MagicLinkToken.purpose == "invitation",
                MagicLinkToken.used_at.is_(None),
            ).update({"used_at": datetime.now(timezone.utc)})

            magic_link = MagicLinkToken(
                email=email,
                token=token,
                purpose="invitation",
                expires_at=expires_at,
                invited_by=invited_by,
            )
            session.add(magic_link)
            session.commit()
            return token
        finally:
            session.close()

    def get_invitation_link(self, email: str, invited_by: str) -> str:
        """
        Create invitation token and return the full magic link URL.

        Args:
            email: The invited user's email
            invited_by: Email of admin who sent the invitation

        Returns:
            str: The full invitation URL
        """
        token = self.create_invitation_token(email, invited_by)
        return f"{FRONTEND_URL}/accept-invite?token={token}"

    def accept_invitation(
        self,
        token: str,
        user_agent: Optional[str] = None,
        ip_address: Optional[str] = None,
    ) -> dict:
        """
        Accept an invitation by verifying the magic link token.

        Args:
            token: The invitation token
            user_agent: Optional browser user agent
            ip_address: Optional client IP address

        Returns:
            dict: Response with tokens and user info

        Raises:
            HTTPException: If token is invalid or expired
        """
        session = DBSession()
        try:
            # Find and validate the invitation token
            magic_link = session.query(MagicLinkToken).filter(
                MagicLinkToken.token == token,
                MagicLinkToken.purpose == "invitation",
                MagicLinkToken.used_at.is_(None),
                MagicLinkToken.expires_at > datetime.now(timezone.utc),
            ).first()

            if not magic_link:
                raise HTTPException(
                    status_code=401,
                    detail="Invalid or expired invitation link"
                )

            email = magic_link.email

            # Get the user (should exist, created during invite)
            user = session.query(User).filter(User.email == email).first()
            if not user:
                raise HTTPException(
                    status_code=404,
                    detail="User not found. The invitation may have been revoked."
                )

            # Check if user is already verified
            if user.email_verified:
                raise HTTPException(
                    status_code=400,
                    detail="This invitation has already been used. Please sign in."
                )

            # Mark token as used
            magic_link.used_at = datetime.now(timezone.utc)

            # Update user as verified
            now = datetime.now(timezone.utc)
            user.email_verified = True
            user.last_login = now
            user.verification_status = "verified"
            user.verified_at = now
            user.suspended_at = None
            user.suspended_by = None

            session.commit()

            auth_payload = self._create_auth_payload(
                user=user,
                user_agent=user_agent,
                ip_address=ip_address,
            )

            self.logger.info(f"Invitation accepted: {email}")
            self._send_sign_in_alert(
                user_email=email,
                method="Invitation link",
                ip_address=ip_address,
                user_agent=user_agent,
            )
            record_auth_event(
                event_type="invitation.accept",
                outcome="success",
                actor_email=email,
                target_email=email,
                ip_address=ip_address,
                user_agent=user_agent,
            )
            return auth_payload

        except HTTPException:
            raise
        except Exception as e:
            session.rollback()
            self.logger.error(f"Invitation acceptance failed: {str(e)}")
            raise HTTPException(status_code=500, detail="Failed to accept invitation")
        finally:
            session.close()

    def revoke_invitation(self, email: str, admin_email: str) -> dict:
        """
        Revoke a pending invitation.

        Args:
            email: The invited user's email
            admin_email: The admin performing the revocation

        Returns:
            dict: Response with status
        """
        session = DBSession()
        try:
            # Find the user
            user = session.query(User).filter(User.email == email).first()
            if not user:
                raise HTTPException(status_code=404, detail="User not found")

            # Check if user has already accepted the invitation
            if user.email_verified:
                raise HTTPException(
                    status_code=400,
                    detail="Cannot revoke invitation for a verified user"
                )

            # Invalidate any unused invitation tokens
            invalidated = session.query(MagicLinkToken).filter(
                MagicLinkToken.email == email,
                MagicLinkToken.purpose == "invitation",
                MagicLinkToken.used_at.is_(None),
            ).update({"used_at": datetime.now(timezone.utc)})

            # Delete the unverified user
            # First, delete group memberships
            from dataio.api.database.models import UserGroup
            session.query(UserGroup).filter(UserGroup.user_email == email).delete()

            # Delete the user
            session.delete(user)
            session.commit()

            self.logger.info(f"Invitation revoked: {email} by {admin_email}")
            record_auth_event(
                event_type="invitation.revoke",
                outcome="success",
                actor_email=admin_email,
                target_email=email,
                details={"tokens_invalidated": invalidated},
            )
            return {
                "revoked": True,
                "email": email,
                "tokens_invalidated": invalidated,
            }

        except HTTPException:
            raise
        except Exception as e:
            session.rollback()
            self.logger.error(f"Invitation revocation failed: {str(e)}")
            raise HTTPException(status_code=500, detail="Failed to revoke invitation")
        finally:
            session.close()

    def get_invitation_status(self, email: str) -> dict:
        """
        Get the status of an invitation for a user.

        Args:
            email: The user's email

        Returns:
            dict: Invitation status info
        """
        session = DBSession()
        try:
            # Find the user
            user = session.query(User).filter(User.email == email).first()
            if not user:
                return {"exists": False}

            # Check for pending invitation token
            pending_token = session.query(MagicLinkToken).filter(
                MagicLinkToken.email == email,
                MagicLinkToken.purpose == "invitation",
                MagicLinkToken.used_at.is_(None),
                MagicLinkToken.expires_at > datetime.now(timezone.utc),
            ).first()

            return {
                "exists": True,
                "email_verified": user.email_verified,
                "has_pending_invitation": pending_token is not None,
                "invitation_expires_at": pending_token.expires_at.isoformat() if pending_token else None,
                "invited_by": pending_token.invited_by if pending_token else None,
            }
        finally:
            session.close()

    # =============================================================================
    # OAuth Methods
    # =============================================================================

    def get_oauth_authorize_url(
        self,
        provider: str,
        state: str,
        silent: bool = False,
        nonce: Optional[str] = None,
    ) -> str:
        provider = provider.lower()
        if provider == "keycloak":
            return keycloak.authorize_url(state, nonce=nonce, silent=silent)

        if provider == "google":
            if not GOOGLE_OAUTH_CLIENT_ID:
                raise HTTPException(status_code=503, detail="Google SSO is not configured")
            params = {
                "client_id": GOOGLE_OAUTH_CLIENT_ID,
                "redirect_uri": GOOGLE_OAUTH_REDIRECT_URI,
                "response_type": "code",
                "scope": "openid email profile",
                "state": state,
                "prompt": "select_account",
            }
            return f"https://accounts.google.com/o/oauth2/v2/auth?{urlencode(params)}"

        if provider == "github":
            if not GITHUB_OAUTH_CLIENT_ID:
                raise HTTPException(status_code=503, detail="GitHub SSO is not configured")
            params = {
                "client_id": GITHUB_OAUTH_CLIENT_ID,
                "redirect_uri": GITHUB_OAUTH_REDIRECT_URI,
                "scope": "read:user user:email",
                "state": state,
            }
            return f"https://github.com/login/oauth/authorize?{urlencode(params)}"

        raise HTTPException(status_code=404, detail="Unsupported OAuth provider")

    def _resolve_oauth_user(
        self,
        provider: str,
        provider_user_id: str,
        candidate_emails: list[tuple[str, bool]],
        source: str,
        approved_upstream: bool = False,
    ) -> tuple[User, str, Optional[str]]:
        """
        Find or create the DataIO user for an OAuth login.

        With `approved_upstream=True` (ARTPARK SSO) the login itself is the
        approval: a new user starts verified, and an existing pending user is
        verified. Rejected and suspended users stay blocked, since a DataIO admin
        decided that.
        """
        session = DBSession()
        try:
            user, matched_email, status_message = self._find_or_create_oauth_user(
                session=session,
                provider=provider,
                provider_user_id=provider_user_id,
                candidate_emails=candidate_emails,
                source=source,
                approved_upstream=approved_upstream,
            )
            if approved_upstream and user.verification_status == "pending":
                user.verification_status = "verified"
                user.verified_at = datetime.now(timezone.utc)
                user.verified_by = SSO_APPROVER
                session.commit()
                session.refresh(user)
                status_message = None
                record_auth_event(
                    event_type="user.sso_approve",
                    outcome="success",
                    actor_email=user.email,
                    target_email=user.email,
                    details={"source": source},
                )
            return user, matched_email, status_message
        finally:
            session.close()

    def _find_or_create_oauth_user(
        self,
        session,
        provider: str,
        provider_user_id: str,
        candidate_emails: list[tuple[str, bool]],
        source: str,
        approved_upstream: bool = False,
    ) -> tuple[User, str, Optional[str]]:
        """Find the user linked to this OAuth account, or matched by email, or create one."""
        normalized_candidates = [
            (normalize_email(email), verified)
            for email, verified in candidate_emails
            if email and verified
        ]
        if not normalized_candidates:
            raise HTTPException(status_code=400, detail="No verified email available from OAuth provider")

        existing_identity = (
            session.query(OAuthIdentity)
            .filter(
                OAuthIdentity.provider == provider,
                OAuthIdentity.provider_user_id == provider_user_id,
            )
            .first()
        )
        if existing_identity:
            linked_user = (
                session.query(User)
                .filter(User.email == existing_identity.user_email)
                .first()
            )
            if not linked_user:
                raise HTTPException(status_code=400, detail="Linked OAuth account is invalid")
            return linked_user, linked_user.email, None

        matched_user = None
        matched_email = None
        for email, _verified in normalized_candidates:
            matched_user = session.query(User).filter(User.email == email).first()
            if matched_user:
                matched_email = email
                break

        if matched_user:
            return matched_user, matched_email, None

        preferred_email = normalized_candidates[0][0]
        user, _verification_status, status_message, _created = self._get_or_create_user(
            email=preferred_email,
            session=session,
            email_verified=True,
            source=source,
            approved_upstream=approved_upstream,
        )
        return user, preferred_email, status_message

    @staticmethod
    def _continues_session(
        browser_session: Optional[WebSession],
        user_email: str,
        keycloak_sid: Optional[str],
    ) -> bool:
        """
        True when an ARTPARK login is the same user, in the same browser, with the same
        Keycloak session as before.

        Every link from another ARTPARK app is a full silent login. Without this check
        each click would send a "new sign-in" email, and users would learn to ignore them.
        """
        return bool(
            browser_session
            and keycloak_sid
            and browser_session.keycloak_sid == keycloak_sid
            and browser_session.user_email == user_email
        )

    def _finalize_oauth_login(
        self,
        provider: str,
        provider_user_id: str,
        candidate_emails: list[tuple[str, bool]],
        provider_email: Optional[str],
        user_agent: Optional[str] = None,
        ip_address: Optional[str] = None,
        keycloak_sid: Optional[str] = None,
        approved_upstream: bool = False,
        browser_session: Optional[WebSession] = None,
    ) -> dict:
        """
        Finish an OAuth login: find the user, check they may log in, make the session.

        `browser_session` is the active session this browser already had (ARTPARK SSO
        only). When the new login only continues it, no sign-in email is sent.
        """
        user, matched_email, status_message = self._resolve_oauth_user(
            provider=provider,
            provider_user_id=provider_user_id,
            candidate_emails=candidate_emails,
            source=f"{provider}_oauth",
            approved_upstream=approved_upstream,
        )

        if user.verification_status == "verified":
            user.last_login = datetime.now(timezone.utc)
            session = DBSession()
            try:
                db_user = session.query(User).filter(User.email == user.email).first()
                if db_user:
                    db_user.last_login = user.last_login
                    db_user.email_verified = True
                    session.commit()
                    session.refresh(db_user)
                    user = db_user
            finally:
                session.close()

        self._upsert_oauth_identity(
            provider=provider,
            provider_user_id=provider_user_id,
            user_email=user.email,
            provider_email=provider_email or matched_email,
            provider_email_verified=True,
        )

        block_reason = get_auth_block_reason(user)
        if block_reason and user.verification_status != "pending":
            raise HTTPException(status_code=403, detail=block_reason)

        if user.verification_status != "verified":
            response = self._build_pending_response(user)
            response["matched_email"] = matched_email
            response["verification_message"] = status_message or response.get("verification_message")
            record_auth_event(
                event_type=f"oauth.{provider}",
                outcome="pending",
                actor_email=user.email,
                target_email=user.email,
                ip_address=ip_address,
                user_agent=user_agent,
            )
            return response

        auth_payload = self._create_auth_payload(
            user=user,
            user_agent=user_agent,
            ip_address=ip_address,
            keycloak_sid=keycloak_sid,
        )
        auth_payload["matched_email"] = matched_email
        if not self._continues_session(browser_session, user.email, keycloak_sid):
            self._send_sign_in_alert(
                user_email=user.email,
                # Users know the Keycloak login as "ARTPARK".
                method="ARTPARK SSO" if provider == "keycloak" else f"{provider.title()} SSO",
                ip_address=ip_address,
                user_agent=user_agent,
            )
        record_auth_event(
            event_type=f"oauth.{provider}",
            outcome="success",
            actor_email=user.email,
            target_email=user.email,
            ip_address=ip_address,
            user_agent=user_agent,
            details={"matched_email": matched_email},
        )
        return auth_payload

    def complete_google_oauth(
        self,
        code: str,
        user_agent: Optional[str] = None,
        ip_address: Optional[str] = None,
    ) -> dict:
        if not GOOGLE_OAUTH_CLIENT_ID or not GOOGLE_OAUTH_CLIENT_SECRET:
            raise HTTPException(status_code=503, detail="Google SSO is not configured")

        token_response = requests.post(
            "https://oauth2.googleapis.com/token",
            data={
                "code": code,
                "client_id": GOOGLE_OAUTH_CLIENT_ID,
                "client_secret": GOOGLE_OAUTH_CLIENT_SECRET,
                "redirect_uri": GOOGLE_OAUTH_REDIRECT_URI,
                "grant_type": "authorization_code",
            },
            timeout=15,
        )
        if token_response.status_code >= 400:
            raise HTTPException(status_code=400, detail="Google authentication failed")

        token_payload = token_response.json()
        id_token = token_payload.get("id_token")
        if not id_token:
            raise HTTPException(status_code=400, detail="Google authentication failed")

        userinfo_response = requests.get(
            "https://openidconnect.googleapis.com/v1/userinfo",
            headers={"Authorization": f"Bearer {token_payload.get('access_token')}"},
            timeout=15,
        )
        if userinfo_response.status_code >= 400:
            raise HTTPException(status_code=400, detail="Google authentication failed")

        userinfo = userinfo_response.json()
        email = normalize_email(userinfo.get("email", ""))
        if not email or not userinfo.get("email_verified", False):
            raise HTTPException(status_code=400, detail="Google account must have a verified email")

        return self._finalize_oauth_login(
            provider="google",
            provider_user_id=userinfo["sub"],
            candidate_emails=[(email, True)],
            provider_email=email,
            user_agent=user_agent,
            ip_address=ip_address,
        )

    def complete_github_oauth(
        self,
        code: str,
        user_agent: Optional[str] = None,
        ip_address: Optional[str] = None,
    ) -> dict:
        if not GITHUB_OAUTH_CLIENT_ID or not GITHUB_OAUTH_CLIENT_SECRET:
            raise HTTPException(status_code=503, detail="GitHub SSO is not configured")

        token_response = requests.post(
            "https://github.com/login/oauth/access_token",
            headers={"Accept": "application/json"},
            data={
                "client_id": GITHUB_OAUTH_CLIENT_ID,
                "client_secret": GITHUB_OAUTH_CLIENT_SECRET,
                "code": code,
                "redirect_uri": GITHUB_OAUTH_REDIRECT_URI,
            },
            timeout=15,
        )
        if token_response.status_code >= 400:
            raise HTTPException(status_code=400, detail="GitHub authentication failed")

        access_token = token_response.json().get("access_token")
        if not access_token:
            raise HTTPException(status_code=400, detail="GitHub authentication failed")

        headers = {
            "Accept": "application/json",
            "Authorization": f"Bearer {access_token}",
        }
        user_response = requests.get("https://api.github.com/user", headers=headers, timeout=15)
        emails_response = requests.get("https://api.github.com/user/emails", headers=headers, timeout=15)
        if user_response.status_code >= 400 or emails_response.status_code >= 400:
            raise HTTPException(status_code=400, detail="GitHub authentication failed")

        user_payload = user_response.json()
        emails_payload = emails_response.json()
        candidate_emails: list[tuple[str, bool]] = []
        for email_entry in emails_payload:
            email = email_entry.get("email")
            verified = bool(email_entry.get("verified"))
            primary = bool(email_entry.get("primary"))
            if email and verified:
                if primary:
                    candidate_emails.insert(0, (email, True))
                else:
                    candidate_emails.append((email, True))

        if not candidate_emails:
            raise HTTPException(
                status_code=400,
                detail="GitHub account must expose at least one verified email",
            )

        return self._finalize_oauth_login(
            provider="github",
            provider_user_id=str(user_payload["id"]),
            candidate_emails=candidate_emails,
            provider_email=candidate_emails[0][0] if candidate_emails else None,
            user_agent=user_agent,
            ip_address=ip_address,
        )

    def complete_keycloak_oauth(
        self,
        code: str,
        nonce: str,
        user_agent: Optional[str] = None,
        ip_address: Optional[str] = None,
        current_refresh_token: Optional[str] = None,
    ) -> dict:
        """
        Finish an ARTPARK (Keycloak) SSO login.

        The email must be verified, and an existing DataIO account with that
        email is reused. Keycloak has already approved the user, so DataIO's
        email-domain approval is skipped: new users start verified and pending
        users are verified. Rejected or suspended users stay blocked.

        A user Keycloak has not approved yet gets a 403 with a "pending approval"
        message (raised by `keycloak.exchange_code`).

        The reply has `keycloak_refresh_token`. The router puts it in an HttpOnly
        cookie, so DataIO can refresh and end the Keycloak session later.

        `current_refresh_token` is the DataIO refresh cookie this browser sent. It only
        decides if this is a new sign-in worth an email, never who the user is.

        The passkey set-up screen is skipped, so users coming from another
        ARTPARK app land straight on the page they wanted.
        """
        login = keycloak.exchange_code(code, nonce)
        claims = login.claims
        email = normalize_email(claims.get("email") or "")
        if not email or claims.get("email_verified") is not True:
            raise HTTPException(status_code=400, detail="ARTPARK account must have a verified email")

        result = self._finalize_oauth_login(
            provider="keycloak",
            provider_user_id=claims["sub"],
            candidate_emails=[(email, True)],
            provider_email=email,
            user_agent=user_agent,
            ip_address=ip_address,
            keycloak_sid=claims.get("sid"),
            # Keycloak only lets approved users in, so DataIO's email-domain check is skipped.
            approved_upstream=True,
            browser_session=get_current_session(current_refresh_token),
        )
        result["needs_passkey"] = False
        if result.get("refresh_token") and login.refresh_token:
            result["keycloak_refresh_token"] = login.refresh_token
        return result
