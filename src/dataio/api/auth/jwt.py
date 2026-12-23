"""
JWT (JSON Web Token) utilities for web authentication.

Provides functions for creating and verifying access and refresh tokens
for session-based authentication in the web interface.
"""

import os
import uuid
import logging
import hmac
import hashlib
from datetime import datetime, timedelta, timezone
from typing import Optional

import jwt
from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials

from dataio.api.database.config import Session as DBSession
from dataio.api.database.models import User, Session
from dataio.api.auth.exceptions import AuthenticationError
from dataio.api.auth.security import ensure_user_can_authenticate, record_auth_event

logger = logging.getLogger(__name__)

# Security scheme for Bearer token authentication
bearer_scheme = HTTPBearer(auto_error=False)

# Configuration from environment variables
JWT_SECRET_KEY = os.getenv("JWT_SECRET_KEY")
if not JWT_SECRET_KEY:
    raise ValueError("JWT_SECRET_KEY environment variable must be set")
JWT_ALGORITHM = os.getenv("JWT_ALGORITHM", "HS256")
JWT_ACCESS_TOKEN_EXPIRE_MINUTES = int(os.getenv("JWT_ACCESS_TOKEN_EXPIRE_MINUTES", "15"))
JWT_REFRESH_TOKEN_EXPIRE_DAYS = int(os.getenv("JWT_REFRESH_TOKEN_EXPIRE_DAYS", "7"))
REFRESH_COOKIE_NAME = os.getenv("REFRESH_COOKIE_NAME", "dataio_refresh_token")


class TokenPayload:
    """Decoded JWT token payload."""

    def __init__(
        self,
        sub: str,
        exp: datetime,
        type: str,
        jti: Optional[str] = None,
        sid: Optional[str] = None,
    ):
        self.sub = sub  # Subject (user email)
        self.exp = exp  # Expiration time
        self.type = type  # Token type ('access' or 'refresh')
        self.jti = jti  # JWT ID (for refresh tokens)
        self.sid = sid  # Session row id (for access tokens)


def create_access_token(
    user_email: str,
    expires_delta: Optional[timedelta] = None,
    session_id: Optional[str] = None,
) -> str:
    """
    Create a new access token for a user.

    Args:
        user_email: The email of the user
        expires_delta: Optional custom expiration time
        session_id: The session row this token belongs to. Each request checks
            that this session is still active, so a logout or revoke takes
            effect at once instead of when the token expires.

    Returns:
        str: Encoded JWT access token
    """
    if expires_delta is None:
        expires_delta = timedelta(minutes=JWT_ACCESS_TOKEN_EXPIRE_MINUTES)

    expire = datetime.now(timezone.utc) + expires_delta

    payload = {
        "sub": user_email,
        "exp": expire,
        "iat": datetime.now(timezone.utc),
        "type": "access",
    }
    if session_id:
        payload["sid"] = session_id

    token = jwt.encode(payload, JWT_SECRET_KEY, algorithm=JWT_ALGORITHM)
    logger.info(f"Created access token for user: {user_email}")
    return token


def create_refresh_token(
    user_email: str,
    expires_delta: Optional[timedelta] = None,
) -> tuple[str, str, datetime]:
    """
    Create a new refresh token for a user.

    Args:
        user_email: The email of the user
        expires_delta: Optional custom expiration time

    Returns:
        tuple: (encoded_token, jti, expires_at)
    """
    if expires_delta is None:
        expires_delta = timedelta(days=JWT_REFRESH_TOKEN_EXPIRE_DAYS)

    expire = datetime.now(timezone.utc) + expires_delta
    jti = str(uuid.uuid4())

    payload = {
        "sub": user_email,
        "exp": expire,
        "iat": datetime.now(timezone.utc),
        "type": "refresh",
        "jti": jti,
    }

    token = jwt.encode(payload, JWT_SECRET_KEY, algorithm=JWT_ALGORITHM)
    logger.info(f"Created refresh token for user: {user_email}")
    return token, jti, expire


def hash_refresh_token_jti(jti: str) -> str:
    """Hash a refresh-token JTI for storage."""
    digest = hmac.new(
        JWT_SECRET_KEY.encode("utf-8"),
        jti.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    return f"sha256${digest}"


def verify_token(token: str) -> TokenPayload:
    """
    Verify and decode a JWT token.

    Args:
        token: The JWT token to verify

    Returns:
        TokenPayload: Decoded token payload

    Raises:
        AuthenticationError: If token is invalid or expired
    """
    try:
        payload = jwt.decode(token, JWT_SECRET_KEY, algorithms=[JWT_ALGORITHM])
        return TokenPayload(
            sub=payload["sub"],
            exp=datetime.fromtimestamp(payload["exp"], tz=timezone.utc),
            type=payload.get("type", "access"),
            jti=payload.get("jti"),
            sid=payload.get("sid"),
        )
    except jwt.ExpiredSignatureError:
        logger.warning("Token has expired")
        raise AuthenticationError("Token has expired")
    except jwt.InvalidTokenError as e:
        logger.warning(f"Invalid token: {str(e)}")
        raise AuthenticationError("Invalid token")


def _decode_ignoring_expiry(token: Optional[str]) -> Optional[dict]:
    """Decode one of our tokens, checking the signature but not the expiry. None if invalid."""
    if not token:
        return None
    try:
        return jwt.decode(
            token,
            JWT_SECRET_KEY,
            algorithms=[JWT_ALGORITHM],
            options={"verify_exp": False},
        )
    except jwt.InvalidTokenError:
        return None


def find_session_for_logout(
    refresh_token: Optional[str] = None,
    access_token: Optional[str] = None,
) -> Optional[Session]:
    """
    Find the session a logout is about, even if it is already revoked or expired.

    Only used to learn how the user logged in (for example `keycloak_sid`),
    never to let anyone in. Tries the refresh token first, then the session id
    inside the access token. Signatures are checked; only expiry is ignored.
    """
    refresh = _decode_ignoring_expiry(refresh_token)
    access = _decode_ignoring_expiry(access_token)

    db = DBSession()
    try:
        row = None
        if refresh and refresh.get("type") == "refresh" and refresh.get("jti"):
            row = (
                db.query(Session)
                .filter(
                    (Session.refresh_token_jti_hash == hash_refresh_token_jti(refresh["jti"]))
                    | (Session.refresh_token == refresh_token)
                )
                .first()
            )
        if row is None and access and access.get("type") == "access" and access.get("sid"):
            try:
                row_id = uuid.UUID(access["sid"])
            except (TypeError, ValueError):
                row_id = None
            if row_id:
                row = (
                    db.query(Session)
                    .filter(Session.id == row_id, Session.user_email == access.get("sub"))
                    .first()
                )
        if row is not None:
            db.expunge(row)
        return row
    finally:
        db.close()


def session_is_active(db, session_id: str) -> bool:
    """
    True if the session row exists, is not revoked and has not expired.

    Args:
        db: An open database session
        session_id: The `sid` from an access token
    """
    try:
        row_id = uuid.UUID(session_id)
    except (TypeError, ValueError):
        return False
    active = (
        db.query(Session.id)
        .filter(
            Session.id == row_id,
            Session.revoked_at.is_(None),
            Session.expires_at > datetime.now(timezone.utc),
        )
        .first()
    )
    return active is not None


def get_current_web_user(
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
) -> User:
    """
    FastAPI dependency to get the current authenticated user from JWT token.

    Args:
        credentials: Bearer token credentials from request

    Returns:
        User: The authenticated user object

    Raises:
        HTTPException: If authentication fails
    """
    if not credentials:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing authentication token",
            headers={"WWW-Authenticate": "Bearer"},
        )

    try:
        payload = verify_token(credentials.credentials)

        if payload.type != "access":
            raise AuthenticationError("Invalid token type")

        # Get user from database
        session = DBSession()
        try:
            user = session.query(User).filter(User.email == payload.sub).first()
            if not user:
                raise AuthenticationError("User not found")
            # Stop at once after logout or revoke. Tokens made before this
            # check existed have no sid; they still work until they expire.
            if payload.sid is not None and not session_is_active(session, payload.sid):
                raise AuthenticationError("Session has ended")
            try:
                ensure_user_can_authenticate(user)
            except HTTPException as exc:
                record_auth_event(
                    event_type="access_token.rejected",
                    outcome="blocked",
                    actor_email=user.email,
                    target_email=user.email,
                    details={"reason": exc.detail},
                )
                raise AuthenticationError(str(exc.detail))

            # Force load all attributes before expunging from session
            # This ensures is_admin and other fields are accessible after session closes
            is_admin_val = user.is_admin
            is_group_val = user.is_group
            email_verified_val = user.email_verified
            display_name_val = user.display_name

            logger.info(f"User {user.email} loaded: is_admin={is_admin_val}, is_group={is_group_val}")

            # Expunge user from session so it can be used after session closes
            session.expunge(user)
            return user
        finally:
            session.close()

    except AuthenticationError as e:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=str(e),
            headers={"WWW-Authenticate": "Bearer"},
        )


def get_optional_web_user(
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
) -> Optional[User]:
    """
    FastAPI dependency to optionally get the current authenticated user.
    Returns None if no valid token is provided instead of raising an error.

    Args:
        credentials: Bearer token credentials from request

    Returns:
        Optional[User]: The authenticated user object or None
    """
    if not credentials:
        return None

    try:
        return get_current_web_user(credentials)
    except HTTPException:
        return None


def create_session(
    user_email: str,
    refresh_token: str,
    expires_at: datetime,
    refresh_token_jti: Optional[str] = None,
    user_agent: Optional[str] = None,
    ip_address: Optional[str] = None,
    keycloak_sid: Optional[str] = None,
) -> Session:
    """
    Create a new session record in the database.

    Args:
        user_email: The email of the user
        refresh_token: The refresh token (stored as-is since JWT is already cryptographically signed)
        expires_at: When the session expires
        user_agent: Optional browser user agent
        ip_address: Optional client IP address
        keycloak_sid: Keycloak session id, only for ARTPARK SSO logins

    Returns:
        Session: The created session object

    Note:
        Refresh tokens are stored as-is (not hashed) because they are already
        cryptographically signed JWTs. The token's signature provides integrity
        protection, and we verify the signature before accepting the token.
    """
    session = DBSession()
    try:
        db_session = Session(
            user_email=user_email,
            refresh_token=None if refresh_token_jti else refresh_token,
            refresh_token_jti_hash=hash_refresh_token_jti(refresh_token_jti)
            if refresh_token_jti else None,
            expires_at=expires_at,
            user_agent=user_agent,
            ip_address=ip_address,
            last_seen_at=datetime.now(timezone.utc),
            keycloak_sid=keycloak_sid,
        )
        session.add(db_session)
        session.commit()
        session.refresh(db_session)
        logger.info(f"Created session for user: {user_email}")
        return db_session
    except Exception as e:
        session.rollback()
        logger.error(f"Failed to create session: {str(e)}")
        raise
    finally:
        session.close()


def renew_session(
    session_id,
    refresh_token_jti: str,
    expires_at: datetime,
    previous_refresh_token: str,
    user_agent: Optional[str] = None,
    ip_address: Optional[str] = None,
) -> bool:
    """
    Give an active session a new refresh token, keeping the same row.

    Keeping the row means the session id inside every open tab's access
    token stays valid. Only a real logout or revoke ends the session.

    The browser and IP address are saved again, so the session list on the account
    page shows where the session is used now, not only where it started.

    The row is only updated if it still holds `previous_refresh_token`. When two
    refreshes race with the same cookie, only the first one wins. The second
    gets False (401) instead of silently replacing the token the browser keeps.

    Returns:
        bool: False if the session was revoked, expired, or already renewed
    """
    previous = _decode_ignoring_expiry(previous_refresh_token)
    if not previous or not previous.get("jti"):
        return False

    session = DBSession()
    try:
        updated = (
            session.query(Session)
            .filter(
                Session.id == session_id,
                (
                    (Session.refresh_token_jti_hash == hash_refresh_token_jti(previous["jti"]))
                    | (Session.refresh_token == previous_refresh_token)
                ),
                Session.revoked_at.is_(None),
                Session.expires_at > datetime.now(timezone.utc),
            )
            .update(
                {
                    "refresh_token": None,
                    "refresh_token_jti_hash": hash_refresh_token_jti(refresh_token_jti),
                    "expires_at": expires_at,
                    "last_seen_at": datetime.now(timezone.utc),
                    "user_agent": user_agent,
                    "ip_address": ip_address,
                },
                synchronize_session=False,
            )
        )
        session.commit()
        return updated == 1
    except Exception as e:
        session.rollback()
        logger.error(f"Failed to renew session: {str(e)}")
        raise
    finally:
        session.close()


def revoke_session(refresh_token: str) -> bool:
    """
    Revoke a session by its refresh token.

    Args:
        refresh_token: The refresh token to revoke

    Returns:
        bool: True if session was found and revoked
    """
    session = DBSession()
    try:
        payload = verify_token(refresh_token)
        if payload.type != "refresh" or not payload.jti:
            return False
        db_session = (
            session.query(Session)
            .filter(
                (
                    (Session.refresh_token_jti_hash == hash_refresh_token_jti(payload.jti))
                    | (Session.refresh_token == refresh_token)
                )
            )
            .first()
        )
        if db_session:
            db_session.revoked_at = datetime.now(timezone.utc)
            session.commit()
            logger.info(f"Revoked session for user: {db_session.user_email}")
            return True
        return False
    except AuthenticationError:
        return False
    except Exception as e:
        session.rollback()
        logger.error(f"Failed to revoke session: {str(e)}")
        raise
    finally:
        session.close()


def revoke_all_user_sessions(user_email: str) -> int:
    """
    Revoke all sessions for a user.

    Args:
        user_email: The email of the user

    Returns:
        int: Number of sessions revoked
    """
    session = DBSession()
    try:
        result = (
            session.query(Session)
            .filter(
                Session.user_email == user_email,
                Session.revoked_at.is_(None),
            )
            .update({"revoked_at": datetime.now(timezone.utc)})
        )
        session.commit()
        logger.info(f"Revoked {result} sessions for user: {user_email}")
        return result
    except Exception as e:
        session.rollback()
        logger.error(f"Failed to revoke user sessions: {str(e)}")
        raise
    finally:
        session.close()


def revoke_sessions_by_keycloak_sid(keycloak_sid: str) -> int:
    """
    Revoke the sessions made from one Keycloak session (ARTPARK SSO logout).

    Other sessions of the same user (OTP, passkey, Google, GitHub) stay active.

    Returns:
        int: Number of sessions revoked
    """
    session = DBSession()
    try:
        result = (
            session.query(Session)
            .filter(
                Session.keycloak_sid == keycloak_sid,
                Session.revoked_at.is_(None),
            )
            .update({"revoked_at": datetime.now(timezone.utc)})
        )
        session.commit()
        logger.info("Revoked %s sessions for a Keycloak logout", result)
        return result
    except Exception as e:
        session.rollback()
        logger.error(f"Failed to revoke Keycloak sessions: {str(e)}")
        raise
    finally:
        session.close()


def validate_refresh_token(refresh_token: str) -> Optional[Session]:
    """
    Validate a refresh token and return the associated session.

    Args:
        refresh_token: The refresh token to validate

    Returns:
        Optional[Session]: The session if valid, None otherwise
    """
    try:
        # First verify the token cryptographically
        payload = verify_token(refresh_token)
        if payload.type != "refresh":
            logger.warning("Token is not a refresh token")
            return None
        if not payload.jti:
            logger.warning("Refresh token missing jti")
            return None

        # Check if session exists and is not revoked
        session = DBSession()
        try:
            db_session = (
                session.query(Session)
                .filter(
                    (
                        (Session.refresh_token_jti_hash == hash_refresh_token_jti(payload.jti))
                        | (Session.refresh_token == refresh_token)
                    ),
                    Session.revoked_at.is_(None),
                    Session.expires_at > datetime.now(timezone.utc),
                )
                .first()
            )
            if db_session:
                db_session.last_seen_at = datetime.now(timezone.utc)
                session.commit()
                session.refresh(db_session)
                session.expunge(db_session)
            return db_session
        finally:
            session.close()

    except AuthenticationError:
        return None


# Why a refresh token was refused (see `explain_refresh_failure`).
REFRESH_INVALID = "invalid"
REFRESH_REVOKED = "revoked"
REFRESH_SUPERSEDED = "superseded"


def explain_refresh_failure(refresh_token: Optional[str]) -> tuple[str, Optional[Session]]:
    """
    Say why `validate_refresh_token` refused a token. Never used to let anyone in.

    Returns (reason, session row or None):
    - REFRESH_INVALID: no token, bad signature, expired, or not a refresh token.
    - REFRESH_REVOKED: its session was ended (logout, admin, ARTPARK logout).
      The row is returned, so the caller can see how the user logged in.
    - REFRESH_SUPERSEDED: a real, unexpired token that no session holds any
      more. Most often another tab refreshed with the same cookie a moment
      earlier, so the browser now has a newer cookie and may try again.
    """
    try:
        payload = verify_token(refresh_token) if refresh_token else None
    except AuthenticationError:
        payload = None
    if not payload or payload.type != "refresh" or not payload.jti:
        return REFRESH_INVALID, None

    db = DBSession()
    try:
        row = (
            db.query(Session)
            .filter(
                (Session.refresh_token_jti_hash == hash_refresh_token_jti(payload.jti))
                | (Session.refresh_token == refresh_token)
            )
            .first()
        )
        if row is None:
            return REFRESH_SUPERSEDED, None
        db.expunge(row)
    finally:
        db.close()
    if row.revoked_at is not None:
        return REFRESH_REVOKED, row
    # Not revoked, and the token itself has not expired (checked above): it was
    # renewed by another request between the two reads.
    return REFRESH_SUPERSEDED, row


def get_current_session(refresh_token: Optional[str]) -> Optional[Session]:
    """Return the active session represented by the refresh token, if any."""
    if not refresh_token:
        return None
    return validate_refresh_token(refresh_token)


def revoke_session_by_id(user_email: str, session_id: str) -> bool:
    """Revoke a single active session owned by the user."""
    session = DBSession()
    try:
        db_session = (
            session.query(Session)
            .filter(
                Session.id == session_id,
                Session.user_email == user_email,
                Session.revoked_at.is_(None),
            )
            .first()
        )
        if not db_session:
            return False

        db_session.revoked_at = datetime.now(timezone.utc)
        session.commit()
        logger.info("Revoked session %s for user: %s", session_id, user_email)
        return True
    except Exception as e:
        session.rollback()
        logger.error(f"Failed to revoke session by id: {str(e)}")
        raise
    finally:
        session.close()
