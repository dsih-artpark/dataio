-- Migration 033: ARTPARK SSO (Keycloak) session id
-- Stores the Keycloak session id (sid) on sessions made by an ARTPARK SSO login.
-- When the user logs out on another ARTPARK app, Keycloak sends that sid and
-- only those sessions are revoked. Other sessions (OTP, passkey, Google,
-- GitHub) are left alone. Nullable: existing rows are not changed.

BEGIN;

ALTER TABLE sessions ADD COLUMN IF NOT EXISTS keycloak_sid TEXT;

CREATE INDEX IF NOT EXISTS idx_sessions_keycloak_sid
    ON sessions(keycloak_sid)
    WHERE keycloak_sid IS NOT NULL;

SELECT add_migration(33, '033_keycloak_sso');

COMMIT;
