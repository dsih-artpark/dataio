-- Rollback Migration 033: ARTPARK SSO (Keycloak) session id
-- Drops sessions.keycloak_sid. Sessions stay; they just lose the Keycloak link,
-- so a Keycloak logout no longer ends them (they still expire as normal).

BEGIN;

DELETE FROM db_migration_history WHERE migration_number = 33;

DROP INDEX IF EXISTS idx_sessions_keycloak_sid;

ALTER TABLE sessions DROP COLUMN IF EXISTS keycloak_sid;

COMMIT;
