#!/usr/bin/env bash
# Runs once, on first start with an empty data dir.
# Passwords are read inside psql (\set with backticks) so they never appear in argv/ps.
set -euo pipefail

for f in pg_owner_password_init pg_app_password_init; do
  [[ -r "/run/secrets/$f" ]] || { echo "missing secret $f" >&2; exit 1; }
done

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
\set owner_pw `tr -d '\n' < /run/secrets/pg_owner_password_init`
\set app_pw `tr -d '\n' < /run/secrets/pg_app_password_init`

CREATE EXTENSION IF NOT EXISTS vector;

CREATE ROLE jarvis_owner LOGIN PASSWORD :'owner_pw' NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE ROLE jarvis_app   LOGIN PASSWORD :'app_pw'   NOSUPERUSER NOCREATEDB NOCREATEROLE;

REVOKE ALL ON DATABASE jarvis FROM PUBLIC;
GRANT CONNECT ON DATABASE jarvis TO jarvis_owner, jarvis_app;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

CREATE SCHEMA jarvis AUTHORIZATION jarvis_owner;
GRANT USAGE ON SCHEMA jarvis TO jarvis_app;

-- Runtime role: DML only. No DDL, no TRUNCATE, no DROP.
ALTER DEFAULT PRIVILEGES FOR ROLE jarvis_owner IN SCHEMA jarvis
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO jarvis_app;
ALTER DEFAULT PRIVILEGES FOR ROLE jarvis_owner IN SCHEMA jarvis
  GRANT USAGE, SELECT ON SEQUENCES TO jarvis_app;

ALTER ROLE jarvis_owner SET search_path = jarvis, public;
ALTER ROLE jarvis_app   SET search_path = jarvis, public;
SQL
