#!/bin/bash
# pgflow installer: the `installer` service in docker-compose.yml runs this
# against the db service on every `docker compose up`, and the orchestrator
# and PostgREST wait for it to succeed.
#
#   not installed yet     installs pgasync, pgflow, pgflow_api (+ demo code)
#   already installed     only syncs the pgflow_authenticator password
#   --upgrade             re-runs the library scripts (they are idempotent)
#
# A failed install leaves nothing that blocks a retry: fix the cause and run
# `docker compose up -d` again.  No need to delete the volume.
#
#   docker compose run --rm installer --upgrade    # after library changes

set -uo pipefail

DB="${PGDATABASE:-flowdb}"
DB_USER="${PGUSER:-postgres}"
AUTH_PASSWORD="${PGFLOW_AUTH_PASSWORD:-pgflow}"
UPGRADE=false
[ "${1:-}" = "--upgrade" ] && UPGRADE=true

say()  { echo "pgflow install: $*"; }
fail() {
  echo "pgflow install: ERROR: $*" >&2
  echo "pgflow install: fix the cause, then run 'docker compose up -d' again (the database volume does not need to be reset)" >&2
  exit 1
}

run() { psql -X -q -v ON_ERROR_STOP=1 "$@"; }
query() { psql -X -qAt -v ON_ERROR_STOP=1 -c "$1"; }

# --- 1. source tree --------------------------------------------------------
# Check every mount for the files it should hold before touching the
# database, and name the setting and host path to fix when one is wrong.
check_dir() {  # mount  setting  host-path  file...
  local mount="$1" setting="$2" host="$3" f missing=()
  shift 3
  for f in "$@"; do [ -f "$mount/$f" ] || missing+=("$f"); done
  [ ${#missing[@]} -eq 0 ] && return 0
  echo "pgflow install: ERROR: $mount is missing: ${missing[*]}" >&2
  echo "pgflow install:   it is mounted from '$host' (relative to ui/deploy)" >&2
  echo "pgflow install:   set $setting in ui/deploy/.env to the directory that holds these files" >&2
  return 1
}

ok=true
check_dir /pgflow/async PGFLOW_ASYNC_DIR "${PGFLOW_ASYNC_DIR_HOST:-?}" \
  async.sql async_server.sql async_ui.sql || ok=false
check_dir /pgflow/flow PGFLOW_FLOW_DIR "${PGFLOW_FLOW_DIR_HOST:-?}" \
  flow.sql flow_server.sql flow_ui.sql || ok=false
check_dir /pgflow/api "(none: ui/sql is part of this repository)" "../sql" \
  pgflow_api.sql || ok=false
$ok || fail "library source files not found (see above)"

# --- 2. database -----------------------------------------------------------
query "SELECT 1" >/dev/null || fail "cannot connect to database '$DB' on ${PGHOST:-?} as $DB_USER"

installed=false
if [ "$(query "SELECT to_regnamespace('pgflow_api') IS NOT NULL AND to_regclass('async.target') IS NOT NULL")" = t ] \
   && [ "$(query "SELECT count(*) FROM async.target WHERE target = 'SELF'")" != 0 ]; then
  installed=true
fi

if $installed && ! $UPGRADE; then
  say "already installed in '$DB' (run 'docker compose run --rm installer --upgrade' to re-apply the library scripts)"
else
  $installed && say "upgrading '$DB'" || say "installing into '$DB'"
  for f in \
    /pgflow/async/async.sql \
    /pgflow/async/async_server.sql \
    /pgflow/async/async_ui.sql \
    /pgflow/flow/flow.sql \
    /pgflow/flow/flow_server.sql \
    /pgflow/flow/flow_ui.sql \
    /pgflow/api/pgflow_api.sql
  do
    say "  $f"
    # query results are discarded; errors still reach the log on stderr
    run -o /dev/null -c "SET client_min_messages = warning" -f "$f" || fail "$f failed (error above)"
  done
fi

# --- 3. configuration ------------------------------------------------------
# Kept in sync with PGFLOW_AUTH_PASSWORD on every run, so changing it in
# .env takes effect on the next `up`.
run -v pw="$AUTH_PASSWORD" <<'SQL' || fail "could not set the pgflow_authenticator password"
ALTER ROLE pgflow_authenticator PASSWORD :'pw';
SQL

# The orchestrator reaches its own database through dblink, as the superuser
# over localhost inside the db container (dblink runs in the server, so
# localhost is the db container, not this one).  async.configure() replaces
# the whole target list, so it only runs while SELF does not exist yet;
# targets added later from the console are left alone.
if [ "$(query "SELECT count(*) FROM async.target WHERE target = 'SELF'")" = 0 ]; then
  say "creating the SELF target"
  run -v cs="host=localhost user=$DB_USER password=${PGPASSWORD:-postgres} dbname=$DB" <<'SQL' || fail "async.configure() failed"
\o /dev/null
SELECT async.configure(jsonb_build_object(
  'control', jsonb_build_object(
    'self_connection_string', :'cs',
    'workers', 100),
  'targets', jsonb_build_array(
    jsonb_build_object(
      'target', 'SELF',
      'connection_string', :'cs',
      'max_concurrency', 8))));
SQL
fi

# --- 4. demo code (optional) -----------------------------------------------
# Only defines the demo routines and tables (idempotent); the demo flows are
# installed from the console or with CALL demo.install().
if [ "${PGFLOW_DEMO:-true}" = true ]; then
  if ! $installed || $UPGRADE || [ "$(query "SELECT to_regnamespace('demo') IS NULL")" = t ]; then
    say "loading demo code"
    run -o /dev/null -f /pgflow/api/demo_flows.sql || fail "demo_flows.sql failed (error above; PGFLOW_DEMO=false skips it)"
  fi
fi

say "ready"
