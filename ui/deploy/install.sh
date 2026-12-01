#!/bin/bash
# pgflow installer: the `installer` service in docker-compose.yml runs this
# against the db service on every `docker compose up`, and the orchestrator
# and PostgREST wait for it to succeed.
#
#   not installed yet     installs pgasync, pgflow, pgflow_api (+ demo code)
#   already installed     only syncs the console roles and the
#                         pgflow_authenticator password
#   --upgrade             re-runs the library scripts (they are idempotent)
#   PGFLOW_API_ONLY=true  only (re)load pgflow_api.sql, for a database whose
#                         libraries are deployed some other way: no library
#                         scripts, no demo code, no SELF target, and no role
#                         or password changes (those are a separate security
#                         step: sql/pgflow_roles.sql)
#
# Roles: the full install is for self-contained sandboxes (this docker stack,
# the private cluster of ui/local/pgflow-local.sh), so it sets up the console
# roles itself, as its own step, with sql/pgflow_roles.sql.
#
# A failed install leaves nothing that blocks a retry: fix the cause and run
# `docker compose up -d` again.  No need to delete the volume.
#
#   docker compose run --rm installer --upgrade    # after library changes
#
# --upgrade is safe with the stack running: a live orchestrator is paused
# while the scripts replace its functions and views, then put back the way
# it was.  (Restarting it instead would fail its running tasks and cancel
# open flows; replacing views under a working orchestrator can deadlock.)

set -uo pipefail

DB="${PGDATABASE:-flowdb}"
# where the SQL is: the container's mounts by default; ui/local/pgflow-local.sh
# points these at the source tree to run the same installer outside docker
ASYNC_SRC="${PGFLOW_ASYNC_SRC:-/pgflow/async}"
FLOW_SRC="${PGFLOW_FLOW_SRC:-/pgflow/flow}"
API_SRC="${PGFLOW_API_SRC:-/pgflow/api}"
# how to retry and upgrade, for messages (the docker commands by default)
RETRY_HINT="${PGFLOW_RETRY_HINT:-run 'docker compose up -d' again (the database volume does not need to be reset)}"
UPGRADE_HINT="${PGFLOW_UPGRADE_HINT:-docker compose run --rm installer --upgrade}"
DB_USER="${PGUSER:-postgres}"
AUTH_PASSWORD="${PGFLOW_AUTH_PASSWORD:-pgflow}"
UPGRADE=false
[ "${1:-}" = "--upgrade" ] && UPGRADE=true
API_ONLY="${PGFLOW_API_ONLY:-false}"

say()  { echo "pgflow install: $*"; }
fail() {
  echo "pgflow install: ERROR: $*" >&2
  echo "pgflow install: fix the cause, then $RETRY_HINT" >&2
  exit 1
}

run() { psql -X -q -v ON_ERROR_STOP=1 "$@"; }
query() { psql -X -qAt -v ON_ERROR_STOP=1 -c "$1"; }

# --- orchestrator pause (while library scripts run) ------------------------
# The scripts replace views and functions the orchestrator uses every cycle.
# A paused orchestrator skips its work (async.cycle), so it holds no locks on
# them; running tasks simply wait to be reaped until it resumes.
PAUSED_BY_US=false

restore_orchestrator() {
  $PAUSED_BY_US || return 0
  if query "UPDATE async.control SET paused = false" >/dev/null; then
    say "orchestrator resumed"
  else
    echo "pgflow install: WARNING: could not resume the orchestrator; run: UPDATE async.control SET paused = false" >&2
  fi
}
trap restore_orchestrator EXIT

pause_orchestrator() {
  local pid since i
  [ "$(query "SELECT to_regclass('async.control') IS NOT NULL")" = t ] || return 0
  pid=$(query "SELECT c.pid FROM async.control c JOIN pg_stat_activity a ON a.pid = c.pid")
  [ -n "$pid" ] || return 0
  if [ "$(query "SELECT paused FROM async.control")" = t ]; then
    say "orchestrator (pid $pid) is already paused; leaving it paused"
    return 0
  fi

  say "pausing the orchestrator (pid $pid) while the library scripts run"
  query "UPDATE async.control SET paused = true" >/dev/null || fail "could not pause the orchestrator"
  PAUSED_BY_US=true

  # Wait for a cycle that began after the pause committed: from then on it
  # skips the work that touches the objects being replaced.
  since=$(query "SELECT clock_timestamp()")
  for i in $(seq 1 300); do
    [ "$(query "SELECT count(*) FROM pg_stat_activity WHERE pid = $pid AND (xact_start IS NULL OR xact_start > '$since')")" = 1 ] && return 0
    [ "$(query "SELECT count(*) FROM pg_stat_activity WHERE pid = $pid")" = 0 ] && return 0
    sleep 0.1
  done
  fail "the orchestrator (pid $pid) did not pause within 30 seconds"
}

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
if [ "$API_ONLY" != true ]; then
check_dir "$ASYNC_SRC" PGFLOW_ASYNC_DIR "${PGFLOW_ASYNC_DIR_HOST:-?}" \
  async_upgrade.sql async.sql async_server.sql async_ui.sql || ok=false
check_dir "$FLOW_SRC" PGFLOW_FLOW_DIR "${PGFLOW_FLOW_DIR_HOST:-?}" \
  flow_upgrade.sql flow.sql flow_server.sql flow_ui.sql || ok=false
fi
check_dir "$API_SRC" "(none: ui/sql is part of this repository)" "../sql" \
  pgflow_api.sql pgflow_roles.sql || ok=false
$ok || fail "library source files not found (see above)"

# --- 2. database -----------------------------------------------------------
query "SELECT 1" >/dev/null || fail "cannot connect to database '$DB' on ${PGHOST:-?} as $DB_USER"

if [ "$API_ONLY" = true ]; then
  # The libraries are managed elsewhere (e.g. a deploy system): only the
  # console API.  pgflow_api.sql checks the library versions itself and runs
  # in one transaction, so a refusal or failure leaves nothing half done.
  say "loading the console API only into '$DB' ($API_SRC/pgflow_api.sql)"
  pause_orchestrator
  # lock_timeout: replacing a view waits for queries still using it, and
  # everything after queues behind that wait, the console included.  Give up
  # after 10 seconds instead (the whole load rolls back) and let the caller
  # retry once a long query has finished.
  run -1 -o /dev/null -c "SET client_min_messages = warning" -c "SET lock_timeout = '10s'" \
    -f "$API_SRC/pgflow_api.sql" ||
    fail "pgflow_api.sql failed (error above); nothing was changed.  A lock timeout means a
  long-running query was still using a console view: run it again when that has finished"
  say "ready"
  exit 0
fi

# --- roles (sandbox only) ---------------------------------------------------
# A separate security step: creates missing console roles and memberships and
# keeps pgflow_authenticator's password in sync with PGFLOW_AUTH_PASSWORD, so
# changing it in .env takes effect on the next `up`.  pgflow_api.sql only
# checks for the roles.
say "console roles (sql/pgflow_roles.sql)"
run -o /dev/null -c "SET client_min_messages = warning" -v auth_password="$AUTH_PASSWORD" \
  -f "$API_SRC/pgflow_roles.sql" || fail "setting up the console roles failed (error above)"

installed=false
if [ "$(query "SELECT to_regnamespace('pgflow_api') IS NOT NULL AND to_regclass('async.target') IS NOT NULL")" = t ] \
   && [ "$(query "SELECT count(*) FROM async.target WHERE target = 'SELF'")" != 0 ]; then
  installed=true
fi

if $installed && ! $UPGRADE; then
  say "already installed in '$DB' (run '$UPGRADE_HINT' to re-apply the library scripts)"
else
  $installed && say "upgrading '$DB'" || say "installing into '$DB'"
  pause_orchestrator
  # If a lock cycle still forms (e.g. with maintenance), make this session the
  # one that detects it and is cancelled, not the orchestrator: a shorter
  # deadlock_timeout than the orchestrator's.  Only superusers (or roles
  # granted SET on it) may change it, so try it first and go on without it
  # otherwise (e.g. a non-superuser login on RDS).  Set per script session,
  # not through PGOPTIONS, where a refused setting fails the connection.
  LOCK_OPTS=""
  if query "SET deadlock_timeout = '100ms'" > /dev/null 2>&1; then
    LOCK_OPTS="SET deadlock_timeout = '100ms'"
  else
    say "  (not allowed to set deadlock_timeout as $DB_USER; loading without it)"
  fi
  for f in \
    "$ASYNC_SRC"/async_upgrade.sql \
    "$ASYNC_SRC"/async.sql \
    "$ASYNC_SRC"/async_server.sql \
    "$ASYNC_SRC"/async_ui.sql \
    "$FLOW_SRC"/flow_upgrade.sql \
    "$FLOW_SRC"/flow.sql \
    "$FLOW_SRC"/flow_server.sql \
    "$FLOW_SRC"/flow_ui.sql \
    "$API_SRC"/pgflow_api.sql
  do
    say "  $f"
    # query results are discarded; errors still reach the log on stderr
    run -o /dev/null -c "SET client_min_messages = warning" ${LOCK_OPTS:+-c "$LOCK_OPTS"} -f "$f" ||
      fail "$f failed (error above)"
  done
fi
# (a paused orchestrator is resumed by the EXIT trap, after the demo code,
# which replaces demo.callback_pump(), another loop routine)

# --- 3. configuration ------------------------------------------------------

# The orchestrator reaches its own database through dblink, as the superuser
# over localhost inside the db container (dblink runs in the server, so
# localhost is the db container, not this one).  async.configure() replaces
# the whole target list, so it only runs while SELF does not exist yet;
# targets added later from the console are left alone.
if [ "$(query "SELECT count(*) FROM async.target WHERE target = 'SELF'")" = 0 ]; then
  say "creating the SELF target"
  # the server's own port: 5432 in the container, whatever a local server uses
  port=$(query "SHOW port")
  run -v cs="host=localhost port=$port user=$DB_USER password=${PGPASSWORD:-postgres} dbname=$DB" <<'SQL' || fail "async.configure() failed"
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
    run -o /dev/null -f "$API_SRC/demo_flows.sql" || fail "demo_flows.sql failed (error above; PGFLOW_DEMO=false skips it)"
  fi
fi

say "ready"
