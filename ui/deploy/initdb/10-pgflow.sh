#!/bin/bash
# Runs once, when the database volume is first initialized (official postgres
# image entrypoint).  Installs pgasync, pgflow and the pgflow_api schema.
# Written to work whether the entrypoint executes or sources it.

pgflow_install() {
local POSTGRES_USER="${POSTGRES_USER:-postgres}"
local POSTGRES_DB="${POSTGRES_DB:-flowdb}"
local PGFLOW_AUTH_PASSWORD="${PGFLOW_AUTH_PASSWORD:-pgflow}"
local f

run() {
  psql -X -q -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" "$@"
}

for f in \
  /pgflow/async/async.sql \
  /pgflow/async/async_server.sql \
  /pgflow/async/async_ui.sql \
  /pgflow/flow/flow.sql \
  /pgflow/flow/flow_server.sql \
  /pgflow/flow/flow_ui.sql \
  /pgflow/api/pgflow_api.sql
do
  if [ ! -f "$f" ]; then
    echo "pgflow init: missing $f (check PGFLOW_ASYNC_DIR / PGFLOW_FLOW_DIR)" >&2
    return 1
  fi
  echo "pgflow init: installing $f"
  run -c "SET client_min_messages = warning" -f "$f" || return 1
done

run -v pw="$PGFLOW_AUTH_PASSWORD" <<'SQL' || return 1
ALTER ROLE pgflow_authenticator PASSWORD :'pw';
SQL

# The orchestrator reaches its own database through dblink (as the superuser,
# over localhost inside the container).  The password is included so this works
# whether or not the image trusts localhost connections.  SELF is the
# conventional target for work that runs in this database.
run -v cs="host=localhost user=$POSTGRES_USER password=${POSTGRES_PASSWORD:-postgres} dbname=$POSTGRES_DB" <<'SQL' || return 1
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

echo "pgflow init: done"
}

pgflow_install || { echo "pgflow init: FAILED" >&2; false; }
