#!/bin/bash
# Run test/regress.sh against a fresh docker stack on one PostgreSQL version,
# then remove the stack.  This is what CI runs (.github/workflows/test.yml);
# locally it runs beside a development stack without touching it.
#
#   test/ci.sh          # PostgreSQL 19
#   test/ci.sh 16       # another version
#
# The stack is the one in ui/deploy, under its own compose project
# (pgflow-ci-<version>) and ports, so the console stack's database is left
# alone.  Environment:
#   ASYNC_DIR        pgasync checkout (../async, else ../pgasync, next to
#                    this repo)
#   CI_DB_PORT       host port of the database (5434)
#   CI_WEB_PORT      host port of the console (8081)
#   KEEP_STACK=1     leave the stack running afterwards
#
# Exits with regress.sh's status; the stack's logs are printed on failure.

set -u

HERE="$(cd "$(dirname "$0")" && pwd)"
FLOW_DIR="$(cd "$HERE/.." && pwd)"
DEPLOY="$FLOW_DIR/ui/deploy"
for d in "${ASYNC_DIR:-}" "$FLOW_DIR/../async" "$FLOW_DIR/../pgasync"; do
  [ -n "$d" ] && [ -f "$d/async.sql" ] && { ASYNC_DIR="$(cd "$d" && pwd)"; break; }
done
[ -f "${ASYNC_DIR:-}/async.sql" ] || { echo "pgasync not found (set ASYNC_DIR)"; exit 2; }

PG="${1:-19}"
export PGFLOW_PG_VERSION="$PG"
export COMPOSE_PROJECT_NAME="pgflow-ci-$PG"
export PGFLOW_DB_PORT="${CI_DB_PORT:-5434}" PGFLOW_WEB_PORT="${CI_WEB_PORT:-8081}"
export PGFLOW_ASYNC_DIR="$ASYNC_DIR" PGFLOW_FLOW_DIR="$FLOW_DIR"
export ASYNC_DIR
export PGHOST=localhost PGPORT="$PGFLOW_DB_PORT" PGUSER=postgres
export PGPASSWORD="${POSTGRES_PASSWORD:-postgres}"
export API_URL="http://localhost:$PGFLOW_WEB_PORT/api"
compose() { docker compose -f "$DEPLOY/docker-compose.yml" "$@"; }

cleanup() {
  [ "${KEEP_STACK:-}" = 1 ] || compose down -v --remove-orphans >/dev/null 2>&1
}
trap cleanup EXIT

echo "== PostgreSQL $PG: starting the stack ($COMPOSE_PROJECT_NAME, port $PGPORT)"
compose down -v --remove-orphans >/dev/null 2>&1
compose up -d --quiet-pull 2>&1 | grep -v -E '^ *(Container|Network|Volume) ' || true

# the installer finishes, then the orchestrator service starts async.main()
ok=""
for i in $(seq 1 120); do
  if [ "$(compose ps -a --format '{{.Service}} {{.State}} {{.ExitCode}}' installer)" = "installer exited 1" ]; then
    break
  fi
  r=$(psql -X -qtA -d "${PGFLOW_DB:-flowdb}" -c \
    "SELECT count(*) FROM async.control c JOIN pg_stat_activity a ON a.pid = c.pid" 2>/dev/null)
  [ "$r" = 1 ] && { ok=1; break; }
  sleep 1
done
if [ -z "$ok" ]; then
  echo "the stack did not come up: no orchestrator running"
  compose logs --no-color installer orchestrator db | tail -80
  exit 1
fi
echo "server: $(psql -X -qtA -d postgres -c 'SHOW server_version')"

"$HERE/regress.sh"
status=$?
if [ "$status" != 0 ]; then
  echo
  echo "== database errors (the suite causes some on purpose)"
  compose logs --no-color --no-log-prefix db | grep -A14 -E '^\S+ \S+ UTC \[[0-9]+\] ERROR:' |
    grep -v -E 'STATEMENT:' | tail -150
fi
exit "$status"
