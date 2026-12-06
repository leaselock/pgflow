#!/bin/bash
# Release regression checks for pgasync and pgflow.
#
#   test/regress.sh                 # everything
#   test/regress.sh install upgrade # only the named sections
#
# Sections:
#   install    fresh install of async + flow; versions recorded
#   upgrade    install the previous release, upgrade it, load everything a
#              second time, and compare the schema with a fresh install
#   guards     loading the main scripts over an old install without the
#              upgrade files is refused
#   client     client-only database: upgrade, and the client/server version
#              check over dblink
#   schema     the argument schema validator (test/json_schema.sql)
#   active     flow.active_runs() on pending runs and steps
#              (test/active_runs.sql; no orchestrator needed)
#   steps      flow.push_steps() refuses steps for a node that isn't running,
#              also while it finishes (test/push_steps.sql)
#   flows      demo flows end to end on the console stack's database
#              (needs a running orchestrator), flow nodes, argument validation
#   access     console access with and without a token for each
#              PGFLOW_ANON_ACCESS value (recreates the PostgREST container,
#              then puts it back the way .env has it)
#
# Defaults fit the docker stack in ui/deploy; override with the environment:
#   PGHOST PGPORT PGUSER PGPASSWORD   server (localhost 5433 postgres postgres)
#   PGFLOW_DB                         database with a running orchestrator (flowdb)
#   ASYNC_DIR                         pgasync checkout (../async next to this repo)
#   ASYNC_PREV_REF / FLOW_PREV_REF    previous release to upgrade from (the
#                                     newest tag not on HEAD, else the last 1.x commit)
#   API_URL                           console API (http://localhost:8080/api)
#   KEEP=1                            keep the scratch databases (rt_*)
#
# The scratch databases are rt_fresh, rt_upgrade, rt_guard and rt_client.
# pg_dump runs inside the db container when the stack is up, so its version
# matches the server.

set -u

HERE="$(cd "$(dirname "$0")" && pwd)"
FLOW_DIR="$(cd "$HERE/.." && pwd)"
DEPLOY="$FLOW_DIR/ui/deploy"
ASYNC_DIR="${ASYNC_DIR:-$(cd "$FLOW_DIR/../async" 2>/dev/null && pwd)}"

export PGHOST="${PGHOST:-localhost}" PGPORT="${PGPORT:-5433}"
export PGUSER="${PGUSER:-postgres}" PGPASSWORD="${PGPASSWORD:-postgres}"
PGFLOW_DB="${PGFLOW_DB:-flowdb}"
API_URL="${API_URL:-http://localhost:8080/api}"
SECTIONS="${*:-install upgrade guards client schema active steps flows access}"

TMP="$(mktemp -d "${TMPDIR:-/tmp}/pgflow-regress.XXXXXX")"
PASS=0
FAIL=0

pass() { PASS=$((PASS + 1)); echo "  PASS  $*"; }
fail() { FAIL=$((FAIL + 1)); echo "  FAIL  $*"; }
check() {  # description expected actual; returns 1 on a failure
  if [ "$2" = "$3" ]; then pass "$1"; else fail "$1 (expected '$2', got '$3')"; return 1; fi
}
section() { echo; echo "== $*"; }
wants() { case " $SECTIONS " in *" $1 "*) return 0;; esac; return 1; }

q() { psql -X -qtA -v ON_ERROR_STOP=1 -d "$1" -c "$2"; }
load() {  # db file: errors to stdout, nothing else
  psql -X -q -v ON_ERROR_STOP=1 -d "$1" -o /dev/null \
    -c "SET client_min_messages = warning" -f "$2" 2>&1 | grep -E "ERROR|FATAL"
  return 0
}
recreate() {
  q postgres "DROP DATABASE IF EXISTS $1" >/dev/null 2>&1
  q postgres "CREATE DATABASE $1" >/dev/null
}

stack_up() {
  [ -f "$DEPLOY/docker-compose.yml" ] &&
    docker compose -f "$DEPLOY/docker-compose.yml" ps --status running db 2>/dev/null | grep -q db
}
# testing against the stack's database, not just with the stack running
# (another server may be under test while it runs)
on_stack() {
  stack_up && [ "$PGPORT" = "${PGFLOW_DB_PORT:-5433}" ] &&
    case "$PGHOST" in localhost|127.0.0.1|::1) true;; *) false;; esac
}
dump_schema() {  # db -> schema of async and flow, without dump noise
  if on_stack; then
    docker compose -f "$DEPLOY/docker-compose.yml" exec -T db pg_dump -U "$PGUSER" -s -n async -n flow "$1"
  else
    pg_dump -s -n async -n flow "$1"
  fi | grep -v -E '^--|^$|^\\(un)?restrict'
}

prev_ref() {  # repo fallback: newest tag not pointing at HEAD
  local t
  t=$(git -C "$1" tag --sort=-creatordate --no-contains HEAD 2>/dev/null | head -1)
  echo "${t:-$2}"
}
ASYNC_PREV_REF="${ASYNC_PREV_REF:-$(prev_ref "$ASYNC_DIR" f77b343)}"
FLOW_PREV_REF="${FLOW_PREV_REF:-$(prev_ref "$FLOW_DIR" 76cd44c)}"

stamp() {  # repo ref file table: the version a release stamps (1.0 before stamps)
  local v
  v=$(git -C "$1" show "$2:$3" 2>/dev/null | sed -n "s/^UPDATE $4 SET version = '\(.*\)';$/\1/p")
  echo "${v:-1.0}"
}
major() { echo "${1%%.*}"; }
ASYNC_PREV_VERSION=$(stamp "$ASYNC_DIR" "$ASYNC_PREV_REF" async_server.sql async.control)
FLOW_PREV_VERSION=$(stamp "$FLOW_DIR" "$FLOW_PREV_REF" flow.sql flow.control)

ASYNC_FILES="async_upgrade.sql async.sql async_server.sql async_ui.sql"
FLOW_FILES="flow_upgrade.sql flow.sql flow_server.sql flow_ui.sql"

install_current() {  # db [client]
  local f files_a="$ASYNC_FILES" files_f="$FLOW_FILES"
  if [ "${2:-}" = client ]; then files_a="async_upgrade.sql async.sql"; files_f="flow_upgrade.sql flow.sql"; fi
  for f in $files_a; do load "$1" "$ASYNC_DIR/$f"; done
  for f in $files_f; do load "$1" "$FLOW_DIR/$f"; done
}
install_prev() {  # db [client]
  local f
  mkdir -p "$TMP/prev"
  for f in async.sql async_server.sql async_ui.sql; do
    git -C "$ASYNC_DIR" show "$ASYNC_PREV_REF:$f" > "$TMP/prev/$f" || return 1
  done
  for f in flow.sql flow_server.sql flow_ui.sql; do
    git -C "$FLOW_DIR" show "$FLOW_PREV_REF:$f" > "$TMP/prev/$f" || return 1
  done
  if [ "${2:-}" = client ]; then
    for f in async.sql flow.sql; do load "$1" "$TMP/prev/$f"; done
  else
    for f in async.sql async_server.sql async_ui.sql flow.sql flow_server.sql flow_ui.sql; do
      load "$1" "$TMP/prev/$f"
    done
  fi
}
versions() {  # db -> "client/server/flow", leaving out tables the db doesn't have
  local t out=""
  for t in async.client_control async.control flow.control; do
    [ "$(q "$1" "SELECT to_regclass('$t') IS NOT NULL")" = t ] || continue
    out="$out${out:+/}$(q "$1" "SELECT version FROM $t")"
  done
  echo "$out"
}

[ -f "$ASYNC_DIR/async.sql" ] || { echo "pgasync not found at '$ASYNC_DIR' (set ASYNC_DIR)"; exit 2; }
q postgres "SELECT 1" >/dev/null || { echo "cannot connect to $PGHOST:$PGPORT as $PGUSER"; exit 2; }

ASYNC_VERSION=$(sed -n "s/^UPDATE async.client_control SET version = '\(.*\)';$/\1/p" "$ASYNC_DIR/async.sql")
FLOW_VERSION=$(sed -n "s/^UPDATE flow.control SET version = '\(.*\)';$/\1/p" "$FLOW_DIR/flow.sql")
echo "pgasync $ASYNC_VERSION (from $ASYNC_PREV_REF), pgflow $FLOW_VERSION (from $FLOW_PREV_REF), server $PGHOST:$PGPORT"

# --------------------------------------------------------------------------
if wants install || wants upgrade || wants client || wants schema || wants active || wants steps; then
  section "install: fresh"
  recreate rt_fresh
  out=$(install_current rt_fresh)
  check "fresh install loads without errors" "" "$out"
  check "versions recorded" "$ASYNC_VERSION/$ASYNC_VERSION/$FLOW_VERSION" "$(versions rt_fresh)"
  check "new installs default synchronous_commit to off" "off" \
    "$(q rt_fresh "SELECT synchronous_commit FROM async.control")"
fi

# --------------------------------------------------------------------------
if wants upgrade; then
  section "upgrade: from async $ASYNC_PREV_REF, flow $FLOW_PREV_REF"
  recreate rt_upgrade
  out=$(install_prev rt_upgrade)
  check "previous release installs" "" "$out"
  q rt_upgrade "UPDATE async.control SET light_maintenance_sleep = '42 seconds'" >/dev/null
  out=$(install_current rt_upgrade)
  check "upgrade loads without errors" "" "$out"
  check "versions after upgrade" "$ASYNC_VERSION/$ASYNC_VERSION/$FLOW_VERSION" "$(versions rt_upgrade)"
  check "configured values are kept" "00:00:42" \
    "$(q rt_upgrade "SELECT light_maintenance_sleep FROM async.control")"
  # 1.x installs upgraded to 2.0 keep inheriting (NULL); later ones keep 2.0's default
  if [ "$(major "$ASYNC_PREV_VERSION")" -lt 2 ]; then sc=NULL; else sc=off; fi
  check "upgraded installs keep their synchronous_commit" "$sc" \
    "$(q rt_upgrade "SELECT COALESCE(synchronous_commit, 'NULL') FROM async.control" 2>&1)"
  out=$(for f in $ASYNC_FILES; do psql -X -q -d rt_upgrade -o /dev/null -f "$ASYNC_DIR/$f" 2>&1; done
        for f in $FLOW_FILES; do psql -X -q -d rt_upgrade -o /dev/null -f "$FLOW_DIR/$f" 2>&1; done)
  check "second load changes nothing" "" "$(echo "$out" | grep -E 'ERROR|upgrading')"
  dump_schema rt_upgrade > "$TMP/upgraded.sql"
  dump_schema rt_fresh > "$TMP/fresh.sql"
  if ! grep -q 'CREATE TABLE async.control' "$TMP/fresh.sql"; then
    fail "schema dump of rt_fresh is empty or failed (wrong server?)"
  elif diff "$TMP/upgraded.sql" "$TMP/fresh.sql" > "$TMP/schema.diff"; then
    pass "upgraded schema matches a fresh install"
  else
    fail "upgraded schema differs from a fresh install ($(grep -c '^[<>]' "$TMP/schema.diff") lines):"
    head -20 "$TMP/schema.diff" | sed 's/^/          /'
  fi
fi

# --------------------------------------------------------------------------
if wants guards; then
  section "guards: main scripts over an old install"
  recreate rt_guard
  install_prev rt_guard >/dev/null
  # only a major version has an upgrade file to insist on
  if [ "$(major "$ASYNC_VERSION")" -gt "$(major "$ASYNC_PREV_VERSION")" ]; then
    out=$(load rt_guard "$ASYNC_DIR/async.sql")
    check "async.sql refuses without async_upgrade.sql" "1" "$(echo "$out" | grep -c 'load async_upgrade.sql before async.sql')"
    out=$(load rt_guard "$ASYNC_DIR/async_server.sql")
    check "async_server.sql refuses without async_upgrade.sql" "1" "$(echo "$out" | grep -c 'load async_upgrade.sql before async_server.sql')"
    check "nothing was stamped" "$ASYNC_PREV_VERSION/$ASYNC_PREV_VERSION" "$(q rt_guard "SELECT (SELECT version FROM async.client_control) || '/' || (SELECT version FROM async.control)")"
  else
    echo "  skip  async guards: $ASYNC_PREV_VERSION to $ASYNC_VERSION is not a major upgrade"
  fi
  if [ "$(major "$FLOW_VERSION")" -gt "$(major "$FLOW_PREV_VERSION")" ]; then
    out=$(load rt_guard "$FLOW_DIR/flow.sql")
    check "flow.sql refuses without flow_upgrade.sql" "1" "$(echo "$out" | grep -c 'load flow_upgrade.sql before flow.sql')"
  else
    echo "  skip  flow guard: $FLOW_PREV_VERSION to $FLOW_VERSION is not a major upgrade"
  fi
fi

# --------------------------------------------------------------------------
if wants client; then
  section "client: client-only database"
  recreate rt_client
  install_prev rt_client client >/dev/null
  out=$(install_current rt_client client)
  check "client-only upgrade loads without errors" "" "$out"
  check "client versions" "$ASYNC_VERSION/$FLOW_VERSION" "$(versions rt_client)"
  # dblink runs inside the server, so localhost is the server itself
  cs="host=localhost port=5432 dbname=rt_fresh user=$PGUSER password=$PGPASSWORD"
  on_stack || cs="host=$PGHOST port=$PGPORT dbname=rt_fresh user=$PGUSER password=$PGPASSWORD"
  out=$(q rt_client "SELECT async.server('$cs') IS NOT NULL" 2>&1)
  check "client accepts a server on the same version" "t" "$out"
  q rt_fresh "UPDATE async.control SET version = '1.0'" >/dev/null
  out=$(q rt_client "SELECT async.server() IS NOT NULL" 2>&1)
  check "client refuses a server on another major" "1" "$(echo "$out" | grep -c 'cannot use async server 1.0')"
  q rt_fresh "UPDATE async.control SET version = '${ASYNC_VERSION%%.*}.99'" >/dev/null
  out=$(q rt_client "SELECT async.server() IS NOT NULL" 2>&1)
  check "client warns on another minor" "1" "$(echo "$out" | grep -c 'WARNING:  async client .* is using async server')"
  q rt_fresh "UPDATE async.control SET version = '$ASYNC_VERSION'" >/dev/null
fi

# --------------------------------------------------------------------------
if wants schema; then
  section "schema: argument schema validator"
  out=$(psql -X -q -d rt_fresh -f "$HERE/json_schema.sql" 2>&1)
  summary=$(echo "$out" | tail -1)
  total=$(echo "$summary" | sed -n 's/^[0-9]* of \([0-9]*\) passed$/\1/p')
  check "validator cases ($summary)" "$total of $total passed" "$summary"
  echo "$out" | grep '^FAIL' | sed 's/^/          /'
fi

# --------------------------------------------------------------------------
if wants active; then
  section "active: flow.active_runs()"
  out=$(psql -X -q -d rt_fresh -f "$HERE/active_runs.sql" 2>&1)
  summary=$(echo "$out" | tail -1)
  total=$(echo "$summary" | sed -n 's/^[0-9]* of \([0-9]*\) passed$/\1/p')
  check "active_runs cases ($summary)" "$total of $total passed" "$summary"
  echo "$out" | grep -A1 '^FAIL' | sed 's/^/          /'
fi

# --------------------------------------------------------------------------
if wants steps; then
  section "steps: flow.push_steps() on a node that isn't running"
  # dblink runs inside the server, so localhost is the server itself
  cs="host=localhost port=5432 dbname=rt_fresh user=$PGUSER password=$PGPASSWORD"
  on_stack || cs="host=$PGHOST port=$PGPORT dbname=rt_fresh user=$PGUSER password=$PGPASSWORD"
  out=$(psql -X -q -d rt_fresh -v cs="$cs" -f "$HERE/push_steps.sql" 2>&1)
  summary=$(echo "$out" | tail -1)
  total=$(echo "$summary" | sed -n 's/^[0-9]* of \([0-9]*\) passed$/\1/p')
  check "push_steps cases ($summary)" "$total of $total passed" "$summary"
  echo "$out" | grep -A1 '^FAIL' | sed 's/^/          /'
fi

# --------------------------------------------------------------------------
if wants flows; then
  section "flows: demo flows on $PGFLOW_DB"
  running=$(q "$PGFLOW_DB" "SELECT count(*) FROM async.control c JOIN pg_stat_activity a ON a.pid = c.pid" 2>/dev/null)
  if [ "$running" != 1 ]; then
    fail "no orchestrator running on $PGFLOW_DB (start the docker stack)"
  else
    q "$PGFLOW_DB" "CALL demo.install()" >/dev/null 2>&1 || fail "CALL demo.install() failed"
    for spec in \
      'demo.pipeline|{}' \
      'demo.stress_dag_deep|{}' \
      'demo.stress_step_fanout|{"steps": 2000}' \
      'demo.stress_async_insert|{"rows": 5000}' \
      'demo.stress_async_finish|{"tasks": 5000, "finishers": 2}' \
      'demo.stress_queue|{"tasks": 5000, "consumers": 2, "mode": "ack"}' \
      'demo.stress_queue|{"tasks": 5000, "consumers": 2, "mode": "fetch"}' \
      'demo.stress_subflows|{"children": 20}' \
      'demo.best_effort_fanout|{"partners": 20}' \
      'demo.paginated_fetch|{}' \
      'demo.nested|{"sleep_ms": 0, "failures": false}'
    do
      flow=${spec%%|*}; args=${spec#*|}
      id=$(q "$PGFLOW_DB" "SELECT flow.create_flow('$flow', '$args')" 2>&1)
      case "$id" in ''|*[!0-9]*) fail "$flow $args: $id"; continue;; esac
      r=""
      for i in $(seq 1 240); do
        r=$(q "$PGFLOW_DB" "SELECT processed IS NOT NULL, count_failed_nodes, first_error FROM flow.flow WHERE flow_id = $id")
        case "$r" in t*) break;; esac
        sleep 0.5
      done
      check "$flow $args finishes (#$id)" "t|0|" "$r"
    done
    # flow nodes (node_to_flow): with its built-in failures, demo.nested's
    # partner run fails, its node fails and is recovered one level up, and
    # every other child run recovers inside: the top run succeeds
    id=$(q "$PGFLOW_DB" "SELECT flow.create_flow('demo.nested', '{\"sleep_ms\": 0}')" 2>&1)
    r=""
    for i in $(seq 1 240); do
      r=$(q "$PGFLOW_DB" "SELECT processed IS NOT NULL, succeeded, count_failed_nodes FROM flow.flow WHERE flow_id = $id")
      case "$r" in t*) break;; esac
      sleep 0.5
    done
    check "demo.nested with failures succeeds, one flow node failed (#$id)" "t|t|1" "$r"
    check "demo.nested child runs: 5, one did not succeed" "5|1" "$(q "$PGFLOW_DB" "
      WITH RECURSIVE c AS (
        SELECT flow_id, succeeded FROM flow.flow WHERE parent_flow_id = $id
        UNION ALL
        SELECT f.flow_id, f.succeeded FROM flow.flow f JOIN c ON f.parent_flow_id = c.flow_id)
      SELECT count(*) || '|' || count(*) FILTER (WHERE NOT succeeded) FROM c")"
    # set_priority right after the start reaches the whole tree: tasks and
    # child runs created later at every level get it too.  Work created while
    # the first call runs can miss it (documented); the second call catches up
    id=$(q "$PGFLOW_DB" "SELECT flow.create_flow('demo.nested', '{\"sleep_ms\": 300, \"failures\": false}')" 2>&1)
    q "$PGFLOW_DB" "SELECT flow.set_priority($id, 7)" >/dev/null
    # a task that finished before the call can't be changed (on an idle
    # server the first node can finish within milliseconds of the start)
    t1=$(q "$PGFLOW_DB" "SELECT clock_timestamp()")
    sleep 0.5
    q "$PGFLOW_DB" "SELECT flow.set_priority($id, 7)" >/dev/null
    for i in $(seq 1 240); do
      case "$(q "$PGFLOW_DB" "SELECT processed IS NOT NULL FROM flow.flow WHERE flow_id = $id")" in t) break;; esac
      sleep 0.5
    done
    check "set_priority reaches nested runs and later tasks (#$id)" "6|6|0" "$(q "$PGFLOW_DB" "
      WITH RECURSIVE c AS (
        SELECT flow_id, force_priority FROM flow.flow WHERE flow_id = $id
        UNION ALL
        SELECT f.flow_id, f.force_priority FROM flow.flow f JOIN c ON f.parent_flow_id = c.flow_id)
      SELECT count(*) || '|' || count(*) FILTER (WHERE force_priority = 7) || '|'
        || (SELECT count(*) FROM flow.v_flow_task t WHERE t.flow_id IN (SELECT flow_id FROM c) AND t.priority <> 7
           AND (t.processed IS NULL OR t.processed > '$t1'))
      FROM c")"
    # pagination with a late response: page 2 of account 1 responds after
    # its step timed out, failing the node; the response still stores its
    # page, but its push of page 3 is refused and nothing runs afterwards
    id=$(q "$PGFLOW_DB" "SELECT flow.create_flow('demo.paginated_fetch', '{\"late_page\": 2}')" 2>&1)
    # wait for the late response itself (the other accounts' in-flight pages
    # respond, and are refused, sooner)
    for i in $(seq 1 60); do
      case "$(q "$PGFLOW_DB" "SELECT EXISTS (SELECT 1 FROM demo.pf_page
        WHERE flow_id = $id AND account = 1 AND page = 2)")" in t) break;; esac
      sleep 0.5
    done
    sleep 1
    r=$(q "$PGFLOW_DB" "SELECT count(*) FROM async.server_log
      WHERE message = 'flow $id node demo.pf_fetch is not running; 1 step(s) not pushed'")
    check "demo.paginated_fetch late page: run failed, account 1 stopped at page 2, push refused, nothing left running (#$id)" \
      "t|f|2|t|0" "$(q "$PGFLOW_DB" "
      SELECT f.processed IS NOT NULL, f.succeeded,
        (SELECT max(page) FROM demo.pf_page p WHERE p.flow_id = $id AND p.account = 1),
        $r > 0,
        (SELECT count(*) FROM flow.v_flow_task t WHERE t.flow_id = $id AND t.processed IS NULL)
      FROM flow.flow f WHERE f.flow_id = $id")" ||
      q "$PGFLOW_DB" "SELECT 'account 1 page ' || (step_arguments->>'page') || ': ' || processing_error
        FROM flow.v_flow_task WHERE flow_id = $id AND step_arguments->>'account' = '1'
        AND processing_error IS NOT NULL ORDER BY task_id" | sed 's/^/          /'
    out=$(q "$PGFLOW_DB" "SELECT flow.create_flow('demo.stress_queue', '{\"tasks\": 0, \"bogus\": 1}')" 2>&1)
    check "invalid arguments are rejected" "1" "$(echo "$out" | grep -c 'Invalid arguments for flow demo.stress_queue')"
    check "the pool tracker is back to zero" "0" \
      "$(q "$PGFLOW_DB" "SELECT COALESCE(sum(workers), 0) FROM async.concurrency_pool_tracker WHERE concurrency_pool LIKE 'DEMO_QUEUE%'")"
  fi
fi

# --------------------------------------------------------------------------
if wants access; then
  section "access: console with and without a token"
  if ! stack_up; then
    fail "the docker stack isn't running"
  else
    secret=$(sed -n 's/^PGRST_JWT_SECRET=//p' "$DEPLOY/.env" 2>/dev/null | tail -1)
    secret="${secret:-pgflow-dev-secret-change-me-0123456789abcdef}"
    token=$(PGRST_JWT_SECRET="$secret" python3 "$FLOW_DIR/ui/scripts/make_token.py" pgflow_admin 2>/dev/null | tail -1)
    http() {  # method path [token] -> "ok" or the error message
      curl -s -X "$1" "$API_URL$2" -H 'Content-Type: application/json' ${3:+-H "Authorization: Bearer $3"} \
        $( [ "$1" = POST ] && echo "-d {}" ) |
        python3 -c 'import sys,json
d=json.load(sys.stdin)
print(d.get("message") if isinstance(d,dict) and "message" in d else "ok")'
    }
    for v in anon viewer operator admin; do
      PGFLOW_ANON_ACCESS=$v docker compose -f "$DEPLOY/docker-compose.yml" up -d postgrest >/dev/null 2>&1
      for i in $(seq 1 60); do
        curl -s "$API_URL/whoami" | grep -q "\"role\":\"pgflow_$v\"" && break
        sleep 0.5
      done
      case $v in
        anon)     want_view=no;  want_op=no ;;
        viewer)   want_view=yes; want_op=no ;;
        *)        want_view=yes; want_op=yes ;;
      esac
      got_view=$( [ "$(http GET '/flow_configs?select=flow&limit=1')" = ok ] && echo yes || echo no)
      got_op=$(curl -s -X POST "$API_URL/rpc/cancel_flow" -H 'Content-Type: application/json' -d '{"_flow_id": -1}' |
        grep -q 'permission denied' && echo no || echo yes)
      got_admin=$( [ "$(http POST /rpc/async_config)" = ok ] && echo yes || echo no)
      got_token=$( [ "$(http POST /rpc/async_config "$token")" = ok ] && echo yes || echo no)
      check "PGFLOW_ANON_ACCESS=$v: view/operate/admin without a token, admin with one" \
        "$want_view/$want_op/no/yes" "$got_view/$got_op/$got_admin/$got_token"
    done
    # back to whatever .env says
    docker compose -f "$DEPLOY/docker-compose.yml" up -d postgrest >/dev/null 2>&1
  fi
fi

# --------------------------------------------------------------------------
if [ "${KEEP:-}" != 1 ]; then
  for d in rt_fresh rt_upgrade rt_guard rt_client; do
    q postgres "DROP DATABASE IF EXISTS $d" >/dev/null 2>&1
  done
fi
rm -rf "$TMP"

echo
echo "$PASS passed, $FAIL failed"
[ "$FAIL" = 0 ]
