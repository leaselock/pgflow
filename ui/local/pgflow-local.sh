#!/bin/bash
# Runs the pgflow console stack without docker: an orchestrator runner,
# PostgREST and the web console against a local PostgreSQL server.  Linux,
# macOS, and Windows through WSL.
#
#   ui/local/pgflow-local.sh start      install what's missing, start everything
#   ui/local/pgflow-local.sh console    the console only, for a database that
#                                       already has pgflow and its orchestrator
#   ui/local/pgflow-local.sh stop       stop everything it started
#   ui/local/pgflow-local.sh restart
#   ui/local/pgflow-local.sh status
#   ui/local/pgflow-local.sh upgrade    update the console API (existing server), or
#                                       everything (private cluster)
#   ui/local/pgflow-local.sh createroles  create the console's roles: a separate
#                                       security step, for whoever administers
#                                       roles (needs CREATEROLE; once per server)
#   ui/local/pgflow-local.sh token [role] [hours]   print a console token
#   ui/local/pgflow-local.sh logs [orchestrator|postgrest|web|postgres]
#   ui/local/pgflow-local.sh psql       psql into the database
#
# Settings come from the environment, or from ui/local/local.env (copy
# local.env.example).  The first `start` or `console` with no database
# configured asks whether to connect to an existing server, and creates a
# private cluster if not; it can save the answer to local.env.
#
#   * an existing server: PGHOST, PGPORT, PGUSER, PGPASSWORD, and
#     PGFLOW_SET_ROLE to SET ROLE right after connecting (deploy as the role
#     that owns the schemas, whatever the login).  The console is an add-on
#     there: the script loads only the console API (pgflow_api) and never
#     installs or upgrades pgasync or pgflow, which have their own install.
#     The console's roles are a separate security step: `createroles`, run by
#     whoever administers roles.  The database is PGFLOW_DB, else PGDATABASE
#     (unless that's postgres, template0 or template1), else flowdb.
#   * a private cluster: set PGFLOW_PGDATA to a directory and the script runs
#     initdb there once, then starts and stops that server itself (port 5434
#     unless PGPORT says otherwise, local connections only).  A
#     self-contained sandbox, like the docker stack: it gets everything
#     (libraries, roles, demo code, an orchestrator).
#
# Needs: psql (and initdb/pg_ctl for a private cluster), python3, curl, and
# the PostgREST binary (POSTGREST_BIN, default "postgrest" on the PATH).
#
# Processes, logs and pid files live in ui/local/run.

set -u

HERE="$(cd "$(dirname "$0")" && pwd)"
UI="$(cd "$HERE/.." && pwd)"
FLOW_DIR="$(cd "$UI/.." && pwd)"
[ -f "$HERE/local.env" ] && . "$HERE/local.env"

# ---------------------------------------------------------------- settings
PGFLOW_PGDATA="${PGFLOW_PGDATA:-}"
# Is the database already chosen?  A private cluster, an earlier answer saved
# in local.env (PGFLOW_DATABASE), or connection settings given explicitly.
# If not, `start` asks (see choose_database).
DB_CONFIGURED=no
if [ -n "$PGFLOW_PGDATA" ] || [ -n "${PGFLOW_DATABASE:-}" ] || [ -n "${PGHOST:-}${PGPORT:-}" ]; then
  DB_CONFIGURED=yes
fi
# The database: PGFLOW_DB if set, else the standard PGDATABASE, unless that
# names a system database (postgres, template0, template1; often set in a
# shell profile for everyday psql), else flowdb.  DB_SOURCE says which.
default_db() {
  if [ -n "${PGFLOW_DB:-}" ]; then
    DEFAULT_DB="$PGFLOW_DB"; DB_SOURCE="PGFLOW_DB"
  elif [ -n "${PGDATABASE:-}" ]; then
    case "$PGDATABASE" in
      postgres|template0|template1)
        DEFAULT_DB=flowdb; DB_SOURCE="default; PGDATABASE=$PGDATABASE is a system database, not used" ;;
      *)
        DEFAULT_DB="$PGDATABASE"; DB_SOURCE="PGDATABASE" ;;
    esac
  else
    DEFAULT_DB=flowdb; DB_SOURCE="default"
  fi
}
db_defaults() {
  if [ -n "$PGFLOW_PGDATA" ]; then
    export PGHOST="${PGHOST:-localhost}" PGPORT="${PGPORT:-5434}" PGUSER="${PGUSER:-postgres}"
  else
    export PGHOST="${PGHOST:-localhost}" PGPORT="${PGPORT:-5432}" PGUSER="${PGUSER:-postgres}"
  fi
  [ -n "${PGPASSWORD:-}" ] && export PGPASSWORD
  default_db
  PGFLOW_DB="${PGFLOW_DB:-$DEFAULT_DB}"
  apply_set_role
  return 0
}
# The console is an optional add-on with its own install: on an existing
# server this script installs only the console (its roles and pgflow_api),
# never pgasync or pgflow, which have their own install and deploy.  Only a
# private cluster, a self-contained sandbox like the docker stack, gets
# everything (libraries, demo code, an orchestrator).
#
#   PGFLOW_INSTALL=no         don't load the console API either, only check
#                             it's there (unset: load it when it's missing)
#   PGFLOW_ORCHESTRATOR=yes   run an orchestrator (CALL async.main() in a
#                             retry loop); no: the database has its own
#                             (pg_cron, another machine, production).  Unset:
#                             only when none is running on the database.
# `console` is both no.
PGFLOW_INSTALL="${PGFLOW_INSTALL:-}"
PGFLOW_ORCHESTRATOR="${PGFLOW_ORCHESTRATOR:-}"
AUTH_PASSWORD_GIVEN=$([ -n "${PGFLOW_AUTH_PASSWORD:-}" ] && echo yes || echo no)
PGFLOW_AUTH_PASSWORD="${PGFLOW_AUTH_PASSWORD:-pgflow}"
# PGFLOW_SET_ROLE: SET ROLE to this right after connecting, in every session
# this script opens (checks, installer, orchestrator, psql, createroles), e.g.
# when an IAM or personal login acts as the role that owns the schemas.  Not
# PostgREST's: it logs in as pgflow_authenticator.
PGFLOW_SET_ROLE="${PGFLOW_SET_ROLE:-}"
apply_set_role() {
  [ -n "$PGFLOW_SET_ROLE" ] || return 0
  case " ${PGOPTIONS:-} " in *" -c role=$PGFLOW_SET_ROLE "*) return 0;; esac
  export PGOPTIONS="${PGOPTIONS:-} -c role=$PGFLOW_SET_ROLE"
}
PGRST_JWT_SECRET="${PGRST_JWT_SECRET:-pgflow-dev-secret-change-me-0123456789abcdef}"
PGFLOW_ANON_ACCESS="${PGFLOW_ANON_ACCESS:-anon}"
PGFLOW_DEMO="${PGFLOW_DEMO:-true}"
PGFLOW_WEB_HOST="${PGFLOW_WEB_HOST:-127.0.0.1}"
PGFLOW_WEB_PORT="${PGFLOW_WEB_PORT:-8080}"
# both set: the console serves HTTPS (on PGFLOW_WEB_PORT) instead of HTTP
PGFLOW_WEB_CERT="${PGFLOW_WEB_CERT:-}"
PGFLOW_WEB_KEY="${PGFLOW_WEB_KEY:-}"
if [ -n "$PGFLOW_WEB_CERT$PGFLOW_WEB_KEY" ]; then
  WEB_URL="https://127.0.0.1:$PGFLOW_WEB_PORT"
  # the probes go to 127.0.0.1, which the certificate needn't name
  WEB_CURL="curl -sk"
else
  WEB_URL="http://127.0.0.1:$PGFLOW_WEB_PORT"
  WEB_CURL="curl -s"
fi
PGFLOW_API_PORT="${PGFLOW_API_PORT:-3000}"
POSTGREST_BIN="${POSTGREST_BIN:-postgrest}"
RUN="${PGFLOW_RUN_DIR:-$HERE/run}"

# pgasync next to pgflow: ../async (as a submodule in ingestdb) or ../pgasync
if [ -z "${PGFLOW_ASYNC_DIR:-}" ]; then
  for d in "$FLOW_DIR/../async" "$FLOW_DIR/../pgasync"; do
    [ -f "$d/async.sql" ] && { PGFLOW_ASYNC_DIR="$(cd "$d" && pwd)"; break; }
  done
fi
PGFLOW_ASYNC_DIR="${PGFLOW_ASYNC_DIR:-}"

# PostgreSQL server binaries: on the PATH, or Debian/Ubuntu's (WSL) versioned dir
PG_BIN="${PG_BIN:-}"
if [ -z "$PG_BIN" ] && ! command -v pg_ctl >/dev/null 2>&1; then
  PG_BIN=$(ls -d /usr/lib/postgresql/*/bin 2>/dev/null | sort -t/ -k5 -n | tail -1)
fi
pgbin() { if [ -n "$PG_BIN" ]; then echo "$PG_BIN/$1"; else echo "$1"; fi; }

# macOS: without LC_ALL the postmaster refuses to start ("postmaster became
# multithreaded during startup")
if [ -z "${LC_ALL:-}" ]; then
  case "$(uname -s)" in
    Darwin) export LC_ALL="${LANG:-en_US.UTF-8}" ;;
    *)      export LC_ALL="${LANG:-C.UTF-8}" ;;
  esac
fi

say()  { echo "pgflow-local: $*"; }
die()  { echo "pgflow-local: ERROR: $*" >&2; exit 1; }
q()    { psql -X -qtA -d "$1" -c "$2"; }

mkdir -p "$RUN"

# ---------------------------------------------------------------- processes
pidfile() { echo "$RUN/$1.pid"; }
alive() {  # name
  local p
  p=$(cat "$(pidfile "$1")" 2>/dev/null) || return 1
  [ -n "$p" ] && kill -0 "$p" 2>/dev/null
}
launch() {  # name command...: runs in the background, logs to run/<name>.log
  local name="$1"; shift
  if alive "$name"; then say "$name already running (pid $(cat "$(pidfile "$name")"))"; return 0; fi
  nohup "$@" >> "$RUN/$name.log" 2>&1 < /dev/null &
  echo $! > "$(pidfile "$name")"
  say "$name started (pid $!, log run/$name.log)"
}
halt_runner() {  # name: TERM the runner itself and let it clean up
  local p
  if alive "$1"; then
    p=$(cat "$(pidfile "$1")")
    kill -TERM "$p" 2>/dev/null
    for _ in $(seq 1 30); do kill -0 "$p" 2>/dev/null || break; sleep 0.2; done
    pkill -KILL -P "$p" 2>/dev/null
    kill -KILL "$p" 2>/dev/null
    say "$1 stopped"
  fi
  rm -f "$(pidfile "$1")"
}
halt() {  # name
  local p
  if alive "$1"; then
    p=$(cat "$(pidfile "$1")")
    pkill -TERM -P "$p" 2>/dev/null   # children first (the orchestrator's psql)
    kill -TERM "$p" 2>/dev/null
    for _ in 1 2 3 4 5 6 7 8 9 10; do kill -0 "$p" 2>/dev/null || break; sleep 0.3; done
    kill -KILL "$p" 2>/dev/null
    say "$1 stopped"
  fi
  rm -f "$(pidfile "$1")"
}

# A port already in use on any localhost address (IPv4 or IPv6): another
# server there means "localhost" can reach either one (e.g. the docker
# console on *:8080 next to this one on 127.0.0.1:8080)
port_busy() {
  python3 - "$1" <<'PY'
import socket, sys
port = int(sys.argv[1])
for family, kind, proto, _, addr in socket.getaddrinfo('localhost', port, type=socket.SOCK_STREAM):
    s = socket.socket(family, kind, proto)
    s.settimeout(0.5)
    try:
        s.connect(addr)
        sys.exit(0)
    except OSError:
        pass
    finally:
        s.close()
sys.exit(1)
PY
}
check_port() {  # name port setting
  alive "$1" && return 0
  port_busy "$2" && die "port $2 is already in use (the docker console, or another copy of this
  script?), so a browser asking for localhost:$2 could reach that one instead.  Pick another
  port, e.g. $3=$(( $2 + 10 )) $0 ${CMD:-start}"
  return 0
}

# ---------------------------------------------------------------- database
cluster_start() {
  [ -n "$PGFLOW_PGDATA" ] || return 0
  if [ ! -f "$PGFLOW_PGDATA/PG_VERSION" ]; then
    command -v "$(pgbin initdb)" >/dev/null 2>&1 || die "initdb not found (install the PostgreSQL server, or set PG_BIN)"
    say "creating a private cluster in $PGFLOW_PGDATA (port $PGPORT)"
    "$(pgbin initdb)" -D "$PGFLOW_PGDATA" -U "$PGUSER" -A trust -E UTF8 > "$RUN/initdb.log" 2>&1 ||
      die "initdb failed (see run/initdb.log)"
    cat >> "$PGFLOW_PGDATA/postgresql.conf" <<EOF

# pgflow-local
port = $PGPORT
listen_addresses = 'localhost'
# TCP only: no clash with a system server's socket, and no limit on the
# data directory's path length (Unix socket paths max out around 100 bytes)
unix_socket_directories = ''
max_connections = 300
EOF
  fi
  if "$(pgbin pg_ctl)" -D "$PGFLOW_PGDATA" status >/dev/null 2>&1; then
    return 0
  fi
  "$(pgbin pg_ctl)" -D "$PGFLOW_PGDATA" -l "$RUN/postgres.log" -w start > /dev/null ||
    die "the private cluster didn't start (see run/postgres.log)"
  say "postgres started ($PGFLOW_PGDATA, port $PGPORT)"
}
cluster_stop() {
  [ -n "$PGFLOW_PGDATA" ] || return 0
  "$(pgbin pg_ctl)" -D "$PGFLOW_PGDATA" status >/dev/null 2>&1 || return 0
  "$(pgbin pg_ctl)" -D "$PGFLOW_PGDATA" -m fast -w stop > /dev/null && say "postgres stopped"
}

# ---------------------------------------------------------------- first run
interactive() { [ -t 0 ] || [ "${PGFLOW_PROMPT:-}" = 1 ]; }
ask() {  # variable prompt default
  local answer
  printf '%s [%s]: ' "$2" "$3"
  read -r answer || answer=""
  eval "$1=\${answer:-\$3}"
}
ask_yes() {  # prompt default(Y|N)
  local answer
  printf '%s [%s]: ' "$1" "$([ "$2" = Y ] && echo Y/n || echo y/N)"
  read -r answer || answer=""
  case "${answer:-$2}" in [Yy]*) return 0;; esac
  return 1
}
ask_secret() {  # variable prompt
  local answer
  printf '%s: ' "$2"
  if [ -t 0 ]; then read -r -s answer; echo; else read -r answer; fi
  eval "$1=\$answer"
}
quote() { printf "'%s'" "$(printf '%s' "$1" | sed "s/'/'\\\\''/g")"; }

# Console only: PostgREST logs in as pgflow_authenticator, whose password
# the database already has
ask_authenticator() {
  while true; do
    ask_secret PGFLOW_AUTH_PASSWORD "  password of pgflow_authenticator, the role PostgREST logs in as (empty: pgflow)"
    PGFLOW_AUTH_PASSWORD="${PGFLOW_AUTH_PASSWORD:-pgflow}"
    if PGUSER=pgflow_authenticator PGPASSWORD="$PGFLOW_AUTH_PASSWORD" PGOPTIONS= \
         psql -X -qtA -d "$PGFLOW_DB" -c "SELECT 1" > /dev/null 2>&1; then
      echo "  pgflow_authenticator can log in"
      return 0
    fi
    echo "  pgflow_authenticator can't log in with that password"
    ask_yes "Try again?" Y || return 0
  done
}

# For an existing server: is pgflow already there with its own orchestrator
# (console only), or should start install it and run an orchestrator here?
choose_role() {
  local api libs pid
  api=$(q "$PGFLOW_DB" "SELECT to_regnamespace('pgflow_api') IS NOT NULL" 2>/dev/null)
  libs=$(q "$PGFLOW_DB" "SELECT to_regclass('async.control') IS NOT NULL AND to_regclass('flow.flow_configuration') IS NOT NULL" 2>/dev/null)
  if [ "${CONSOLE_ONLY:-}" = 1 ]; then
    [ "$api" = t ] || die "the console API (pgflow_api) isn't installed in $PGFLOW_DB: '$0 upgrade' installs just that"
    ask_authenticator
    return 0
  fi
  if [ "$libs" = t ]; then
    pid=$(q "$PGFLOW_DB" "SELECT a.pid FROM async.control c JOIN pg_stat_activity a ON a.pid = c.pid" 2>/dev/null)
    [ "$api" = t ] || echo "  the console API (pgflow_api) isn't installed there yet: start loads just that (no library scripts)"
    if [ -n "$pid" ]; then
      echo "  pgflow is installed in $PGFLOW_DB, and an orchestrator is running (backend pid $pid)."
    else
      echo "  pgflow is installed in $PGFLOW_DB; no orchestrator is running right now."
    fi
    if ask_yes "Console only? (don't touch the libraries or run an orchestrator here)" Y; then
      PGFLOW_ORCHESTRATOR=no
      ask_authenticator
      return 0
    fi
    if ask_yes "Run an orchestrator here too?" "$([ -n "$pid" ] && echo N || echo Y)"; then
      PGFLOW_ORCHESTRATOR=yes
    else
      PGFLOW_ORCHESTRATOR=no
    fi
  else
    libraries_missing
  fi
}

libraries_missing() {
  # the schemas may be there but out of reach: without privileges on them,
  # their tables look missing
  if [ "$(q "$PGFLOW_DB" "SELECT count(*) FROM pg_namespace WHERE nspname IN ('async', 'flow')" 2>/dev/null)" = 2 ]; then
    die "pgasync and pgflow are in $PGFLOW_DB, but $(q "$PGFLOW_DB" "SELECT current_user" 2>/dev/null) can't use them.  Deploy as
  the role that owns them: PGFLOW_SET_ROLE=<role> SETs it right after connecting"
  fi
  die "pgasync and pgflow aren't installed in $PGFLOW_DB.  The console is an add-on: install the
  libraries first with their own install (lib/async/README.md, lib/flow/README.md), or try
  everything in a private cluster instead (PGFLOW_PGDATA=<dir> $0 start)"
}

# Asks how to reach PostgreSQL when nothing is configured yet: an existing
# server first, falling back to a private cluster if that's declined or
# can't be reached.  Offers to save the answer to local.env.
choose_database() {
  local err mode
  default_db
  if [ "$DB_CONFIGURED" = yes ] || ! interactive; then db_defaults; return 0; fi

  echo "pgflow-local: no database is configured yet."
  if ask_yes "Connect to an existing PostgreSQL server?" Y; then
    mode=existing
    while true; do
      ask PGHOST "  host" "${PGHOST:-localhost}"
      ask PGPORT "  port" "${PGPORT:-5432}"
      ask PGUSER "  user" "${PGUSER:-postgres}"
      ask_secret PGPASSWORD "  password (empty if none is needed)"
      ask PGFLOW_SET_ROLE "  role to SET after connecting (empty: none)" "$PGFLOW_SET_ROLE"
      ask PGFLOW_DB "  database" "$DEFAULT_DB"
      export PGHOST PGPORT PGUSER PGPASSWORD
      [ -n "$PGPASSWORD" ] || unset PGPASSWORD
      apply_set_role
      if err=$(psql -X -qtA -d postgres -c "SELECT rolsuper FROM pg_roles WHERE rolname = current_user" 2>&1); then
        IS_SUPER="$err"
        echo "  connected to $PGHOST:$PGPORT as $PGUSER${PGFLOW_SET_ROLE:+ (SET ROLE $PGFLOW_SET_ROLE)}"
        break
      fi
      echo "  can't connect: $(echo "$err" | head -1)"
      ask_yes "Try again?" Y && continue
      mode=private
      break
    done
  else
    mode=private
  fi

  if [ "$mode" = private ]; then
    unset PGHOST PGPORT PGUSER PGPASSWORD
    echo "A private PostgreSQL cluster will be created and run by this script (local connections only, no passwords)."
    ask PGFLOW_PGDATA "  data directory" "$HOME/.pgflow/data"
    ask PGPORT "  port" 5434
    ask PGFLOW_DB "  database" "$DEFAULT_DB"
    export PGPORT
    PGFLOW_ORCHESTRATOR=yes
  else
    choose_role
  fi
  db_defaults

  if ask_yes "Save this to ui/local/local.env so you aren't asked again?" Y; then
    {
      echo
      echo "# database, chosen by pgflow-local.sh start on $(date '+%Y-%m-%d')"
      echo "PGFLOW_DATABASE=$mode"
      if [ "$mode" = private ]; then
        echo "PGFLOW_PGDATA=$(quote "$PGFLOW_PGDATA")"
        echo "PGPORT=$PGPORT"
      else
        echo "PGHOST=$(quote "$PGHOST")"
        echo "PGPORT=$PGPORT"
        echo "PGUSER=$(quote "$PGUSER")"
        [ -n "${PGPASSWORD:-}" ] && echo "PGPASSWORD=$(quote "$PGPASSWORD")"
      fi
      echo "PGFLOW_DB=$(quote "$PGFLOW_DB")"
      [ -n "$PGFLOW_SET_ROLE" ] && echo "PGFLOW_SET_ROLE=$(quote "$PGFLOW_SET_ROLE")"
      [ -n "$PGFLOW_ORCHESTRATOR" ] && [ "${CONSOLE_ONLY:-}" != 1 ] && echo "PGFLOW_ORCHESTRATOR=$PGFLOW_ORCHESTRATOR"
      [ "$PGFLOW_AUTH_PASSWORD" != pgflow ] && echo "PGFLOW_AUTH_PASSWORD=$(quote "$PGFLOW_AUTH_PASSWORD")"
    } >> "$HERE/local.env"
    chmod 600 "$HERE/local.env"
    if [ -n "${PGPASSWORD:-}" ]; then
      echo "  saved (local.env isn't committed, and only you can read it: it holds the password in plain text)"
    else
      echo "  saved"
    fi
  fi
}

installer() {  # [--upgrade]
  [ -n "$PGFLOW_ASYNC_DIR" ] || die "pgasync not found next to pgflow; set PGFLOW_ASYNC_DIR"
  PGDATABASE="$PGFLOW_DB" PGAPPNAME=pgflow_installer \
  PGFLOW_AUTH_PASSWORD="$PGFLOW_AUTH_PASSWORD" PGFLOW_DEMO="$PGFLOW_DEMO" \
  PGFLOW_ASYNC_SRC="$PGFLOW_ASYNC_DIR" PGFLOW_FLOW_SRC="$FLOW_DIR" PGFLOW_API_SRC="$UI/sql" \
  PGFLOW_ASYNC_DIR_HOST="$PGFLOW_ASYNC_DIR" PGFLOW_FLOW_DIR_HOST="$FLOW_DIR" \
  PGFLOW_RETRY_HINT="run '$0 start' again" PGFLOW_UPGRADE_HINT="$0 upgrade" \
    bash "$UI/deploy/install.sh" "$@"
}

database() {
  local err
  err=$(q postgres "SELECT 1" 2>&1 > /dev/null) ||
    die "can't connect to PostgreSQL at $PGHOST:$PGPORT as $PGUSER: $(echo "$err" | grep -v '^$' | tail -1)
  (set PGHOST/PGPORT/PGUSER/PGPASSWORD, or PGFLOW_PGDATA for a private cluster)"
  if [ "$(q postgres "SELECT count(*) FROM pg_database WHERE datname = '$PGFLOW_DB'")" = 0 ]; then
    [ -n "$PGFLOW_PGDATA" ] || die "database $PGFLOW_DB doesn't exist on $PGHOST:$PGPORT"
    say "creating database $PGFLOW_DB"
    q postgres "CREATE DATABASE \"$PGFLOW_DB\"" > /dev/null || die "could not create $PGFLOW_DB"
  fi
}

# ---------------------------------------------------------------- components
orchestrator_start() {
  # same runner as the docker stack: async.main() returns at once when an
  # orchestrator already holds the lock, so retrying every 5 seconds is cheap
  PGDATABASE="$PGFLOW_DB" PGAPPNAME=pgflow_orchestrator PGOPTIONS="${PGOPTIONS:-} -c client_min_messages=warning" \
    launch orchestrator bash -c '
      echo "pgflow orchestrator runner started"
      # on stop, end the async.main() session on the server too: it keeps
      # running after its client goes away.  The runner has the connection
      # settings, whether or not they were saved to local.env.
      finish() {
        kill $child 2>/dev/null
        psql -X -qtA -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
          WHERE datname = current_database()
            AND application_name = '"'"'pgflow_orchestrator'"'"'
            AND pid != pg_backend_pid()" > /dev/null 2>&1
        echo "pgflow orchestrator runner stopped"
        exit 0
      }
      trap finish TERM INT
      while true; do
        psql -X -q -c "CALL async.main()" & child=$!
        wait $child || echo "async.main() exited with an error"
        sleep 5 & child=$!; wait $child
      done'
}
orchestrator_stop() {
  # only an orchestrator this script started: in console-only mode the
  # database's own orchestrator (which may share the name) is left alone
  alive orchestrator || { rm -f "$(pidfile orchestrator)"; return 0; }
  # the runner ends its async.main() session when it stops (see above); this
  # is a fallback for runners started by an older version of this script
  halt_runner orchestrator
  q "$PGFLOW_DB" "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
    WHERE datname = current_database() AND application_name = 'pgflow_orchestrator'
      AND pid != pg_backend_pid()" > /dev/null 2>&1
}

postgrest_start() {
  command -v "$POSTGREST_BIN" >/dev/null 2>&1 || die "PostgREST not found (POSTGREST_BIN=$POSTGREST_BIN).
  macOS:        brew install postgrest
  Linux / WSL:  download postgrest-<version>-linux-static-x86-64.tar.xz from
                https://github.com/PostgREST/postgrest/releases, unpack the
                single binary somewhere on the PATH (or set POSTGREST_BIN)"
  check_port postgrest "$PGFLOW_API_PORT" PGFLOW_API_PORT
  # PostgREST logs in as pgflow_authenticator: check that login first, so a
  # wrong password stops here instead of leaving a console with no API
  local err uri_password given
  if ! alive postgrest; then
    err=$(PGUSER=pgflow_authenticator PGPASSWORD="$PGFLOW_AUTH_PASSWORD" PGOPTIONS= \
      psql -X -qtA -d "$PGFLOW_DB" -c "SELECT 1" 2>&1 > /dev/null)
    if [ $? != 0 ]; then
      if [ "$AUTH_PASSWORD_GIVEN" = yes ]; then given="it is set"; else given="it isn't set, so the default 'pgflow' was tried"; fi
      die "PostgREST logs in as pgflow_authenticator, and that login failed:
  $(echo "$err" | grep -v '^$' | tail -1)
  Set PGFLOW_AUTH_PASSWORD to the password given to createroles ($given).
  If the role has no password yet, the role administrator sets one:
    PGFLOW_AUTH_PASSWORD=... $0 createroles"
    fi
  fi
  # the password goes into a URI: percent-encode it (@ / : ? # and the like)
  uri_password=$(python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "$PGFLOW_AUTH_PASSWORD")
  PGRST_DB_URI="postgres://pgflow_authenticator:$uri_password@$PGHOST:$PGPORT/$PGFLOW_DB" \
  PGRST_DB_SCHEMAS=pgflow_api \
  PGRST_DB_ANON_ROLE="pgflow_$PGFLOW_ANON_ACCESS" \
  PGRST_JWT_SECRET="$PGRST_JWT_SECRET" \
  PGRST_DB_MAX_ROWS=5000 \
  PGRST_SERVER_TIMING_ENABLED=true \
  PGRST_SERVER_HOST=127.0.0.1 \
  PGRST_SERVER_PORT="$PGFLOW_API_PORT" \
    launch postgrest env -u PGOPTIONS "$POSTGREST_BIN"
}

web_start() {
  command -v python3 >/dev/null 2>&1 || die "python3 not found (it serves the console)"
  check_port web "$PGFLOW_WEB_PORT" PGFLOW_WEB_PORT
  local tls=()
  if [ -n "$PGFLOW_WEB_CERT$PGFLOW_WEB_KEY" ]; then
    [ -n "$PGFLOW_WEB_CERT" ] && [ -n "$PGFLOW_WEB_KEY" ] ||
      die "HTTPS needs both PGFLOW_WEB_CERT and PGFLOW_WEB_KEY"
    [ -r "$PGFLOW_WEB_CERT" ] || die "PGFLOW_WEB_CERT: can't read $PGFLOW_WEB_CERT"
    [ -r "$PGFLOW_WEB_KEY" ] || die "PGFLOW_WEB_KEY: can't read $PGFLOW_WEB_KEY"
    tls=(--cert "$PGFLOW_WEB_CERT" --key "$PGFLOW_WEB_KEY")
  fi
  launch web python3 "$HERE/serve.py" --root "$UI/web" \
    --api "http://127.0.0.1:$PGFLOW_API_PORT" --host "$PGFLOW_WEB_HOST" --port "$PGFLOW_WEB_PORT" \
    ${tls[@]+"${tls[@]}"}
}

wait_for_api() {
  local i
  for i in $(seq 1 40); do
    $WEB_CURL "$WEB_URL/api/whoami" 2>/dev/null | grep -q '"role"' && return 0
    sleep 0.5
  done
  say "WARNING: the console's API isn't answering yet (see run/postgrest.log and run/web.log)"
  grep -q "password authentication failed" "$RUN/postgrest.log" 2>/dev/null &&
    say "  PostgREST can't log in as pgflow_authenticator: set PGFLOW_AUTH_PASSWORD to that role's password"
  return 1
}

# ---------------------------------------------------------------- commands
cmd_start() {
  local p
  command -v psql >/dev/null 2>&1 || die "psql not found"
  # both ports before anything is started
  check_port postgrest "$PGFLOW_API_PORT" PGFLOW_API_PORT
  check_port web "$PGFLOW_WEB_PORT" PGFLOW_WEB_PORT
  cluster_start
  say "database: $PGFLOW_DB on $PGHOST:$PGPORT ($DB_SOURCE)"
  database
  if [ -n "$PGFLOW_PGDATA" ]; then
    # the sandbox: everything, like the docker stack
    installer || die "the installer failed (output above)"
  elif [ "$PGFLOW_INSTALL" != no ] &&
       [ "$(q "$PGFLOW_DB" "SELECT to_regnamespace('pgflow_api') IS NOT NULL" 2>/dev/null)" != t ]; then
    [ "$(q "$PGFLOW_DB" "SELECT to_regclass('async.control') IS NOT NULL AND to_regclass('flow.flow_configuration') IS NOT NULL" 2>/dev/null)" = t ] || libraries_missing
    say "loading the console API (the libraries are left to their own deploy)"
    PGFLOW_API_ONLY=true installer --upgrade || die "loading the console API failed (output above)"
  else
    [ "$(q "$PGFLOW_DB" "SELECT to_regnamespace('pgflow_api') IS NOT NULL" 2>/dev/null)" = t ] ||
      die "the console API (pgflow_api) isn't installed in $PGFLOW_DB: '$0 upgrade' installs just that"
  fi
  p=$(q "$PGFLOW_DB" "SELECT a.pid FROM async.control c JOIN pg_stat_activity a ON a.pid = c.pid" 2>/dev/null)
  if [ -z "$PGFLOW_ORCHESTRATOR" ]; then
    # never start a second one: it would wait, then take over when the
    # database's own orchestrator stops
    if [ -n "$p" ] && ! alive orchestrator; then PGFLOW_ORCHESTRATOR=no; else PGFLOW_ORCHESTRATOR=yes; fi
  fi
  if [ "$PGFLOW_ORCHESTRATOR" = yes ]; then
    orchestrator_start
  else
    if [ -n "$p" ]; then
      say "orchestrator: not run here; the database's own is running (backend pid $p)"
    else
      say "orchestrator: not run here (PGFLOW_ORCHESTRATOR=no), and none is running: work waits until one starts"
    fi
  fi
  postgrest_start
  web_start
  wait_for_api && say "console: ${WEB_URL%%://*}://localhost:$PGFLOW_WEB_PORT  (access without a token: $PGFLOW_ANON_ACCESS)"
  [ "$PGFLOW_ANON_ACCESS" = anon ] && say "sign in with a token from: $0 token pgflow_admin"
  return 0
}

cmd_stop() {
  halt web
  halt postgrest
  orchestrator_stop
  cluster_stop
}

cmd_status() {
  local n p
  for n in orchestrator postgrest web; do
    if alive "$n"; then p="running (pid $(cat "$(pidfile "$n")"))"
    elif [ "$n" = orchestrator ] && [ "$PGFLOW_ORCHESTRATOR" = no ]; then p="not run here (PGFLOW_ORCHESTRATOR=no)"
    else p="stopped"; fi
    printf '  %-13s %s\n' "$n" "$p"
  done
  if [ -n "$PGFLOW_PGDATA" ]; then
    if "$(pgbin pg_ctl)" -D "$PGFLOW_PGDATA" status >/dev/null 2>&1; then p="running ($PGFLOW_PGDATA)"; else p="stopped"; fi
    printf '  %-13s %s\n' postgres "$p"
  fi
  p=$(q "$PGFLOW_DB" "SELECT CASE WHEN a.pid IS NULL THEN 'not running' WHEN c.paused THEN 'paused' ELSE 'running since ' || to_char(c.running_since, 'YYYY-MM-DD HH24:MI:SS') END
    FROM async.control c LEFT JOIN pg_stat_activity a ON a.pid = c.pid" 2>/dev/null)
  printf '  %-13s %s\n' async.main "${p:-unknown (database not reachable or not installed)}"
  p=$($WEB_CURL "$WEB_URL/api/whoami" 2>/dev/null | head -c 200)
  printf '  %-13s %s\n' console "${p:-not answering on port $PGFLOW_WEB_PORT}"
}

# The console's roles: a security step for whoever administers roles, kept
# apart from deploying.  Sets pgflow_authenticator's password only when one
# is given (PGFLOW_AUTH_PASSWORD, or asked for at a terminal), never the
# default.
cmd_createroles() {
  local err
  err=$(q postgres "SELECT 1" 2>&1 > /dev/null) ||
    die "can't connect to PostgreSQL at $PGHOST:$PGPORT as $PGUSER: $(echo "$err" | grep -v '^$' | tail -1)"
  if [ "$AUTH_PASSWORD_GIVEN" = no ] && [ -t 0 ]; then
    ask_secret PGFLOW_AUTH_PASSWORD "password for pgflow_authenticator (empty: leave it as it is)"
    [ -n "$PGFLOW_AUTH_PASSWORD" ] && AUTH_PASSWORD_GIVEN=yes
  fi
  if [ "$AUTH_PASSWORD_GIVEN" = yes ]; then
    psql -X -q -v ON_ERROR_STOP=1 -d postgres -v auth_password="$PGFLOW_AUTH_PASSWORD" \
      -f "$UI/sql/pgflow_roles.sql" || die "creating the console roles failed (error above)"
    say "console roles ready on $PGHOST:$PGPORT; pgflow_authenticator's password set"
  else
    psql -X -q -v ON_ERROR_STOP=1 -d postgres -f "$UI/sql/pgflow_roles.sql" ||
      die "creating the console roles failed (error above)"
    say "console roles ready on $PGHOST:$PGPORT; pgflow_authenticator's password unchanged (set PGFLOW_AUTH_PASSWORD to set it)"
  fi
}

# The console only: on an existing server the libraries have their own
# install and deploy.  A private cluster (the sandbox) gets everything.
cmd_upgrade() {
  if [ -n "$PGFLOW_PGDATA" ]; then
    cluster_start
    database
    installer --upgrade
  else
    database
    [ "$(q "$PGFLOW_DB" "SELECT to_regclass('async.control') IS NOT NULL AND to_regclass('flow.flow_configuration') IS NOT NULL" 2>/dev/null)" = t ] || libraries_missing
    say "upgrading the console API (pgflow_api); the libraries are left to their own deploy"
    PGFLOW_API_ONLY=true installer --upgrade
  fi
}

CMD="${1:-}"
case "${1:-}" in
  console) CONSOLE_ONLY=1; PGFLOW_INSTALL=no; PGFLOW_ORCHESTRATOR=no; choose_database ;;
  start|restart|upgrade) choose_database ;;
  *) db_defaults ;;
esac

case "${1:-}" in
  start)   cmd_start ;;
  console) cmd_start ;;
  stop)    cmd_stop ;;
  restart) cmd_stop; cmd_start ;;
  status)  cmd_status ;;
  upgrade) cmd_upgrade ;;
  createroles) cmd_createroles ;;
  token)   PGRST_JWT_SECRET="$PGRST_JWT_SECRET" python3 "$UI/scripts/make_token.py" "${2:-pgflow_admin}" --hours "${3:-12}" ;;
  logs)    tail -n 50 -f "$RUN/${2:-orchestrator}.log" ;;
  psql)    shift; exec psql -X -d "$PGFLOW_DB" "$@" ;;
  *)       sed -n '2,19p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
