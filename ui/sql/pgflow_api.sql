/*
 * pgflow_api: PostgREST facing API for the pgasync and pgflow libraries.
 *
 * Install AFTER async.sql, async_server.sql, async_ui.sql, flow.sql,
 * flow_server.sql and flow_ui.sql, connected as the role that owns the
 * async/flow schemas (usually the same role that runs async.main()).
 *
 *   psql -v ON_ERROR_STOP=1 -f pgflow_api.sql
 *
 * The script is idempotent: re-running it replaces views and functions.
 *
 * Security model
 * --------------
 *   pgflow_authenticator  LOGIN role PostgREST connects as (set a password!)
 *   pgflow_anon           role used for requests without a JWT (no access)
 *                         by default.  A deployment may make PostgREST's
 *                         anonymous role pgflow_viewer or pgflow_operator
 *                         instead (PGFLOW_ANON_ACCESS in the docker stack);
 *                         admin always needs a token (see has_level())
 *   pgflow_viewer         read only access to all monitoring views
 *   pgflow_operator       viewer + run / cancel / restart / reprioritize,
 *                         pause / resume the orchestrator
 *   pgflow_admin          operator + edit flow and async configuration,
 *                         push ad-hoc tasks, start / stop the orchestrator,
 *                         see connection strings unredacted
 *
 * The roles are created by pgflow_roles.sql, a separate security step run
 * by whoever administers roles (or by the self-contained docker stack and
 * private cluster).  This file only checks they exist: deploying it never
 * creates or changes a role.
 *
 * Nothing in the async or flow schemas is granted to the web roles.  All
 * access goes through the views (which run with owner rights) and SECURITY
 * DEFINER functions in this schema.
 */

\set ON_ERROR_STOP 1

/* The API is built on pgasync 2.x and pgflow 2.x (version stamps, argument
 * schemas, synchronous_commit, ...).  Refuse cleanly on older libraries
 * rather than failing partway through.
 */
DO
$version_check$
DECLARE
  _async TEXT;
  _flow TEXT := '1.0';  /* 1.0 installs have no flow.control */
BEGIN
  IF to_regclass('async.control') IS NULL OR to_regclass('flow.flow_configuration') IS NULL
  THEN
    RAISE EXCEPTION 'pgflow_api needs the pgasync and pgflow server libraries installed in this database first';
  END IF;

  SELECT version INTO _async FROM async.control;
  IF to_regclass('flow.control') IS NOT NULL
  THEN
    SELECT COALESCE(version, '1.0') INTO _flow FROM flow.control;
  END IF;

  IF split_part(COALESCE(_async, '1.0'), '.', 1)::INT < 2
    OR split_part(_flow, '.', 1)::INT < 2
  THEN
    RAISE EXCEPTION 'pgflow_api needs pgasync 2.x and pgflow 2.x; this database has pgasync % and pgflow %: upgrade the libraries first',
      COALESCE(_async, '1.0'), _flow;
  END IF;
END;
$version_check$;

/* The console's roles are a security setup, kept apart from deploying this
 * file: pgflow_roles.sql creates them (run by whoever administers roles, or
 * by the self-contained docker stack and private cluster).  Here they're
 * only checked, so a deploy never creates or changes a role.
 */
DO
$roles_check$
DECLARE
  _missing TEXT;
BEGIN
  SELECT string_agg(v.member || ' in ' || v.role, ', ') INTO _missing
  FROM (VALUES
    ('pgflow_viewer', 'pgflow_operator'),
    ('pgflow_operator', 'pgflow_admin'),
    ('pgflow_anon', 'pgflow_authenticator'),
    ('pgflow_viewer', 'pgflow_authenticator'),
    ('pgflow_operator', 'pgflow_authenticator'),
    ('pgflow_admin', 'pgflow_authenticator')) v(role, member)
  WHERE NOT EXISTS (
    SELECT 1
    FROM pg_auth_members m
    JOIN pg_roles gr ON gr.oid = m.roleid
    JOIN pg_roles mr ON mr.oid = m.member
    WHERE gr.rolname = v.role AND mr.rolname = v.member);

  IF _missing IS NOT NULL
  THEN
    RAISE EXCEPTION 'the pgflow console roles aren''t set up on this server (missing: %)', _missing
    USING HINT = 'This is a separate security step: have whoever administers roles run ui/sql/pgflow_roles.sql (or ui/local/pgflow-local.sh createroles) once, then load this again.';
  END IF;
END;
$roles_check$;

CREATE SCHEMA IF NOT EXISTS pgflow_api;
REVOKE ALL ON SCHEMA pgflow_api FROM PUBLIC;
GRANT USAGE ON SCHEMA pgflow_api TO pgflow_anon, pgflow_viewer;

/* Views are replaced in place (CREATE OR REPLACE), never dropped and
 * recreated as a matter of course: that takes an exclusive lock on every
 * view, so a deploy waits on every console query and the console waits on
 * the deploy.  CREATE OR REPLACE VIEW can only add columns at the end, so a
 * change that removes, renames or retypes a view's columns drops that one
 * view here, and only while the old shape is still there.  (CASCADE takes
 * views built on it along; they're recreated further down.)
 */
DO
$view_changes$
BEGIN
  /* flow arguments are no longer returned for every run: see
   * flow_run_arguments() */
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'pgflow_api' AND table_name = 'flow_runs'
      AND column_name = 'arguments')
  THEN
    DROP VIEW pgflow_api.flow_runs CASCADE;
  END IF;

  /* tasks entered per target moved to target_activity */
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'pgflow_api' AND table_name = 'targets'
      AND column_name = 'tasks_entered_24h')
  THEN
    DROP VIEW pgflow_api.targets CASCADE;
  END IF;
END;
$view_changes$;

/* functions are executable by PUBLIC by default; undo that for this schema */
ALTER DEFAULT PRIVILEGES IN SCHEMA pgflow_api
  REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;


/* ------------------------------------------------------------------------
 * helpers
 * ---------------------------------------------------------------------- */

/* PostgREST switches role with SET LOCAL ROLE, so the effective request role
 * is current_setting('role').  That setting survives entry into SECURITY
 * DEFINER functions, unlike current_user.  Fall back to session_user for
 * direct (psql) users who have not SET ROLE.
 */
CREATE OR REPLACE FUNCTION pgflow_api.request_role() RETURNS NAME AS
$$
  SELECT COALESCE(
    NULLIF(NULLIF(current_setting('role', true), ''), 'none')::NAME,
    session_user);
$$ LANGUAGE SQL STABLE;

/* A web request made without a token.  PostgREST runs those as its
 * anonymous role (db-anon-role) and fills in a role claim for them too, so
 * the claims can't tell; the request headers can: a request with a token has
 * an Authorization header (PostgREST rejects an invalid token with 401
 * before any SQL runs).  Whatever role the deployment chose as anonymous,
 * this identifies the request.  Direct database sessions (psql) are not web
 * requests and are never anonymous.
 */
CREATE OR REPLACE FUNCTION pgflow_api.is_anonymous() RETURNS BOOL AS
$$
  SELECT COALESCE(current_setting('request.method', true), '') != ''
    AND NOT COALESCE(
      NULLIF(current_setting('request.headers', true), '')::JSONB ? 'authorization',
      false);
$$ LANGUAGE SQL STABLE;

/* Every permission check goes through here (require(), is_admin(), whoami).
 * Anonymous requests can be given viewer or operator rights by choosing
 * that role as PostgREST's anonymous role, but never admin: admin needs a
 * token, even if the anonymous role is (mis)configured as pgflow_admin.
 */
CREATE OR REPLACE FUNCTION pgflow_api.has_level(_level TEXT) RETURNS BOOL AS
$$
  SELECT pg_has_role(pgflow_api.request_role(), 'pgflow_' || _level, 'MEMBER')
    AND NOT (_level = 'admin' AND pgflow_api.is_anonymous());
$$ LANGUAGE SQL STABLE;

CREATE OR REPLACE FUNCTION pgflow_api.is_admin() RETURNS BOOL AS
$$
  SELECT pgflow_api.has_level('admin');
$$ LANGUAGE SQL STABLE;

CREATE OR REPLACE FUNCTION pgflow_api.require(_level TEXT) RETURNS VOID AS
$$
BEGIN
  IF NOT pgflow_api.has_level(_level)
  THEN
    RAISE EXCEPTION 'permission denied: requires pgflow_% role', _level
      USING ERRCODE = '42501';
  END IF;
END;
$$ LANGUAGE PLPGSQL STABLE;

/* hide passwords in libpq connection strings unless caller is admin */
CREATE OR REPLACE FUNCTION pgflow_api.redact(_connection_string TEXT)
  RETURNS TEXT AS
$$
  SELECT CASE
    WHEN _connection_string IS NULL THEN NULL
    WHEN pgflow_api.is_admin() THEN _connection_string
    ELSE regexp_replace(
      regexp_replace(
        _connection_string,
        '(password\s*=\s*)(''[^'']*''|\S+)', '\1*****', 'gi'),
      '(://[^:/@]+:)[^@]+@', '\1*****@', 'g')
  END;
$$ LANGUAGE SQL STABLE;


/* ------------------------------------------------------------------------
 * task statistics rollup (schema pgflow_stats)
 *
 * The dashboard and throughput chart need finished / failed task counts per
 * minute.  Counting them from async.task_complete on every 5s refresh reads
 * the whole task history.  Instead each finished task is counted once into
 * pgflow_stats.task_minute and readers add only the small live tail.
 *
 * Bookkeeping, by task_id (async.task_task_id_seq, cache 1, so ids are
 * handed out in time order):
 *
 *   hi        every task with task_id < hi has been looked at once: finished
 *             ones are counted, unfinished ones (running, yielded, deferred,
 *             queued) went to the pending list
 *   pending   tasks below hi not finished when looked at; counted (and
 *             removed) once they finish, dropped if they disappear.  hi
 *             stops at unfinished tasks less than a minute old, so only
 *             stragglers end up here, not a burst of queued tasks
 *   live      readers count finished tasks with task_id >= hi, plus
 *             finished pending tasks, on the fly
 *
 * hi only advances over ids whose inserting transactions are known to be
 * over.  Each rollup samples (xid horizon, sequence value); a sample is safe
 * once the current snapshot's xmin has passed its xid horizon (every
 * transaction that could have taken those ids has ended).  So a transaction
 * that pushes tasks and commits minutes later is never skipped.
 *
 * The rollup runs inside the orchestrator as an async LOOP routine (PostgREST
 * reads are read only, so readers cannot maintain the cache themselves).  It
 * runs at most every 5 seconds (every second while catching up), 50000 task
 * ids per run, and never raises into the orchestrator.
 * ---------------------------------------------------------------------- */

CREATE SCHEMA IF NOT EXISTS pgflow_stats;
REVOKE ALL ON SCHEMA pgflow_stats FROM PUBLIC;

CREATE TABLE IF NOT EXISTS pgflow_stats.task_minute
(
  minute TIMESTAMPTZ PRIMARY KEY,
  finished BIGINT NOT NULL DEFAULT 0,
  failed BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS pgflow_stats.rollup_state
(
  only_row BOOL PRIMARY KEY DEFAULT true CHECK (only_row),
  hi BIGINT NOT NULL,
  last_run TIMESTAMPTZ,
  behind BOOL NOT NULL DEFAULT true
);

CREATE TABLE IF NOT EXISTS pgflow_stats.rollup_sample
(
  taken_at TIMESTAMPTZ PRIMARY KEY,
  xid_horizon XID8 NOT NULL,
  seq_value BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS pgflow_stats.pending
(
  task_id BIGINT PRIMARY KEY
);

/* Where counting starts on a new install: the most recent tasks (up to 100k
 * task ids back from the sequence), not the whole history.  The charts only
 * cover the last hour, and min(task_id) over a long, regularly purged history
 * can be very slow (it steps over the deleted low end of the index).  The
 * lookup is bounded to the top of the index, and skipped entirely once the
 * rollup has a starting point.
 */
INSERT INTO pgflow_stats.rollup_state(hi)
SELECT COALESCE(
  (SELECT min(task_id) FROM async.task WHERE task_id >= GREATEST(1, q.last_value - 100000)),
  q.last_value + CASE WHEN q.is_called THEN 1 ELSE 0 END)   /* no tasks yet */
FROM async.task_task_id_seq q
WHERE NOT EXISTS (SELECT 1 FROM pgflow_stats.rollup_state)
ON CONFLICT DO NOTHING;

/* add finished tasks (processed, failed) to the per minute counts */
CREATE OR REPLACE PROCEDURE pgflow_stats.add_counts(_rows JSONB) AS
$$
BEGIN
  INSERT INTO pgflow_stats.task_minute AS m (minute, finished, failed)
  SELECT
    date_trunc('minute', (r->>'processed')::TIMESTAMPTZ),
    count(*) FILTER (WHERE NOT (r->>'failed')::BOOL),
    count(*) FILTER (WHERE (r->>'failed')::BOOL)
  FROM jsonb_array_elements(_rows) r
  GROUP BY 1
  ON CONFLICT (minute) DO UPDATE SET
    finished = m.finished + excluded.finished,
    failed = m.failed + excluded.failed;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE pgflow_stats.rollup(_force BOOL DEFAULT false) AS
$$
DECLARE
  s pgflow_stats.rollup_state;
  _chunk BIGINT := 50000;
  _snap pg_snapshot := pg_current_snapshot();
  _safe BIGINT;
  _start BIGINT;
  _new_hi BIGINT;
  _rows JSONB;
BEGIN
  /* every 5 seconds; every second while catching up.  50000 ids a second
   * still outpaces the orchestrator.
   *
   * This runs on every orchestrator cycle, so decide with a plain read first:
   * taking the row lock assigns a transaction id and writes WAL, which made
   * every cycle a write transaction (and, with synchronous_commit on, a WAL
   * flush) even when there was nothing to do.  Re-check under the lock in
   * case another session ran in between.
   */
  SELECT * INTO s FROM pgflow_stats.rollup_state;

  IF NOT FOUND
    OR (NOT _force AND s.last_run > clock_timestamp()
      - CASE WHEN s.behind THEN '1 second' ELSE '5 seconds' END::INTERVAL)
  THEN
    RETURN;
  END IF;

  SELECT * INTO s FROM pgflow_stats.rollup_state FOR UPDATE SKIP LOCKED;

  IF NOT FOUND
    OR (NOT _force AND s.last_run > clock_timestamp()
      - CASE WHEN s.behind THEN '1 second' ELSE '5 seconds' END::INTERVAL)
  THEN
    RETURN;
  END IF;

  /* sample now; use the newest earlier sample that is safe */
  INSERT INTO pgflow_stats.rollup_sample
  SELECT clock_timestamp(), pg_snapshot_xmax(_snap), last_value
  FROM async.task_task_id_seq
  ON CONFLICT DO NOTHING;

  SELECT seq_value INTO _safe
  FROM pgflow_stats.rollup_sample
  WHERE
    xid_horizon <= pg_snapshot_xmin(_snap)
    AND taken_at < clock_timestamp() - '1 second'::INTERVAL
  ORDER BY taken_at DESC
  LIMIT 1;

  IF _safe IS NOT NULL
  THEN
    DELETE FROM pgflow_stats.rollup_sample
    WHERE taken_at < (
      SELECT max(taken_at) FROM pgflow_stats.rollup_sample WHERE seq_value = _safe);

    /* Never work through more history than the counts need: the charts
     * show the last hour and task_minute keeps a week, but only counts what
     * the rollup saw.  If it fell far behind (the orchestrator was paused or
     * stopped, or this was installed on a busy database), jump to the tasks
     * of the last day instead of reading everything in between.
     */
    _start := GREATEST(s.hi, pgflow_api.first_task_since(now() - '1 day'::INTERVAL));

    /* skip gaps left by deleted history */
    SELECT GREATEST(_start, COALESCE(min(task_id), _start)) INTO _start
    FROM async.task WHERE task_id >= _start;

    _new_hi := LEAST(_safe + 1, _start + _chunk);

    /* stop at the first unfinished task less than a minute old: young tasks
     * stay in the live tail.  Only stragglers (running, yielded or deferred
     * for over a minute) go to the pending list.  Without this a burst of
     * queued tasks would all land in pending and every rollup would join
     * them against task_running while the orchestrator churns it.
     */
    _new_hi := LEAST(_new_hi, COALESCE((
      SELECT min(task_id)
      FROM async.task_running
      WHERE
        task_id >= _start
        AND task_id < _new_hi
        AND entered > now() - '1 minute'::INTERVAL), _new_hi));

    IF _new_hi > _start
    THEN
      /* one statement, one snapshot: each task is either counted or pending */
      WITH r AS
      (
        SELECT task_id, processed, failed
        FROM async.task
        WHERE task_id >= _start AND task_id < _new_hi
      ),
      p AS
      (
        INSERT INTO pgflow_stats.pending
        SELECT task_id FROM r WHERE processed IS NULL
        ON CONFLICT DO NOTHING
      )
      SELECT jsonb_agg(jsonb_build_object('processed', processed, 'failed', failed))
      INTO _rows
      FROM r
      WHERE processed IS NOT NULL;

      IF _rows IS NOT NULL
      THEN
        CALL pgflow_stats.add_counts(_rows);
      END IF;
    END IF;

    s.behind := _new_hi >= _start + _chunk;
    s.hi := GREATEST(s.hi, _new_hi);
  END IF;

  /* pending tasks that finished since */
  WITH d AS
  (
    DELETE FROM pgflow_stats.pending p
    USING async.task t
    WHERE t.task_id = p.task_id AND t.processed IS NOT NULL
    RETURNING t.processed, t.failed
  )
  SELECT jsonb_agg(jsonb_build_object('processed', processed, 'failed', failed))
  INTO _rows
  FROM d;

  IF _rows IS NOT NULL
  THEN
    CALL pgflow_stats.add_counts(_rows);
  END IF;

  /* ... and ones removed from the history without finishing */
  DELETE FROM pgflow_stats.pending p
  WHERE NOT EXISTS (SELECT 1 FROM async.task t WHERE t.task_id = p.task_id);

  DELETE FROM pgflow_stats.task_minute WHERE minute < now() - '7 days'::INTERVAL;

  UPDATE pgflow_stats.rollup_state SET
    hi = s.hi,
    behind = s.behind,
    last_run = clock_timestamp();

EXCEPTION WHEN OTHERS THEN
  /* never take the orchestrator down over statistics */
  PERFORM async.log('WARNING', 'pgflow_stats.rollup: ' || SQLERRM);
END;
$$ LANGUAGE plpgsql;

/* finished / failed tasks per minute since _since: cached minutes plus the
 * live tail.  Dynamic SQL so the planner sees the real watermark and walks
 * the task_id index instead of guessing at a parameter.
 */
CREATE OR REPLACE FUNCTION pgflow_stats.minute_counts(_since TIMESTAMPTZ)
  RETURNS TABLE (minute TIMESTAMPTZ, finished BIGINT, failed BIGINT) AS
$$
DECLARE
  /* the live tail starts where the rollup stopped, but never more than an
   * hour before _since: a rollup that fell behind (orchestrator paused or
   * stopped) must not turn every dashboard request into a read of the whole
   * history.  Tasks entered earlier and finished since then are counted
   * once the rollup reaches them.
   */
  _hi BIGINT := GREATEST(
    COALESCE((SELECT hi FROM pgflow_stats.rollup_state), 0),
    pgflow_api.first_task_since(_since - '1 hour'::INTERVAL));
BEGIN
  RETURN QUERY EXECUTE format($q$
    SELECT x.minute, sum(x.finished)::BIGINT, sum(x.failed)::BIGINT
    FROM
    (
      SELECT m.minute, m.finished, m.failed
      FROM pgflow_stats.task_minute m
      WHERE m.minute >= $1
      UNION ALL
      SELECT
        date_trunc('minute', t.processed),
        count(*) FILTER (WHERE NOT t.failed),
        count(*) FILTER (WHERE t.failed)
      FROM async.task_complete t
      WHERE t.task_id >= %s AND t.processed >= $1
      GROUP BY 1
      UNION ALL
      SELECT
        date_trunc('minute', t.processed),
        count(*) FILTER (WHERE NOT t.failed),
        count(*) FILTER (WHERE t.failed)
      FROM pgflow_stats.pending p
      JOIN async.task_complete t USING (task_id)
      WHERE t.processed >= $1
      GROUP BY 1
    ) x
    GROUP BY x.minute$q$, _hi)
  USING _since;
END;
$$ LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
/* the live tail is an index range read; parallel workers only add dynamic
 * shared memory pressure (Docker's 64MB /dev/shm ran out under load) */
SET max_parallel_workers_per_gather = 0;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA pgflow_stats FROM PUBLIC;
REVOKE ALL ON ALL PROCEDURES IN SCHEMA pgflow_stats FROM PUBLIC;
GRANT USAGE ON SCHEMA pgflow_stats TO pgflow_viewer;
GRANT EXECUTE ON FUNCTION pgflow_stats.minute_counts(TIMESTAMPTZ) TO pgflow_viewer;

/* run the rollup in the orchestrator loop (no-op if already registered) */
SELECT async.push_routine('LOOP', 'pgflow_stats.rollup()');


/* ------------------------------------------------------------------------
 * read only views (pgflow_viewer)
 * ---------------------------------------------------------------------- */

CREATE OR REPLACE VIEW pgflow_api.whoami AS
  SELECT
    pgflow_api.request_role() AS role,
    pgflow_api.has_level('viewer') AS can_view,
    pgflow_api.has_level('operator') AS can_operate,
    pgflow_api.has_level('admin') AS can_admin,
    current_database() AS database,
    (SELECT version FROM async.control) AS async_version,
    pgflow_api.is_anonymous() AS anonymous;

/* async.v_server_info inspects pg_stat_activity, whose query text is only
 * visible to privileged roles, so evaluate it with owner rights.
 */
CREATE OR REPLACE FUNCTION pgflow_api.server_info_internal()
  RETURNS SETOF async.v_server_info AS
$$
  SELECT * FROM async.v_server_info;
$$ LANGUAGE SQL STABLE SECURITY DEFINER;

/* The library view parses an older 'timing: ' log format, so its status falls
 * through to 'starting up'.  Current builds log one of:
 *
 *   tasks/sec: N timing (us) total: N non work: N reap: N ...      (older)
 *   tasks/sec: N timing (us) in1: N in2: N ... rp: N ... rt: N     (async.timer)
 *
 * Each 'label: N' pair is a microsecond segment.  Loop time is 'total' when
 * present, otherwise the sum of the segments.  Overflowed segments are logged
 * as asterisks and counted as 10s.  The individual segments are exposed as
 * loop_timing (JSON object, microseconds) for diagnosis.
 */
CREATE OR REPLACE VIEW pgflow_api.server_info AS
  SELECT
    CASE
      WHEN s.server_pid IS NOT NULL
        AND s.server_status LIKE 'starting up%'
        AND lt.loop_us IS NOT NULL
      THEN
        CASE
          WHEN now() - lt.happened > '30 seconds'::INTERVAL THEN 'idle'
          WHEN lt.loop_us > 5000000 THEN 'running (critical)'
          WHEN lt.loop_us > 1000000 THEN 'running (overloaded)'
          WHEN lt.loop_us > 500000 THEN 'running (busy)'
          WHEN lt.loop_us > 100000 THEN 'running (moderate load)'
          ELSE 'running (healthy)'
        END
      ELSE s.server_status
    END AS status,
    CASE WHEN lt.loop_us IS NOT NULL
      THEN async.interval_pretty(make_interval(secs => lt.loop_us / 1000000.0))
    END AS loop_time_recent,
    lt.tasks_per_sec,
    lt.loop_timing,
    s.*,
    c.enabled,
    c.paused,
    c.pid AS control_pid,
    c.running_since,
    c.workers AS configured_workers,
    c.last_heavy_maintenance,
    c.last_light_maintenance,
    c.debug_log
  FROM pgflow_api.server_info_internal() s
  CROSS JOIN async.control c
  LEFT JOIN LATERAL (
    SELECT
      l.happened,
      COALESCE(
        (seg.timing->>'total')::BIGINT,
        (SELECT sum(v::BIGINT) FROM jsonb_each_text(seg.timing) e(k, v))
      ) AS loop_us,
      seg.timing AS loop_timing,
      substring(l.message FROM 'tasks/sec:\s+([0-9.]+)')::NUMERIC AS tasks_per_sec
    FROM async.server_log l
    CROSS JOIN LATERAL (
      SELECT jsonb_object_agg(
        m[1],
        CASE WHEN m[2] LIKE '*%' THEN 10000000 ELSE m[2]::BIGINT END) AS timing
      FROM regexp_matches(
        substring(l.message FROM 'timing \(us\)(.*)$'),
        /* no lazy quantifiers: in Postgres they make the whole RE non-greedy */
        '([a-z][a-z0-9]*(?: [a-z][a-z0-9]*)*):\s+([0-9]+|\*+)',
        'g') m
    ) seg
    WHERE l.message LIKE 'tasks/sec:%'
    ORDER BY l.server_log DESC
    LIMIT 1
  ) lt ON true;

CREATE OR REPLACE VIEW pgflow_api.control AS
  SELECT
    enabled,
    paused,
    workers,
    idle_sleep,
    busy_sleep,
    heavy_maintenance_sleep::TEXT AS heavy_maintenance_sleep,
    light_maintenance_sleep::TEXT AS light_maintenance_sleep,
    task_keep_duration::TEXT AS task_keep_duration,
    default_timeout::TEXT AS default_timeout,
    advisory_mutex_id,
    self_target,
    pgflow_api.redact(self_connection_string) AS self_connection_string,
    self_concurrency,
    default_concurrency_pool_workers,
    startup_routines,
    loop_routines,
    version,
    debug_log,
    running_since,
    pid,
    last_heavy_maintenance,
    last_light_maintenance,
    synchronous_commit
  FROM async.control;

/* The first task_id entered at or after _since (or the next id to be used,
 * if none).  task_id rises with time, so this searches the task_id index:
 * stepping back from the newest id in growing strides until it passes
 * _since, then bisecting.  It only reads recent ids, never the low end of a
 * long, regularly purged history, and takes a few dozen index lookups where
 * filtering on "entered" (which has no index) would read every task.
 */
CREATE OR REPLACE FUNCTION pgflow_api.first_task_since(_since TIMESTAMPTZ)
  RETURNS BIGINT AS
$$
DECLARE
  _top BIGINT;
  _hi BIGINT;     /* known: the first task at or above it is >= _since */
  _lo BIGINT;     /* known: tasks at or below it are < _since */
  _stride BIGINT := 1;
  _mid BIGINT;
  _entered TIMESTAMPTZ;

  /* the first task at or after _id, and when it was entered */
  _probe_id BIGINT;
BEGIN
  SELECT CASE WHEN is_called THEN last_value ELSE last_value - 1 END INTO _top
  FROM async.task_task_id_seq;

  _hi := _top + 1;
  LOOP
    _mid := _hi - _stride;
    IF _mid < 1
    THEN
      _lo := 0;
      EXIT;
    END IF;

    SELECT task_id, entered INTO _probe_id, _entered
    FROM async.task WHERE task_id >= _mid ORDER BY task_id LIMIT 1;

    IF _probe_id IS NULL OR _entered >= _since
    THEN
      _hi := _mid;
      _stride := _stride * 2;
    ELSE
      _lo := _probe_id;
      EXIT;
    END IF;
  END LOOP;

  WHILE _hi - _lo > 1
  LOOP
    _mid := _lo + (_hi - _lo) / 2;
    SELECT task_id, entered INTO _probe_id, _entered
    FROM async.task WHERE task_id >= _mid AND task_id < _hi ORDER BY task_id LIMIT 1;

    IF _probe_id IS NULL OR _entered >= _since
    THEN
      _hi := _mid;
    ELSE
      _lo := _probe_id;
    END IF;
  END LOOP;

  RETURN _hi;
END;
$$ LANGUAGE PLPGSQL STABLE SECURITY DEFINER;

/* The first flow_id created at or after _since (or one past the newest run,
 * if none).  flow_id rises with created, which has no index; same search as
 * first_task_since(), on the flow.flow primary key.
 */
CREATE OR REPLACE FUNCTION pgflow_api.first_flow_since(_since TIMESTAMPTZ)
  RETURNS BIGINT AS
$$
DECLARE
  _top BIGINT := (SELECT max(flow_id) FROM flow.flow);
  _hi BIGINT;
  _lo BIGINT;
  _stride BIGINT := 1;
  _mid BIGINT;
  _created TIMESTAMPTZ;
  _probe_id BIGINT;
BEGIN
  IF _top IS NULL
  THEN
    RETURN 1;
  END IF;

  _hi := _top + 1;
  LOOP
    _mid := _hi - _stride;
    IF _mid < 1
    THEN
      _lo := 0;
      EXIT;
    END IF;

    SELECT flow_id, created INTO _probe_id, _created
    FROM flow.flow WHERE flow_id >= _mid ORDER BY flow_id LIMIT 1;

    IF _probe_id IS NULL OR _created >= _since
    THEN
      _hi := _mid;
      _stride := _stride * 2;
    ELSE
      _lo := _probe_id;
      EXIT;
    END IF;
  END LOOP;

  WHILE _hi - _lo > 1
  LOOP
    _mid := _lo + (_hi - _lo) / 2;
    SELECT flow_id, created INTO _probe_id, _created
    FROM flow.flow WHERE flow_id >= _mid AND flow_id < _hi ORDER BY flow_id LIMIT 1;

    IF _probe_id IS NULL OR _created >= _since
    THEN
      _hi := _mid;
    ELSE
      _lo := _probe_id;
    END IF;
  END LOOP;

  RETURN _hi;
END;
$$ LANGUAGE PLPGSQL STABLE SECURITY DEFINER;

/* the target list without statistics: for menus and filters */
CREATE OR REPLACE VIEW pgflow_api.target_names AS
  SELECT
    t.target,
    t.target = c.self_target AS is_self_target,
    t.target IN (c.self_target, 'SELF') AS is_builtin
  FROM async.target t
  CROSS JOIN async.control c;

/* Targets, with their unfinished tasks (from task_running: cheap enough for
 * a 5 second refresh).  Tasks entered recently are in target_activity, which
 * costs more and is meant to be read less often.  Neither uses
 * async.v_target_status, which reads a day of async.task through "entered"
 * (no index): on a long history that's a scan of every task.
 */
CREATE OR REPLACE VIEW pgflow_api.targets AS
  SELECT
    t.target,
    t.max_concurrency,
    pgflow_api.redact(t.connection_string) AS connection_string,
    t.asynchronous_finish,
    t.default_timeout::TEXT AS default_timeout,
    t.concurrency_track_yielded,
    t.target = c.self_target AS is_self_target,
    /* async.main() creates self_target (internal) and SELF (tasks pushed to
     * the orchestrator's own database) on startup
     */
    t.target IN (c.self_target, 'SELF') AS is_builtin,
    t.active_workers,
    COALESCE(r.tasks_pending, 0) AS tasks_pending,
    COALESCE(r.tasks_running, 0) AS tasks_running,
    COALESCE(r.tasks_yielded, 0) AS tasks_yielded,
    (SELECT count(*) FROM flow.node n WHERE n.target = t.target) AS flow_nodes
  FROM async.v_target t
  CROSS JOIN async.control c
  LEFT JOIN
  (
    SELECT
      target,
      count(*) FILTER (WHERE consumed IS NULL) AS tasks_pending,
      count(*) FILTER (WHERE yielded IS NULL) AS tasks_running,
      count(*) FILTER (WHERE yielded IS NOT NULL) AS tasks_yielded
    FROM async.task_running
    GROUP BY target
  ) r USING (target);

/* Tasks entered per target in the last day, hour and minute: reads the last
 * day's tasks through the task_id range from first_task_since() (on a busy
 * database, hundreds of thousands of rows, so a second or more).  The
 * console reads it once a minute.
 */
CREATE OR REPLACE VIEW pgflow_api.target_activity AS
  SELECT
    target,
    count(*) AS tasks_entered_24h,
    count(*) FILTER (WHERE entered >= now() - '1 hour'::INTERVAL) AS tasks_entered_1h,
    count(*) FILTER (WHERE entered >= now() - '1 minute'::INTERVAL) AS tasks_entered_1m
  FROM async.task
  WHERE task_id >= pgflow_api.first_task_since(now() - '1 day'::INTERVAL)
  GROUP BY target;

CREATE OR REPLACE VIEW pgflow_api.concurrency_pools AS
  SELECT
    cp.concurrency_pool,
    cp.max_workers,
    COALESCE(cpt.workers, 0) AS workers,
    EXISTS (
      SELECT 1 FROM async.target t WHERE t.target = cp.concurrency_pool)
      AS is_target_pool,
    (
      SELECT count(*)
      FROM async.task_running r
      WHERE
        r.concurrency_pool = cp.concurrency_pool
        AND r.consumed IS NULL
        AND r.yielded IS NULL
    ) AS pending_tasks
  FROM async.concurrency_pool cp
  LEFT JOIN async.concurrency_pool_tracker cpt USING (concurrency_pool);

CREATE OR REPLACE VIEW pgflow_api.workers AS
  SELECT
    slot,
    target,
    task_id,
    running_since,
    now() - running_since AS running_for,
    async.interval_pretty(now() - running_since) AS running_for_pretty,
    /* show the task id flow substitutes at run time, not the placeholder */
    replace(query, '##flow.TASK_ID##', task_id::TEXT) AS query,
    priority,
    concurrency_pool
  FROM async.v_worker_info;

CREATE OR REPLACE VIEW pgflow_api.tasks AS
  SELECT
    t.task_id,
    async.task_execution_state(t)::TEXT AS state,
    t.finish_status::TEXT AS finish_status,
    t.failed,
    t.target,
    t.concurrency_pool,
    t.priority,
    t.source,
    t.entered,
    t.consumed,
    t.yielded,
    t.processed,
    t.times_up,
    t.eligible_when,
    CASE WHEN t.consumed IS NOT NULL
      THEN async.interval_pretty(COALESCE(t.processed, now()) - t.consumed)
    END AS run_time,
    t.asynchronous_finish,
    replace(t.query, '##flow.TASK_ID##', t.task_id::TEXT) AS query,
    t.processing_error,
    t.task_data,
    (t.task_data->>'flow_id')::BIGINT AS flow_id,
    t.task_data->>'node' AS node
  FROM async.task t;

/* demo flows: is the demo code loaded, how many demo.* flows exist */
CREATE OR REPLACE VIEW pgflow_api.demo AS
  SELECT
    /* pg_proc, not to_regprocedure(): callers have no USAGE on schema demo */
    EXISTS (
      SELECT 1 FROM pg_proc p
      WHERE p.pronamespace = (SELECT oid FROM pg_namespace WHERE nspname = 'demo')
        AND p.proname = 'install') AS available,
    (SELECT count(*) FROM flow.flow_configuration
     WHERE flow LIKE 'demo.%')::INT AS flows,
    (SELECT count(*) FROM flow.flow
     WHERE flow LIKE 'demo.%' AND processed IS NULL)::INT AS running;

CREATE OR REPLACE VIEW pgflow_api.server_log AS
  SELECT server_log AS id, happened, level, message
  FROM async.server_log;

/* Flow runs, read straight from flow.flow.  Runs whose counts are stored
 * (count_nodes, set when a run finishes) use them as they are; the others
 * (still running) get them from flow.v_flow_status_internal, one run at a
 * time.  Same columns and meaning as flow.v_flow_status, but a LIMIT or a
 * flow_id filter reaches flow.flow: v_flow_status is a UNION ALL, which a
 * join or LIMIT can't get into, so even "the last 10 runs" computed the
 * status of every run in the history.  No arguments: they can be large and
 * no list shows them (see flow_run_arguments()).
 */
CREATE OR REPLACE VIEW pgflow_api.flow_runs AS
  SELECT
    f.flow_id,
    f.flow,
    CASE
      WHEN f.processed IS NULL THEN 'Running'
      WHEN COALESCE(f.count_failed_nodes, (x.i->>'count_failed_nodes')::BIGINT) > 0 THEN 'Failed'
      WHEN COALESCE(f.count_finished_nodes, (x.i->>'count_finished_nodes')::BIGINT)
        >= COALESCE(f.count_nodes, (x.i->>'count_nodes')::BIGINT) THEN 'Finished'
      ELSE 'Cancelled'
    END AS status,
    f.processed IS NOT NULL AS complete,
    f.created,
    f.processed,
    async.interval_pretty(COALESCE(f.processed, now()) - f.created) AS run_time,
    COALESCE(f.count_nodes, (x.i->>'count_nodes')::BIGINT)::BIGINT AS count_nodes,
    COALESCE(f.count_finished_nodes, (x.i->>'count_finished_nodes')::BIGINT)::BIGINT AS count_finished_nodes,
    COALESCE(f.count_failed_nodes, (x.i->>'count_failed_nodes')::BIGINT)::BIGINT AS count_failed_nodes,
    CASE WHEN f.count_nodes IS NOT NULL THEN f.first_error ELSE x.i->>'first_error' END AS first_error,
    f.parent_flow_id,
    f.parent_task_id,
    f.only_these_nodes,
    f.force_priority
  FROM flow.flow f
  /* a scalar subquery, not a LATERAL join: the planner turns that into a
   * plain join and aggregates every run before filtering.  This runs once
   * per row returned, and only for runs whose counts aren't stored.
   */
  CROSS JOIN LATERAL
  (
    SELECT CASE WHEN f.count_nodes IS NULL THEN (
      SELECT to_jsonb(i) - 'arguments'
      FROM flow.v_flow_status_internal i
      WHERE i.flow_id = f.flow_id)
    END AS i
  ) x;

CREATE OR REPLACE VIEW pgflow_api.flow_run_nodes AS
  SELECT
    s.flow_id,
    s.flow,
    s.node,
    s.target,
    s.started,
    s.finished,
    s.status,
    s.steps,
    s.steps_pending,
    s.steps_running,
    s.steps_finished,
    s.steps_failed,
    s.all_steps_must_complete,
    s.run_time,
    s.changed,
    s.in_progress
  FROM flow.v_flow_node_status s;

CREATE OR REPLACE VIEW pgflow_api.flow_run_dependencies AS
  SELECT flow_id::BIGINT AS flow_id, parent, child, continue_on_failure
  FROM flow.dependency;

CREATE OR REPLACE VIEW pgflow_api.flow_run_tasks AS
  SELECT
    s.flow_id,
    s.task_id,
    s.type,
    s.flow,
    s.node,
    s.target,
    s.started,
    s.complete = 'Yes' AS complete,
    s.run_time,
    s.status,
    s.step_arguments,
    s.processing_error,
    s.query
  FROM flow.v_flow_task_status s
  WHERE s.task_id IS NOT NULL;

CREATE OR REPLACE VIEW pgflow_api.flow_configs AS
  SELECT
    c.flow,
    c.concurrency_group_routine,
    c.last_execution_time,
    c.last_execution_success,
    c.last_execution_flow_id,
    COALESCE(c.count_flows_running, 0) AS count_flows_running,
    c.last_error_message,
    (SELECT count(*) FROM flow.flow_node fn WHERE fn.flow = c.flow)
      AS count_nodes,
    (SELECT count(*) FROM flow.flow f WHERE f.flow = c.flow) AS count_runs,
    c.argument_schema
  FROM flow.v_flow_configuration c;

CREATE OR REPLACE VIEW pgflow_api.flow_config_nodes AS
  SELECT
    fn.flow,
    n.node,
    n.target,
    n.routine,
    n.node_routine,
    n.step_routine,
    n.priority,
    n.all_steps_must_complete,
    n.empty,
    n.steps_to_flow,
    n.synchronous,
    n.node_timeout::TEXT AS node_timeout,
    n.step_timeout::TEXT AS step_timeout,
    n.track_yielded,
    fn.terminate_on_failure,
    (SELECT count(*) FROM flow.step s WHERE s.node = n.node) AS static_steps
  FROM flow.flow_node fn
  JOIN flow.node n USING (node);

CREATE OR REPLACE VIEW pgflow_api.flow_config_dependencies AS
  SELECT flow, parent, child, continue_on_failure
  FROM flow.dependency_configuration;

CREATE OR REPLACE VIEW pgflow_api.dashboard AS
  SELECT
    (SELECT count(*) FROM flow.flow WHERE processed IS NULL)
      AS flows_running,
    /* created and processed have no index: read only recent runs, found
     * through flow_id (first_flow_since), instead of the whole history */
    (
      SELECT count(*) FROM flow.flow
      WHERE
        flow_id >= pgflow_api.first_flow_since(now() - '24 hours'::INTERVAL)
        AND created > now() - '24 hours'::INTERVAL
    ) AS flows_started_24h,
    /* flow_runs' status 'Failed': finished, with a failed node.  Runs
     * started in the last 7 days: one that ran longer than that and failed
     * in the last day isn't counted.
     */
    (
      SELECT count(*)
      FROM flow.flow
      WHERE
        flow_id >= pgflow_api.first_flow_since(now() - '7 days'::INTERVAL)
        AND processed > now() - '24 hours'::INTERVAL
        AND count_failed_nodes > 0
    ) AS flows_failed_24h,
    (SELECT count(*) FROM flow.flow_configuration) AS flow_configs,
    (SELECT count(*) FROM async.target) AS targets,
    h.tasks_processed_1h,
    h.tasks_failed_1h,
    (
      SELECT count(*) FROM async.task_running
      WHERE consumed IS NULL AND yielded IS NULL
    ) AS tasks_pending,
    (
      SELECT count(*) FROM async.task_running
      WHERE consumed IS NOT NULL AND yielded IS NULL
    ) AS tasks_running,
    (
      SELECT count(*) FROM async.task_running WHERE yielded IS NOT NULL
    ) AS tasks_yielded
  FROM
  (
    /* the last 60 minutes, current one included, from pgflow_stats */
    SELECT
      COALESCE(sum(finished + failed), 0)::BIGINT AS tasks_processed_1h,
      COALESCE(sum(failed), 0)::BIGINT AS tasks_failed_1h
    FROM pgflow_stats.minute_counts(date_trunc('minute', now()) - '59 minutes'::INTERVAL)
  ) h;

/* task throughput per minute for the last hour, for the dashboard chart */
CREATE OR REPLACE VIEW pgflow_api.task_throughput AS
  /* cached per minute counts plus the live tail (see pgflow_stats) */
  SELECT
    m.minute,
    COALESCE(c.finished, 0) AS finished,
    COALESCE(c.failed, 0) AS failed
  FROM generate_series(
    date_trunc('minute', now()) - '59 minutes'::INTERVAL,
    date_trunc('minute', now()),
    '1 minute'::INTERVAL) m(minute)
  LEFT JOIN pgflow_stats.minute_counts(
    date_trunc('minute', now()) - '59 minutes'::INTERVAL) c USING (minute)
  ORDER BY m.minute;


/* ------------------------------------------------------------------------
 * read only functions (pgflow_viewer)
 * ---------------------------------------------------------------------- */

/* graphviz source for a flow run as produced by the flow library */
CREATE OR REPLACE FUNCTION pgflow_api.flow_graphviz(_flow_id BIGINT)
  RETURNS TEXT AS
$$
  SELECT flow.graphviz(_flow_id);
$$ LANGUAGE SQL STABLE SECURITY DEFINER;

/* one run's arguments (not part of flow_runs: they can be large, and the
 * run lists don't show them)
 */
CREATE OR REPLACE FUNCTION pgflow_api.flow_run_arguments(_flow_id BIGINT)
  RETURNS JSONB AS
$$
  SELECT arguments FROM flow.flow WHERE flow_id = _flow_id;
$$ LANGUAGE SQL STABLE SECURITY DEFINER;

/* flow configuration in the exact shape accepted by configure_flow() */
CREATE OR REPLACE FUNCTION pgflow_api.flow_config(_flow TEXT)
  RETURNS JSONB AS
$$
  SELECT jsonb_strip_nulls(jsonb_build_object(
    'concurrency_group_routine', c.concurrency_group_routine,
    'nodes', COALESCE((
      SELECT jsonb_agg(
        jsonb_strip_nulls(
          to_jsonb(n) - 'node' ||
          jsonb_build_object('node', n.node) ||
          jsonb_build_object(
            'dependencies', (
              SELECT jsonb_agg(
                jsonb_build_object('parent', d.parent) ||
                CASE WHEN d.continue_on_failure
                  THEN '{"continue_on_failure": true}'::JSONB
                  ELSE '{}'::JSONB
                END
                ORDER BY d.parent)
              FROM flow.dependency_configuration d
              WHERE d.flow = c.flow AND d.child = n.node),
            'steps', (
              SELECT jsonb_agg(s.arguments ORDER BY s.arguments)
              FROM flow.step s
              WHERE s.node = n.node)
          )
        )
        ORDER BY n.node)
      FROM flow.flow_node fn
      JOIN flow.node n USING (node)
      WHERE fn.flow = c.flow), '[]'::JSONB)
  ))
  FROM flow.flow_configuration c
  WHERE c.flow = _flow;
$$ LANGUAGE SQL STABLE SECURITY DEFINER;

/* source code behind a flow:
 *   configuration   routines whose body calls configure_flow('<flow>', ...)
 *   node routine    what a node's task CALLs
 *   step routine    what the node's steps CALL
 *   concurrency group
 * Only routines tied to the flow are exposed.  Routines that are referenced
 * but do not exist come back with a NULL source.
 */
/* The routines a flow's nodes and steps call: name, kind, node, and the
 * node's target.
 */
CREATE OR REPLACE FUNCTION pgflow_api.flow_routine_refs(_flow TEXT)
  RETURNS TABLE (routine TEXT, kind TEXT, node TEXT, target TEXT) AS
$$
  SELECT DISTINCT q.routine, q.kind, q.node, n.target
  FROM flow.flow_node fn
  JOIN flow.node n USING (node)
  CROSS JOIN LATERAL (VALUES
    (CASE WHEN NOT n.empty THEN COALESCE(n.node_routine, n.routine, n.node) END,
      'node routine', n.node),
    (CASE
      WHEN n.step_routine IS NOT NULL
        OR (n.node_routine IS NOT NULL AND n.routine IS NOT NULL)
        OR EXISTS (SELECT 1 FROM flow.step s WHERE s.node = n.node)
      THEN COALESCE(n.step_routine, n.routine, n.node)
    END, 'step routine', n.node)
  ) q(routine, kind, node)
  /* an empty routine is pgflow's "no work here": configure_callback() turns
   * it into an empty query (the node, or its steps, run nothing themselves) */
  WHERE fn.flow = _flow AND q.routine IS NOT NULL AND q.routine <> ''
  UNION ALL
  SELECT c.concurrency_group_routine, 'concurrency group', NULL, NULL
  FROM flow.flow_configuration c
  WHERE c.flow = _flow AND c.concurrency_group_routine IS NOT NULL;
$$ LANGUAGE SQL STABLE SECURITY DEFINER;

/* A routine by name, as it would resolve when called here: schema.name, or
 * a name on the search path.  Also accepts a full signature.
 */
CREATE OR REPLACE FUNCTION pgflow_api.find_routine(_routine TEXT)
  RETURNS REGPROCEDURE AS
$$
  /* each case on its own, so the pg_proc name index is used (a CASE in the
   * WHERE clause scanned every function) */
  SELECT COALESCE(
    CASE WHEN strpos(_routine, '(') > 0 THEN to_regprocedure(_routine) END,
    (
      SELECT p.oid::REGPROCEDURE
      FROM pg_proc p
      WHERE
        strpos(_routine, '(') = 0 AND strpos(_routine, '.') > 0
        AND p.proname = split_part(_routine, '.', 2)
        AND p.pronamespace = to_regnamespace(split_part(_routine, '.', 1))
        AND p.prokind IN ('f', 'p')
      LIMIT 1
    ),
    (
      SELECT p.oid::REGPROCEDURE
      FROM pg_proc p
      WHERE
        strpos(_routine, '(') = 0 AND strpos(_routine, '.') = 0
        AND p.proname = _routine
        AND p.prokind IN ('f', 'p')
        AND pg_function_is_visible(p.oid)
      LIMIT 1
    ));
$$ LANGUAGE SQL STABLE;

/* The routines of a flow, for the console's Code panel: the routines that
 * configure it, its node and step routines, and its concurrency group
 * routine.  No source: routine_source() fetches one when it's wanted, since
 * finding it may mean connecting to the targets.  "routine" is the
 * signature when the routine is in this database, else the name; "targets"
 * are where its nodes run.
 */
CREATE OR REPLACE FUNCTION pgflow_api.flow_code(_flow TEXT)
  RETURNS JSONB AS
$$
  WITH named AS
  (
    SELECT
      r.routine,
      array_agg(DISTINCT r.kind) AS kinds,
      array_agg(DISTINCT r.node) FILTER (WHERE r.node IS NOT NULL) AS nodes,
      array_agg(DISTINCT r.target) FILTER (WHERE r.target IS NOT NULL) AS targets
    FROM pgflow_api.flow_routine_refs(_flow) r
    GROUP BY r.routine
  ),
  listed AS
  (
    /* configuration routines, found by their configure_flow() call */
    SELECT
      0 AS sort,
      'configuration' AS role,
      p.oid::regprocedure::TEXT AS routine,
      p.oid::regprocedure::TEXT AS name,
      NULL::TEXT[] AS nodes,
      NULL::TEXT[] AS targets,
      true AS here
    FROM pg_proc p
    WHERE
      p.prokind IN ('f', 'p')
      AND p.pronamespace NOT IN (
        'pg_catalog'::regnamespace, 'information_schema'::regnamespace)
      AND strpos(p.prosrc, 'configure_flow(' || quote_literal(_flow)) > 0
    UNION ALL
    SELECT
      CASE WHEN 'node routine' = ANY(n.kinds) THEN 1 ELSE 2 END,
      array_to_string(n.kinds, ', '),
      COALESCE(f.oid::TEXT, n.routine),
      n.routine,
      n.nodes,
      n.targets,
      f.oid IS NOT NULL
    FROM named n
    CROSS JOIN LATERAL (SELECT pgflow_api.find_routine(n.routine) AS oid) f
  )
  SELECT COALESCE(jsonb_agg(jsonb_build_object(
      'role', l.role,
      'routine', l.routine,
      'name', l.name,
      'nodes', to_jsonb(l.nodes),
      'targets', to_jsonb(l.targets),
      'found_on', CASE WHEN l.here THEN 'orchestrator' END)
    ORDER BY l.sort, l.routine), '[]'::JSONB)
  FROM listed l;
$$ LANGUAGE SQL STABLE SECURITY DEFINER;

/* One routine's source, for the Code panel when it's selected.  Looks in
 * this database first, then on the targets of the flow's nodes that call it
 * (worked out here, from the flow's configuration), through the connection
 * string the orchestrator uses for each.  A target that can't be searched
 * is reported in lookup_errors, not raised.  Returns {routine, source,
 * found_on, targets, lookup_errors}.
 */
CREATE OR REPLACE FUNCTION pgflow_api.routine_source(_flow TEXT, _routine TEXT)
  RETURNS JSONB AS
$$
DECLARE
  _here REGPROCEDURE := pgflow_api.find_routine(_routine);
  _targets TEXT[];
  _errors JSONB := '{}';
  _t RECORD;
  _cs TEXT;
  _signature TEXT;
  _source TEXT;
BEGIN
  IF _here IS NOT NULL
  THEN
    RETURN jsonb_build_object(
      'routine', _here::TEXT,
      'source', pg_get_functiondef(_here),
      'found_on', 'orchestrator');
  END IF;

  SELECT array_agg(DISTINCT r.target) INTO _targets
  FROM pgflow_api.flow_routine_refs(_flow) r
  WHERE r.routine = _routine AND r.target IS NOT NULL;

  FOR _t IN
    SELECT tg.target, tg.connection_string
    FROM async.target tg
    WHERE tg.target = ANY(COALESCE(_targets, '{}'))
    ORDER BY tg.target
  LOOP
    IF COALESCE(_t.connection_string, '') = ''
    THEN
      _errors := _errors || jsonb_build_object(_t.target, 'no connection string: not a database target');
      CONTINUE;
    END IF;

    _cs := _t.connection_string ||
      CASE WHEN _t.connection_string ~ 'connect_timeout' THEN '' ELSE ' connect_timeout=5' END;

    BEGIN
      SELECT x.signature, x.source INTO _signature, _source
      FROM dblink(_cs, format($q$
        SELECT p.oid::regprocedure::TEXT, pg_get_functiondef(p.oid)
        FROM pg_proc p
        JOIN pg_namespace ns ON ns.oid = p.pronamespace
        WHERE
          p.prokind IN ('f', 'p')
          AND CASE
            WHEN strpos(%1$L, '.') > 0
              THEN ns.nspname = split_part(%1$L, '.', 1)
                AND p.proname = split_part(%1$L, '.', 2)
            ELSE p.proname = %1$L AND pg_function_is_visible(p.oid)
          END
        LIMIT 1$q$, _routine)) AS x(signature TEXT, source TEXT);
    EXCEPTION WHEN OTHERS THEN
      _errors := _errors || jsonb_build_object(_t.target, split_part(SQLERRM, E'\n', 1));
      CONTINUE;
    END;

    IF _source IS NOT NULL
    THEN
      RETURN jsonb_build_object(
        'routine', _signature,
        'source', _source,
        'found_on', _t.target);
    END IF;
  END LOOP;

  RETURN jsonb_build_object(
    'routine', _routine,
    'source', NULL,
    'targets', to_jsonb(COALESCE(_targets, '{}')),
    'lookup_errors', _errors);
END;
$$ LANGUAGE PLPGSQL STABLE SECURITY DEFINER;

/* new log lines since _after_id (NULL: the last 100 lines) */
CREATE OR REPLACE FUNCTION pgflow_api.tail_log(
  _after_id BIGINT DEFAULT NULL,
  _grep TEXT DEFAULT NULL,
  _limit INT DEFAULT 500)
RETURNS TABLE (id BIGINT, happened TIMESTAMPTZ, level TEXT, message TEXT) AS
$$
  SELECT server_log, happened, level, message
  FROM async.tail_once(_after_id, NULLIF(_grep, ''), LEAST(_limit, 5000));
$$ LANGUAGE SQL STABLE SECURITY DEFINER;


/* ------------------------------------------------------------------------
 * operator functions
 * ---------------------------------------------------------------------- */

CREATE OR REPLACE FUNCTION pgflow_api.run_flow(
  _flow TEXT,
  _arguments JSONB DEFAULT '{}',
  _only_these_nodes TEXT[] DEFAULT NULL,
  _priority INT DEFAULT NULL) RETURNS BIGINT AS
$$
BEGIN
  PERFORM pgflow_api.require('operator');

  IF _priority IS NOT NULL AND _priority NOT BETWEEN -99 AND 99
  THEN
    RAISE EXCEPTION 'priority must be between -99 and 99';
  END IF;

  RETURN flow.create_flow(
    _flow,
    COALESCE(_arguments, '{}'),
    NULLIF(_only_these_nodes, '{}'),
    _force_priority := _priority);
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

CREATE OR REPLACE FUNCTION pgflow_api.cancel_flow(_flow_id BIGINT)
  RETURNS VOID AS
$$
BEGIN
  PERFORM pgflow_api.require('operator');

  IF NOT EXISTS (
    SELECT 1 FROM flow.flow WHERE flow_id = _flow_id AND processed IS NULL)
  THEN
    RAISE EXCEPTION 'flow % does not exist or is already complete', _flow_id;
  END IF;

  PERFORM flow.cancel(_flow_id);
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

/* Restart a finished flow at _node: that node's task is re-run and every
 * node downstream of it is reset.  The node must have been started in this
 * flow run (status Finished or Failed).
 */
CREATE OR REPLACE FUNCTION pgflow_api.restart_flow(
  _flow_id BIGINT,
  _node TEXT) RETURNS VOID AS
$$
BEGIN
  PERFORM pgflow_api.require('operator');

  IF NOT EXISTS (
    SELECT 1 FROM flow.flow WHERE flow_id = _flow_id AND processed IS NOT NULL)
  THEN
    RAISE EXCEPTION 'flow % does not exist or is still running', _flow_id;
  END IF;

  IF NOT EXISTS (
    SELECT 1 FROM flow.v_flow_task t
    WHERE t.flow_id = _flow_id AND t.node = _node AND t.is_node)
  THEN
    RAISE EXCEPTION 'node % was never started in flow %; restart from an '
      'upstream node or re-run the flow', _node, _flow_id;
  END IF;

  PERFORM flow.restart_flow(_flow_id, _node);
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

/* start a new run of the same flow with the same arguments / options */
CREATE OR REPLACE FUNCTION pgflow_api.rerun_flow(_flow_id BIGINT)
  RETURNS BIGINT AS
$$
DECLARE
  f flow.flow;
BEGIN
  PERFORM pgflow_api.require('operator');

  SELECT * INTO f FROM flow.flow WHERE flow_id = _flow_id;

  IF NOT FOUND
  THEN
    RAISE EXCEPTION 'flow % does not exist', _flow_id;
  END IF;

  RETURN flow.create_flow(
    f.flow,
    f.arguments,
    f.only_these_nodes,
    _force_priority := f.force_priority);
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

CREATE OR REPLACE FUNCTION pgflow_api.set_flow_priority(
  _flow_id BIGINT,
  _priority INT) RETURNS VOID AS
$$
BEGIN
  PERFORM pgflow_api.require('operator');
  PERFORM flow.set_priority(_flow_id, _priority::flow.flow_priority_t);
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

CREATE OR REPLACE FUNCTION pgflow_api.set_step_priority(
  _flow_id BIGINT,
  _task_id BIGINT,
  _priority INT) RETURNS VOID AS
$$
BEGIN
  PERFORM pgflow_api.require('operator');
  PERFORM flow.set_step_priority(
    _flow_id, _task_id, _priority::flow.flow_priority_t);
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

CREATE OR REPLACE FUNCTION pgflow_api.cancel_tasks(
  _task_ids BIGINT[],
  _message TEXT DEFAULT 'manual cancel (ui)') RETURNS VOID AS
$$
BEGIN
  PERFORM pgflow_api.require('operator');
  PERFORM async.cancel(_task_ids, COALESCE(NULLIF(_message, ''), 'manual cancel (ui)'));
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

CREATE OR REPLACE FUNCTION pgflow_api.restart_task(_task_id BIGINT)
  RETURNS VOID AS
$$
BEGIN
  PERFORM pgflow_api.require('operator');

  IF NOT EXISTS (
    SELECT 1 FROM async.task_complete WHERE task_id = _task_id)
  THEN
    RAISE EXCEPTION 'task % does not exist or is not finished', _task_id;
  END IF;

  PERFORM async.restart_task(_task_id);
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

/* Manually resolve unfinished tasks, typically tasks on asynchronous-finish
 * targets that are YIELDED waiting for an external callback that will never
 * come.  Flow tasks resolve their node / flow exactly as if the callback had
 * called flow.finish().
 */
CREATE OR REPLACE FUNCTION pgflow_api.finish_tasks(
  _task_ids BIGINT[],
  _failed BOOL DEFAULT false,
  _message TEXT DEFAULT NULL) RETURNS INT AS
$$
DECLARE
  _ids BIGINT[];
BEGIN
  PERFORM pgflow_api.require('operator');

  SELECT array_agg(task_id) INTO _ids
  FROM async.task_running
  WHERE task_id = ANY(_task_ids) AND processed IS NULL;

  IF _ids IS NULL
  THEN
    RAISE EXCEPTION 'none of the tasks are unfinished';
  END IF;

  PERFORM async.finish(
    _ids,
    CASE WHEN _failed THEN 'FAILED' ELSE 'FINISHED' END::async.finish_status_t,
    COALESCE(
      NULLIF(_message, ''),
      CASE WHEN _failed THEN 'manually failed (ui)' END));

  PERFORM async.log(format('tasks %s manually %s via pgflow_api by %s',
    _ids,
    CASE WHEN _failed THEN 'failed' ELSE 'finished' END,
    pgflow_api.request_role()));

  RETURN array_length(_ids, 1);
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

CREATE OR REPLACE FUNCTION pgflow_api.pause_orchestrator() RETURNS VOID AS
$$
BEGIN
  PERFORM pgflow_api.require('operator');
  UPDATE async.control SET paused = true;
  PERFORM async.log('Orchestrator pause requested via pgflow_api by '
    || pgflow_api.request_role());
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

CREATE OR REPLACE FUNCTION pgflow_api.resume_orchestrator() RETURNS VOID AS
$$
BEGIN
  PERFORM pgflow_api.require('operator');
  UPDATE async.control SET paused = false;
  PERFORM async.log('Orchestrator resume requested via pgflow_api by '
    || pgflow_api.request_role());
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;


/* ------------------------------------------------------------------------
 * admin functions
 * ---------------------------------------------------------------------- */

/* Ask the running orchestrator to exit at the end of its current cycle. */
CREATE OR REPLACE FUNCTION pgflow_api.stop_orchestrator() RETURNS VOID AS
$$
BEGIN
  PERFORM pgflow_api.require('admin');
  UPDATE async.control SET enabled = false;
  PERFORM async.log('Orchestrator stop requested via pgflow_api by '
    || pgflow_api.request_role());
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

/*
 * Launch async.main() in a detached background session using dblink.
 *
 * The session is opened with client_min_messages=error so that the
 * orchestrator never writes to its (soon to be idle) client connection; it
 * therefore keeps running even after the PostgREST connection that started
 * it is recycled.  For production a pg_cron job running 'CALL async.main()'
 * every minute is the recommended watchdog; this function is a convenience.
 *
 * Requires self_connection_string (or the default
 * 'host=localhost user=<owner> dbname=<db>') to be in key=value format.
 */
CREATE OR REPLACE FUNCTION pgflow_api.start_orchestrator(
  _force BOOL DEFAULT false) RETURNS TEXT AS
$$
DECLARE
  _connstr TEXT;
  _name TEXT := 'pgflow_api_orchestrator_' || txid_current();
BEGIN
  PERFORM pgflow_api.require('admin');

  IF NOT _force AND EXISTS (
    SELECT 1 FROM async.v_server_info WHERE server_pid IS NOT NULL)
  THEN
    RETURN 'orchestrator is already running';
  END IF;

  SELECT COALESCE(
    self_connection_string,
    format('host=localhost user=%s dbname=%s', current_user, current_database()))
  INTO _connstr
  FROM async.control;

  IF _connstr ~* '^postgres(ql)?://'
  THEN
    RAISE EXCEPTION 'self_connection_string must be in key=value form to '
      'launch the orchestrator from the UI';
  END IF;

  UPDATE async.control SET enabled = true, paused = false;

  PERFORM dblink_connect(
    _name,
    _connstr
      || ' application_name=pgflow_orchestrator'
      || ' options=''-c client_min_messages=error''');

  PERFORM dblink_send_query(
    _name,
    CASE WHEN _force THEN 'CALL async.main(true)' ELSE 'CALL async.main()' END);

  RETURN 'orchestrator launch requested';
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

/* full async configuration in the shape accepted by async.configure() */
CREATE OR REPLACE FUNCTION pgflow_api.async_config() RETURNS JSONB AS
$$
BEGIN
  PERFORM pgflow_api.require('admin');

  RETURN jsonb_build_object(
    'control', (
      SELECT jsonb_build_object(
        'workers', workers,
        'idle_sleep', idle_sleep,
        'heavy_maintenance_sleep', heavy_maintenance_sleep,
        'light_maintenance_sleep', light_maintenance_sleep,
        'task_keep_duration', task_keep_duration,
        'default_timeout', default_timeout,
        'self_target', self_target,
        'self_connection_string', self_connection_string,
        'self_concurrency', self_concurrency,
        'default_concurrency_pool_workers', default_concurrency_pool_workers,
        'synchronous_commit', synchronous_commit)
      FROM async.control),
    'targets', COALESCE((
      SELECT jsonb_agg(
        jsonb_strip_nulls(to_jsonb(t)) ORDER BY t.target)
      FROM async.target t
      WHERE t.target != (SELECT self_target FROM async.control)), '[]'),
    'concurrency_pools', COALESCE((
      SELECT jsonb_agg(to_jsonb(p) ORDER BY p.concurrency_pool)
      FROM async.concurrency_pool p
      WHERE p.concurrency_pool NOT IN (SELECT target FROM async.target)), '[]')
  );
END;
$$ LANGUAGE PLPGSQL STABLE SECURITY DEFINER;

/*
 * Apply a full async configuration.  NOTE: async.configure() removes any
 * target and concurrency pool not present in the document, so callers must
 * send the complete configuration (as returned by async_config()).
 */
CREATE OR REPLACE FUNCTION pgflow_api.configure_async(_configuration JSONB)
  RETURNS VOID AS
$$
DECLARE
  _missing TEXT;
BEGIN
  PERFORM pgflow_api.require('admin');

  IF jsonb_typeof(_configuration->'targets') IS DISTINCT FROM 'array'
  THEN
    RAISE EXCEPTION 'configuration must contain a "targets" array';
  END IF;

  /* refuse to drop targets that flow nodes depend on (would cascade delete
   * the nodes!)
   */
  SELECT string_agg(DISTINCT n.target, ', ') INTO _missing
  FROM flow.node n
  WHERE
    n.target IS NOT NULL
    AND n.target != COALESCE(
      _configuration->'control'->>'self_target',
      (SELECT self_target FROM async.control))
    AND n.target NOT IN (
      SELECT t->>'target'
      FROM jsonb_array_elements(_configuration->'targets') t);

  IF _missing IS NOT NULL
  THEN
    RAISE EXCEPTION 'targets in use by flow nodes cannot be removed: %',
      _missing;
  END IF;

  /* async.main() maintains the built-in SELF target; keep it if the document
   * omits it, since deleting a target also deletes its task history.
   */
  IF EXISTS (SELECT 1 FROM async.target WHERE target = 'SELF')
    AND NOT EXISTS (
      SELECT 1 FROM jsonb_array_elements(_configuration->'targets') t
      WHERE t->>'target' = 'SELF')
  THEN
    _configuration := jsonb_set(
      _configuration,
      '{targets}',
      (_configuration->'targets') || (
        SELECT jsonb_strip_nulls(to_jsonb(t))
        FROM async.target t
        WHERE t.target = 'SELF'));
  END IF;

  PERFORM async.configure(_configuration);
  PERFORM async.log('async configuration updated via pgflow_api by '
    || pgflow_api.request_role());
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

/* create or replace a flow configuration (configure_flow) */
CREATE OR REPLACE FUNCTION pgflow_api.configure_flow(
  _flow TEXT,
  _configuration JSONB,
  _append BOOL DEFAULT false) RETURNS JSONB AS
$$
DECLARE
  _bad TEXT;
BEGIN
  PERFORM pgflow_api.require('admin');

  IF _flow IS NULL OR _flow !~ '^[a-z][a-z_0-9]*(\.[a-z][a-z_0-9]*)?$'
  THEN
    RAISE EXCEPTION 'flow name must be lowercase [a-z][a-z_0-9]*, optionally prefixed (demo.my_flow)';
  END IF;

  IF jsonb_typeof(_configuration->'nodes') IS DISTINCT FROM 'array'
    OR jsonb_array_length(_configuration->'nodes') = 0
  THEN
    RAISE EXCEPTION 'configuration must contain a non-empty "nodes" array';
  END IF;

  SELECT string_agg(DISTINCT n->>'target', ', ') INTO _bad
  FROM jsonb_array_elements(_configuration->'nodes') n
  WHERE
    n->>'target' IS NOT NULL
    AND n->>'target' NOT IN (SELECT target FROM async.target);

  IF _bad IS NOT NULL
  THEN
    RAISE EXCEPTION 'unknown target(s): %', _bad;
  END IF;

  SELECT string_agg(DISTINCT d->>'parent', ', ') INTO _bad
  FROM jsonb_array_elements(_configuration->'nodes') n
  CROSS JOIN jsonb_array_elements(COALESCE(n->'dependencies', '[]')) d
  WHERE d->>'parent' NOT IN (
    SELECT n2->>'node'
    FROM jsonb_array_elements(_configuration->'nodes') n2);

  IF _bad IS NOT NULL AND NOT _append
  THEN
    RAISE EXCEPTION 'dependency parent(s) not defined as nodes: %', _bad;
  END IF;

  PERFORM flow.configure_flow(_flow, _configuration, _append);

  /* cycle check: every node must be reachable from a root node, and
   * walk_flow() stops descending at depth 100.  Raising here rolls back
   * the configuration change.
   */
  IF EXISTS (SELECT 1 FROM flow.walk_flow(_flow) WHERE depth > 100)
    OR EXISTS (
      SELECT 1 FROM flow.flow_node fn
      WHERE
        fn.flow = _flow
        AND fn.node NOT IN (SELECT w.child FROM flow.walk_flow(_flow) w))
  THEN
    RAISE EXCEPTION 'flow % contains a dependency cycle', _flow;
  END IF;

  PERFORM async.log(format('flow %s configured via pgflow_api by %s',
    _flow, pgflow_api.request_role()));

  RETURN pgflow_api.flow_config(_flow);
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

/* demo flows (sql/demo_flows.sql): create or remove the demo.* flows.
 * Loading demo_flows.sql only defines the code; these run demo.install()
 * and demo.uninstall().
 */
CREATE OR REPLACE FUNCTION pgflow_api.install_demo() RETURNS INT AS
$$
DECLARE
  _flows INT;
BEGIN
  PERFORM pgflow_api.require('admin');

  IF to_regprocedure('demo.install()') IS NULL
  THEN
    RAISE EXCEPTION 'demo code is not loaded in this database (psql -f sql/demo_flows.sql)';
  END IF;

  CALL demo.install();

  SELECT count(*) INTO _flows
  FROM flow.flow_configuration
  WHERE flow LIKE 'demo.%';

  PERFORM async.log(format('%s demo flows installed via pgflow_api by %s',
    _flows, pgflow_api.request_role()));

  RETURN _flows;
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

CREATE OR REPLACE FUNCTION pgflow_api.drop_demo() RETURNS INT AS
$$
DECLARE
  _flows INT;
BEGIN
  PERFORM pgflow_api.require('admin');

  IF to_regprocedure('demo.uninstall()') IS NULL
  THEN
    RAISE EXCEPTION 'demo code is not loaded in this database';
  END IF;

  SELECT count(*) INTO _flows
  FROM flow.flow_configuration
  WHERE flow LIKE 'demo.%';

  CALL demo.uninstall();

  PERFORM async.log(format('%s demo flows dropped via pgflow_api by %s',
    _flows, pgflow_api.request_role()));

  RETURN _flows;
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

/* push an ad-hoc query as an async task */
CREATE OR REPLACE FUNCTION pgflow_api.push_task(
  _query TEXT,
  _target TEXT,
  _priority INT DEFAULT 0,
  _concurrency_pool TEXT DEFAULT NULL,
  _task_data JSONB DEFAULT NULL,
  _timeout INTERVAL DEFAULT NULL) RETURNS BIGINT AS
$$
BEGIN
  PERFORM pgflow_api.require('admin');

  IF _priority < 0
  THEN
    RAISE EXCEPTION 'negative priorities are reserved for the orchestrator';
  END IF;

  RETURN async.push_task(
    async.task(
      _query,
      _target,
      _task_data,
      COALESCE(_priority, 0),
      NULLIF(_concurrency_pool, ''),
      _timeout),
    'EXECUTE',
    'pgflow_api (' || pgflow_api.request_role() || ')');
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

/* check that a target is reachable */
CREATE OR REPLACE FUNCTION pgflow_api.test_target(_target TEXT)
  RETURNS TEXT AS
$$
DECLARE
  _connstr TEXT;
BEGIN
  PERFORM pgflow_api.require('admin');

  SELECT connection_string INTO _connstr
  FROM async.target WHERE target = _target;

  IF NOT FOUND
  THEN
    RAISE EXCEPTION 'unknown target %', _target;
  END IF;

  PERFORM * FROM dblink(_connstr, 'SELECT 0') AS r(v INT);
  RETURN 'ok';
EXCEPTION WHEN OTHERS THEN
  IF SQLSTATE = '42501' THEN RAISE; END IF;
  RETURN 'error: ' || SQLERRM;
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

CREATE OR REPLACE FUNCTION pgflow_api.set_debug_log(_enabled BOOL)
  RETURNS VOID AS
$$
BEGIN
  PERFORM pgflow_api.require('admin');
  UPDATE async.control SET debug_log = _enabled;
END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;


/* ------------------------------------------------------------------------
 * search_path hardening and grants
 * ---------------------------------------------------------------------- */

DO
$grants$
DECLARE
  _dblink_schema TEXT;
  f RECORD;
BEGIN
  SELECT n.nspname INTO _dblink_schema
  FROM pg_extension e
  JOIN pg_namespace n ON n.oid = e.extnamespace
  WHERE e.extname = 'dblink';

  IF _dblink_schema IS NULL
  THEN
    RAISE EXCEPTION 'dblink extension is not installed';
  END IF;

  /* the libraries call dblink functions unqualified */
  FOR f IN
    SELECT p.oid::regprocedure AS sig, p.prosecdef
    FROM pg_proc p
    WHERE p.pronamespace = 'pgflow_api'::regnamespace
  LOOP
    EXECUTE format(
      'ALTER FUNCTION %s SET search_path = %I, pg_temp',
      f.sig, _dblink_schema);
    EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', f.sig);
  END LOOP;
END;
$grants$;

GRANT SELECT ON ALL TABLES IN SCHEMA pgflow_api TO pgflow_viewer;

/* The library's own views (which ours build on) call helper functions such as
 * async.interval_pretty() and flow.is_node().  Postgres checks function
 * privileges against the *caller* even inside a view, so viewers need USAGE
 * on the library schemas.  This grants no table access: tables are only
 * reachable through the pgflow_api views.  (Library functions are EXECUTE to
 * PUBLIC by default; web users can never call them directly because
 * PostgREST only exposes the pgflow_api schema.)
 */
GRANT USAGE ON SCHEMA async, flow TO pgflow_viewer;
GRANT SELECT ON pgflow_api.whoami TO pgflow_anon;

/* helpers used inside views run as the caller */
GRANT EXECUTE ON FUNCTION
  pgflow_api.request_role(),
  pgflow_api.is_anonymous(),
  pgflow_api.has_level(TEXT),
  pgflow_api.is_admin(),
  pgflow_api.require(TEXT),
  pgflow_api.redact(TEXT)
TO pgflow_anon, pgflow_viewer;

GRANT EXECUTE ON FUNCTION
  pgflow_api.first_task_since(TIMESTAMPTZ),
  pgflow_api.first_flow_since(TIMESTAMPTZ),
  pgflow_api.flow_run_arguments(BIGINT),
  pgflow_api.server_info_internal(),
  pgflow_api.flow_graphviz(BIGINT),
  pgflow_api.flow_config(TEXT),
  pgflow_api.flow_code(TEXT),
  pgflow_api.routine_source(TEXT, TEXT),
  pgflow_api.tail_log(BIGINT, TEXT, INT)
TO pgflow_viewer;

GRANT EXECUTE ON FUNCTION
  pgflow_api.run_flow(TEXT, JSONB, TEXT[], INT),
  pgflow_api.cancel_flow(BIGINT),
  pgflow_api.restart_flow(BIGINT, TEXT),
  pgflow_api.rerun_flow(BIGINT),
  pgflow_api.set_flow_priority(BIGINT, INT),
  pgflow_api.set_step_priority(BIGINT, BIGINT, INT),
  pgflow_api.cancel_tasks(BIGINT[], TEXT),
  pgflow_api.restart_task(BIGINT),
  pgflow_api.finish_tasks(BIGINT[], BOOL, TEXT),
  pgflow_api.pause_orchestrator(),
  pgflow_api.resume_orchestrator()
TO pgflow_operator;

GRANT EXECUTE ON FUNCTION
  pgflow_api.stop_orchestrator(),
  pgflow_api.start_orchestrator(BOOL),
  pgflow_api.async_config(),
  pgflow_api.configure_async(JSONB),
  pgflow_api.configure_flow(TEXT, JSONB, BOOL),
  pgflow_api.push_task(TEXT, TEXT, INT, TEXT, JSONB, INTERVAL),
  pgflow_api.test_target(TEXT),
  pgflow_api.set_debug_log(BOOL),
  pgflow_api.install_demo(),
  pgflow_api.drop_demo()
TO pgflow_admin;

/* let PostgREST pick up the changes */
NOTIFY pgrst, 'reload schema';
