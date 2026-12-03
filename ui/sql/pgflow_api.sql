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

/* The API is built on pgasync 4.x and pgflow 2.x (version stamps, argument
 * schemas, synchronous_commit, pgasync's task counts, ...).  Refuse cleanly
 * on older libraries rather than failing partway through.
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

  IF split_part(COALESCE(_async, '1.0'), '.', 1)::INT < 4
    OR split_part(_flow, '.', 1)::INT < 2
  THEN
    RAISE EXCEPTION 'pgflow_api needs pgasync 4.x and pgflow 2.x; this database has pgasync % and pgflow %: upgrade the libraries first',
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

  /* async 4.0's v_server_info adds columns (the oldest snapshot), which
   * land in the middle of server_info (s.*) */
  IF to_regclass('pgflow_api.server_info') IS NOT NULL
    AND NOT EXISTS (
      SELECT 1 FROM information_schema.columns
      WHERE table_schema = 'pgflow_api' AND table_name = 'server_info'
        AND column_name = 'oldest_snapshot_age')
  THEN
    DROP VIEW pgflow_api.server_info CASCADE;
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
 * task counts
 *
 * The dashboard and throughput chart read finished / failed task counts per
 * minute from pgasync (async.task_minute, maintained by the orchestrator
 * since pgasync 3.0; see async.count_tasks()), through
 * pgflow_api.minute_counts().
 *
 * Consoles before that kept their own copy in a pgflow_stats schema, kept up
 * by async loop and startup routines: those are removed at the end of
 * this script, once nothing here uses them.
 * ---------------------------------------------------------------------- */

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

/* The first task_id entered at or after _since (async.first_task_since(),
 * an index search on task_id).  SECURITY DEFINER: views that use it run as
 * the caller, who can't read async.task.
 */
CREATE OR REPLACE FUNCTION pgflow_api.first_task_since(_since TIMESTAMPTZ)
  RETURNS BIGINT AS
$$
  SELECT async.first_task_since(_since);
$$ LANGUAGE SQL STABLE SECURITY DEFINER;

/* finished / failed tasks per minute since _since (async.minute_counts()),
 * for the dashboard and throughput chart; SECURITY DEFINER for the same
 * reason
 */
CREATE OR REPLACE FUNCTION pgflow_api.minute_counts(_since TIMESTAMPTZ)
  RETURNS TABLE (minute TIMESTAMPTZ, finished BIGINT, failed BIGINT) AS
$$
  SELECT * FROM async.minute_counts(_since);
$$ LANGUAGE SQL STABLE SECURITY DEFINER;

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
    /* queued in the target's own pool, from the index async uses to fetch
     * them; counted up to 10001 ("10,000+"), so a backlog of a million
     * doesn't mean reading a million rows every 5 seconds
     */
    (
      SELECT count(*)
      FROM
      (
        SELECT 1
        FROM async.task_running q
        WHERE
          async.task_execution_state(q) = 'READY'
          AND COALESCE(q.source, '') != 'async.finish'
          AND q.concurrency_pool = t.target
        LIMIT 10001
      ) x
    ) AS tasks_pending,
    COALESCE(r.tasks_running, 0) AS tasks_running,
    COALESCE(r.tasks_yielded, 0) AS tasks_yielded,
    (SELECT count(*) FROM flow.node n WHERE n.target = t.target) AS flow_nodes
  FROM async.v_target t
  CROSS JOIN async.control c
  LEFT JOIN
  (
    /* started tasks: few, but found by reading task_running */
    SELECT
      target,
      count(*) FILTER (WHERE yielded IS NULL) AS tasks_running,
      count(*) FILTER (WHERE yielded IS NOT NULL) AS tasks_yielded
    FROM async.task_running
    WHERE consumed IS NOT NULL OR yielded IS NOT NULL
    GROUP BY target
  ) r USING (target);

/* Tasks entered per target with task_id in [_lo, _hi).  Exact for up to
 * 20000 ids, through the task_id index.  Above that, an estimate: 2000 ids
 * evenly spaced through the range are looked up, and each target gets its
 * share of the hits times the size of the range.  Task ids are dense and
 * rise with time, so that's within a couple of percent, and costs the same
 * on any size of range; counting exactly read millions of tasks a minute on
 * a busy database (16 s on dev with a million queued).
 */
CREATE OR REPLACE FUNCTION pgflow_api.tasks_entered_by_target(_lo BIGINT, _hi BIGINT)
  RETURNS TABLE (target TEXT, tasks BIGINT) AS
$$
DECLARE
  _span BIGINT := GREATEST(_hi - _lo, 0);
  _samples INT := 2000;
BEGIN
  IF _span <= 20000
  THEN
    /* literal bounds, so the planner sees the real (small) range */
    RETURN QUERY EXECUTE format($q$
      SELECT t.target, count(*)
      FROM async.task t
      WHERE t.task_id >= %s AND t.task_id < %s
      GROUP BY t.target$q$, _lo, _hi);
  ELSE
    RETURN QUERY
      SELECT t.target, round(count(*) * _span::NUMERIC / _samples)::BIGINT
      FROM generate_series(0, _samples - 1) g(i)
      JOIN async.task t ON t.task_id = _lo + (g.i * _span) / _samples
      GROUP BY t.target;
  END IF;
END;
$$ LANGUAGE PLPGSQL STABLE SECURITY DEFINER;

/* Tasks entered per target in the last day, hour and minute, for the
 * Targets page (read once a minute).  Large windows are estimates (see
 * tasks_entered_by_target()).
 */
CREATE OR REPLACE FUNCTION pgflow_api.target_activity_counts()
  RETURNS TABLE (
    target TEXT,
    tasks_entered_24h BIGINT,
    tasks_entered_1h BIGINT,
    tasks_entered_1m BIGINT) AS
$$
  WITH n AS
  (
    SELECT last_value + CASE WHEN is_called THEN 1 ELSE 0 END AS next_id
    FROM async.task_task_id_seq
  ),
  w AS
  (
    SELECT w.k, async.first_task_since(now() - w.span) AS lo
    FROM (VALUES
      (1, '1 day'::INTERVAL), (2, '1 hour'::INTERVAL), (3, '1 minute'::INTERVAL)) w(k, span)
  )
  SELECT
    e.target,
    COALESCE(sum(e.tasks) FILTER (WHERE w.k = 1), 0)::BIGINT,
    COALESCE(sum(e.tasks) FILTER (WHERE w.k = 2), 0)::BIGINT,
    COALESCE(sum(e.tasks) FILTER (WHERE w.k = 3), 0)::BIGINT
  FROM w
  CROSS JOIN n
  CROSS JOIN LATERAL pgflow_api.tasks_entered_by_target(w.lo, n.next_id) e
  GROUP BY e.target;
$$ LANGUAGE SQL STABLE SECURITY DEFINER;

CREATE OR REPLACE VIEW pgflow_api.target_activity AS
  SELECT target, tasks_entered_24h, tasks_entered_1h, tasks_entered_1m
  FROM pgflow_api.target_activity_counts();

/* Pools: the configured ones, and those made on the fly while they have
 * work (a task's own pool, e.g. one per customer from
 * concurrency_group_routine), which only the tracker lists.  A pool made on
 * the fly takes the default limit (default_concurrency_pool_workers): that
 * is its max_workers here, with configured false.
 */
CREATE OR REPLACE VIEW pgflow_api.concurrency_pools AS
  SELECT
    p.concurrency_pool,
    COALESCE(cp.max_workers, c.default_concurrency_pool_workers)
      AS max_workers,
    COALESCE(cpt.workers, 0) AS workers,
    EXISTS (
      SELECT 1 FROM async.target t WHERE t.target = p.concurrency_pool)
      AS is_target_pool,
    /* from the index async uses to fetch them, up to 10001 (see targets) */
    (
      SELECT count(*)
      FROM
      (
        SELECT 1
        FROM async.task_running r
        WHERE
          async.task_execution_state(r) = 'READY'
          AND COALESCE(r.source, '') != 'async.finish'
          AND r.concurrency_pool = p.concurrency_pool
        LIMIT 10001
      ) x
    ) AS pending_tasks,
    /* the limit async enforces: the configured one (or the default), unless
     * set for now with async.set_pool_limit() (until the orchestrator
     * restarts)
     */
    COALESCE(
      cpt.max_workers,
      cp.max_workers,
      c.default_concurrency_pool_workers) AS pool_limit,
    COALESCE(
      cpt.max_workers
        <> COALESCE(cp.max_workers, c.default_concurrency_pool_workers),
      false) AS limit_overridden,
    cp.concurrency_pool IS NOT NULL AS configured
  FROM
  (
    SELECT concurrency_pool FROM async.concurrency_pool
    UNION
    SELECT concurrency_pool FROM async.concurrency_pool_tracker
  ) p
  CROSS JOIN async.control c
  LEFT JOIN async.concurrency_pool cp USING (concurrency_pool)
  LEFT JOIN async.concurrency_pool_tracker cpt USING (concurrency_pool);

/* The dashboard's pool line, in one row: how many pools have work, and how
 * many are at their limit while tasks wait for them (and how many wait).
 * Reads the tracker: it holds every pool with work, including pools made on
 * the fly (concurrency_group_routine: a pool per customer, say), which
 * async.concurrency_pool doesn't list.  A pool's waiting tasks are counted
 * only for pools at their limit, up to 10000 each (tasks_held_capped: some
 * pool has more), from the index async uses to fetch them.
 */
CREATE OR REPLACE VIEW pgflow_api.pool_summary AS
  WITH p AS
  (
    SELECT
      pt.concurrency_pool,
      pt.workers,
      pt.max_workers,
      EXISTS (
        SELECT 1
        FROM async.task_running r
        WHERE
          async.task_execution_state(r) = 'READY'
          AND COALESCE(r.source, '') != 'async.finish'
          AND r.concurrency_pool = pt.concurrency_pool
      ) AS waiting
    FROM async.concurrency_pool_tracker pt
  )
  SELECT
    count(*) FILTER (WHERE p.workers > 0 OR p.waiting) AS pools_active,
    count(*) FILTER (WHERE p.waiting AND p.workers >= p.max_workers)
      AS pools_at_limit,
    /* least() ignores NULLs: h.n is NULL for pools not at their limit */
    COALESCE(sum(least(h.n, 10000)) FILTER (WHERE h.n IS NOT NULL), 0)
      AS tasks_held,
    COALESCE(bool_or(h.n > 10000), false) AS tasks_held_capped
  FROM p
  LEFT JOIN LATERAL
  (
    SELECT count(*) AS n
    FROM
    (
      SELECT 1
      FROM async.task_running r
      WHERE
        async.task_execution_state(r) = 'READY'
        AND COALESCE(r.source, '') != 'async.finish'
        AND r.concurrency_pool = p.concurrency_pool
      LIMIT 10001
    ) x
  ) h ON p.waiting AND p.workers >= p.max_workers;

/* A pool's tasks, for its console page: the ones running in it (holding a
 * worker), and the first _limit waiting for it, next to run first.  Both are
 * read through what async itself uses: the worker slots, and the index it
 * fetches a pool's ready tasks with (concurrency_pool, priority, entered).
 * Flow tasks carry their run, node, flow, and the flow's concurrency group
 * routine (what makes a pool on the fly, a pool per customer, say).
 */
CREATE OR REPLACE FUNCTION pgflow_api.pool_tasks(
  _pool TEXT,
  _limit INT DEFAULT 50)
  RETURNS TABLE (
    kind TEXT,
    task_id BIGINT,
    target TEXT,
    priority INT,
    entered TIMESTAMPTZ,
    consumed TIMESTAMPTZ,
    flow_id BIGINT,
    node TEXT,
    flow TEXT,
    concurrency_group_routine TEXT,
    query TEXT) AS
$$
  SELECT
    q.kind,
    r.task_id,
    r.target,
    r.priority,
    r.entered,
    r.consumed,
    f.flow_id,
    r.task_data->>'node',
    f.flow,
    fc.concurrency_group_routine,
    replace(r.query, '##flow.TASK_ID##', r.task_id::TEXT)
  FROM
  (
    SELECT 'running' AS kind, w.task_id, 0 AS n
    FROM async.v_worker_info w
    WHERE w.concurrency_pool = _pool AND w.task_id IS NOT NULL
    UNION ALL
    SELECT 'waiting', x.task_id, row_number() OVER ()
    FROM
    (
      SELECT t.task_id
      FROM async.task_running t
      WHERE
        async.task_execution_state(t) = 'READY'
        AND COALESCE(t.source, '') != 'async.finish'
        AND t.concurrency_pool = _pool
      ORDER BY t.priority, t.entered
      LIMIT _limit
    ) x
  ) q
  JOIN async.task_running r USING (task_id)
  LEFT JOIN flow.flow f ON f.flow_id = (r.task_data->>'flow_id')::BIGINT
  LEFT JOIN flow.flow_configuration fc ON fc.flow = f.flow
  ORDER BY q.kind, q.n, r.consumed;
$$ LANGUAGE SQL STABLE SECURITY DEFINER;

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
      /* flow 3.0+: a run succeeded if every leaf node finished (a failure
       * recovered by continue_on_failure does not count); one that did not
       * is Failed, or Cancelled if nothing in it failed
       */
      WHEN f.succeeded THEN 'Finished'
      WHEN f.succeeded IS NOT NULL
        AND COALESCE(f.count_failed_nodes, 0) > 0 THEN 'Failed'
      WHEN f.succeeded IS NOT NULL THEN 'Cancelled'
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
    f.force_priority,
    f.succeeded,
    /* started by a flow node (node_to_flow) of its parent run, not by a step
     * (steps_to_flow): the parent flow's configuration says so, and outlives
     * the parent's tasks
     */
    f.parent_flow_id IS NOT NULL AND EXISTS (
      SELECT 1
      FROM flow.flow p
      JOIN flow.flow_node fn ON fn.flow = p.flow
      JOIN flow.node n ON n.node = fn.node
      WHERE p.flow_id = f.parent_flow_id AND n.node_to_flow = f.flow)
      AS started_by_flow_node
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
    s.in_progress,
    s.steps_yielded,
    n.node_to_flow,
    cf.flow_id AS child_flow_id,
    c.child_nodes,
    c.child_finished,
    c.child_failed,
    c.child_running,
    c.child_yielded,
    n.steps_to_flow
  FROM flow.v_flow_node_status s
  JOIN flow.node n USING (node)
  /* a node that runs a flow (node_to_flow): its latest child run */
  LEFT JOIN LATERAL
  (
    SELECT f.flow_id, f.flow
    FROM flow.v_flow_task t
    JOIN flow.flow f ON f.parent_task_id = t.task_id
    WHERE
      t.flow_id = s.flow_id
      AND t.node = s.node
      AND t.is_node
    ORDER BY f.flow_id DESC
    LIMIT 1
  ) cf ON n.node_to_flow IS NOT NULL
  /* how far the child run got, for the node's progress bar.  A lateral
   * subquery of its own, so that node status is computed for the child run
   * only: joined directly, the planner computed it for every run
   */
  LEFT JOIN LATERAL
  (
    SELECT
      (
        SELECT count(*) FROM flow.flow_node fn WHERE fn.flow = cf.flow
      ) AS child_nodes,
      count(*) FILTER (WHERE cs.status = 'Finished') AS child_finished,
      count(*) FILTER (
        WHERE cs.status IN ('Failed', 'Cancelled')) AS child_failed,
      count(*) FILTER (
        WHERE cs.status IN ('Running', 'Running Steps')) AS child_running,
      count(*) FILTER (WHERE cs.status = 'Running Async') AS child_yielded
    FROM flow.v_flow_node_status cs
    WHERE cs.flow_id = cf.flow_id
  ) c ON cf.flow_id IS NOT NULL;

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

/* A flow's default arguments: each top level argument its schema gives a
 * default, with that default (what the run dialog fills in)
 */
CREATE OR REPLACE FUNCTION pgflow_api.default_arguments(_schema JSONB)
  RETURNS JSONB AS
$$
  SELECT COALESCE(
    jsonb_object_agg(p.key, p.value->'default')
      FILTER (WHERE p.value ? 'default'),
    '{}')
  FROM jsonb_each(COALESCE(_schema->'properties', '{}')) p;
$$ LANGUAGE SQL IMMUTABLE;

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
    c.argument_schema,
    /* why the flow can't run with its default arguments (a required one
     * has no default, say); NULL when it can
     */
    NULLIF(
      array_to_string(
        flow.json_schema_errors(
          c.argument_schema,
          pgflow_api.default_arguments(c.argument_schema)),
        '; '),
      '') AS default_arguments_error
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
    (SELECT count(*) FROM flow.step s WHERE s.node = n.node) AS static_steps,
    n.node_to_flow
  FROM flow.flow_node fn
  JOIN flow.node n USING (node);

CREATE OR REPLACE VIEW pgflow_api.flow_config_dependencies AS
  SELECT flow, parent, child, continue_on_failure
  FROM flow.dependency_configuration;

/* A node's static steps: one step task per row, called with its arguments */
CREATE OR REPLACE VIEW pgflow_api.node_steps AS
  SELECT s.node, s.arguments
  FROM flow.step s;

/* A node's last runs, across the flows it's in: how the node did in each
 * (status, steps, run time) beside how the run did.  A node's tasks only
 * mean something within a run, and are found through it: the flow task
 * indexes lead with flow_id, so the runs come first (the latest of each
 * flow the node is in), then the node's status in each, by (flow_id, node).
 * A run limited to other nodes (only_these_nodes) has no row for it.
 */
CREATE OR REPLACE FUNCTION pgflow_api.node_runs(
  _node TEXT,
  _limit INT DEFAULT 20)
  RETURNS TABLE (
    flow_id BIGINT,
    flow TEXT,
    run_status TEXT,
    status TEXT,
    steps BIGINT,
    steps_finished BIGINT,
    steps_failed BIGINT,
    started TIMESTAMPTZ,
    finished TIMESTAMPTZ,
    run_time TEXT) AS
$$
  SELECT
    f.flow_id,
    f.flow,
    r.status,
    s.status,
    s.steps,
    s.steps_finished,
    s.steps_failed,
    s.started,
    s.finished,
    s.run_time
  FROM
  (
    SELECT f.flow_id, f.flow
    FROM flow.flow_node fn
    CROSS JOIN LATERAL
    (
      SELECT f.flow_id, f.flow
      FROM flow.flow f
      WHERE f.flow = fn.flow
      ORDER BY f.flow_id DESC
      LIMIT _limit
    ) f
    WHERE fn.node = _node
    ORDER BY f.flow_id DESC
    LIMIT _limit
  ) f
  JOIN pgflow_api.flow_runs r USING (flow_id)
  CROSS JOIN LATERAL
  (
    SELECT *
    FROM flow.v_flow_node_status s
    WHERE s.flow_id = f.flow_id AND s.node = _node
  ) s
  ORDER BY f.flow_id DESC;
$$ LANGUAGE SQL STABLE SECURITY DEFINER;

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
    /* queued: from the index async uses to fetch them, up to 100001
     * ("100,000+"), so a large backlog isn't read every 5 seconds
     */
    (
      SELECT count(*)
      FROM
      (
        SELECT 1
        FROM async.task_running q
        WHERE
          async.task_execution_state(q) = 'READY'
          AND COALESCE(q.source, '') != 'async.finish'
        LIMIT 100001
      ) x
    ) AS tasks_pending,
    r.tasks_running,
    r.tasks_yielded
  FROM
  (
    /* the last 60 minutes, current one included (pgasync's counts) */
    SELECT
      COALESCE(sum(finished + failed), 0)::BIGINT AS tasks_processed_1h,
      COALESCE(sum(failed), 0)::BIGINT AS tasks_failed_1h
    FROM pgflow_api.minute_counts(date_trunc('minute', now()) - '59 minutes'::INTERVAL)
  ) h
  CROSS JOIN
  (
    /* started tasks: one pass */
    SELECT
      count(*) FILTER (WHERE yielded IS NULL) AS tasks_running,
      count(*) FILTER (WHERE yielded IS NOT NULL) AS tasks_yielded
    FROM async.task_running
    WHERE consumed IS NOT NULL OR yielded IS NOT NULL
  ) r;

/* task throughput per minute for the last hour, for the dashboard chart */
CREATE OR REPLACE VIEW pgflow_api.task_throughput AS
  /* counted minutes plus the live tail (see async.count_tasks()) */
  SELECT
    m.minute,
    COALESCE(c.finished, 0) AS finished,
    COALESCE(c.failed, 0) AS failed
  FROM generate_series(
    date_trunc('minute', now()) - '59 minutes'::INTERVAL,
    date_trunc('minute', now()),
    '1 minute'::INTERVAL) m(minute)
  LEFT JOIN pgflow_api.minute_counts(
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
    (CASE
      /* a flow node runs its flow through the library's routine */
      WHEN n.node_to_flow IS NOT NULL THEN 'flow.run_node_flow'
      WHEN NOT n.empty THEN COALESCE(n.node_routine, n.routine, n.node)
    END, 'node routine', n.node),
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

/* Run several flows, each with its default arguments: all of them or, if
 * any can't run that way (or doesn't exist), none.  Returns each flow's new
 * run.
 */
CREATE OR REPLACE FUNCTION pgflow_api.run_flows(_flows TEXT[])
  RETURNS TABLE (flow TEXT, flow_id BIGINT) AS
$$
DECLARE
  _bad TEXT;
  _f RECORD;
BEGIN
  PERFORM pgflow_api.require('operator');

  SELECT string_agg(
    format('%s (%s)', w.flow, COALESCE(c.default_arguments_error, 'not found')),
    '; ')
  INTO _bad
  FROM unnest(_flows) w(flow)
  LEFT JOIN pgflow_api.flow_configs c USING (flow)
  WHERE c.flow IS NULL OR c.default_arguments_error IS NOT NULL;

  IF _bad IS NOT NULL
  THEN
    RAISE EXCEPTION 'can''t run with default arguments: %', _bad;
  END IF;

  FOR _f IN
    SELECT DISTINCT ON (w.flow) w.flow, w.n, c.argument_schema
    FROM unnest(_flows) WITH ORDINALITY w(flow, n)
    JOIN flow.flow_configuration c USING (flow)
    ORDER BY w.flow, w.n
  LOOP
    flow := _f.flow;
    flow_id := flow.create_flow(
      _f.flow,
      pgflow_api.default_arguments(_f.argument_schema));
    RETURN NEXT;
  END LOOP;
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

/* Set a concurrency pool's limit for now (async.set_pool_limit(): until the
 * orchestrator restarts), or NULL for the configured one.  Returns the limit
 * in force.
 */
CREATE OR REPLACE FUNCTION pgflow_api.set_pool_limit(
  _concurrency_pool TEXT,
  _max_workers INT) RETURNS INT AS
$$
BEGIN
  PERFORM pgflow_api.require('operator');

  IF NOT EXISTS (
    SELECT 1 FROM async.concurrency_pool WHERE concurrency_pool = _concurrency_pool)
  THEN
    RAISE EXCEPTION 'no concurrency pool %', _concurrency_pool;
  END IF;

  RETURN async.set_pool_limit(_concurrency_pool, _max_workers);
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

  /* internal tasks: async's own target, or the system priority (-99) */
  IF EXISTS (
    SELECT 1
    FROM async.task_complete t
    CROSS JOIN async.control c
    WHERE
      t.task_id = _task_id
      AND (t.target = c.self_target OR t.priority = -99))
  THEN
    RAISE EXCEPTION 'task % is internal: it can''t be restarted from here',
      _task_id;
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

/* Run a task's query again, as a new standalone task: same query, target
 * and pool, through the orchestrator (pools and limits apply).  Operators
 * run only queries that already exist as tasks, never SQL they type.  A
 * flow task's query is taken as it ran (##flow.TASK_ID## filled in with the
 * old task's id); the new task carries no task data, so the run doesn't
 * track it.  Internal tasks (async's own target, or the system priority,
 * -99: housekeeping) are refused.
 */
CREATE OR REPLACE FUNCTION pgflow_api.invoke_task_query(_task_id BIGINT)
  RETURNS BIGINT AS
$$
DECLARE
  _t RECORD;
BEGIN
  PERFORM pgflow_api.require('operator');

  SELECT
    t.task_id,
    replace(t.query, '##flow.TASK_ID##', t.task_id::TEXT) AS query,
    t.target,
    t.concurrency_pool,
    t.priority,
    t.target = c.self_target AS internal_target
  INTO _t
  FROM async.task t
  CROSS JOIN async.control c
  WHERE t.task_id = _task_id;

  IF NOT FOUND
  THEN
    RAISE EXCEPTION 'task % does not exist (it may have been purged)',
      _task_id;
  END IF;

  IF _t.internal_target OR _t.priority = -99
  THEN
    RAISE EXCEPTION 'task % is internal: its query can''t be run from here',
      _task_id;
  END IF;

  IF COALESCE(_t.query, '') = ''
  THEN
    RAISE EXCEPTION 'task % has no query to run', _task_id;
  END IF;

  RETURN async.push_task(
    async.task(
      _t.query,
      _t.target,
      NULL,
      /* negative priorities are the orchestrator's */
      greatest(COALESCE(_t.priority, 0), 0),
      _t.concurrency_pool),
    'EXECUTE',
    format(
      'pgflow_api (%s): query of task %s',
      pgflow_api.request_role(),
      _task_id));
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
  pgflow_api.redact(TEXT),
  pgflow_api.default_arguments(JSONB)
TO pgflow_anon, pgflow_viewer;

GRANT EXECUTE ON FUNCTION
  pgflow_api.first_task_since(TIMESTAMPTZ),
  pgflow_api.minute_counts(TIMESTAMPTZ),
  pgflow_api.target_activity_counts(),
  pgflow_api.first_flow_since(TIMESTAMPTZ),
  pgflow_api.flow_run_arguments(BIGINT),
  pgflow_api.server_info_internal(),
  pgflow_api.flow_graphviz(BIGINT),
  pgflow_api.flow_config(TEXT),
  pgflow_api.flow_code(TEXT),
  pgflow_api.routine_source(TEXT, TEXT),
  pgflow_api.node_runs(TEXT, INT),
  pgflow_api.pool_tasks(TEXT, INT),
  pgflow_api.tail_log(BIGINT, TEXT, INT)
TO pgflow_viewer;

GRANT EXECUTE ON FUNCTION
  pgflow_api.run_flow(TEXT, JSONB, TEXT[], INT),
  pgflow_api.run_flows(TEXT[]),
  pgflow_api.cancel_flow(BIGINT),
  pgflow_api.restart_flow(BIGINT, TEXT),
  pgflow_api.rerun_flow(BIGINT),
  pgflow_api.set_flow_priority(BIGINT, INT),
  pgflow_api.set_step_priority(BIGINT, BIGINT, INT),
  pgflow_api.cancel_tasks(BIGINT[], TEXT),
  pgflow_api.restart_task(BIGINT),
  pgflow_api.invoke_task_query(BIGINT),
  pgflow_api.set_pool_limit(TEXT, INT),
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


/* ------------------------------------------------------------------------
 * consoles before pgasync 3.0 kept task counts in pgflow_stats (see "task
 * counts" above): unregister its async routines (this console's own entries
 * in async.control) and drop it.  Last, so no view here still depends on it.
 * ---------------------------------------------------------------------- */
UPDATE async.control SET
  loop_routines = array_remove(loop_routines, 'pgflow_stats.rollup()'),
  startup_routines = array_remove(startup_routines, 'pgflow_stats.restart()')
WHERE
  'pgflow_stats.rollup()' = ANY(loop_routines)
  OR 'pgflow_stats.restart()' = ANY(startup_routines);

DROP SCHEMA IF EXISTS pgflow_stats CASCADE;
