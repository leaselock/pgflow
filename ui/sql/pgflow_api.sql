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
 *   pgflow_viewer         read only access to all monitoring views
 *   pgflow_operator       viewer + run / cancel / restart / reprioritize,
 *                         pause / resume the orchestrator
 *   pgflow_admin          operator + edit flow and async configuration,
 *                         push ad-hoc tasks, start / stop the orchestrator,
 *                         see connection strings unredacted
 *
 * Nothing in the async or flow schemas is granted to the web roles.  All
 * access goes through the views (which run with owner rights) and SECURITY
 * DEFINER functions in this schema.
 */

\set ON_ERROR_STOP 1

DO
$roles$
DECLARE
  r TEXT;
BEGIN
  FOREACH r IN ARRAY array[
    'pgflow_anon', 'pgflow_viewer', 'pgflow_operator', 'pgflow_admin']
  LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r)
    THEN
      EXECUTE format('CREATE ROLE %I NOLOGIN', r);
    END IF;
  END LOOP;

  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pgflow_authenticator')
  THEN
    /* password must be set by the installer:
     *   ALTER ROLE pgflow_authenticator PASSWORD '...';
     */
    CREATE ROLE pgflow_authenticator LOGIN NOINHERIT;
  END IF;
END;
$roles$;

GRANT pgflow_viewer TO pgflow_operator;
GRANT pgflow_operator TO pgflow_admin;
GRANT pgflow_anon, pgflow_viewer, pgflow_operator, pgflow_admin
  TO pgflow_authenticator;

CREATE SCHEMA IF NOT EXISTS pgflow_api;
REVOKE ALL ON SCHEMA pgflow_api FROM PUBLIC;
GRANT USAGE ON SCHEMA pgflow_api TO pgflow_anon, pgflow_viewer;

/* Views are recreated from scratch on every run so their column lists can
 * change between versions (CREATE OR REPLACE VIEW can only append columns).
 * Grants are re-applied at the end of this script.
 */
DO
$drop$
DECLARE
  v TEXT;
BEGIN
  FOR v IN
    SELECT format('%I.%I', schemaname, viewname)
    FROM pg_views
    WHERE schemaname = 'pgflow_api'
  LOOP
    EXECUTE 'DROP VIEW IF EXISTS ' || v || ' CASCADE';
  END LOOP;
END;
$drop$;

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

CREATE OR REPLACE FUNCTION pgflow_api.has_level(_level TEXT) RETURNS BOOL AS
$$
  SELECT pg_has_role(pgflow_api.request_role(), 'pgflow_' || _level, 'MEMBER')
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
 * read only views (pgflow_viewer)
 * ---------------------------------------------------------------------- */

CREATE OR REPLACE VIEW pgflow_api.whoami AS
  SELECT
    pgflow_api.request_role() AS role,
    pgflow_api.has_level('viewer') AS can_view,
    pgflow_api.has_level('operator') AS can_operate,
    pgflow_api.has_level('admin') AS can_admin,
    current_database() AS database,
    (SELECT version FROM async.control) AS async_version;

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
    last_light_maintenance
  FROM async.control;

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
    COALESCE(s.tasks_entered_24h, 0) AS tasks_entered_24h,
    COALESCE(s.tasks_entered_1h, 0) AS tasks_entered_1h,
    COALESCE(s.tasks_entered_1m, 0) AS tasks_entered_1m,
    COALESCE(s.tasks_pending, 0) AS tasks_pending,
    COALESCE(s.tasks_running, 0) AS tasks_running,
    COALESCE(s.tasks_yielded, 0) AS tasks_yielded,
    (SELECT count(*) FROM flow.node n WHERE n.target = t.target) AS flow_nodes
  FROM async.v_target t
  CROSS JOIN async.control c
  LEFT JOIN async.v_target_status s USING (target);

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

CREATE OR REPLACE VIEW pgflow_api.server_log AS
  SELECT server_log AS id, happened, level, message
  FROM async.server_log;

CREATE OR REPLACE VIEW pgflow_api.flow_runs AS
  SELECT
    s.flow_id,
    s.flow,
    CASE
      WHEN f.processed IS NULL THEN 'Running'
      WHEN s.count_failed_nodes > 0 THEN 'Failed'
      WHEN s.count_finished_nodes >= s.count_nodes THEN 'Finished'
      ELSE 'Cancelled'
    END AS status,
    s.complete = 'Yes' AS complete,
    f.created,
    f.processed,
    s.run_time,
    s.count_nodes,
    s.count_finished_nodes,
    s.count_failed_nodes,
    s.arguments,
    s.first_error,
    f.parent_flow_id,
    f.parent_task_id,
    f.only_these_nodes,
    f.force_priority
  FROM flow.v_flow_status s
  JOIN flow.flow f USING (flow_id);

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
    (SELECT count(*) FROM flow.flow f WHERE f.flow = c.flow) AS count_runs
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
    (SELECT count(*) FROM flow.flow WHERE created > now() - '24 hours'::INTERVAL)
      AS flows_started_24h,
    (
      SELECT count(*)
      FROM pgflow_api.flow_runs
      WHERE
        processed > now() - '24 hours'::INTERVAL
        AND status = 'Failed'
    ) AS flows_failed_24h,
    (SELECT count(*) FROM flow.flow_configuration) AS flow_configs,
    (SELECT count(*) FROM async.target) AS targets,
    (
      SELECT count(*) FROM async.task_complete
      WHERE processed > now() - '1 hour'::INTERVAL
    ) AS tasks_processed_1h,
    (
      SELECT count(*) FROM async.task_complete
      WHERE processed > now() - '1 hour'::INTERVAL AND failed
    ) AS tasks_failed_1h,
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
    ) AS tasks_yielded;

/* task throughput per minute for the last hour, for the dashboard chart */
CREATE OR REPLACE VIEW pgflow_api.task_throughput AS
  SELECT
    m.minute,
    COALESCE(count(t.task_id) FILTER (WHERE NOT t.failed), 0) AS finished,
    COALESCE(count(t.task_id) FILTER (WHERE t.failed), 0) AS failed
  FROM generate_series(
    date_trunc('minute', now()) - '59 minutes'::INTERVAL,
    date_trunc('minute', now()),
    '1 minute'::INTERVAL) m(minute)
  LEFT JOIN async.task_complete t ON
    t.processed >= m.minute
    AND t.processed < m.minute + '1 minute'::INTERVAL
  GROUP BY m.minute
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
        'default_concurrency_pool_workers', default_concurrency_pool_workers)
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

  IF _flow IS NULL OR _flow !~ '^[a-z][a-z_0-9]*$'
  THEN
    RAISE EXCEPTION 'flow name must match ^[a-z][a-z_0-9]*$';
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
  pgflow_api.has_level(TEXT),
  pgflow_api.is_admin(),
  pgflow_api.require(TEXT),
  pgflow_api.redact(TEXT)
TO pgflow_anon, pgflow_viewer;

GRANT EXECUTE ON FUNCTION
  pgflow_api.server_info_internal(),
  pgflow_api.flow_graphviz(BIGINT),
  pgflow_api.flow_config(TEXT),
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
  pgflow_api.set_debug_log(BOOL)
TO pgflow_admin;

/* let PostgREST pick up the changes */
NOTIFY pgrst, 'reload schema';
