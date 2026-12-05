/*
 * pgflow demo flows
 * =================
 *
 * Demonstration and stress-test flows for pgasync + pgflow.  Load the code
 * into a database that already has async, flow (and optionally pgflow_api):
 *
 *   psql -v ON_ERROR_STOP=1 -f demo_flows.sql
 *
 * Loading this file only defines the demo routines and tables; it does not
 * create any flows or touch the async configuration.  The flows are created
 * and removed on demand, from the pgflow console (Flows page, admin role) or
 * from SQL:
 *
 *   CALL demo.install();     -- targets, callback pump, every demo.* flow
 *   CALL demo.uninstall();   -- removes demo.* flows, nodes and run history
 *
 * Every flow and node is named demo.<name>.  Each flow is configured by its
 * own procedure, demo.configure_<name>(), so the configuration can be read
 * (and copied) as code; the console shows it on the flow's page.
 *
 * Idempotent: re-running this file replaces the routines, re-running
 * demo.install() replaces the flow configurations.  Every flow takes optional
 * JSON arguments (see demo.catalog or the README); run one with defaults from
 * the UI with {} or from SQL:
 *
 *   SELECT flow.create_flow('demo.etl_nightly', '{}');
 *   SELECT demo.launch('demo.stress_dag_wide', 5);    -- 5 concurrent runs
 *   SELECT * FROM demo.stress_results ORDER BY 1 DESC; -- stress measurements
 *
 * Objects:
 *   schema demo     routines, the simulated callback service, stress results
 *   schema demo_wh  a small synthetic warehouse the "real work" flows operate on
 *
 * Targets (created/merged into the async configuration by demo.install();
 * existing targets and pools are preserved, demo.uninstall() leaves them):
 *   SELF         general work in this database (normally created by async)
 *   DEMO_WIDE    32 concurrent slots, used for throughput tests
 *   DEMO_NARROW  2 concurrent slots, used to show pool contention
 *   DEMO_ASYNC   asynchronous finish: tasks yield until something calls
 *                async.finish / flow.finish (callbacks, child flows)
 *   DEMO_QUEUE_ACK    queue mode, fetch and acknowledge: tasks without a
 *                     query, fetched with async.get_tasks(), then
 *                     async.finish()ed (2000 slots)
 *   DEMO_QUEUE_FETCH  queue mode, fetch and forget: finished by the fetch
 *   config             the user database (demo.fake_page)
 *   analysis           the warehouse controller (demo.fake_page)
 *   analysis_node_01..10  the 10 servers under analysis that precalculate
 *                      the KPIs, each for about 10% of the customers
 *   analysis_dispatch  asynchronous finish: demo.fake_page's KPI block flow
 *                      nodes, which wait for their runs
 */

\set ON_ERROR_STOP 1
/* quiet while loading; put back at the end of the file */
SET client_min_messages = warning;

CREATE SCHEMA IF NOT EXISTS demo;
CREATE SCHEMA IF NOT EXISTS demo_wh;

/* ---------------------------------------------------------------------------
 * targets
 * ------------------------------------------------------------------------- */

CREATE OR REPLACE PROCEDURE demo.configure_targets() AS
$targets$
DECLARE
  _cs TEXT;
  _self_conc INT;
  _cfg JSONB;
BEGIN
  SELECT connection_string, max_concurrency INTO _cs, _self_conc
  FROM async.target WHERE target = 'SELF';

  IF _cs IS NULL
  THEN
    _cs := async.self_connection_string();
  END IF;

  /* async.configure() replaces the whole configuration, so carry over every
   * existing target and extra pool, then add or refresh the demo ones.
   */
  _cfg := jsonb_build_object(
    'targets',
    COALESCE((
      SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(t)))
      FROM async.target t
      WHERE
        t.target != (SELECT self_target FROM async.control)
        AND t.target NOT IN ('SELF', 'DEMO_WIDE', 'DEMO_NARROW', 'DEMO_ASYNC',
          'DEMO_QUEUE_ACK', 'DEMO_QUEUE_FETCH', 'config', 'analysis',
          'analysis_dispatch')
        AND t.target NOT LIKE 'analysis\_node\_%'),
      '[]'::JSONB)
    || jsonb_build_array(
      jsonb_build_object('target', 'SELF', 'connection_string', _cs,
        'max_concurrency', COALESCE(_self_conc, 8)),
      jsonb_build_object('target', 'DEMO_WIDE', 'connection_string', _cs,
        'max_concurrency', 32),
      jsonb_build_object('target', 'DEMO_NARROW', 'connection_string', _cs,
        'max_concurrency', 2),
      jsonb_build_object('target', 'DEMO_ASYNC', 'connection_string', _cs,
        'max_concurrency', 50, 'asynchronous_finish', true),
      /* queue mode targets: tasks without a query, fetched by consumers with
       * async.get_tasks() (no connection needed) */
      jsonb_build_object('target', 'DEMO_QUEUE_ACK', 'max_concurrency', 2000,
        'asynchronous_finish', true, 'default_timeout', '5 minutes'),
      jsonb_build_object('target', 'DEMO_QUEUE_FETCH', 'max_concurrency', 2000),
      /* demo.fake_page: the user database, the warehouse controller, the
       * target its KPI block flow nodes wait on, and its 10 servers (all
       * this database, for the demo)
       */
      jsonb_build_object('target', 'config', 'connection_string', _cs,
        'max_concurrency', 4),
      jsonb_build_object('target', 'analysis', 'connection_string', _cs,
        'max_concurrency', 6),
      jsonb_build_object('target', 'analysis_dispatch', 'connection_string', _cs,
        'max_concurrency', 20, 'asynchronous_finish', true))
    || (
      SELECT jsonb_agg(
        jsonb_build_object(
          'target', format('analysis_node_%s', lpad(i::TEXT, 2, '0')),
          'connection_string', _cs,
          'max_concurrency', 4)
        ORDER BY i)
      FROM generate_series(1, 10) i),
    'concurrency_pools',
    COALESCE((
      SELECT jsonb_agg(to_jsonb(p))
      FROM async.concurrency_pool p
      WHERE p.concurrency_pool NOT IN (SELECT target FROM async.target)),
      '[]'::JSONB));

  PERFORM async.configure(_cfg);
END;
$targets$ LANGUAGE plpgsql;


/* ---------------------------------------------------------------------------
 * shared helpers
 * ------------------------------------------------------------------------- */

/* flow arguments overlaid with step arguments */
CREATE OR REPLACE FUNCTION demo.args(_args flow.callback_arguments_t)
  RETURNS JSONB AS
$$
  SELECT COALESCE(_args.flow_arguments, '{}') || COALESCE(_args.step_arguments, '{}');
$$ LANGUAGE SQL IMMUTABLE;

CREATE OR REPLACE FUNCTION demo.arg_int(
  _args flow.callback_arguments_t, _key TEXT, _default INT) RETURNS INT AS
$$
  SELECT COALESCE((demo.args(_args)->>_key)::INT, _default);
$$ LANGUAGE SQL IMMUTABLE;

CREATE OR REPLACE FUNCTION demo.arg_num(
  _args flow.callback_arguments_t, _key TEXT, _default FLOAT8) RETURNS FLOAT8 AS
$$
  SELECT COALESCE((demo.args(_args)->>_key)::FLOAT8, _default);
$$ LANGUAGE SQL IMMUTABLE;

/* sleep for ~ms milliseconds (uniform 0..2ms when jitter, the default) */
CREATE OR REPLACE PROCEDURE demo.sleep_ms(_ms FLOAT8, _jitter BOOL DEFAULT true) AS
$$
BEGIN
  IF _ms > 0
  THEN
    PERFORM pg_sleep(CASE WHEN _jitter THEN random() * 2 * _ms ELSE _ms END / 1000.0);
  END IF;
END;
$$ LANGUAGE plpgsql;

/* An argument as a number: from the run's arguments, else the default in
 * the flow's own argument_schema (schema defaults only pre-fill the
 * console's form; a run started from SQL or the API doesn't get them), else
 * NULL.  Costs a catalog lookup, so the stress flows don't use it.
 */
CREATE OR REPLACE FUNCTION demo.arg_text_or_default(
  _args flow.callback_arguments_t, _key TEXT) RETURNS TEXT AS
$$
  SELECT COALESCE(
    demo.args(_args)->>_key,
    (SELECT c.argument_schema #>> ARRAY['properties', _key, 'default']
     FROM flow.flow_configuration c
     WHERE c.flow = _args.flow));
$$ LANGUAGE SQL STABLE;

CREATE OR REPLACE FUNCTION demo.arg_or_default(
  _args flow.callback_arguments_t, _key TEXT) RETURNS FLOAT8 AS
$$
  SELECT demo.arg_text_or_default(_args, _key)::FLOAT8;
$$ LANGUAGE SQL STABLE;

/* Pace a demo so a run can be watched in the console: sleep about pace_ms
 * (uniform 0.5x..1.5x), times _share (steps pass 0.5: they run in parallel
 * waves).  pace_ms comes from the arguments, else the default in the flow's
 * own argument_schema, else 0; pace_ms 0 runs at full speed.  The stress
 * flows never call this.
 */
CREATE OR REPLACE PROCEDURE demo.pace(
  _args flow.callback_arguments_t, _share FLOAT8 DEFAULT 1) AS
$$
DECLARE
  _ms FLOAT8 := COALESCE(demo.arg_or_default(_args, 'pace_ms'), 0) * _share;
BEGIN
  IF _ms > 0
  THEN
    PERFORM pg_sleep(_ms * (0.5 + random()) / 1000.0);
  END IF;
END;
$$ LANGUAGE plpgsql;

/* raise a simulated failure with probability pct/100 */
CREATE OR REPLACE PROCEDURE demo.maybe_fail(_pct FLOAT8, _what TEXT DEFAULT 'work') AS
$$
BEGIN
  IF _pct > 0 AND random() * 100 < _pct
  THEN
    RAISE EXCEPTION 'demo: simulated % failure (fail_pct=%)', _what, _pct;
  END IF;
END;
$$ LANGUAGE plpgsql;

/* Generic unit of work, the "select 0 / pg_sleep" proxy.
 *   sleep_ms (0)     0 = effectively SELECT 0
 *   jitter   (true)  randomize sleep 0..2x
 *   fail_pct (0)     probability of a simulated failure
 */
CREATE OR REPLACE PROCEDURE demo.work(_args flow.callback_arguments_t) AS
$$
DECLARE
  a JSONB := demo.args(_args);
BEGIN
  CALL demo.sleep_ms(
    COALESCE((a->>'sleep_ms')::FLOAT8, 0),
    COALESCE((a->>'jitter')::BOOL, true));
  CALL demo.maybe_fail(COALESCE((a->>'fail_pct')::FLOAT8, 0));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.noop(_args flow.callback_arguments_t) AS
$$
BEGIN
  PERFORM 0;
END;
$$ LANGUAGE plpgsql;

/* push _n dynamic steps {"i": 1..n} (merged with _extra) for the calling node */
CREATE OR REPLACE PROCEDURE demo.push_n_steps(
  _args flow.callback_arguments_t,
  _n INT,
  _extra JSONB DEFAULT '{}') AS
$$
DECLARE
  /* CALL arguments cannot contain subqueries: build the array first */
  _steps JSONB[] := array(
    SELECT jsonb_build_object('i', i) || _extra
    FROM generate_series(1, _n) i);
BEGIN
  IF _n > 0
  THEN
    CALL flow.push_steps(_args.flow_id, _args.node, _steps);
  END IF;
END;
$$ LANGUAGE plpgsql;

/* run a flow several times at once */
CREATE OR REPLACE FUNCTION demo.launch(
  _flow TEXT,
  _count INT DEFAULT 1,
  _arguments JSONB DEFAULT '{}') RETURNS BIGINT[] AS
$$
  SELECT array_agg(flow.create_flow(_flow, _arguments) ORDER BY i)
  FROM generate_series(1, _count) i;
$$ LANGUAGE SQL;


/* enqueue rate of an async batch: tasks / spread of their entered times
 * (entered = clock_timestamp() at insert).  Reported next to the processing
 * rate so pushing work and doing it are measured separately.
 */
CREATE OR REPLACE FUNCTION demo.push_rate(_batch TEXT) RETURNS TEXT AS
$$
  SELECT format('pushed %s tasks in %ss = %s tasks/s',
    count(*),
    round(extract(epoch FROM max(entered) - min(entered))::NUMERIC, 3),
    round(count(*) / NULLIF(extract(epoch FROM max(entered) - min(entered)), 0)))
  FROM async.task
  WHERE task_data->>'demo_batch' = _batch;
$$ LANGUAGE SQL STABLE;

/* wait (up to _max_polls x 0.5s) until an async batch (task_data demo_batch)
 * has drained; _waited returns the number of polls.  Commits between polls:
 * one long transaction would pin an old snapshot, so vacuum could not prune
 * the dead task rows the orchestrator churns through and every orchestrator
 * cycle would slow down (measured ~100x on a 100k task batch).  Only callable
 * from a top-level CALL, which is how async runs task queries.
 */
CREATE OR REPLACE PROCEDURE demo.await_batch(
  _batch TEXT,
  INOUT _waited INT DEFAULT 0,
  _max_polls INT DEFAULT 3600) AS
$$
BEGIN
  _waited := 0;
  WHILE _waited < _max_polls AND EXISTS (
    SELECT 1 FROM async.task_running WHERE task_data->>'demo_batch' = _batch)
  LOOP
    COMMIT;
    PERFORM pg_sleep(0.5);
    _waited := _waited + 1;
  END LOOP;
END;
$$ LANGUAGE plpgsql;

/* ---------------------------------------------------------------------------
 * simulated callback service (for asynchronous-finish targets)
 *
 * Tasks on DEMO_ASYNC yield when their query returns and stay unfinished until
 * someone calls async.finish().  Routines that model "fire a request, get a
 * callback later" register the task here with a due time; demo.callback_pump()
 * runs inside the orchestrator loop (an async LOOP routine) and finishes due
 * tasks in bulk, as an external service would by calling flow.finish().
 *
 * A callback can carry a response handler (on_response, a procedure taking
 * the task id), called just before the task is finished: the place where a
 * real callback stores what came back and acts on it, such as pushing the
 * next page (demo.paginated_fetch).  A handler that raises fails its task
 * with the error.
 * ------------------------------------------------------------------------- */

CREATE TABLE IF NOT EXISTS demo.pending_callback
(
  task_id BIGINT PRIMARY KEY,
  due TIMESTAMPTZ NOT NULL,
  fail BOOL NOT NULL DEFAULT false,
  message TEXT
);

ALTER TABLE demo.pending_callback ADD COLUMN IF NOT EXISTS on_response TEXT;

CREATE INDEX IF NOT EXISTS pending_callback_due_idx ON demo.pending_callback(due);

CREATE OR REPLACE PROCEDURE demo.register_callback(
  _task_id BIGINT,
  _delay_ms FLOAT8,
  _fail BOOL DEFAULT false,
  _message TEXT DEFAULT NULL) AS
$$
BEGIN
  INSERT INTO demo.pending_callback(task_id, due, fail, message)
  VALUES (
    _task_id,
    clock_timestamp() + make_interval(secs => GREATEST(_delay_ms, 50) / 1000.0),
    _fail,
    _message)
  ON CONFLICT (task_id) DO NOTHING;
END;
$$ LANGUAGE plpgsql;

/* like register_callback, with a response handler (see above) */
CREATE OR REPLACE PROCEDURE demo.register_response(
  _task_id BIGINT,
  _delay_ms FLOAT8,
  _on_response TEXT) AS
$$
BEGIN
  INSERT INTO demo.pending_callback(task_id, due, on_response)
  VALUES (
    _task_id,
    clock_timestamp() + make_interval(secs => GREATEST(_delay_ms, 50) / 1000.0),
    _on_response)
  ON CONFLICT (task_id) DO NOTHING;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.callback_pump() AS
$$
DECLARE
  r RECORD;
  _due demo.pending_callback[];
  _error TEXT;
BEGIN
  WITH taken AS
  (
    DELETE FROM demo.pending_callback
    WHERE task_id IN (
      SELECT task_id
      FROM demo.pending_callback
      WHERE due <= clock_timestamp()
      ORDER BY due
      LIMIT 2000)
    RETURNING *
  )
  SELECT array_agg(taken ORDER BY taken.due) INTO _due FROM taken;

  /* response handlers run first, one at a time; one that raises fails its
   * task rather than the batch
   */
  FOR r IN SELECT * FROM unnest(_due) d WHERE d.on_response IS NOT NULL
  LOOP
    BEGIN
      EXECUTE format('CALL %s($1)', r.on_response) USING r.task_id;
    EXCEPTION WHEN OTHERS THEN
      _error := SQLERRM;
      PERFORM async.finish(array[r.task_id], 'FAILED', _error);
      _due := array(SELECT d FROM unnest(_due) d WHERE d.task_id != r.task_id);
    END;
  END LOOP;

  FOR r IN
    SELECT fail, min(message) AS message, array_agg(task_id) AS task_ids
    FROM unnest(_due)
    GROUP BY fail
  LOOP
    PERFORM async.finish(
      r.task_ids,
      CASE WHEN r.fail THEN 'FAILED' ELSE 'FINISHED' END::async.finish_status_t,
      CASE WHEN r.fail THEN COALESCE(r.message, 'demo: simulated callback failure') END);
  END LOOP;
EXCEPTION WHEN OTHERS THEN
  /* never take the orchestrator down */
  PERFORM async.log('WARNING', 'demo.callback_pump: ' || SQLERRM);
END;
$$ LANGUAGE plpgsql;



/* ---------------------------------------------------------------------------
 * stress measurement
 * ------------------------------------------------------------------------- */

CREATE TABLE IF NOT EXISTS demo.stress_results
(
  stress_result_id BIGSERIAL PRIMARY KEY,
  recorded TIMESTAMPTZ DEFAULT clock_timestamp(),
  flow_id BIGINT,
  flow TEXT,
  arguments JSONB,
  tasks BIGINT,
  failed_tasks BIGINT,
  wall_seconds NUMERIC,
  tasks_per_second NUMERIC,
  avg_queue_ms NUMERIC,
  p95_queue_ms NUMERIC,
  avg_run_ms NUMERIC,
  notes TEXT
);

/* Measure the tasks of a set of flows (this run and its child flows) or of an
 * async batch, record and log the result.
 */
CREATE OR REPLACE PROCEDURE demo.record_stress(
  _args flow.callback_arguments_t,
  _batch_key TEXT DEFAULT NULL,
  _notes TEXT DEFAULT NULL) AS
$$
DECLARE
  m demo.stress_results;
  _i INT := 0;
BEGIN
  /* The orchestrator commits a parent's completion at the end of the cycle
   * in which it also dispatches the children, so this task can start before
   * that bookkeeping is visible.  Wait (up to 5s) for it to settle.
   */
  WHILE _i < 100 AND _batch_key IS NULL AND EXISTS (
    SELECT 1 FROM async.task_running
    WHERE
      (task_data->>'flow_id')::BIGINT IN (
        SELECT flow_id FROM flow.flow
        WHERE flow_id = _args.flow_id OR parent_flow_id = _args.flow_id)
      AND task_id != _args.task_id)
  LOOP
    PERFORM pg_sleep(0.05);
    _i := _i + 1;
  END LOOP;

  WITH t AS
  (
    SELECT entered, consumed, processed, failed
    FROM async.task
    WHERE
      _batch_key IS NULL
      AND (task_data->>'flow_id')::BIGINT IN (
        SELECT flow_id FROM flow.flow
        WHERE flow_id = _args.flow_id OR parent_flow_id = _args.flow_id)
      AND task_id != _args.task_id
      AND processed IS NOT NULL
    UNION ALL
    SELECT entered, consumed, processed, failed
    FROM async.task
    WHERE
      _batch_key IS NOT NULL
      AND task_data->>'demo_batch' = _batch_key
      AND processed IS NOT NULL
  )
  SELECT
    count(*),
    count(*) FILTER (WHERE failed),
    round(extract(epoch FROM max(processed) - min(entered))::NUMERIC, 3),
    round((count(*) / NULLIF(extract(epoch FROM max(processed) - min(entered)), 0))::NUMERIC, 1),
    round((avg(extract(epoch FROM consumed - entered)) * 1000)::NUMERIC, 1),
    round((percentile_cont(0.95) WITHIN GROUP (
      ORDER BY extract(epoch FROM consumed - entered)) * 1000)::NUMERIC, 1),
    round((avg(extract(epoch FROM processed - consumed)) * 1000)::NUMERIC, 1)
  INTO
    m.tasks, m.failed_tasks, m.wall_seconds, m.tasks_per_second,
    m.avg_queue_ms, m.p95_queue_ms, m.avg_run_ms
  FROM t;

  INSERT INTO demo.stress_results(
    flow_id, flow, arguments, tasks, failed_tasks, wall_seconds,
    tasks_per_second, avg_queue_ms, p95_queue_ms, avg_run_ms, notes)
  VALUES (
    _args.flow_id, _args.flow, _args.flow_arguments, m.tasks, m.failed_tasks,
    m.wall_seconds, m.tasks_per_second, m.avg_queue_ms, m.p95_queue_ms,
    m.avg_run_ms, _notes);

  PERFORM async.log(format(
    'demo stress %s #%s: %s tasks (%s failed) in %ss = %s tasks/s, queue avg %sms p95 %sms, run avg %sms%s',
    _args.flow, _args.flow_id, m.tasks, m.failed_tasks, m.wall_seconds,
    m.tasks_per_second, m.avg_queue_ms, m.p95_queue_ms, m.avg_run_ms,
    COALESCE(' (' || _notes || ')', '')));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.stress_report(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.record_stress(_args);
END;
$$ LANGUAGE plpgsql;


/* ===========================================================================
 * STRESS TESTS
 * ======================================================================== */

/* --- stress_step_fanout -----------------------------------------------------
 * One node pushes N dynamic steps on DEMO_WIDE (32 slots).  Exercises step
 * creation, dispatch and node completion bookkeeping.
 *   steps (500), sleep_ms (0 = select 0), fail_pct (0)
 */
CREATE OR REPLACE PROCEDURE demo.ssf_plan(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.push_n_steps(_args, demo.arg_int(_args, 'steps', 500));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_stress_step_fanout() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.stress_step_fanout', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "one node pushes N dynamic steps",
      "properties": {
        "steps": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 500, "description": "steps to push"},
        "sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 0, "description": "average sleep per unit of work (ms; 0 = SELECT 0)"},
        "jitter": {"type": "boolean", "default": true, "description": "randomize sleeps between 0 and 2x"},
        "fail_pct": {"type": "number", "minimum": 0, "maximum": 100, "default": 0, "description": "chance a unit of work fails (%)"}
      },
      "x-order": ["steps", "sleep_ms", "jitter", "fail_pct"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.ssf_fanout", "target": "DEMO_WIDE",
       "node_routine": "demo.ssf_plan", "step_routine": "demo.work",
       "all_steps_must_complete": false},
      {"node": "demo.ssf_report", "target": "SELF", "routine": "demo.stress_report",
       "dependencies": [{"parent": "demo.ssf_fanout", "continue_on_failure": true}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- stress_dag_wide --------------------------------------------------------
 * 12 layers x 10 nodes (+ start/end): each node depends on the node above it
 * and, half the time, its neighbour.  Exercises dependency resolution with
 * many concurrently ready nodes.
 *   sleep_ms (0), fail_pct (0)
 *
 * demo.dag_config(prefix, layers, width, extra_parent_pct) generates layered
 * DAG configurations; use it to build bigger ones:
 *   SELECT flow.configure_flow('my_dag', demo.dag_config('mydag', 20, 10, 50));
 *
 * Caution: flow.configure_flow() runs flow.walk_flow(), which enumerates
 * every root-to-node path, and set_terminate_on_failure() is roughly
 * quadratic in that.  Path counts grow exponentially with layers x parents:
 * 12x10 with <=2 parents (~2,300 paths) configures in ~0.3s, while the same
 * shape with up to 3 parents per node did not finish.
 */
CREATE OR REPLACE FUNCTION demo.dag_config(_prefix TEXT, _layers INT, _width INT, _extra_pct INT)
RETURNS JSONB AS $$
  SELECT jsonb_build_object('nodes', (
    SELECT jsonb_agg(n) FROM (
      SELECT jsonb_build_object('node', _prefix || '_start', 'target', 'SELF', 'routine', 'demo.noop') AS n
      UNION ALL
      SELECT jsonb_build_object(
        'node', format('%s_l%s_n%s', _prefix, lpad(l::TEXT, 2, '0'), lpad(i::TEXT, 2, '0')),
        'target', 'SELF', 'routine', 'demo.work',
        'dependencies',
        CASE WHEN l = 1 THEN jsonb_build_array(jsonb_build_object('parent', _prefix || '_start'))
        ELSE (
          SELECT jsonb_agg(DISTINCT jsonb_build_object('parent',
            format('%s_l%s_n%s', _prefix, lpad((l - 1)::TEXT, 2, '0'), lpad(p::TEXT, 2, '0'))))
          FROM unnest(array[i, (i % _width) + 1]) WITH ORDINALITY u(p, k)
          WHERE k = 1 OR abs(hashtext(_prefix || l || '.' || i)) % 100 < _extra_pct)
        END)
      FROM generate_series(1, _layers) l, generate_series(1, _width) i
      UNION ALL
      SELECT jsonb_build_object('node', _prefix || '_end', 'target', 'SELF', 'routine', 'demo.stress_report',
        'dependencies', (SELECT jsonb_agg(jsonb_build_object('parent',
            format('%s_l%s_n%s', _prefix, lpad(_layers::TEXT, 2, '0'), lpad(i::TEXT, 2, '0')),
            'continue_on_failure', true)) FROM generate_series(1, _width) i))
    ) q));
$$ LANGUAGE SQL IMMUTABLE;

CREATE OR REPLACE PROCEDURE demo.configure_stress_dag_wide() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.stress_dag_wide',
    jsonb_build_object('argument_schema', $s${
      "type": "object",
      "description": "122 node DAG",
      "properties": {
        "sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 0, "description": "average sleep per unit of work (ms; 0 = SELECT 0)"},
        "jitter": {"type": "boolean", "default": true, "description": "randomize sleeps between 0 and 2x"},
        "fail_pct": {"type": "number", "minimum": 0, "maximum": 100, "default": 0, "description": "chance a unit of work fails (%)"}
      },
      "x-order": ["sleep_ms", "jitter", "fail_pct"],
      "additionalProperties": false
    }$s$::JSONB)
    || demo.dag_config('demo.sdw', 12, 10, 50));
END;
$cfg$ LANGUAGE plpgsql;


/* --- stress_dag_deep --------------------------------------------------------
 * A 60 node chain: measures per-hop scheduling latency (wall time / 60).
 *   sleep_ms (0)
 */
CREATE OR REPLACE PROCEDURE demo.configure_stress_dag_deep() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.stress_dag_deep',
    jsonb_build_object('argument_schema', $s${
      "type": "object",
      "description": "60 node chain",
      "properties": {
        "sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 0, "description": "average sleep per unit of work (ms; 0 = SELECT 0)"},
        "jitter": {"type": "boolean", "default": true, "description": "randomize sleeps between 0 and 2x"},
        "fail_pct": {"type": "number", "minimum": 0, "maximum": 100, "default": 0, "description": "chance a unit of work fails (%)"}
      },
      "x-order": ["sleep_ms", "jitter", "fail_pct"],
      "additionalProperties": false
    }$s$::JSONB)
    || jsonb_build_object('nodes',
    (
      SELECT jsonb_agg(n)
      FROM
      (
        SELECT jsonb_build_object(
          'node', format('demo.sdd_%s', lpad(i::TEXT, 3, '0')),
          'target', 'SELF',
          'routine', 'demo.work',
          'dependencies',
          CASE WHEN i > 1 THEN jsonb_build_array(jsonb_build_object('parent',
            format('demo.sdd_%s', lpad((i - 1)::TEXT, 3, '0'))))
          END) AS n
        FROM generate_series(1, 60) i
        UNION ALL
        SELECT '{"node": "demo.sdd_report", "target": "SELF", "routine": "demo.stress_report",
          "dependencies": [{"parent": "demo.sdd_060", "continue_on_failure": true}]}'::JSONB
      ) q
    )));
END;
$cfg$ LANGUAGE plpgsql;


/* --- stress_async_raw -------------------------------------------------------
 * Bypasses flow: pushes N raw async tasks straight onto the queue (literal
 * 'select 0' or 'select pg_sleep(x)'), then polls (flow.defer) until the batch
 * drains and records throughput.  Exercises the async core directly.
 *   tasks (2000), sleep_ms (0), target ("DEMO_WIDE"), priority (0)
 */
CREATE OR REPLACE PROCEDURE demo.sar_push(_args flow.callback_arguments_t) AS
$$
DECLARE
  _n INT := demo.arg_int(_args, 'tasks', 2000);
  _ms FLOAT8 := demo.arg_num(_args, 'sleep_ms', 0);
  _target TEXT := COALESCE(demo.args(_args)->>'target', 'DEMO_WIDE');
BEGIN
  PERFORM async.push_tasks(
    array_agg(async.task(
      CASE WHEN _ms > 0
        THEN format('SELECT pg_sleep(%s)', round((random() * 2 * _ms / 1000.0)::NUMERIC, 4))
        ELSE 'SELECT 0'
      END,
      _target,
      jsonb_build_object('demo_batch', 'sar-' || _args.flow_id),
      demo.arg_int(_args, 'priority', 0))),
    _source := 'demo.stress_async_raw')
  FROM generate_series(1, _n);
END;
$$ LANGUAGE plpgsql;

/* sensor: defer until the batch has drained */
CREATE OR REPLACE PROCEDURE demo.sar_wait(_args flow.callback_arguments_t) AS
$$
BEGIN
  IF EXISTS (
    SELECT 1 FROM async.task_running
    WHERE task_data->>'demo_batch' = 'sar-' || _args.flow_id)
  THEN
    CALL flow.defer(_args, '1 second');
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.sar_report(_args flow.callback_arguments_t) AS
$$
DECLARE
  _waited INT := 0;
BEGIN
  /* normally already drained (sar_wait); guards against a lost deferral */
  CALL demo.await_batch('sar-' || _args.flow_id, _waited, 600);

  CALL demo.record_stress(_args, 'sar-' || _args.flow_id,
    'raw async tasks' || CASE WHEN _waited > 0 THEN ', report waited for drain' ELSE '' END);
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_stress_async_raw() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.stress_async_raw', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "raw async tasks",
      "properties": {
        "tasks": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 2000, "description": "tasks to push"},
        "sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 0, "description": "pg_sleep per task (ms; 0 = SELECT 0)"},
        "priority": {"type": "integer", "default": 0, "description": "async task priority (lower runs first)"},
        "target": {"type": "string", "default": "DEMO_WIDE", "minLength": 1, "description": "async target the tasks run on"}
      },
      "x-order": ["tasks", "sleep_ms", "priority", "target"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.sar_push", "target": "SELF", "routine": "demo.sar_push"},
      {"node": "demo.sar_wait", "target": "SELF", "routine": "demo.sar_wait",
       "node_timeout": "30 minutes",
       "dependencies": [{"parent": "demo.sar_push"}]},
      {"node": "demo.sar_report", "target": "SELF", "routine": "demo.sar_report",
       "dependencies": [{"parent": "demo.sar_wait"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- stress_pool_contention -------------------------------------------------
 * Two branches at once: many short steps on DEMO_WIDE (32 slots) and slower
 * steps squeezed through DEMO_NARROW (2 slots).  Shows per-target throttling:
 * the narrow branch queues while the wide one drains.
 *   wide_steps (400), wide_sleep_ms (20), narrow_steps (40), narrow_sleep_ms (200)
 */
CREATE OR REPLACE PROCEDURE demo.spc_plan_wide(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.push_n_steps(_args, demo.arg_int(_args, 'wide_steps', 400),
    jsonb_build_object('sleep_ms', demo.arg_num(_args, 'wide_sleep_ms', 20)));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.spc_plan_narrow(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.push_n_steps(_args, demo.arg_int(_args, 'narrow_steps', 40),
    jsonb_build_object('sleep_ms', demo.arg_num(_args, 'narrow_sleep_ms', 200)));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_stress_pool_contention() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.stress_pool_contention', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "a wide and a narrow pool competing",
      "properties": {
        "wide_steps": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 400, "description": "short steps on the 32 slot target"},
        "narrow_steps": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 40, "description": "slow steps on the 2 slot target"},
        "wide_sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 20, "description": "sleep per wide step (ms)"},
        "narrow_sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 200, "description": "sleep per narrow step (ms)"},
        "jitter": {"type": "boolean", "default": true, "description": "randomize sleeps between 0 and 2x"},
        "fail_pct": {"type": "number", "minimum": 0, "maximum": 100, "default": 0, "description": "chance a unit of work fails (%)"}
      },
      "x-order": ["wide_steps", "narrow_steps", "wide_sleep_ms", "narrow_sleep_ms", "jitter", "fail_pct"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.spc_start", "target": "SELF", "routine": "demo.noop"},
      {"node": "demo.spc_wide", "target": "DEMO_WIDE",
       "node_routine": "demo.spc_plan_wide", "step_routine": "demo.work",
       "dependencies": [{"parent": "demo.spc_start"}]},
      {"node": "demo.spc_narrow", "target": "DEMO_NARROW",
       "node_routine": "demo.spc_plan_narrow", "step_routine": "demo.work",
       "dependencies": [{"parent": "demo.spc_start"}]},
      {"node": "demo.spc_report", "target": "SELF", "routine": "demo.stress_report",
       "dependencies": [{"parent": "demo.spc_wide", "continue_on_failure": true},
                        {"parent": "demo.spc_narrow", "continue_on_failure": true}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- stress_async_callbacks -------------------------------------------------
 * N steps on the asynchronous-finish target: each "fires a request" and
 * yields; the simulated callback service finishes it 0..max_delay_ms later
 * (fail_pct of them as failures).  track_yielded "none" means waiting tasks
 * do not hold concurrency slots, so all N can be outstanding at once.
 *   steps (300), max_delay_ms (3000), fail_pct (5)
 */
CREATE OR REPLACE PROCEDURE demo.sac_plan(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.push_n_steps(_args, demo.arg_int(_args, 'steps', 300));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.sac_request(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.register_callback(
    _args.task_id,
    random() * demo.arg_num(_args, 'max_delay_ms', 3000),
    random() * 100 < demo.arg_num(_args, 'fail_pct', 5),
    'demo: remote service reported failure');
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_stress_async_callbacks() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.stress_async_callbacks', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "yielded tasks finished by simulated callbacks",
      "properties": {
        "steps": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 300, "description": "yielded steps"},
        "max_delay_ms": {"type": "number", "minimum": 0, "maximum": 600000, "default": 3000, "description": "longest callback delay (ms)"},
        "fail_pct": {"type": "number", "minimum": 0, "maximum": 100, "default": 5, "description": "chance a callback reports failure (%)"}
      },
      "x-order": ["steps", "max_delay_ms", "fail_pct"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.sac_requests", "target": "DEMO_ASYNC", "synchronous": true,
       "node_routine": "demo.sac_plan", "step_routine": "demo.sac_request",
       "all_steps_must_complete": false, "track_yielded": "none",
       "step_timeout": "5 minutes"},
      {"node": "demo.sac_report", "target": "SELF", "routine": "demo.stress_report",
       "dependencies": [{"parent": "demo.sac_requests", "continue_on_failure": true}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- stress_subflows --------------------------------------------------------
 * A node fans out into N child flows (steps_to_flow); each child is a small
 * 3 node chain.  Exercises flow creation and parent/child completion.
 *   children (50), sleep_ms (0)
 */
CREATE OR REPLACE PROCEDURE demo.ssub_plan(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.push_n_steps(_args, demo.arg_int(_args, 'children', 50),
    jsonb_build_object('sleep_ms', demo.arg_num(_args, 'sleep_ms', 0)));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_stress_subflow_child() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.stress_subflow_child', $j$
  {
    "nodes": [
      {"node": "demo.ssc_a", "target": "SELF", "routine": "demo.work"},
      {"node": "demo.ssc_b", "target": "SELF", "routine": "demo.work",
       "dependencies": [{"parent": "demo.ssc_a"}]},
      {"node": "demo.ssc_c", "target": "SELF", "routine": "demo.work",
       "dependencies": [{"parent": "demo.ssc_b"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_stress_subflows() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.stress_subflows', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "one child flow per step",
      "properties": {
        "children": {"type": "integer", "minimum": 1, "maximum": 1000000, "default": 50, "description": "child flows to start"},
        "sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 0, "description": "average sleep per unit of work (ms; 0 = SELECT 0)"}
      },
      "x-order": ["children", "sleep_ms"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.ssub_spawn", "target": "DEMO_ASYNC", "synchronous": true,
       "node_routine": "demo.ssub_plan", "steps_to_flow": "demo.stress_subflow_child"},
      {"node": "demo.ssub_report", "target": "SELF", "routine": "demo.stress_report",
       "dependencies": [{"parent": "demo.ssub_spawn", "continue_on_failure": true}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- stress_async_insert ----------------------------------------------------
 * Measures the per-task overhead of the async module itself: N small, simple
 * tasks (each a single-row INSERT into demo_wh.async_insert_test) pushed
 * straight onto the queue with async.push_tasks(), no flow steps involved.
 * The work per task is trivial, so the recorded tasks/s and queue latency are
 * almost entirely async's cost to queue, dispatch, run and finish a task.  A
 * sensor waits for the batch to drain and a verify node checks every row
 * arrived exactly once.
 *   rows (100000), target ("DEMO_WIDE"), priority (0)
 */
CREATE TABLE IF NOT EXISTS demo_wh.async_insert_test
(
  flow_id BIGINT,
  id BIGINT,
  payload TEXT,
  inserted TIMESTAMPTZ DEFAULT clock_timestamp(),
  PRIMARY KEY (flow_id, id)
);

/* make room: drop rows left by earlier runs that are no longer running */
CREATE OR REPLACE PROCEDURE demo.sai_prepare(_args flow.callback_arguments_t) AS
$$
BEGIN
  DELETE FROM demo_wh.async_insert_test t
  WHERE NOT EXISTS (
    SELECT 1 FROM flow.flow f
    WHERE f.flow_id = t.flow_id AND f.processed IS NULL);
END;
$$ LANGUAGE plpgsql;

/* push one single-row insert task per row straight onto the async queue,
 * 10000 tasks per push_tasks() call */
CREATE OR REPLACE PROCEDURE demo.sai_push(_args flow.callback_arguments_t) AS
$$
DECLARE
  _rows BIGINT := demo.arg_int(_args, 'rows', 100000);
  _target TEXT := COALESCE(demo.args(_args)->>'target', 'DEMO_WIDE');
  _priority INT := demo.arg_int(_args, 'priority', 0);
  _batch TEXT := 'sai-' || _args.flow_id;
  _chunk BIGINT := 10000;
  _lo BIGINT := 0;
BEGIN
  WHILE _lo < _rows
  LOOP
    PERFORM async.push_tasks(
      array_agg(async.task(
        format(
          'INSERT INTO demo_wh.async_insert_test(flow_id, id, payload) VALUES (%s, %s, %L)',
          _args.flow_id, i, md5(i::TEXT)),
        _target,
        jsonb_build_object('demo_batch', _batch),
        _priority)),
      _source := 'demo.stress_async_insert')
    FROM generate_series(_lo + 1, least(_lo + _chunk, _rows)) i;

    _lo := _lo + _chunk;
  END LOOP;
END;
$$ LANGUAGE plpgsql;

/* sensor: defer until the batch has drained */
CREATE OR REPLACE PROCEDURE demo.sai_wait(_args flow.callback_arguments_t) AS
$$
BEGIN
  IF EXISTS (
    SELECT 1 FROM async.task_running
    WHERE task_data->>'demo_batch' = 'sai-' || _args.flow_id)
  THEN
    CALL flow.defer(_args, '1 second');
  END IF;
END;
$$ LANGUAGE plpgsql;

/* every row must have arrived exactly once */
CREATE OR REPLACE PROCEDURE demo.sai_verify(_args flow.callback_arguments_t) AS
$$
DECLARE
  _rows BIGINT := demo.arg_int(_args, 'rows', 100000);
  _found BIGINT;
  _waited INT := 0;
BEGIN
  /* normally already drained (sai_wait).  Under a heavily loaded queue the
   * library can lose a flow.defer() request and finish the sensor early, so
   * wait here too (up to 30 minutes) rather than count a partial batch.
   */
  CALL demo.await_batch('sai-' || _args.flow_id, _waited);

  SELECT count(*) INTO _found
  FROM demo_wh.async_insert_test
  WHERE flow_id = _args.flow_id;

  CALL demo.record_stress(_args, 'sai-' || _args.flow_id,
    format('%s of %s rows inserted via async.push_tasks; %s%s', _found, _rows,
      demo.push_rate('sai-' || _args.flow_id),
      CASE WHEN _waited > 0 THEN '; verify waited for drain' ELSE '' END));

  IF _found != _rows
  THEN
    RAISE EXCEPTION 'demo: expected % rows in demo_wh.async_insert_test, found %',
      _rows, _found;
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_stress_async_insert() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.stress_async_insert', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "async per-task overhead",
      "properties": {
        "rows": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 100000, "description": "rows to insert, one async task each"},
        "priority": {"type": "integer", "default": 0, "description": "async task priority (lower runs first)"},
        "target": {"type": "string", "default": "DEMO_WIDE", "minLength": 1, "description": "async target the tasks run on"}
      },
      "x-order": ["rows", "priority", "target"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.sai_prepare", "target": "SELF", "routine": "demo.sai_prepare"},
      {"node": "demo.sai_push", "target": "SELF", "routine": "demo.sai_push",
       "dependencies": [{"parent": "demo.sai_prepare"}]},
      {"node": "demo.sai_wait", "target": "SELF", "routine": "demo.sai_wait",
       "node_timeout": "30 minutes",
       "dependencies": [{"parent": "demo.sai_push"}]},
      {"node": "demo.sai_verify", "target": "SELF", "routine": "demo.sai_verify",
       "dependencies": [{"parent": "demo.sai_wait"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- stress_step_tree -------------------------------------------------------
 * A tree of ~100 nodes, 10 levels deep (level l has 2l-1 nodes: 1, 3, 5 ...
 * 19), each node with exactly one parent.  Every node pushes its share of N
 * dynamic steps when it runs; a node's children start as soon as its own
 * steps finish, so branches race ahead of each other rather than moving
 * level by level.  A report node waits for every leaf.
 *   steps (100000, split evenly across the tree nodes), sleep_ms (0), fail_pct (0)
 *
 * demo.tree_config(prefix, depth, nodes [, step_routine]) builds the shape;
 * the triangle widths (2l-1) are scaled so the node count comes out near
 * "nodes".  Steps call step_routine (default demo.work).
 */
/* the 3 argument version predates _step_routine */
DROP FUNCTION IF EXISTS demo.tree_config(TEXT, INT, INT);

CREATE OR REPLACE FUNCTION demo.tree_config(
  _prefix TEXT, _depth INT, _nodes INT, _step_routine TEXT DEFAULT 'demo.work')
RETURNS JSONB AS $$
  WITH w AS
  (
    SELECT
      l,
      greatest(1, round(_nodes * (2 * l - 1)::NUMERIC / (_depth * _depth)))::INT AS width
    FROM generate_series(1, _depth) l
  ),
  n AS
  (
    SELECT
      w.l, i,
      format('%s_l%s_n%s', _prefix, lpad(w.l::TEXT, 2, '0'), lpad(i::TEXT, 2, '0')) AS node,
      /* spread the children of level l-1 evenly over level l */
      CASE WHEN w.l > 1
        THEN format('%s_l%s_n%s', _prefix, lpad((w.l - 1)::TEXT, 2, '0'),
          lpad(ceil(i * p.width::NUMERIC / w.width)::TEXT, 2, '0'))
      END AS parent
    FROM w
    CROSS JOIN LATERAL generate_series(1, w.width) i
    LEFT JOIN w p ON p.l = w.l - 1
  )
  SELECT jsonb_build_object('nodes',
    (
      SELECT jsonb_agg(
        jsonb_build_object(
          'node', n.node, 'target', 'DEMO_WIDE',
          'node_routine', 'demo.stt_plan', 'step_routine', _step_routine,
          'all_steps_must_complete', false)
        || CASE WHEN n.parent IS NOT NULL
          THEN jsonb_build_object('dependencies', jsonb_build_array(
            jsonb_build_object('parent', n.parent)))
          ELSE '{}'::JSONB
        END
        ORDER BY n.l, n.i)
      FROM n
    )
    || jsonb_build_array(jsonb_build_object(
      'node', _prefix || '_report', 'target', 'SELF', 'routine', 'demo.stress_report',
      'dependencies', (
        SELECT jsonb_agg(jsonb_build_object('parent', c.node, 'continue_on_failure', true)
          ORDER BY c.node)
        FROM n c
        WHERE NOT EXISTS (SELECT 1 FROM n k WHERE k.parent = c.node))))
  );
$$ LANGUAGE SQL IMMUTABLE;

/* push this node's share of the steps */
CREATE OR REPLACE PROCEDURE demo.stt_plan(_args flow.callback_arguments_t) AS
$$
DECLARE
  _tree_nodes INT;
BEGIN
  SELECT count(*) INTO _tree_nodes
  FROM flow.flow_node
  WHERE flow = _args.flow AND node NOT LIKE '%\_report';

  CALL demo.push_n_steps(_args,
    ceil(demo.arg_int(_args, 'steps', 100000)::NUMERIC / greatest(1, _tree_nodes))::INT,
    jsonb_build_object('sleep_ms', demo.arg_num(_args, 'sleep_ms', 0)));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_stress_step_tree() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.stress_step_tree',
    jsonb_build_object('argument_schema', $s${
      "type": "object",
      "description": "dynamic steps over a 100 node tree",
      "properties": {
        "steps": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 100000, "description": "steps spread over the tree"},
        "sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 0, "description": "average sleep per unit of work (ms; 0 = SELECT 0)"},
        "jitter": {"type": "boolean", "default": true, "description": "randomize sleeps between 0 and 2x"},
        "fail_pct": {"type": "number", "minimum": 0, "maximum": 100, "default": 0, "description": "chance a unit of work fails (%)"}
      },
      "x-order": ["steps", "sleep_ms", "jitter", "fail_pct"],
      "additionalProperties": false
    }$s$::JSONB)
    || demo.tree_config('demo.stt', 10, 100));
END;
$cfg$ LANGUAGE plpgsql;


/* --- stress_async_select ----------------------------------------------------
 * The async per-task overhead test with no work at all: like
 * stress_async_insert, but each of the N tasks is a literal 'SELECT 0'.
 * Pushed straight onto the queue with async.push_tasks(), no flow steps
 * involved; a sensor waits for the batch to drain and a verify node checks
 * every task finished without failing.
 *   tasks (100000), target ("DEMO_WIDE"), priority (0)
 */
CREATE OR REPLACE PROCEDURE demo.sas_push(_args flow.callback_arguments_t) AS
$$
DECLARE
  _tasks BIGINT := demo.arg_int(_args, 'tasks', 100000);
  _target TEXT := COALESCE(demo.args(_args)->>'target', 'DEMO_WIDE');
  _priority INT := demo.arg_int(_args, 'priority', 0);
  _batch TEXT := 'sas-' || _args.flow_id;
  _chunk BIGINT := 10000;
  _lo BIGINT := 0;
BEGIN
  WHILE _lo < _tasks
  LOOP
    PERFORM async.push_tasks(
      array_agg(async.task(
        'SELECT 0',
        _target,
        jsonb_build_object('demo_batch', _batch),
        _priority)),
      _source := 'demo.stress_async_select')
    FROM generate_series(_lo + 1, least(_lo + _chunk, _tasks));

    _lo := _lo + _chunk;
  END LOOP;
END;
$$ LANGUAGE plpgsql;

/* sensor: defer until the batch has drained */
CREATE OR REPLACE PROCEDURE demo.sas_wait(_args flow.callback_arguments_t) AS
$$
BEGIN
  IF EXISTS (
    SELECT 1 FROM async.task_running
    WHERE task_data->>'demo_batch' = 'sas-' || _args.flow_id)
  THEN
    CALL flow.defer(_args, '1 second');
  END IF;
END;
$$ LANGUAGE plpgsql;

/* every task must have finished without failing */
CREATE OR REPLACE PROCEDURE demo.sas_verify(_args flow.callback_arguments_t) AS
$$
DECLARE
  _tasks BIGINT := demo.arg_int(_args, 'tasks', 100000);
  _done BIGINT;
  _failed BIGINT;
  _waited INT := 0;
BEGIN
  /* normally already drained (sas_wait); guards against a lost deferral on
   * pgasync versions without the reaper fix */
  CALL demo.await_batch('sas-' || _args.flow_id, _waited);

  SELECT count(*), count(*) FILTER (WHERE failed) INTO _done, _failed
  FROM async.task
  WHERE task_data->>'demo_batch' = 'sas-' || _args.flow_id;

  CALL demo.record_stress(_args, 'sas-' || _args.flow_id,
    format('%s of %s SELECT 0 tasks finished via async.push_tasks; %s%s', _done - _failed, _tasks,
      demo.push_rate('sas-' || _args.flow_id),
      CASE WHEN _waited > 0 THEN '; verify waited for drain' ELSE '' END));

  IF _done != _tasks OR _failed > 0
  THEN
    RAISE EXCEPTION 'demo: expected % SELECT 0 tasks to finish, % did (% failed)',
      _tasks, _done - _failed, _failed;
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_stress_async_select() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.stress_async_select', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "async per-task overhead with no work",
      "properties": {
        "tasks": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 100000, "description": "SELECT 0 tasks to push"},
        "priority": {"type": "integer", "default": 0, "description": "async task priority (lower runs first)"},
        "target": {"type": "string", "default": "DEMO_WIDE", "minLength": 1, "description": "async target the tasks run on"}
      },
      "x-order": ["tasks", "priority", "target"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.sas_push", "target": "SELF", "routine": "demo.sas_push"},
      {"node": "demo.sas_wait", "target": "SELF", "routine": "demo.sas_wait",
       "node_timeout": "30 minutes",
       "dependencies": [{"parent": "demo.sas_push"}]},
      {"node": "demo.sas_verify", "target": "SELF", "routine": "demo.sas_verify",
       "dependencies": [{"parent": "demo.sas_wait"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- stress_async_finish ----------------------------------------------------
 * stress_async_select for asynchronous finish: N tasks on DEMO_ASYNC, each
 * doing the least an asynchronous task can, announcing itself in an inbox as
 * a request to an outside service would.  Finisher sessions, running outside
 * the orchestrator like the services' callbacks, take tasks from the inbox
 * and finish each with its own async.finish() call and commit.  So every
 * task's completion goes through async.finish() from another session, which
 * is what this measures; and a callback can arrive before the orchestrator
 * has seen its task yield, which production sees too.
 *   tasks (100000), finishers (4), priority (0)
 */
CREATE TABLE IF NOT EXISTS demo.saf_inbox
(
  batch TEXT NOT NULL,
  task_id BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS saf_inbox_batch_idx ON demo.saf_inbox(batch);

/* a finisher: one top-level CALL per finisher task (on DEMO_WIDE, not SELF,
 * so long-running finishers don't hold the slots flow's own nodes need), so
 * it can commit after every finish.  Runs until the batch has drained.
 * Commits with synchronous_commit off (transaction-local: the worker
 * connection is reused for other tasks), so the finishers' own commit
 * flushes don't cap the rate: what's measured is the orchestrator.
 */
CREATE OR REPLACE PROCEDURE demo.saf_finisher(_batch TEXT) AS
$$
DECLARE
  _id BIGINT;
  _ids BIGINT[];
BEGIN
  LOOP
    WITH taken AS
    (
      DELETE FROM demo.saf_inbox
      WHERE ctid IN (
        SELECT ctid FROM demo.saf_inbox
        WHERE batch = _batch
        LIMIT 100
        FOR UPDATE SKIP LOCKED)
      RETURNING task_id
    )
    SELECT array_agg(task_id) INTO _ids FROM taken;

    IF _ids IS NULL
    THEN
      COMMIT;

      EXIT WHEN NOT EXISTS (
        SELECT 1 FROM async.task_running
        WHERE task_data->>'demo_batch' = _batch);

      PERFORM pg_sleep(0.01);
      CONTINUE;
    END IF;

    COMMIT;

    FOREACH _id IN ARRAY _ids
    LOOP
      PERFORM set_config('synchronous_commit', 'off', true);
      PERFORM async.finish(array[_id], 'FINISHED', NULL);
      COMMIT;
    END LOOP;
  END LOOP;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.saf_push(_args flow.callback_arguments_t) AS
$$
DECLARE
  _tasks BIGINT := demo.arg_int(_args, 'tasks', 100000);
  _finishers INT := demo.arg_int(_args, 'finishers', 4);
  _priority INT := demo.arg_int(_args, 'priority', 0);
  _batch TEXT := 'saf-' || _args.flow_id;
  _chunk BIGINT := 10000;
  _lo BIGINT := 0;
BEGIN
  PERFORM async.push_tasks(
    array_agg(async.task(
      format('CALL demo.saf_finisher(%L)', _batch),
      'DEMO_WIDE',
      jsonb_build_object('demo_batch', _batch || '-finishers'),
      _priority)),
    _source := 'demo.stress_async_finish')
  FROM generate_series(1, _finishers);

  WHILE _lo < _tasks
  LOOP
    PERFORM async.push_tasks(
      array_agg(async.task(
        format(
          'INSERT INTO demo.saf_inbox VALUES (%L, ##flow.TASK_ID##)', _batch),
        'DEMO_ASYNC',
        jsonb_build_object('demo_batch', _batch),
        _priority)),
      _source := 'demo.stress_async_finish')
    FROM generate_series(_lo + 1, least(_lo + _chunk, _tasks));

    _lo := _lo + _chunk;
  END LOOP;
END;
$$ LANGUAGE plpgsql;

/* sensor: defer until the batch and its finishers have drained */
CREATE OR REPLACE PROCEDURE demo.saf_wait(_args flow.callback_arguments_t) AS
$$
BEGIN
  IF EXISTS (
    SELECT 1 FROM async.task_running
    WHERE task_data->>'demo_batch' IN (
      'saf-' || _args.flow_id, 'saf-' || _args.flow_id || '-finishers'))
  THEN
    CALL flow.defer(_args, '1 second');
  END IF;
END;
$$ LANGUAGE plpgsql;

/* every task must have finished without failing */
CREATE OR REPLACE PROCEDURE demo.saf_verify(_args flow.callback_arguments_t) AS
$$
DECLARE
  _tasks BIGINT := demo.arg_int(_args, 'tasks', 100000);
  _batch TEXT := 'saf-' || _args.flow_id;
  _done BIGINT;
  _failed BIGINT;
  _waited INT := 0;
BEGIN
  CALL demo.await_batch(_batch, _waited);

  SELECT count(*), count(*) FILTER (WHERE failed) INTO _done, _failed
  FROM async.task
  WHERE task_data->>'demo_batch' = _batch;

  CALL demo.record_stress(_args, _batch,
    format('%s of %s asynchronous-finish tasks finished by %s outside finishers; %s%s',
      _done - _failed, _tasks, demo.arg_int(_args, 'finishers', 4),
      demo.push_rate(_batch),
      CASE WHEN _waited > 0 THEN '; verify waited for drain' ELSE '' END));

  IF _done != _tasks OR _failed > 0
  THEN
    RAISE EXCEPTION 'demo: expected % asynchronous-finish tasks to finish, % did (% failed)',
      _tasks, _done - _failed, _failed;
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_stress_async_finish() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.stress_async_finish', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "async per-task overhead for asynchronous finish",
      "properties": {
        "tasks": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 100000, "description": "asynchronous-finish tasks to push"},
        "finishers": {"type": "integer", "minimum": 1, "maximum": 30, "default": 4, "description": "outside sessions finishing them, one async.finish() and commit per task"},
        "priority": {"type": "integer", "default": 0, "description": "async task priority (lower runs first)"}
      },
      "x-order": ["tasks", "finishers", "priority"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.saf_push", "target": "SELF", "routine": "demo.saf_push"},
      {"node": "demo.saf_wait", "target": "SELF", "routine": "demo.saf_wait",
       "node_timeout": "30 minutes",
       "dependencies": [{"parent": "demo.saf_push"}]},
      {"node": "demo.saf_verify", "target": "SELF", "routine": "demo.saf_verify",
       "dependencies": [{"parent": "demo.saf_wait"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- stress_step_tree_select ------------------------------------------------
 * stress_step_tree with no work in the steps: the same 100 node, 10 level
 * tree and N dynamic steps, but every step calls demo.noop (PERFORM 0), the
 * closest a flow step gets to 'SELECT 0' (steps always CALL a routine).
 * Measures flow's own per-step overhead on top of async's.
 *   steps (100000, split evenly across the tree nodes)
 */
CREATE OR REPLACE PROCEDURE demo.configure_stress_step_tree_select() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.stress_step_tree_select',
    jsonb_build_object('argument_schema', $s${
      "type": "object",
      "description": "flow per-step overhead",
      "properties": {
        "steps": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 100000, "description": "PERFORM 0 steps spread over the tree"}
      },
      "x-order": ["steps"],
      "additionalProperties": false
    }$s$::JSONB)
    ||
    demo.tree_config('demo.sts', 10, 100, 'demo.noop'));
END;
$cfg$ LANGUAGE plpgsql;


/* --- stress_queue -----------------------------------------------------------
 * Queue mode end to end: N tasks without a query are pushed to a queue
 * target, a node starts `consumers` consumer steps, and each consumer claims
 * batches with CALL async.get_tasks_wait() (committing between claims, so it
 * never holds a snapshot while waiting) until the batch is drained.  In ack
 * mode each batch is acknowledged with async.finish().  The verify node checks
 * every task was delivered exactly once, nothing is left unfinished or failed,
 * and the target's pool tracker is back to zero.
 *   tasks (100000), consumers (4, at most 32), batch (500),
 *   mode ("ack": DEMO_QUEUE_ACK, fetch and acknowledge;
 *         "fetch": DEMO_QUEUE_FETCH, fetch and forget)
 */
CREATE UNLOGGED TABLE IF NOT EXISTS demo.queue_log
(
  flow_id BIGINT NOT NULL,
  task_id BIGINT NOT NULL,
  consumer INT,
  got_at TIMESTAMPTZ DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS queue_log_flow_idx ON demo.queue_log(flow_id);

CREATE OR REPLACE FUNCTION demo.sq_target(_args flow.callback_arguments_t)
  RETURNS TEXT AS
$$
  SELECT CASE COALESCE(demo.args(_args)->>'mode', 'ack')
    WHEN 'fetch' THEN 'DEMO_QUEUE_FETCH'
    ELSE 'DEMO_QUEUE_ACK'
  END;
$$ LANGUAGE SQL STABLE;

CREATE OR REPLACE PROCEDURE demo.sq_push(_args flow.callback_arguments_t) AS
$$
DECLARE
  _tasks BIGINT := demo.arg_int(_args, 'tasks', 100000);
  _target TEXT := demo.sq_target(_args);
  _chunk BIGINT := 10000;
  _lo BIGINT := 0;
BEGIN
  WHILE _lo < _tasks
  LOOP
    PERFORM async.push_tasks(
      array_agg(async.task(
        NULL,
        _target,
        jsonb_build_object('demo_batch', 'sq-' || _args.flow_id, 'i', i))),
      _source := 'demo.stress_queue')
    FROM generate_series(_lo + 1, least(_lo + _chunk, _tasks)) i;

    _lo := _lo + _chunk;
  END LOOP;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.sq_plan(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.push_n_steps(_args, least(32, greatest(1, demo.arg_int(_args, 'consumers', 4))));
END;
$$ LANGUAGE plpgsql;

/* one consumer: claim, log, (acknowledge), commit, until the batch is done */
CREATE OR REPLACE PROCEDURE demo.sq_consume(_args flow.callback_arguments_t) AS
$$
DECLARE
  _target TEXT := demo.sq_target(_args);
  _batch INT := demo.arg_int(_args, 'batch', 500);
  _ack BOOL := _target = 'DEMO_QUEUE_ACK';
  _key TEXT := 'sq-' || _args.flow_id;
  _consumer INT := (_args.step_arguments->>'i')::INT;
  _started TIMESTAMPTZ := clock_timestamp();
  _t JSONB;
  _ids BIGINT[];
BEGIN
  LOOP
    _t := NULL;
    CALL async.get_tasks_wait(_target, _batch, '1 second', _t);

    IF _t IS NOT NULL
    THEN
      _ids := ARRAY(SELECT (e->>'task_id')::BIGINT FROM jsonb_array_elements(_t) e);

      INSERT INTO demo.queue_log(flow_id, task_id, consumer)
      SELECT _args.flow_id, unnest(_ids), _consumer;

      IF _ack
      THEN
        PERFORM async.finish(_ids, 'FINISHED', NULL);
      END IF;
    END IF;

    COMMIT;

    /* done once nothing from this run is left unfinished (one seq scan of
     * task_running, only when idle) */
    EXIT WHEN _t IS NULL AND NOT EXISTS (
      SELECT 1 FROM async.task_running
      WHERE source = 'demo.stress_queue' AND task_data->>'demo_batch' = _key);

    IF clock_timestamp() - _started > '30 minutes'::INTERVAL
    THEN
      RAISE EXCEPTION 'demo: consumer % gave up after 30 minutes', _consumer;
    END IF;
  END LOOP;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.sq_verify(_args flow.callback_arguments_t) AS
$$
DECLARE
  _tasks BIGINT := demo.arg_int(_args, 'tasks', 100000);
  _target TEXT := demo.sq_target(_args);
  _key TEXT := 'sq-' || _args.flow_id;
  _received BIGINT;
  _distinct BIGINT;
  _unfinished BIGINT;
  _failed BIGINT;
  _tracker INT;
  _pool_tasks BIGINT;
  _waited INT := 0;
BEGIN
  SELECT count(*), count(DISTINCT task_id) INTO _received, _distinct
  FROM demo.queue_log WHERE flow_id = _args.flow_id;

  SELECT
    count(*) FILTER (WHERE processed IS NULL),
    count(*) FILTER (WHERE failed)
  INTO _unfinished, _failed
  FROM async.task
  WHERE source = 'demo.stress_queue' AND task_data->>'demo_batch' = _key;

  /* the tracker is released by the orchestrator (internal query / finish);
   * give it a few cycles, then it must match what is still in the pool */
  LOOP
    SELECT workers INTO _tracker
    FROM async.concurrency_pool_tracker WHERE concurrency_pool = _target;

    SELECT count(*) INTO _pool_tasks
    FROM async.task_running
    WHERE concurrency_pool = _target AND consumed IS NOT NULL;

    EXIT WHEN COALESCE(_tracker, 0) = _pool_tasks OR _waited >= 50;
    COMMIT;
    PERFORM pg_sleep(0.1);
    _waited := _waited + 1;
  END LOOP;

  CALL demo.record_stress(_args, _key,
    format('%s mode, %s consumers: %s delivered (%s distinct) of %s, %s unfinished, %s failed, tracker %s for %s dispatched; %s',
      COALESCE(demo.args(_args)->>'mode', 'ack'), demo.arg_int(_args, 'consumers', 4),
      _received, _distinct, _tasks, _unfinished, _failed,
      COALESCE(_tracker, 0), _pool_tasks, demo.push_rate(_key)));

  IF _received != _tasks OR _distinct != _tasks OR _unfinished > 0 OR _failed > 0
    OR COALESCE(_tracker, 0) != _pool_tasks
  THEN
    RAISE EXCEPTION 'demo: queue check failed: % delivered (% distinct) of %, % unfinished, % failed, tracker % vs % dispatched',
      _received, _distinct, _tasks, _unfinished, _failed, COALESCE(_tracker, 0), _pool_tasks;
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_stress_queue() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.stress_queue', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "queue mode throughput",
      "properties": {
        "tasks": {"type": "integer", "minimum": 1, "maximum": 10000000,
                  "default": 100000, "description": "tasks to queue"},
        "consumers": {"type": "integer", "minimum": 1, "maximum": 32,
                      "default": 4, "description": "concurrent get_tasks_wait() loops"},
        "batch": {"type": "integer", "minimum": 1, "maximum": 10000,
                  "default": 500, "description": "tasks claimed per get_tasks_wait() call"},
        "mode": {"enum": ["ack", "fetch"], "default": "ack",
                 "description": "ack: async.finish() each task; fetch: fetch and forget"}
      },
      "x-order": ["tasks", "consumers", "batch", "mode"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.sq_push", "target": "SELF", "routine": "demo.sq_push"},
      {"node": "demo.sq_consumers", "target": "DEMO_WIDE",
       "node_routine": "demo.sq_plan", "step_routine": "demo.sq_consume",
       "node_timeout": "35 minutes", "step_timeout": "35 minutes",
       "dependencies": [{"parent": "demo.sq_push"}]},
      {"node": "demo.sq_verify", "target": "SELF", "routine": "demo.sq_verify",
       "dependencies": [{"parent": "demo.sq_consumers"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* ===========================================================================
 * COMMON ORCHESTRATION PROBLEMS (real SQL on synthetic data in demo_wh)
 * ======================================================================== */

/* --- warehouse objects ---------------------------------------------------- */

/* "upstream" operational system */
CREATE TABLE IF NOT EXISTS demo_wh.src_customer
(
  customer_id INT PRIMARY KEY,
  name TEXT NOT NULL,
  region TEXT NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS demo_wh.src_order
(
  order_id BIGSERIAL PRIMARY KEY,
  customer_id INT,
  order_ts TIMESTAMPTZ NOT NULL,
  amount NUMERIC(12,2) NOT NULL,
  status TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS src_order_ts_idx ON demo_wh.src_order(order_ts);

/* staging (unlogged: rebuilt every run) */
CREATE UNLOGGED TABLE IF NOT EXISTS demo_wh.stg_customer (LIKE demo_wh.src_customer);
CREATE UNLOGGED TABLE IF NOT EXISTS demo_wh.stg_order (LIKE demo_wh.src_order);

/* warehouse */
CREATE TABLE IF NOT EXISTS demo_wh.dim_customer
(
  customer_id INT PRIMARY KEY,
  name TEXT NOT NULL,
  region TEXT NOT NULL,
  loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS demo_wh.fact_order
(
  order_id BIGINT PRIMARY KEY,
  customer_id INT NOT NULL,
  order_day DATE NOT NULL,
  amount NUMERIC(12,2) NOT NULL,
  status TEXT NOT NULL,
  loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS fact_order_day_idx ON demo_wh.fact_order(order_day);

CREATE TABLE IF NOT EXISTS demo_wh.etl_run_log
(
  flow_id BIGINT PRIMARY KEY,
  finished TIMESTAMPTZ NOT NULL DEFAULT now(),
  orders_loaded BIGINT,
  customers_loaded BIGINT,
  notes TEXT
);

/* reporting marts */
CREATE MATERIALIZED VIEW IF NOT EXISTS demo_wh.mv_daily_sales AS
  SELECT order_day, count(*) AS orders, sum(amount) AS revenue
  FROM demo_wh.fact_order
  WHERE status != 'cancelled'
  GROUP BY order_day
WITH NO DATA;

CREATE MATERIALIZED VIEW IF NOT EXISTS demo_wh.mv_monthly_sales AS
  SELECT date_trunc('month', order_day)::DATE AS month,
    sum(orders) AS orders, sum(revenue) AS revenue
  FROM demo_wh.mv_daily_sales
  GROUP BY 1
WITH NO DATA;

CREATE MATERIALIZED VIEW IF NOT EXISTS demo_wh.mv_region_daily AS
  SELECT f.order_day, c.region, count(*) AS orders, sum(f.amount) AS revenue
  FROM demo_wh.fact_order f
  JOIN demo_wh.dim_customer c USING (customer_id)
  WHERE f.status != 'cancelled'
  GROUP BY 1, 2
WITH NO DATA;

CREATE MATERIALIZED VIEW IF NOT EXISTS demo_wh.mv_customer_ltv AS
  SELECT customer_id, count(*) AS orders, sum(amount) AS lifetime_value,
    max(order_day) AS last_order_day
  FROM demo_wh.fact_order
  WHERE status != 'cancelled'
  GROUP BY 1
WITH NO DATA;

CREATE TABLE IF NOT EXISTS demo_wh.dashboard_snapshot
(
  flow_id BIGINT PRIMARY KEY,
  taken TIMESTAMPTZ NOT NULL DEFAULT now(),
  revenue_30d NUMERIC,
  orders_30d BIGINT,
  top_region TEXT,
  customers_with_orders BIGINT
);


/* --- etl_nightly ------------------------------------------------------------
 * Classic nightly load:
 *
 *   generate_source -> extract_customers -+-> validate -> load_dim ----+
 *                   -> extract_orders ----+               load_fact <--+
 *                                                          (1 step per day)
 *   load_fact -> refresh_marts --------------+-> publish
 *             -> analyze (failure tolerated) +
 *
 *   orders (20000)  new source orders generated per run
 *   max_source_orders (200000)  the simulated source keeps only the newest rows
 *   days (14)       extraction window, one load step per day
 *   customers (500)
 *   inject_bad_rows (false)  orphan orders in this run's extract: the DQ gate fails
 *
 * Staging tables are shared, as in most real warehouses: run one etl_nightly
 * at a time (concurrent runs truncate each other's staging).
 *   step_sleep_ms (0)        slow each per-day load step down
 */
CREATE OR REPLACE PROCEDURE demo.etl_generate_source(_args flow.callback_arguments_t) AS
$$
DECLARE
  _customers INT := demo.arg_int(_args, 'customers', 500);
  _orders INT := demo.arg_int(_args, 'orders', 20000);
  _days INT := demo.arg_int(_args, 'days', 14);
BEGIN
  CALL demo.pace(_args);
  INSERT INTO demo_wh.src_customer(customer_id, name, region, updated_at)
  SELECT
    c,
    'Customer ' || c,
    (array['north', 'south', 'east', 'west', 'central'])[1 + (c % 5)],
    now() - (random() * interval '30 days')
  FROM generate_series(1, _customers) c
  ON CONFLICT (customer_id) DO UPDATE SET
    updated_at = CASE WHEN random() < 0.05 THEN now() ELSE src_customer.updated_at END;

  INSERT INTO demo_wh.src_order(customer_id, order_ts, amount, status)
  SELECT
    1 + floor(random() * _customers)::INT,
    now() - random() * make_interval(days => _days),
    round((5 + random() * 495)::NUMERIC, 2),
    (array['paid', 'paid', 'paid', 'shipped', 'cancelled'])[1 + floor(random() * 5)::INT]
  FROM generate_series(1, _orders);

  /* keep the simulated source bounded (newest max_source_orders rows) */
  DELETE FROM demo_wh.src_order
  WHERE order_id <= (SELECT max(order_id) FROM demo_wh.src_order)
    - demo.arg_int(_args, 'max_source_orders', 200000);
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.etl_extract_customers(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.pace(_args);
  TRUNCATE demo_wh.stg_customer;
  INSERT INTO demo_wh.stg_customer SELECT * FROM demo_wh.src_customer;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.etl_extract_orders(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.pace(_args);
  TRUNCATE demo_wh.stg_order;
  INSERT INTO demo_wh.stg_order
  SELECT * FROM demo_wh.src_order
  WHERE order_ts >= now() - make_interval(days => demo.arg_int(_args, 'days', 14));

  /* simulate a bad upstream extract: orphan orders, for this run only */
  IF COALESCE((demo.args(_args)->>'inject_bad_rows')::BOOL, false)
  THEN
    INSERT INTO demo_wh.stg_order(order_id, customer_id, order_ts, amount, status)
    SELECT -g, NULL, now() - interval '1 hour', 1, 'paid'
    FROM generate_series(1, 25) g;
  END IF;
END;
$$ LANGUAGE plpgsql;

/* data quality gate: fails the run (and everything downstream) on bad data */
CREATE OR REPLACE PROCEDURE demo.etl_validate(_args flow.callback_arguments_t) AS
$$
DECLARE
  _orphans BIGINT;
  _orders BIGINT;
BEGIN
  CALL demo.pace(_args);
  SELECT count(*) INTO _orders FROM demo_wh.stg_order;
  IF _orders = 0
  THEN
    RAISE EXCEPTION 'demo dq: no orders extracted';
  END IF;

  SELECT count(*) INTO _orphans
  FROM demo_wh.stg_order o
  LEFT JOIN demo_wh.stg_customer c USING (customer_id)
  WHERE c.customer_id IS NULL;

  IF _orphans > 0
  THEN
    RAISE EXCEPTION 'demo dq: % of % staged orders reference unknown customers', _orphans, _orders;
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.etl_load_dim(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.pace(_args);
  INSERT INTO demo_wh.dim_customer(customer_id, name, region)
  SELECT customer_id, name, region FROM demo_wh.stg_customer
  ON CONFLICT (customer_id) DO UPDATE SET
    name = excluded.name,
    region = excluded.region,
    loaded_at = now()
  WHERE (dim_customer.name, dim_customer.region)
    IS DISTINCT FROM (excluded.name, excluded.region);
END;
$$ LANGUAGE plpgsql;

/* node: one step per order day present in staging */
CREATE OR REPLACE PROCEDURE demo.etl_plan_fact(_args flow.callback_arguments_t) AS
$$
DECLARE
  _days JSONB[];
BEGIN
  CALL demo.pace(_args);
  SELECT array_agg(jsonb_build_object('day', d) ORDER BY d) INTO _days
  FROM (SELECT DISTINCT order_ts::DATE AS d FROM demo_wh.stg_order) q;

  IF _days IS NOT NULL
  THEN
    CALL flow.push_steps(_args.flow_id, _args.node, _days);
  END IF;
END;
$$ LANGUAGE plpgsql;

/* step: idempotent per-day merge (delete + insert) */
CREATE OR REPLACE PROCEDURE demo.etl_load_fact_day(_args flow.callback_arguments_t) AS
$$
DECLARE
  _day DATE := (_args.step_arguments->>'day')::DATE;
BEGIN
  CALL demo.pace(_args, 0.5);
  CALL demo.sleep_ms(demo.arg_num(_args, 'step_sleep_ms', 0));

  DELETE FROM demo_wh.fact_order WHERE order_day = _day;

  INSERT INTO demo_wh.fact_order(order_id, customer_id, order_day, amount, status)
  SELECT order_id, customer_id, order_ts::DATE, amount, status
  FROM demo_wh.src_order
  WHERE order_ts >= _day AND order_ts < _day + 1;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.etl_refresh_marts(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.pace(_args);
  REFRESH MATERIALIZED VIEW demo_wh.mv_daily_sales;
  REFRESH MATERIALIZED VIEW demo_wh.mv_region_daily;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.etl_analyze(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.pace(_args);
  ANALYZE demo_wh.dim_customer;
  ANALYZE demo_wh.fact_order;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.etl_publish(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.pace(_args);
  INSERT INTO demo_wh.etl_run_log(flow_id, orders_loaded, customers_loaded, notes)
  SELECT _args.flow_id,
    (SELECT count(*) FROM demo_wh.stg_order),
    (SELECT count(*) FROM demo_wh.stg_customer),
    'published'
  ON CONFLICT (flow_id) DO UPDATE SET finished = now(), notes = 'republished';
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_etl_nightly() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.etl_nightly', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "nightly ETL over synthetic orders",
      "properties": {
        "orders": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 20000, "description": "orders to generate"},
        "days": {"type": "integer", "minimum": 1, "maximum": 366, "default": 14, "description": "days of orders (one fact load step per day)"},
        "customers": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 500, "description": "customers to generate"},
        "max_source_orders": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 200000, "description": "cap on the source table"},
        "inject_bad_rows": {"type": "boolean", "default": false, "description": "add rows that fail the data quality gate"},
        "step_sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 0, "description": "extra sleep per fact load step (ms)"},
        "pace_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 2500, "description": "average time each node takes, to watch it in the console (ms; steps take half; 0 = full speed)"}
      },
      "x-order": ["orders", "days", "customers", "max_source_orders", "inject_bad_rows", "step_sleep_ms", "pace_ms"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.etl_generate_source", "target": "SELF", "routine": "demo.etl_generate_source"},
      {"node": "demo.etl_extract_customers", "target": "SELF", "routine": "demo.etl_extract_customers",
       "dependencies": [{"parent": "demo.etl_generate_source"}]},
      {"node": "demo.etl_extract_orders", "target": "SELF", "routine": "demo.etl_extract_orders",
       "dependencies": [{"parent": "demo.etl_generate_source"}]},
      {"node": "demo.etl_validate", "target": "SELF", "routine": "demo.etl_validate",
       "dependencies": [{"parent": "demo.etl_extract_customers"}, {"parent": "demo.etl_extract_orders"}]},
      {"node": "demo.etl_load_dim", "target": "SELF", "routine": "demo.etl_load_dim",
       "dependencies": [{"parent": "demo.etl_validate"}]},
      {"node": "demo.etl_load_fact", "target": "DEMO_WIDE",
       "node_routine": "demo.etl_plan_fact", "step_routine": "demo.etl_load_fact_day",
       "dependencies": [{"parent": "demo.etl_load_dim"}]},
      {"node": "demo.etl_refresh_marts", "target": "SELF", "routine": "demo.etl_refresh_marts",
       "dependencies": [{"parent": "demo.etl_load_fact"}]},
      {"node": "demo.etl_analyze", "target": "SELF", "routine": "demo.etl_analyze",
       "dependencies": [{"parent": "demo.etl_load_fact"}]},
      {"node": "demo.etl_publish", "target": "SELF", "routine": "demo.etl_publish",
       "dependencies": [{"parent": "demo.etl_refresh_marts"},
                        {"parent": "demo.etl_analyze", "continue_on_failure": true}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- matview_refresh --------------------------------------------------------
 * Materialized views that depend on each other must refresh in order; the
 * independent ones run in parallel, then a dashboard snapshot is taken.
 *
 *   daily_sales -> monthly_sales -+
 *   region_daily -----------------+-> snapshot
 *   customer_ltv -----------------+
 *
 *   sleep_ms (0)  extra delay per refresh, to make the ordering visible
 */
CREATE OR REPLACE PROCEDURE demo.mv_refresh(_args flow.callback_arguments_t) AS
$$
DECLARE
  _mv TEXT := 'demo_wh.' || replace(split_part(_args.node, '.', 2), 'mvr_', 'mv_');
BEGIN
  CALL demo.pace(_args);
  CALL demo.sleep_ms(demo.arg_num(_args, 'sleep_ms', 0));
  EXECUTE 'REFRESH MATERIALIZED VIEW ' || _mv;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.mv_snapshot(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.pace(_args);
  INSERT INTO demo_wh.dashboard_snapshot(
    flow_id, revenue_30d, orders_30d, top_region, customers_with_orders)
  SELECT
    _args.flow_id,
    (SELECT sum(revenue) FROM demo_wh.mv_daily_sales WHERE order_day > current_date - 30),
    (SELECT sum(orders) FROM demo_wh.mv_daily_sales WHERE order_day > current_date - 30),
    (SELECT region FROM demo_wh.mv_region_daily GROUP BY region ORDER BY sum(revenue) DESC NULLS LAST LIMIT 1),
    (SELECT count(*) FROM demo_wh.mv_customer_ltv)
  ON CONFLICT (flow_id) DO NOTHING;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_matview_refresh() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.matview_refresh', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "refresh materialized views in dependency order",
      "properties": {
        "sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 0, "description": "extra sleep per refresh (ms)"},
        "pace_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 5000, "description": "average time each node takes, to watch it in the console (ms; steps take half; 0 = full speed)"}
      },
      "x-order": ["sleep_ms", "pace_ms"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.mvr_daily_sales", "target": "SELF", "routine": "demo.mv_refresh"},
      {"node": "demo.mvr_monthly_sales", "target": "SELF", "routine": "demo.mv_refresh",
       "dependencies": [{"parent": "demo.mvr_daily_sales"}]},
      {"node": "demo.mvr_region_daily", "target": "SELF", "routine": "demo.mv_refresh"},
      {"node": "demo.mvr_customer_ltv", "target": "SELF", "routine": "demo.mv_refresh"},
      {"node": "demo.mvr_snapshot", "target": "SELF", "routine": "demo.mv_snapshot",
       "dependencies": [{"parent": "demo.mvr_monthly_sales"}, {"parent": "demo.mvr_region_daily"},
                        {"parent": "demo.mvr_customer_ltv"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- partition_maintenance --------------------------------------------------
 * Daily-partitioned event table: make sure partitions exist ahead of time
 * (one step per day), ingest today's events, drop partitions past retention
 * (one step per expired partition, planned at run time), then analyze.
 *
 *   ensure_parent -> create_partitions -> ingest_today --+-> analyze
 *                 -> drop_expired ------------------------+
 *
 *   history_days (21)  past days to (re)create, so retention has work to do
 *   days_ahead (7), retain_days (14), rows (5000) events ingested for today
 */
CREATE OR REPLACE PROCEDURE demo.pm_ensure_parent(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.pace(_args);
  CREATE TABLE IF NOT EXISTS demo_wh.event
  (
    event_id BIGSERIAL,
    event_day DATE NOT NULL,
    kind TEXT NOT NULL,
    payload JSONB
  ) PARTITION BY RANGE (event_day);
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.pm_plan_partitions(_args flow.callback_arguments_t) AS
$$
DECLARE
  _steps JSONB[];
BEGIN
  CALL demo.pace(_args);
  SELECT array_agg(jsonb_build_object('day', d::DATE) ORDER BY d) INTO _steps
  FROM generate_series(
    current_date - demo.arg_int(_args, 'history_days', 21),
    current_date + demo.arg_int(_args, 'days_ahead', 7),
    interval '1 day') d;

  CALL flow.push_steps(_args.flow_id, _args.node, _steps);
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.pm_create_partition(_args flow.callback_arguments_t) AS
$$
DECLARE
  _day DATE := (_args.step_arguments->>'day')::DATE;
BEGIN
  CALL demo.pace(_args, 0.5);
  EXECUTE format(
    'CREATE TABLE IF NOT EXISTS demo_wh.%I PARTITION OF demo_wh.event '
    'FOR VALUES FROM (%L) TO (%L)',
    'event_' || to_char(_day, 'YYYYMMDD'), _day, _day + 1);
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.pm_ingest_today(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.pace(_args);
  INSERT INTO demo_wh.event(event_day, kind, payload)
  SELECT
    current_date,
    (array['click', 'view', 'purchase', 'signup'])[1 + floor(random() * 4)::INT],
    jsonb_build_object('n', g)
  FROM generate_series(1, demo.arg_int(_args, 'rows', 5000)) g;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.pm_plan_drop(_args flow.callback_arguments_t) AS
$$
DECLARE
  _steps JSONB[];
BEGIN
  CALL demo.pace(_args);
  SELECT array_agg(jsonb_build_object('partition', c.relname) ORDER BY c.relname)
  INTO _steps
  FROM pg_inherits i
  JOIN pg_class c ON c.oid = i.inhrelid
  WHERE
    i.inhparent = 'demo_wh.event'::REGCLASS
    AND c.relname ~ '^event_[0-9]{8}$'
    AND to_date(substr(c.relname, 7), 'YYYYMMDD')
      < current_date - demo.arg_int(_args, 'retain_days', 14);

  /* nothing expired: no steps, the node simply completes */
  IF _steps IS NOT NULL
  THEN
    CALL flow.push_steps(_args.flow_id, _args.node, _steps);
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.pm_drop_partition(_args flow.callback_arguments_t) AS
$$
DECLARE
  _part TEXT := _args.step_arguments->>'partition';
BEGIN
  CALL demo.pace(_args, 0.5);
  IF to_regclass('demo_wh.' || quote_ident(_part)) IS NOT NULL
  THEN
    EXECUTE format('ALTER TABLE demo_wh.event DETACH PARTITION demo_wh.%I', _part);
    EXECUTE format('DROP TABLE demo_wh.%I', _part);
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.pm_analyze(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.pace(_args);
  ANALYZE demo_wh.event;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_partition_maintenance() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.partition_maintenance', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "daily partition maintenance",
      "properties": {
        "days_ahead": {"type": "integer", "minimum": 0, "maximum": 366, "default": 7, "description": "partitions to create ahead"},
        "history_days": {"type": "integer", "minimum": 0, "maximum": 3660, "default": 21, "description": "days of history to create on first run"},
        "retain_days": {"type": "integer", "minimum": 1, "maximum": 3660, "default": 14, "description": "drop partitions older than this"},
        "rows": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 5000, "description": "rows to ingest into today's partition"},
        "pace_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 3000, "description": "average time each node takes, to watch it in the console (ms; steps take half; 0 = full speed)"}
      },
      "x-order": ["days_ahead", "history_days", "retain_days", "rows", "pace_ms"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.pm_ensure_parent", "target": "SELF", "routine": "demo.pm_ensure_parent"},
      {"node": "demo.pm_create_partitions", "target": "SELF",
       "node_routine": "demo.pm_plan_partitions", "step_routine": "demo.pm_create_partition",
       "dependencies": [{"parent": "demo.pm_ensure_parent"}]},
      {"node": "demo.pm_ingest_today", "target": "SELF", "routine": "demo.pm_ingest_today",
       "dependencies": [{"parent": "demo.pm_create_partitions"}]},
      {"node": "demo.pm_drop_expired", "target": "SELF",
       "node_routine": "demo.pm_plan_drop", "step_routine": "demo.pm_drop_partition",
       "dependencies": [{"parent": "demo.pm_create_partitions"}]},
      {"node": "demo.pm_analyze", "target": "SELF", "routine": "demo.pm_analyze",
       "dependencies": [{"parent": "demo.pm_ingest_today"}, {"parent": "demo.pm_drop_expired"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- backfill_chunked -------------------------------------------------------
 * Backfill a new column on a large table in key-range chunks so no single
 * transaction is huge, then verify and enforce NOT NULL.
 *
 *   prepare -> plan_chunks (1 step per chunk, on DEMO_WIDE) -> verify -> enforce
 *
 *   rows (200000), chunk (10000), sleep_ms (0) per chunk
 */
CREATE OR REPLACE PROCEDURE demo.bf_prepare(_args flow.callback_arguments_t) AS
$$
DECLARE
  _rows INT := demo.arg_int(_args, 'rows', 200000);
BEGIN
  CALL demo.pace(_args);
  CREATE TABLE IF NOT EXISTS demo_wh.account
  (
    account_id BIGINT PRIMARY KEY,
    balance NUMERIC(14,2) NOT NULL,
    balance_cents BIGINT
  );

  IF (SELECT count(*) FROM demo_wh.account) != _rows
  THEN
    TRUNCATE demo_wh.account;
    INSERT INTO demo_wh.account(account_id, balance)
    SELECT g, round((random() * 10000)::NUMERIC, 2)
    FROM generate_series(1, _rows) g;
  END IF;

  /* reset so every run has the full backfill to do */
  ALTER TABLE demo_wh.account ALTER COLUMN balance_cents DROP NOT NULL;
  UPDATE demo_wh.account SET balance_cents = NULL WHERE balance_cents IS NOT NULL;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.bf_plan_chunks(_args flow.callback_arguments_t) AS
$$
DECLARE
  _chunk INT := demo.arg_int(_args, 'chunk', 10000);
  _steps JSONB[];
BEGIN
  CALL demo.pace(_args);
  SELECT array_agg(jsonb_build_object('from', lo, 'to', lo + _chunk - 1) ORDER BY lo)
  INTO _steps
  FROM generate_series(
    (SELECT min(account_id) FROM demo_wh.account),
    (SELECT max(account_id) FROM demo_wh.account),
    _chunk) lo;

  IF _steps IS NOT NULL
  THEN
    CALL flow.push_steps(_args.flow_id, _args.node, _steps);
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.bf_chunk(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.pace(_args, 0.5);
  CALL demo.sleep_ms(demo.arg_num(_args, 'sleep_ms', 0));
  UPDATE demo_wh.account
  SET balance_cents = (balance * 100)::BIGINT
  WHERE
    account_id BETWEEN (_args.step_arguments->>'from')::BIGINT
      AND (_args.step_arguments->>'to')::BIGINT
    AND balance_cents IS NULL;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.bf_verify(_args flow.callback_arguments_t) AS
$$
DECLARE
  _missing BIGINT;
BEGIN
  CALL demo.pace(_args);
  SELECT count(*) INTO _missing FROM demo_wh.account WHERE balance_cents IS NULL;
  IF _missing > 0
  THEN
    RAISE EXCEPTION 'demo backfill: % rows still missing balance_cents', _missing;
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.bf_enforce(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.pace(_args);
  ALTER TABLE demo_wh.account ALTER COLUMN balance_cents SET NOT NULL;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_backfill_chunked() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.backfill_chunked', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "chunked backfill of a new column",
      "properties": {
        "rows": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 200000, "description": "rows in the table"},
        "chunk": {"type": "integer", "minimum": 1, "maximum": 10000000, "default": 10000, "description": "rows per chunk step"},
        "sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 0, "description": "extra sleep per chunk (ms)"},
        "pace_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 4000, "description": "average time each node takes, to watch it in the console (ms; steps take half; 0 = full speed)"}
      },
      "x-order": ["rows", "chunk", "sleep_ms", "pace_ms"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.bf_prepare", "target": "SELF", "routine": "demo.bf_prepare"},
      {"node": "demo.bf_backfill", "target": "DEMO_WIDE",
       "node_routine": "demo.bf_plan_chunks", "step_routine": "demo.bf_chunk",
       "dependencies": [{"parent": "demo.bf_prepare"}]},
      {"node": "demo.bf_verify", "target": "SELF", "routine": "demo.bf_verify",
       "dependencies": [{"parent": "demo.bf_backfill"}]},
      {"node": "demo.bf_enforce", "target": "SELF", "routine": "demo.bf_enforce",
       "dependencies": [{"parent": "demo.bf_verify"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- tenant_fanout ----------------------------------------------------------
 * Multi-tenant processing: one child flow per tenant (steps_to_flow), each
 * extract -> transform -> load.  Tenants run concurrently up to the
 * DEMO_ASYNC limit; a summary records per-tenant outcomes.  Note: the library
 * marks the parent step finished even when a child flow fails, so the summary
 * reads the child flow statuses.
 *
 *   tenants (12), fail_tenant (none, e.g. "t03"), sleep_ms (300) per stage
 */
CREATE TABLE IF NOT EXISTS demo_wh.tenant_sync_log
(
  flow_id BIGINT,
  tenant TEXT,
  stage TEXT,
  done TIMESTAMPTZ DEFAULT clock_timestamp(),
  PRIMARY KEY (flow_id, tenant, stage)
);

CREATE OR REPLACE PROCEDURE demo.tf_list_tenants(_args flow.callback_arguments_t) AS
$$
DECLARE
  _steps JSONB[] := array(
    SELECT jsonb_strip_nulls(jsonb_build_object(
      'tenant', 't' || lpad(t::TEXT, 2, '0'),
      'fail_tenant', demo.args(_args)->>'fail_tenant',
      'sleep_ms', demo.arg_num(_args, 'sleep_ms', 300)))
    FROM generate_series(1, demo.arg_int(_args, 'tenants', 12)) t);
BEGIN
  CALL flow.push_steps(_args.flow_id, _args.node, _steps);
END;
$$ LANGUAGE plpgsql;

/* used by every stage of the child flow */
CREATE OR REPLACE PROCEDURE demo.tenant_stage(_args flow.callback_arguments_t) AS
$$
DECLARE
  _tenant TEXT := _args.flow_arguments->>'tenant';
BEGIN
  CALL demo.sleep_ms(demo.arg_num(_args, 'sleep_ms', 300));

  IF _tenant = _args.flow_arguments->>'fail_tenant' AND _args.node = 'demo.ts_transform'
  THEN
    RAISE EXCEPTION 'demo: tenant % has malformed source data', _tenant;
  END IF;

  INSERT INTO demo_wh.tenant_sync_log(flow_id, tenant, stage)
  VALUES (_args.flow_id, _tenant, _args.node)
  ON CONFLICT DO NOTHING;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.tf_summarize(_args flow.callback_arguments_t) AS
$$
DECLARE
  r RECORD;
BEGIN
  SELECT
    count(*) AS children,
    count(*) FILTER (WHERE count_failed_nodes > 0) AS failed,
    string_agg(arguments->>'tenant', ', ' ORDER BY flow_id)
      FILTER (WHERE count_failed_nodes > 0) AS failed_tenants
  INTO r
  FROM flow.flow
  WHERE parent_flow_id = _args.flow_id;

  PERFORM async.log(format('demo tenant_fanout #%s: %s tenants, %s failed%s',
    _args.flow_id, r.children, r.failed,
    COALESCE(' (' || r.failed_tenants || ')', '')));

  IF r.failed > 0 AND COALESCE((demo.args(_args)->>'fail_on_tenant_error')::BOOL, true)
  THEN
    RAISE EXCEPTION 'demo: % of % tenants failed: %', r.failed, r.children, r.failed_tenants;
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_tenant_sync() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.tenant_sync', $j$
  {
    "nodes": [
      {"node": "demo.ts_extract", "target": "SELF", "routine": "demo.tenant_stage"},
      {"node": "demo.ts_transform", "target": "SELF", "routine": "demo.tenant_stage",
       "dependencies": [{"parent": "demo.ts_extract"}]},
      {"node": "demo.ts_load", "target": "SELF", "routine": "demo.tenant_stage",
       "dependencies": [{"parent": "demo.ts_transform"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_tenant_fanout() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.tenant_fanout', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "one child flow per tenant",
      "properties": {
        "tenants": {"type": "integer", "minimum": 1, "maximum": 1000, "default": 12, "description": "tenants (t01, t02, ...)"},
        "sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 300, "description": "sleep per tenant stage (ms)"},
        "fail_tenant": {"type": "string", "pattern": "^t[0-9]+$", "description": "tenant whose transform fails, e.g. t03"},
        "fail_on_tenant_error": {"type": "boolean", "default": true, "description": "fail the summary when a tenant failed"}
      },
      "x-order": ["tenants", "sleep_ms", "fail_tenant", "fail_on_tenant_error"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.tf_tenants", "target": "DEMO_ASYNC", "synchronous": true,
       "node_routine": "demo.tf_list_tenants", "steps_to_flow": "demo.tenant_sync"},
      {"node": "demo.tf_summarize", "target": "SELF", "routine": "demo.tf_summarize",
       "dependencies": [{"parent": "demo.tf_tenants"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- wait_for_upstream ------------------------------------------------------
 * The "sensor" pattern: downstream work must wait for another system's export.
 * The sensor checks for a ready marker and, if absent, defers itself
 * (flow.defer) instead of holding a worker while it waits; after
 * max_attempts it gives up and fails.
 *
 *   upstream_export (simulated other system) --+
 *   wait_for_export (polls, defers) ------------+-> consume
 *
 *   export_delay_s (8), poll_s (2), max_attempts (15),
 *   never_export (false) -> the sensor times out
 */
CREATE TABLE IF NOT EXISTS demo.upstream_signal
(
  flow_id BIGINT PRIMARY KEY,
  ready_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS demo.sensor_attempt
(
  flow_id BIGINT PRIMARY KEY,
  attempts INT NOT NULL DEFAULT 0
);

CREATE OR REPLACE PROCEDURE demo.wfu_upstream(_args flow.callback_arguments_t) AS
$$
BEGIN
  IF COALESCE((demo.args(_args)->>'never_export')::BOOL, false)
  THEN
    RETURN;
  END IF;
  PERFORM pg_sleep(demo.arg_num(_args, 'export_delay_s', 8));
  INSERT INTO demo.upstream_signal(flow_id) VALUES (_args.flow_id)
  ON CONFLICT DO NOTHING;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.wfu_sensor(_args flow.callback_arguments_t) AS
$$
DECLARE
  _attempts INT;
BEGIN
  IF EXISTS (SELECT 1 FROM demo.upstream_signal WHERE flow_id = _args.flow_id)
  THEN
    RETURN;
  END IF;

  INSERT INTO demo.sensor_attempt(flow_id, attempts) VALUES (_args.flow_id, 1)
  ON CONFLICT (flow_id) DO UPDATE SET attempts = sensor_attempt.attempts + 1
  RETURNING attempts INTO _attempts;

  IF _attempts > demo.arg_int(_args, 'max_attempts', 15)
  THEN
    RAISE EXCEPTION 'demo sensor: upstream export not ready after % checks', _attempts - 1;
  END IF;

  CALL flow.defer(_args, make_interval(secs => demo.arg_num(_args, 'poll_s', 2)));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.wfu_consume(_args flow.callback_arguments_t) AS
$$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM demo.upstream_signal WHERE flow_id = _args.flow_id)
  THEN
    /* the sensor only returns normally once the signal exists, so getting
     * here without it means its last flow.defer() did not take effect
     */
    RAISE EXCEPTION 'demo: consume started before the upstream export was ready '
      '(sensor deferral was lost; see async.defer race in the README)';
  END IF;
  PERFORM pg_sleep(1);
  DELETE FROM demo.upstream_signal WHERE flow_id = _args.flow_id;
  DELETE FROM demo.sensor_attempt WHERE flow_id = _args.flow_id;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_wait_for_upstream() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.wait_for_upstream', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "sensor waiting for an upstream export",
      "properties": {
        "export_delay_s": {"type": "number", "minimum": 0, "maximum": 3600, "default": 8, "description": "seconds until the upstream export appears"},
        "never_export": {"type": "boolean", "default": false, "description": "the export never appears (the sensor gives up)"},
        "max_attempts": {"type": "integer", "minimum": 1, "maximum": 10000, "default": 15, "description": "sensor checks before giving up"},
        "poll_s": {"type": "number", "minimum": 0.1, "maximum": 3600, "default": 2, "description": "seconds between sensor checks"}
      },
      "x-order": ["export_delay_s", "never_export", "max_attempts", "poll_s"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.wfu_upstream_export", "target": "SELF", "routine": "demo.wfu_upstream"},
      {"node": "demo.wfu_wait_for_export", "target": "SELF", "routine": "demo.wfu_sensor",
       "node_timeout": "10 minutes"},
      {"node": "demo.wfu_consume", "target": "SELF", "routine": "demo.wfu_consume",
       "dependencies": [{"parent": "demo.wfu_upstream_export"}, {"parent": "demo.wfu_wait_for_export"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- timeout_and_cleanup ----------------------------------------------------
 * A job that hangs past its node_timeout (5 seconds) is cancelled.  Cleanup is
 * attached with continue_on_failure so it always runs; the normal follow-on
 * step is skipped.
 *
 *   long_job (times out) --continue_on_failure--> cleanup
 *                        --------------------------> publish (cancelled)
 *
 *   job_s (30) how long the job tries to run; set below 5 to see it succeed
 */
CREATE OR REPLACE PROCEDURE demo.tc_long_job(_args flow.callback_arguments_t) AS
$$
BEGIN
  PERFORM pg_sleep(demo.arg_num(_args, 'job_s', 30));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_timeout_and_cleanup() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.timeout_and_cleanup', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "a job that times out, then cleanup",
      "properties": {
        "job_s": {"type": "number", "minimum": 0, "maximum": 3600, "default": 30, "description": "how long the job runs (it times out after 5 s)"}
      },
      "x-order": ["job_s"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.tc_long_job", "target": "SELF", "routine": "demo.tc_long_job",
       "node_timeout": "5 seconds"},
      {"node": "demo.tc_cleanup", "target": "SELF", "routine": "demo.work",
       "dependencies": [{"parent": "demo.tc_long_job", "continue_on_failure": true}]},
      {"node": "demo.tc_publish", "target": "SELF", "routine": "demo.work",
       "dependencies": [{"parent": "demo.tc_long_job"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- best_effort_fanout -----------------------------------------------------
 * Notify many partner endpoints; some fail.  all_steps_must_complete=false
 * lets the node finish with partial success, and a report summarizes what
 * failed (in real life: queue for retry, alert, ...).
 *
 *   partners (40), fail_pct (15), latency_ms (150)
 */
CREATE OR REPLACE PROCEDURE demo.bef_plan(_args flow.callback_arguments_t) AS
$$
DECLARE
  _steps JSONB[] := array(
    SELECT jsonb_build_object('partner', 'partner_' || lpad(p::TEXT, 3, '0'))
    FROM generate_series(1, demo.arg_int(_args, 'partners', 40)) p);
BEGIN
  CALL demo.pace(_args);
  CALL flow.push_steps(_args.flow_id, _args.node, _steps);
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.bef_notify(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.pace(_args, 0.5);
  CALL demo.sleep_ms(demo.arg_num(_args, 'latency_ms', 150));
  IF random() * 100 < demo.arg_num(_args, 'fail_pct', 15)
  THEN
    RAISE EXCEPTION 'demo: % returned HTTP 503', _args.step_arguments->>'partner';
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.bef_report(_args flow.callback_arguments_t) AS
$$
DECLARE
  r RECORD;
BEGIN
  CALL demo.pace(_args);
  SELECT
    count(*) AS total,
    count(*) FILTER (WHERE failed) AS failed,
    string_agg(step_arguments->>'partner', ', ' ORDER BY step_arguments->>'partner')
      FILTER (WHERE failed) AS failed_partners
  INTO r
  FROM flow.v_flow_task
  WHERE flow_id = _args.flow_id AND node = 'demo.bef_notify' AND NOT is_node;

  PERFORM async.log(format('demo best_effort_fanout #%s: %s of %s partners notified%s',
    _args.flow_id, r.total - r.failed, r.total,
    COALESCE('; retry: ' || r.failed_partners, '')));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_best_effort_fanout() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.best_effort_fanout', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "notify partners, tolerate failures",
      "properties": {
        "partners": {"type": "integer", "minimum": 1, "maximum": 100000, "default": 40, "description": "partners to notify"},
        "fail_pct": {"type": "number", "minimum": 0, "maximum": 100, "default": 15, "description": "chance a notification fails (%)"},
        "latency_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 150, "description": "average notification latency (ms)"},
        "pace_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 6000, "description": "average time each node takes, to watch it in the console (ms; steps take half; 0 = full speed)"}
      },
      "x-order": ["partners", "fail_pct", "latency_ms", "pace_ms"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.bef_notify", "target": "DEMO_WIDE",
       "node_routine": "demo.bef_plan", "step_routine": "demo.bef_notify",
       "all_steps_must_complete": false},
      {"node": "demo.bef_report", "target": "SELF", "routine": "demo.bef_report",
       "dependencies": [{"parent": "demo.bef_notify"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- paginated_fetch --------------------------------------------------------
 * Pagination, as API fetches do it: a response says whether there is another
 * page, so the steps aren't known up front.  The node pushes page 1 of each
 * account; each page is a request on the asynchronous-finish target, and its
 * response (the callback service's handler, demo.pf_response) stores the page
 * and, until the last one, pushes the next page as a new step of the same
 * node.  It pushes before the task finishes, so the node always has an
 * unfinished step and can't complete early.  verify then checks every page of
 * every account was fetched exactly once.
 *
 *   fetch (page 1 per account; each page pushes the next) --> verify
 *
 * A response that arrives after its step timed out (late_page: page n of
 * account 1 takes 8 s against a 5 s step_timeout) shows the other side: the
 * timeout fails the node, so the late response's push is refused (logged in
 * async.server_log) instead of starting pages nothing waits for.
 *
 *   accounts (100), max_pages (30), max_delay_ms (300), late_page (0 = none)
 */
CREATE TABLE IF NOT EXISTS demo.pf_page
(
  flow_id BIGINT,
  account INT,
  page INT,
  last_page INT NOT NULL,
  fetches INT NOT NULL DEFAULT 1,
  fetched TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (flow_id, account, page)
);

/* how many pages the simulated API has for an account: account 1 always has
 * max_pages (so a late page always has a next one), the others vary
 */
CREATE OR REPLACE FUNCTION demo.pf_last_page(
  _flow_id BIGINT, _account INT, _max_pages INT) RETURNS INT AS
$$
  SELECT CASE
    WHEN _account = 1 THEN _max_pages
    ELSE 1 + (_account * 7 + _flow_id) % _max_pages
  END::INT;
$$ LANGUAGE SQL IMMUTABLE;

CREATE OR REPLACE PROCEDURE demo.pf_plan(_args flow.callback_arguments_t) AS
$$
DECLARE
  _steps JSONB[] := array(
    SELECT jsonb_build_object('account', a, 'page', 1)
    FROM generate_series(1, demo.arg_int(_args, 'accounts', 100)) a);
BEGIN
  CALL flow.push_steps(_args.flow_id, _args.node, _steps);
END;
$$ LANGUAGE plpgsql;

/* send the request; the response comes back through the callback service */
CREATE OR REPLACE PROCEDURE demo.pf_request(_args flow.callback_arguments_t) AS
$$
DECLARE
  _late BOOL :=
    (_args.step_arguments->>'account')::INT = 1
    AND (_args.step_arguments->>'page')::INT = demo.arg_int(_args, 'late_page', 0);
BEGIN
  CALL demo.register_response(
    _args.task_id,
    CASE WHEN _late THEN 8000 ELSE random() * demo.arg_num(_args, 'max_delay_ms', 300) END,
    'demo.pf_response');
END;
$$ LANGUAGE plpgsql;

/* the response: store the page, then push the next one if there is one.
 * _yield_upon_finish is false: the node already waits for its steps.
 */
CREATE OR REPLACE PROCEDURE demo.pf_response(_task_id BIGINT) AS
$$
DECLARE
  t RECORD;
  _account INT;
  _page INT;
  _last_page INT;
BEGIN
  SELECT flow_id, node, step_arguments INTO t
  FROM flow.v_flow_task
  WHERE task_id = _task_id;

  _account := (t.step_arguments->>'account')::INT;
  _page := (t.step_arguments->>'page')::INT;
  _last_page := demo.pf_last_page(t.flow_id, _account,
    COALESCE((flow.args(t.flow_id)->>'max_pages')::INT, 30));

  INSERT INTO demo.pf_page(flow_id, account, page, last_page)
  VALUES (t.flow_id, _account, _page, _last_page)
  ON CONFLICT (flow_id, account, page) DO UPDATE SET
    fetches = demo.pf_page.fetches + 1;

  IF _page < _last_page
  THEN
    CALL flow.push_steps(
      t.flow_id,
      t.node,
      array[t.step_arguments || jsonb_build_object('page', _page + 1)],
      _yield_upon_finish := false);
  END IF;
END;
$$ LANGUAGE plpgsql;

/* every account's pages 1..last, each fetched once */
CREATE OR REPLACE PROCEDURE demo.pf_verify(_args flow.callback_arguments_t) AS
$$
DECLARE
  r RECORD;
BEGIN
  SELECT
    sum(demo.pf_last_page(_args.flow_id, a, demo.arg_int(_args, 'max_pages', 30))) AS expected,
    (SELECT count(*) FROM demo.pf_page p WHERE p.flow_id = _args.flow_id) AS fetched,
    (SELECT count(*) FROM demo.pf_page p
     WHERE p.flow_id = _args.flow_id AND p.fetches > 1) AS repeated,
    (SELECT count(*) FROM demo.pf_page p
     WHERE p.flow_id = _args.flow_id AND p.page > p.last_page) AS extra
  INTO r
  FROM generate_series(1, demo.arg_int(_args, 'accounts', 100)) a;

  IF r.fetched != r.expected OR r.repeated > 0 OR r.extra > 0
  THEN
    RAISE EXCEPTION 'demo paginated_fetch #%: % of % pages fetched, % repeated, % past the last page',
      _args.flow_id, r.fetched, r.expected, r.repeated, r.extra;
  END IF;

  PERFORM async.log(format('demo paginated_fetch #%s: %s pages over %s accounts, each fetched once',
    _args.flow_id, r.fetched, demo.arg_int(_args, 'accounts', 100)));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_paginated_fetch() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.paginated_fetch', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "pages fetched one after another, each response pushing the next",
      "properties": {
        "accounts": {"type": "integer", "minimum": 1, "maximum": 10000, "default": 100, "description": "accounts to fetch, each its own chain of pages"},
        "max_pages": {"type": "integer", "minimum": 1, "maximum": 1000, "default": 30, "description": "most pages an account has (account 1 has this many)"},
        "max_delay_ms": {"type": "number", "minimum": 0, "maximum": 4000, "default": 300, "description": "longest response time of a page (ms)"},
        "late_page": {"type": "integer", "minimum": 0, "maximum": 1000, "default": 0, "description": "this page of account 1 responds after its step timed out (0 = none)"}
      },
      "x-order": ["accounts", "max_pages", "max_delay_ms", "late_page"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.pf_fetch", "target": "DEMO_ASYNC", "synchronous": true,
       "node_routine": "demo.pf_plan", "step_routine": "demo.pf_request",
       "step_timeout": "5 seconds"},
      {"node": "demo.pf_verify", "target": "SELF", "routine": "demo.pf_verify",
       "dependencies": [{"parent": "demo.pf_fetch"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* --- demo_pipeline ----------------------------------------------------------
 * The original small demo: extract -> transform (6 parallel steps) -> load
 * -> report (report runs even if load fails).
 *   fail_part (none)  partition number to fail, e.g. 3
 */
CREATE OR REPLACE PROCEDURE demo.extract(_args flow.callback_arguments_t) AS
$$
BEGIN
  PERFORM pg_sleep(1 + random() * 2);
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.transform(_args flow.callback_arguments_t) AS
$$
BEGIN
  PERFORM pg_sleep(0.5);
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.transform_part(_args flow.callback_arguments_t) AS
$$
BEGIN
  PERFORM pg_sleep(1 + random() * 4);
  IF (_args.flow_arguments->>'fail_part')::INT = (_args.step_arguments->>'part')::INT
  THEN
    RAISE EXCEPTION 'demo: partition % failed', _args.step_arguments->>'part';
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.load(_args flow.callback_arguments_t) AS
$$
BEGIN
  PERFORM pg_sleep(1 + random() * 2);
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.report(_args flow.callback_arguments_t) AS
$$
BEGIN
  PERFORM pg_sleep(0.5);
END;
$$ LANGUAGE plpgsql;

/* "empty": false is explicit: configure_flow keeps old values for omitted keys */
/* --- showcase -------------------------------------------------------------
 * A nightly-ETL shaped flow that's easy to watch: it only sleeps.  Each node
 * and step takes about sleep_ms (randomized 0..2x unless jitter is false), so
 * with the default 2500 a run takes about 40 seconds and the graph fills in
 * step by step.
 *
 *   4 extracts -> validate -+-> load_dimensions ---------------+-> refresh_marts -+
 *                           +-> load_facts (12 steps) ----------+-> analyze -------+
 *                           +-> enrich_geo (10 yielded steps) -> score_risk -------+-> reconcile
 *                           +-> fetch_fx_rates ..> fx_fallback -> convert_amounts -+
 *                           +-> {regional_feeds} -> feed_summary ------------------+
 *                           +-> sync_crm -> crm_dashboard
 *
 *   reconcile -> publish -+..> notify -+-> [close_period]
 *                         +------------+
 *
 *   [close_period] is a flow node: it runs demo.showcase_close, with the
 *   showcase's own arguments, and finishes when that run does:
 *     archive (6 steps) -> verify_archive -+-> close_books
 *     snapshot_ledgers --------------------+
 *
 *   {regional_feeds} runs a flow per step (steps_to_flow): one run of
 *   demo.showcase_region for each of 4 regions, with the showcase's
 *   arguments and the region:
 *     build_feed -> upload_feed
 *
 * Waiting: enrich_geo's steps and score_risk run on DEMO_ASYNC: their tasks
 * return at once and then wait, holding no worker, until the simulated
 * callback service finishes them about 2 x sleep_ms later.
 *
 * Failures (failures, default true; deterministic, so every run shows them):
 *   - 2 of enrich_geo's 10 callbacks report failure; the node doesn't need
 *     all its steps (all_steps_must_complete false), so it finishes anyway
 *   - fetch_fx_rates fails; fx_fallback recovers (continue_on_failure: ..>)
 *     and the path carries on
 *   - sync_crm fails; crm_dashboard is cancelled with it (DOA), but nothing
 *     else depends on them, so the rest of the run completes
 *   - the south region's upload_feed fails, so its demo.showcase_region run
 *     fails.  A step that runs a flow finishes when the run does, whatever
 *     its outcome, so regional_feeds finishes and the path carries on: the
 *     failure stays in the child run (compare close_period, a flow node,
 *     whose run's outcome is its own)
 * A run succeeds when every path into its end finished, so the recovered FX
 * failure doesn't count, but the cancelled crm_dashboard does: the run ends
 * Failed.  {"failures": false} gives a clean run.  fail_pct adds random
 * failures.
 */
CREATE OR REPLACE PROCEDURE demo.sc_work(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.sleep_ms(
    COALESCE(demo.arg_or_default(_args, 'sleep_ms'), 0),
    COALESCE((demo.args(_args)->>'jitter')::BOOL, true));
  CALL demo.maybe_fail(COALESCE(demo.arg_or_default(_args, 'fail_pct'), 0));
END;
$$ LANGUAGE plpgsql;

/* a unit of work that fails when failures is on (the default) */
CREATE OR REPLACE PROCEDURE demo.sc_flaky(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.sc_work(_args);
  IF COALESCE(demo.arg_text_or_default(_args, 'failures')::BOOL, true)
  THEN
    RAISE EXCEPTION '%', CASE _args.node
      WHEN 'demo.sc_fetch_fx_rates' THEN 'demo: FX rate service unavailable (simulated)'
      WHEN 'demo.sc_sync_crm' THEN 'demo: CRM API rejected the batch (simulated)'
      WHEN 'demo.nt_check_schema'
        THEN 'demo: unexpected column in the regional extract (simulated)'
      WHEN 'demo.nt_fetch_partner'
        THEN 'demo: partner SFTP server refused the connection (simulated)'
      ELSE 'demo: simulated failure'
    END;
  END IF;
END;
$$ LANGUAGE plpgsql;

/* "send a request to a remote service": register a callback for this task
 * and return; the task yields until demo.callback_pump() finishes it.  With
 * failures on, steps 3 and 7 get a failure callback. */
CREATE OR REPLACE PROCEDURE demo.sc_request(_args flow.callback_arguments_t) AS
$$
DECLARE
  _ms FLOAT8 := 2 * COALESCE(demo.arg_or_default(_args, 'sleep_ms'), 0);
BEGIN
  CALL demo.register_callback(
    _args.task_id,
    CASE WHEN COALESCE((demo.args(_args)->>'jitter')::BOOL, true)
      THEN random() * 2 * _ms ELSE _ms END,
    random() * 100 < COALESCE(demo.arg_or_default(_args, 'fail_pct'), 0)
      OR COALESCE(demo.arg_text_or_default(_args, 'failures')::BOOL, true)
         AND COALESCE((_args.step_arguments->>'i')::INT IN (3, 7), false),
    'demo: geocoding service could not resolve the address (simulated)');
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.sc_plan_enrich(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.sc_work(_args);
  CALL demo.push_n_steps(_args, 10);
END;
$$ LANGUAGE plpgsql;

/* a step per region: each runs demo.showcase_region (steps_to_flow), with
 * the step's arguments, the showcase's own and the region, as its arguments
 */
CREATE OR REPLACE PROCEDURE demo.sc_plan_regions(
  _args flow.callback_arguments_t) AS
$$
DECLARE
  _steps JSONB[] := array(
    SELECT COALESCE(_args.flow_arguments, '{}') || jsonb_build_object('region', r)
    FROM unnest(array['east', 'west', 'north', 'south']) r);
BEGIN
  CALL demo.sc_work(_args);
  CALL flow.push_steps(_args.flow_id, _args.node, _steps);
END;
$$ LANGUAGE plpgsql;

/* a region's upload: the south region's fails when failures is on */
CREATE OR REPLACE PROCEDURE demo.sc_upload_feed(
  _args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.sc_work(_args);
  IF COALESCE(demo.arg_text_or_default(_args, 'failures')::BOOL, true)
    AND _args.flow_arguments->>'region' = 'south'
  THEN
    RAISE EXCEPTION
      'demo: south region feed rejected by the partner portal (simulated)';
  END IF;
END;
$$ LANGUAGE plpgsql;

/* the showcase's argument schema: demo.showcase_close, which the showcase
 * runs as a flow node, gets the showcase's arguments, so it takes the same
 */
CREATE OR REPLACE FUNCTION demo.showcase_schema() RETURNS JSONB AS
$$
  SELECT $j$
    {
      "type": "object",
      "description": "a nightly ETL shaped flow to watch in the console",
      "properties": {
        "sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 2500,
                     "description": "average time each node and step takes (ms); callbacks take twice as long"},
        "jitter": {"type": "boolean", "default": true, "description": "randomize it between 0 and 2x"},
        "failures": {"type": "boolean", "default": true,
                     "description": "simulate the built-in failures: 2 enrichment callbacks, the FX rate fetch (recovered by a fallback) and the CRM sync"},
        "fail_pct": {"type": "number", "minimum": 0, "maximum": 100, "default": 0,
                     "description": "chance any other unit of work or callback fails (%)"}
      },
      "x-order": ["sleep_ms", "jitter", "failures", "fail_pct"],
      "additionalProperties": false
    }$j$::JSONB;
$$ LANGUAGE SQL IMMUTABLE;


/* demo.showcase_region's argument schema: the showcase's, and the region
 * its regional_feeds step adds
 */
CREATE OR REPLACE FUNCTION demo.showcase_region_schema() RETURNS JSONB AS
$$
  SELECT jsonb_set(
    jsonb_set(
      demo.showcase_schema(),
      '{properties,region}',
      $j$
        {"type": "string", "enum": ["east", "west", "north", "south"],
         "default": "east", "description": "the region whose feed to build"}
      $j$),
    '{x-order}',
    '["region", "sleep_ms", "jitter", "failures", "fail_pct"]')
    || $j$
      {"description":
         "a regional feed: demo.showcase's regional_feeds runs one per region"}
    $j$;
$$ LANGUAGE SQL IMMUTABLE;

CREATE OR REPLACE PROCEDURE demo.configure_showcase() AS
$cfg$
BEGIN
  /* the period close, as a flow of its own: the showcase runs it as a node */
  PERFORM flow.configure_flow('demo.showcase_close',
    jsonb_build_object('argument_schema', demo.showcase_schema()
      || '{"description": "the showcase period close: runs as demo.showcase''s close_period node"}')
    || $j$
  {
    "nodes": [
      {"node": "demo.sc_archive", "target": "DEMO_WIDE", "empty": true, "step_routine": "demo.sc_work",
       "steps": [{"month": 1}, {"month": 2}, {"month": 3}, {"month": 4}, {"month": 5}, {"month": 6}]},
      {"node": "demo.sc_snapshot_ledgers", "target": "SELF", "routine": "demo.sc_work"},
      {"node": "demo.sc_verify_archive", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.sc_archive"}]},
      {"node": "demo.sc_close_books", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.sc_verify_archive"}, {"parent": "demo.sc_snapshot_ledgers"}]}
    ]
  }$j$::JSONB);

  /* a regional feed: the showcase runs one per region (steps_to_flow) */
  PERFORM flow.configure_flow('demo.showcase_region',
    jsonb_build_object('argument_schema', demo.showcase_region_schema())
    || $j$
  {
    "nodes": [
      {"node": "demo.sc_build_feed", "target": "SELF", "routine": "demo.sc_work"},
      {"node": "demo.sc_upload_feed", "target": "SELF", "routine": "demo.sc_upload_feed",
       "dependencies": [{"parent": "demo.sc_build_feed"}]}
    ]
  }$j$::JSONB);

  PERFORM flow.configure_flow('demo.showcase',
    jsonb_build_object('argument_schema', demo.showcase_schema())
    || $j$
  {
    "nodes": [
      {"node": "demo.sc_extract_customers", "target": "SELF", "routine": "demo.sc_work"},
      {"node": "demo.sc_extract_orders", "target": "SELF", "routine": "demo.sc_work"},
      {"node": "demo.sc_extract_products", "target": "SELF", "routine": "demo.sc_work"},
      {"node": "demo.sc_extract_inventory", "target": "SELF", "routine": "demo.sc_work"},
      {"node": "demo.sc_validate", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.sc_extract_customers"}, {"parent": "demo.sc_extract_orders"},
                        {"parent": "demo.sc_extract_products"}, {"parent": "demo.sc_extract_inventory"}]},
      {"node": "demo.sc_load_dimensions", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.sc_validate"}]},
      {"node": "demo.sc_load_facts", "target": "DEMO_WIDE", "empty": true, "step_routine": "demo.sc_work",
       "steps": [{"day": 1}, {"day": 2}, {"day": 3}, {"day": 4}, {"day": 5}, {"day": 6},
                 {"day": 7}, {"day": 8}, {"day": 9}, {"day": 10}, {"day": 11}, {"day": 12}],
       "dependencies": [{"parent": "demo.sc_validate"}]},
      {"node": "demo.sc_enrich_geo", "target": "DEMO_ASYNC", "synchronous": true,
       "node_routine": "demo.sc_plan_enrich", "step_routine": "demo.sc_request",
       "all_steps_must_complete": false, "step_timeout": "5 minutes",
       "dependencies": [{"parent": "demo.sc_validate"}]},
      {"node": "demo.sc_fetch_fx_rates", "target": "SELF", "routine": "demo.sc_flaky",
       "dependencies": [{"parent": "demo.sc_validate"}]},
      {"node": "demo.sc_sync_crm", "target": "SELF", "routine": "demo.sc_flaky",
       "dependencies": [{"parent": "demo.sc_validate"}]},
      {"node": "demo.sc_regional_feeds", "target": "DEMO_ASYNC", "synchronous": true,
       "node_routine": "demo.sc_plan_regions", "steps_to_flow": "demo.showcase_region",
       "dependencies": [{"parent": "demo.sc_validate"}]},
      {"node": "demo.sc_feed_summary", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.sc_regional_feeds"}]},
      {"node": "demo.sc_refresh_marts", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.sc_load_dimensions"}, {"parent": "demo.sc_load_facts"}]},
      {"node": "demo.sc_analyze", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.sc_load_facts"}]},
      {"node": "demo.sc_score_risk", "target": "DEMO_ASYNC", "routine": "demo.sc_request",
       "node_timeout": "5 minutes",
       "dependencies": [{"parent": "demo.sc_enrich_geo"}]},
      {"node": "demo.sc_fx_fallback", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.sc_fetch_fx_rates", "continue_on_failure": true}]},
      {"node": "demo.sc_convert_amounts", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.sc_fx_fallback"}]},
      {"node": "demo.sc_crm_dashboard", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.sc_sync_crm"}]},
      {"node": "demo.sc_reconcile", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.sc_refresh_marts"}, {"parent": "demo.sc_analyze"},
                        {"parent": "demo.sc_score_risk"}, {"parent": "demo.sc_convert_amounts"},
                        {"parent": "demo.sc_feed_summary"}]},
      {"node": "demo.sc_publish", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.sc_reconcile"}]},
      {"node": "demo.sc_notify", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.sc_publish", "continue_on_failure": true}]},
      {"node": "demo.sc_close_period", "target": "DEMO_ASYNC", "node_to_flow": "demo.showcase_close",
       "dependencies": [{"parent": "demo.sc_publish"}, {"parent": "demo.sc_notify"}]}
    ]
  }$j$::JSONB);
END;
$cfg$ LANGUAGE plpgsql;

/* --- nested ---------------------------------------------------------------
 * Flow nodes (node_to_flow), two levels deep.  A flow node runs another flow
 * with its own arguments and finishes when that run does: failed if the run
 * did not succeed, i.e. if any path into its end did not finish.
 *
 *   prepare -+-> [load_east] -+-> combine -> publish
 *            +-> [load_west] -+
 *            +-> [partner_feed] ..> partner_fallback
 *
 *   [load_east], [load_west] run demo.nested_region:
 *     extract -> [quality] -> load
 *   [quality] runs demo.nested_quality:
 *     check_counts -------------------------+-> summarize
 *     check_schema ..> quarantine_columns --+
 *   [partner_feed] runs demo.nested_partner:
 *     fetch_partner -> parse_partner
 *
 * With failures on (the default): check_schema fails in every quality run,
 * but quarantine_columns recovers it (continue_on_failure), so the quality
 * and region runs still succeed.  fetch_partner fails and parse_partner is
 * cancelled with it, so the partner run fails, and with it the partner_feed
 * node; partner_fallback recovers that one level up.  Every path into the
 * top run's end finishes: it succeeds, with failures inside.
 */
CREATE OR REPLACE FUNCTION demo.nested_schema(_description TEXT) RETURNS JSONB AS
$$
  SELECT jsonb_build_object('description', _description) || $j$
    {
      "type": "object",
      "properties": {
        "sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 1500,
                     "description": "average time each node and step takes (ms)"},
        "jitter": {"type": "boolean", "default": true, "description": "randomize it between 0 and 2x"},
        "failures": {"type": "boolean", "default": true,
                     "description": "simulate the built-in failures: a schema check in every quality run (recovered there) and the partner fetch (recovered one level up)"},
        "fail_pct": {"type": "number", "minimum": 0, "maximum": 100, "default": 0,
                     "description": "chance any other unit of work fails (%)"}
      },
      "x-order": ["sleep_ms", "jitter", "failures", "fail_pct"],
      "additionalProperties": false
    }$j$::JSONB;
$$ LANGUAGE SQL IMMUTABLE;

CREATE OR REPLACE PROCEDURE demo.configure_nested() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.nested_quality', jsonb_build_object(
    'argument_schema', demo.nested_schema('data quality checks: runs inside demo.nested_region'))
    || $j$
  {
    "nodes": [
      {"node": "demo.nt_check_counts", "target": "SELF", "routine": "demo.sc_work"},
      {"node": "demo.nt_check_schema", "target": "SELF", "routine": "demo.sc_flaky"},
      {"node": "demo.nt_quarantine_columns", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.nt_check_schema", "continue_on_failure": true}]},
      {"node": "demo.nt_summarize", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.nt_check_counts"}, {"parent": "demo.nt_quarantine_columns"}]}
    ]
  }$j$::JSONB);

  PERFORM flow.configure_flow('demo.nested_region', jsonb_build_object(
    'argument_schema', demo.nested_schema('loads one region: runs inside demo.nested'))
    || $j$
  {
    "nodes": [
      {"node": "demo.nt_extract", "target": "SELF", "routine": "demo.sc_work"},
      {"node": "demo.nt_quality", "target": "DEMO_ASYNC", "node_to_flow": "demo.nested_quality",
       "dependencies": [{"parent": "demo.nt_extract"}]},
      {"node": "demo.nt_load", "target": "DEMO_WIDE", "empty": true, "step_routine": "demo.sc_work",
       "steps": [{"part": 1}, {"part": 2}, {"part": 3}, {"part": 4}],
       "dependencies": [{"parent": "demo.nt_quality"}]}
    ]
  }$j$::JSONB);

  PERFORM flow.configure_flow('demo.nested_partner', jsonb_build_object(
    'argument_schema', demo.nested_schema('a partner data feed: runs inside demo.nested'))
    || $j$
  {
    "nodes": [
      {"node": "demo.nt_fetch_partner", "target": "SELF", "routine": "demo.sc_flaky"},
      {"node": "demo.nt_parse_partner", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.nt_fetch_partner"}]}
    ]
  }$j$::JSONB);

  PERFORM flow.configure_flow('demo.nested', jsonb_build_object(
    'argument_schema', demo.nested_schema('flow nodes, two levels deep: click one to open its run'))
    || $j$
  {
    "nodes": [
      {"node": "demo.nt_prepare", "target": "SELF", "routine": "demo.sc_work"},
      {"node": "demo.nt_load_east", "target": "DEMO_ASYNC", "node_to_flow": "demo.nested_region",
       "dependencies": [{"parent": "demo.nt_prepare"}]},
      {"node": "demo.nt_load_west", "target": "DEMO_ASYNC", "node_to_flow": "demo.nested_region",
       "dependencies": [{"parent": "demo.nt_prepare"}]},
      {"node": "demo.nt_partner_feed", "target": "DEMO_ASYNC", "node_to_flow": "demo.nested_partner",
       "dependencies": [{"parent": "demo.nt_prepare"}]},
      {"node": "demo.nt_partner_fallback", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.nt_partner_feed", "continue_on_failure": true}]},
      {"node": "demo.nt_combine", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.nt_load_east"}, {"parent": "demo.nt_load_west"}]},
      {"node": "demo.nt_publish", "target": "SELF", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.nt_combine"}]}
    ]
  }$j$::JSONB);
END;
$cfg$ LANGUAGE plpgsql;

/* --- fake_page --------------------------------------------------------------
 * A page build over a user database (target config), a warehouse controller
 * (analysis) and the 10 servers under it that precalculate the warehouse's
 * KPIs (analysis_node_01..10).  Ten levels deep, at most six nodes wide;
 * [kpi_x] is a flow node computing one KPI block (demo.fake_page_kpi_block):
 *
 *    1  load_config
 *    2  users, accounts, permissions, settings          <- load_config
 *    3  plan_queries         <- users, accounts
 *       resolve_segments     <- permissions, settings
 *       snapshot_config      <- settings
 *    4  [kpi_marketing], [kpi_product], index_users     <- plan_queries
 *       [kpi_sales], cache_warm                         <- resolve_segments
 *       audit                <- snapshot_config
 *    5  join_activity        <- [kpi_marketing], [kpi_product]
 *       join_revenue         <- [kpi_sales], index_users
 *       cache_check          <- cache_warm
 *       audit_log            <- audit
 *    6  [kpi_support]        <- join_activity
 *       [kpi_revenue]        <- join_revenue
 *       [kpi_retention]      <- join_activity, index_users
 *    7  rollup               <- [kpi_support], [kpi_revenue]
 *       trends               <- [kpi_retention]
 *       [kpi_operations]     <- [kpi_support]
 *    8  compose_sections     <- rollup, trends, [kpi_operations], cache_check
 *    9  [kpi_finance]        <- compose_sections
 *       permissions_check    <- compose_sections, audit_log
 *   10  publish              <- [kpi_finance], permissions_check
 *
 * demo.fake_page_kpi_block, one KPI block over the customers, sharded across
 * the 10 servers, each with about 10% of the customers:
 *
 *   partition -+-> shard_01 (analysis_node_01) -+-> finalize
 *   (analysis) +-> ...                          |   (analysis)
 *              +-> shard_10 (analysis_node_10) -+
 *
 * partition splits the customers into the shards; each shard computes the
 * block's inputs for its customers in batches, dynamic steps (steps, 500 by
 * default, step_sleep_ms each); finalize gates on all 10 shards and verifies
 * the block.  The flow nodes wait on analysis_dispatch, an asynchronous
 * finish target, holding no slot.  A run is 8 x 10 x 500 = 40,000 steps and
 * takes about 5 minutes with the defaults: three blocks at a time compete
 * for the servers' 4 slots each.  Nodes sleep sleep_ms; fail_pct makes any
 * node (not step) fail at random.
 */
CREATE OR REPLACE FUNCTION demo.fake_page_schema(_description TEXT) RETURNS JSONB AS
$$
  SELECT jsonb_build_object('description', _description) || $j$
    {
      "type": "object",
      "properties": {
        "sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 2000,
                     "description": "average time each node takes (ms)"},
        "steps": {"type": "integer", "minimum": 0, "maximum": 100000, "default": 500,
                  "description": "customer batches per shard (each of the 10 servers), per KPI block"},
        "step_sleep_ms": {"type": "number", "minimum": 0, "maximum": 60000, "default": 300,
                          "description": "average time each batch takes (ms)"},
        "jitter": {"type": "boolean", "default": true, "description": "randomize times between 0 and 2x"},
        "fail_pct": {"type": "number", "minimum": 0, "maximum": 100, "default": 0,
                     "description": "chance any node fails (%)"}
      },
      "x-order": ["sleep_ms", "steps", "step_sleep_ms", "jitter", "fail_pct"],
      "additionalProperties": false
    }$j$::JSONB;
$$ LANGUAGE SQL IMMUTABLE;

/* a shard of a KPI block: its customers, pushed as batches */
CREATE OR REPLACE PROCEDURE demo.fpk_shard(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.sc_work(_args);
  CALL demo.push_n_steps(_args,
    COALESCE(demo.arg_or_default(_args, 'steps'), 500)::INT,
    jsonb_build_object('step_ms',
      COALESCE(demo.arg_or_default(_args, 'step_sleep_ms'), 300)));
END;
$$ LANGUAGE plpgsql;

/* one batch of a shard's customers (its time comes with it: no catalog
 * lookup)
 */
CREATE OR REPLACE PROCEDURE demo.fpk_batch(_args flow.callback_arguments_t) AS
$$
BEGIN
  CALL demo.sleep_ms(
    COALESCE((_args.step_arguments->>'step_ms')::FLOAT8, 0),
    COALESCE((demo.args(_args)->>'jitter')::BOOL, true));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_fake_page() AS
$cfg$
BEGIN
  /* one KPI block: partition, 10 customer shards, a gating finalize */
  PERFORM flow.configure_flow('demo.fake_page_kpi_block', jsonb_build_object(
    'argument_schema', demo.fake_page_schema(
      'one KPI block, sharded by customer over the 10 analysis servers: runs inside demo.fake_page'),
    'nodes',
    jsonb_build_array(
      jsonb_build_object('node', 'demo.fpk_partition', 'target', 'analysis',
        'routine', 'demo.sc_work'))
    || (
      SELECT jsonb_agg(
        jsonb_build_object(
          'node', format('demo.fpk_shard_%s', lpad(i::TEXT, 2, '0')),
          'target', format('analysis_node_%s', lpad(i::TEXT, 2, '0')),
          'node_routine', 'demo.fpk_shard',
          'step_routine', 'demo.fpk_batch',
          'dependencies', jsonb_build_array(
            jsonb_build_object('parent', 'demo.fpk_partition')))
        ORDER BY i)
      FROM generate_series(1, 10) i)
    || jsonb_build_array(
      jsonb_build_object('node', 'demo.fpk_finalize', 'target', 'analysis',
        'routine', 'demo.sc_work',
        'dependencies', (
          SELECT jsonb_agg(
            jsonb_build_object(
              'parent', format('demo.fpk_shard_%s', lpad(i::TEXT, 2, '0')))
            ORDER BY i)
          FROM generate_series(1, 10) i)))));

  PERFORM flow.configure_flow('demo.fake_page', jsonb_build_object(
    'argument_schema', demo.fake_page_schema(
      'a page build: user database, warehouse controller and the 10 servers that precalculate its KPIs'))
    || $j$
  {
    "nodes": [
      {"node": "demo.fp_load_config", "target": "config", "routine": "demo.sc_work"},

      {"node": "demo.fp_users", "target": "config", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_load_config"}]},
      {"node": "demo.fp_accounts", "target": "config", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_load_config"}]},
      {"node": "demo.fp_permissions", "target": "config", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_load_config"}]},
      {"node": "demo.fp_settings", "target": "config", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_load_config"}]},

      {"node": "demo.fp_plan_queries", "target": "analysis", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_users"}, {"parent": "demo.fp_accounts"}]},
      {"node": "demo.fp_resolve_segments", "target": "analysis", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_permissions"}, {"parent": "demo.fp_settings"}]},
      {"node": "demo.fp_snapshot_config", "target": "config", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_settings"}]},

      {"node": "demo.fp_kpi_marketing", "target": "analysis_dispatch",
       "node_to_flow": "demo.fake_page_kpi_block",
       "dependencies": [{"parent": "demo.fp_plan_queries"}]},
      {"node": "demo.fp_kpi_product", "target": "analysis_dispatch",
       "node_to_flow": "demo.fake_page_kpi_block",
       "dependencies": [{"parent": "demo.fp_plan_queries"}]},
      {"node": "demo.fp_kpi_sales", "target": "analysis_dispatch",
       "node_to_flow": "demo.fake_page_kpi_block",
       "dependencies": [{"parent": "demo.fp_resolve_segments"}]},
      {"node": "demo.fp_index_users", "target": "analysis", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_plan_queries"}]},
      {"node": "demo.fp_cache_warm", "target": "analysis", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_resolve_segments"}]},
      {"node": "demo.fp_audit", "target": "config", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_snapshot_config"}]},

      {"node": "demo.fp_join_activity", "target": "analysis", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_kpi_marketing"}, {"parent": "demo.fp_kpi_product"}]},
      {"node": "demo.fp_join_revenue", "target": "analysis", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_kpi_sales"}, {"parent": "demo.fp_index_users"}]},
      {"node": "demo.fp_cache_check", "target": "analysis", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_cache_warm"}]},
      {"node": "demo.fp_audit_log", "target": "config", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_audit"}]},

      {"node": "demo.fp_kpi_support", "target": "analysis_dispatch",
       "node_to_flow": "demo.fake_page_kpi_block",
       "dependencies": [{"parent": "demo.fp_join_activity"}]},
      {"node": "demo.fp_kpi_revenue", "target": "analysis_dispatch",
       "node_to_flow": "demo.fake_page_kpi_block",
       "dependencies": [{"parent": "demo.fp_join_revenue"}]},
      {"node": "demo.fp_kpi_retention", "target": "analysis_dispatch",
       "node_to_flow": "demo.fake_page_kpi_block",
       "dependencies": [{"parent": "demo.fp_join_activity"}, {"parent": "demo.fp_index_users"}]},

      {"node": "demo.fp_rollup", "target": "analysis", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_kpi_support"}, {"parent": "demo.fp_kpi_revenue"}]},
      {"node": "demo.fp_trends", "target": "analysis", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_kpi_retention"}]},
      {"node": "demo.fp_kpi_operations", "target": "analysis_dispatch",
       "node_to_flow": "demo.fake_page_kpi_block",
       "dependencies": [{"parent": "demo.fp_kpi_support"}]},

      {"node": "demo.fp_compose_sections", "target": "analysis", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_rollup"}, {"parent": "demo.fp_trends"},
                        {"parent": "demo.fp_kpi_operations"}, {"parent": "demo.fp_cache_check"}]},

      {"node": "demo.fp_kpi_finance", "target": "analysis_dispatch",
       "node_to_flow": "demo.fake_page_kpi_block",
       "dependencies": [{"parent": "demo.fp_compose_sections"}]},
      {"node": "demo.fp_permissions_check", "target": "config", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_compose_sections"}, {"parent": "demo.fp_audit_log"}]},

      {"node": "demo.fp_publish", "target": "config", "routine": "demo.sc_work",
       "dependencies": [{"parent": "demo.fp_kpi_finance"}, {"parent": "demo.fp_permissions_check"}]}
    ]
  }$j$::JSONB);
END;
$cfg$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_pipeline() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.pipeline', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "extract, transform in 6 parallel parts, load, report",
      "properties": {
        "fail_part": {"type": "integer", "minimum": 1, "maximum": 6, "description": "make this transform part fail"}
      },
      "x-order": ["fail_part"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.extract", "target": "SELF", "routine": "demo.extract"},
      {"node": "demo.transform", "target": "SELF", "empty": false,
       "node_routine": "demo.transform", "step_routine": "demo.transform_part",
       "steps": [{"part": 1}, {"part": 2}, {"part": 3},
                 {"part": 4}, {"part": 5}, {"part": 6}],
       "dependencies": [{"parent": "demo.extract"}]},
      {"node": "demo.load", "target": "SELF", "routine": "demo.load",
       "dependencies": [{"parent": "demo.transform"}]},
      {"node": "demo.report", "target": "SELF", "routine": "demo.report",
       "dependencies": [{"parent": "demo.load", "continue_on_failure": true}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* ===========================================================================
 * MAINTENANCE
 * ======================================================================== */

/* --- cleanup ----------------------------------------------------------------
 * Removes the data the demo flows leave behind, so the database is back to a
 * freshly installed state.  The flow configurations, routines and run history
 * are untouched (use demo.uninstall() / Drop demo flows for those).
 *
 *   check --+-> warehouse -> matviews --+-> report
 *           +-> state ------------------+
 *           +-> task_history -----------+
 *           +-> results ----------------+
 *
 *   warehouse     truncate the demo_wh tables, drop the tables flows create at
 *                 run time (demo_wh.event and its partitions, demo_wh.account)
 *   matviews      refresh the demo_wh materialized views (now empty)
 *   state         sensor / upstream signals, pending simulated callbacks
 *   task_history  finished async tasks pushed by the async-only stress demos
 *                 (stress_async_raw / _insert / _select); flow tasks stay
 *                 with their run history
 *   results       demo.stress_results, only with {"results": true}
 *
 * Refuses to run while any other demo flow is running: those runs would be
 * using the data.
 */
CREATE OR REPLACE PROCEDURE demo.cln_check(_args flow.callback_arguments_t) AS
$$
DECLARE
  _running TEXT;
BEGIN
  SELECT string_agg(format('%s #%s', flow, flow_id), ', ' ORDER BY flow_id)
  INTO _running
  FROM flow.flow
  WHERE
    flow LIKE 'demo.%'
    AND processed IS NULL
    AND flow_id != _args.flow_id
    /* child flows of this run, if any, are not "other" runs */
    AND parent_flow_id IS DISTINCT FROM _args.flow_id;

  IF _running IS NOT NULL
  THEN
    RAISE EXCEPTION 'demo cleanup: other demo flows are running (%); wait or cancel them first',
      _running;
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.cln_warehouse(_args flow.callback_arguments_t) AS
$$
BEGIN
  TRUNCATE
    demo_wh.src_customer, demo_wh.src_order,
    demo_wh.stg_customer, demo_wh.stg_order,
    demo_wh.dim_customer, demo_wh.fact_order,
    demo_wh.etl_run_log, demo_wh.dashboard_snapshot,
    demo_wh.tenant_sync_log, demo_wh.async_insert_test;

  TRUNCATE demo.queue_log;

  /* created by the flows themselves (pm_ensure_parent, bf_prepare) */
  DROP TABLE IF EXISTS demo_wh.event CASCADE;
  DROP TABLE IF EXISTS demo_wh.account;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.cln_matviews(_args flow.callback_arguments_t) AS
$$
DECLARE
  _mv TEXT;
BEGIN
  FOR _mv IN
    SELECT format('%I.%I', schemaname, matviewname)
    FROM pg_matviews
    WHERE schemaname = 'demo_wh'
    ORDER BY matviewname
  LOOP
    EXECUTE 'REFRESH MATERIALIZED VIEW ' || _mv;
  END LOOP;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.cln_state(_args flow.callback_arguments_t) AS
$$
BEGIN
  DELETE FROM demo.upstream_signal;
  DELETE FROM demo.sensor_attempt;
  DELETE FROM demo.pending_callback;
  DELETE FROM demo.pf_page;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.cln_task_history(_args flow.callback_arguments_t) AS
$$
DECLARE
  _n BIGINT;
BEGIN
  DELETE FROM async.task
  WHERE
    processed IS NOT NULL
    AND source IN (
      'demo.stress_async_raw', 'demo.stress_async_insert', 'demo.stress_async_select',
      'demo.stress_async_finish', 'demo.stress_queue');

  GET DIAGNOSTICS _n = ROW_COUNT;
  PERFORM async.log(format('demo cleanup: removed %s finished demo batch tasks', _n));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.cln_results(_args flow.callback_arguments_t) AS
$$
BEGIN
  IF COALESCE((demo.args(_args)->>'results')::BOOL, false)
  THEN
    DELETE FROM demo.stress_results;
  END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.cln_report(_args flow.callback_arguments_t) AS
$$
BEGIN
  PERFORM async.log(format(
    'demo cleanup #%s: demo_wh is %s, %s stress results kept',
    _args.flow_id,
    pg_size_pretty((
      SELECT sum(pg_total_relation_size(c.oid))
      FROM pg_class c
      WHERE c.relnamespace = 'demo_wh'::regnamespace AND c.relkind IN ('r', 'm'))),
    (SELECT count(*) FROM demo.stress_results)));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.configure_cleanup() AS
$cfg$
BEGIN
  PERFORM flow.configure_flow('demo.cleanup', $j$
  {
    "argument_schema": {
      "type": "object",
      "description": "remove demo data",
      "properties": {
        "results": {"type": "boolean", "default": false, "description": "also clear the stress test results"}
      },
      "x-order": ["results"],
      "additionalProperties": false
    },
    "nodes": [
      {"node": "demo.cln_check", "target": "SELF", "routine": "demo.cln_check"},
      {"node": "demo.cln_warehouse", "target": "SELF", "routine": "demo.cln_warehouse",
       "dependencies": [{"parent": "demo.cln_check"}]},
      {"node": "demo.cln_matviews", "target": "SELF", "routine": "demo.cln_matviews",
       "dependencies": [{"parent": "demo.cln_warehouse"}]},
      {"node": "demo.cln_state", "target": "SELF", "routine": "demo.cln_state",
       "dependencies": [{"parent": "demo.cln_check"}]},
      {"node": "demo.cln_task_history", "target": "SELF", "routine": "demo.cln_task_history",
       "dependencies": [{"parent": "demo.cln_check"}]},
      {"node": "demo.cln_results", "target": "SELF", "routine": "demo.cln_results",
       "dependencies": [{"parent": "demo.cln_check"}]},
      {"node": "demo.cln_report", "target": "SELF", "routine": "demo.cln_report",
       "dependencies": [{"parent": "demo.cln_matviews"}, {"parent": "demo.cln_state"},
                        {"parent": "demo.cln_task_history"}, {"parent": "demo.cln_results"}]}
    ]
  }$j$);
END;
$cfg$ LANGUAGE plpgsql;


/* ===========================================================================
 * catalog
 * ======================================================================== */

CREATE TABLE IF NOT EXISTS demo.catalog
(
  flow TEXT PRIMARY KEY,
  category TEXT NOT NULL,
  description TEXT NOT NULL,
  example_arguments JSONB NOT NULL DEFAULT '{}',
  failure_arguments JSONB
);

/* rows from versions before the demo. prefix */
DELETE FROM demo.catalog WHERE flow NOT LIKE 'demo.%';

INSERT INTO demo.catalog(flow, category, description, example_arguments, failure_arguments)
VALUES
  ('demo.showcase', 'basics',
   'nightly ETL shaped flow to watch: 4 parallel extracts, 6 branches after validation (fact steps, callbacks that yield, a failure recovered by a fallback, a flow run per region from steps, a failure that ends its branch), reconcile, publish, and a period close that runs as a flow node',
   '{"sleep_ms": 2500}', '{"sleep_ms": 2500, "fail_pct": 10}'),
  ('demo.showcase_region', 'basics',
   'a showcase regional feed (build, upload): demo.showcase runs one per region from its regional_feeds steps; the south region''s upload fails',
   '{"sleep_ms": 2500, "region": "east"}', '{"sleep_ms": 2500, "region": "south"}'),
  ('demo.showcase_close', 'basics',
   'the showcase period close (archive, verify, snapshot, close books): demo.showcase runs it as its close_period flow node',
   '{"sleep_ms": 2500}', '{"sleep_ms": 2500, "fail_pct": 10}'),
  ('demo.nested', 'basics',
   'flow nodes two levels deep: two regions and a partner feed run as flows of their own; failures recovered inside a child run, and a failed child run recovered one level up',
   '{"sleep_ms": 1500}', '{"sleep_ms": 1500, "fail_pct": 10}'),
  ('demo.nested_region', 'basics',
   'loads one region (extract, a quality check flow node, load): demo.nested runs it twice',
   '{"sleep_ms": 1500}', '{"sleep_ms": 1500, "fail_pct": 10}'),
  ('demo.nested_quality', 'basics',
   'data quality checks with a failure recovered by quarantine: runs inside demo.nested_region',
   '{"sleep_ms": 1500}', '{"sleep_ms": 1500, "fail_pct": 10}'),
  ('demo.nested_partner', 'basics',
   'a partner feed that fails by default: demo.nested runs it and recovers',
   '{"sleep_ms": 1500}', '{"failures": false, "sleep_ms": 1500}'),
  ('demo.fake_page', 'basics',
   'a page build ten levels deep: a user database (config), a warehouse controller (analysis) and 8 KPI blocks (revenue, sales, marketing, ...), each a flow node running demo.fake_page_kpi_block over the 10 servers under analysis; about 5 minutes',
   '{}', '{"fail_pct": 5}'),
  ('demo.fake_page_kpi_block', 'basics',
   'one KPI block of demo.fake_page: partition the customers on analysis, 10 shards of about 10% of them each (one per server, 500 batches each), then a finalize that gates on all 10 and verifies',
   '{}', '{"fail_pct": 5}'),
  ('demo.pipeline', 'basics',
   'extract -> 6 parallel transform steps -> load -> report',
   '{}', '{"fail_part": 3}'),
  ('demo.stress_step_fanout', 'stress: flow',
   'one node pushes N dynamic steps on a 32 slot target',
   '{"steps": 500, "sleep_ms": 0}', '{"steps": 500, "fail_pct": 10}'),
  ('demo.stress_dag_wide', 'stress: flow',
   '122 node DAG (12 layers x 10), 1-2 dependencies per node',
   '{"sleep_ms": 0}', '{"fail_pct": 5}'),
  ('demo.stress_dag_deep', 'stress: flow',
   '60 node chain: wall time / 60 = per-hop scheduling latency',
   '{"sleep_ms": 0}', NULL),
  ('demo.stress_subflows', 'stress: flow',
   'fan out into N child flows (steps_to_flow), each a 3 node chain',
   '{"children": 50}', NULL),
  ('demo.stress_async_raw', 'stress: async',
   'push N raw async tasks (select 0 / pg_sleep), wait for drain, measure',
   '{"tasks": 2000, "sleep_ms": 0}', NULL),
  ('demo.stress_pool_contention', 'stress: async',
   '400 short steps on a 32 slot target alongside 40 slow steps on a 2 slot target',
   '{"wide_steps": 400, "narrow_steps": 40}', NULL),
  ('demo.stress_async_insert', 'stress: async',
   'async per-task overhead: N tiny single-row INSERT tasks pushed with async.push_tasks, drained, verified',
   '{"rows": 100000}', NULL),
  ('demo.stress_step_tree', 'stress: flow',
   '100k dynamic steps spread over a 100 node tree, 10 levels deep',
   '{"steps": 100000, "sleep_ms": 0}', '{"steps": 100000, "fail_pct": 1}'),
  ('demo.stress_async_select', 'stress: async',
   'async per-task overhead with no work: N literal SELECT 0 tasks pushed with async.push_tasks, drained, verified',
   '{"tasks": 100000}', NULL),
  ('demo.stress_async_finish', 'stress: async',
   'asynchronous finish overhead: N tasks on an asynchronous-finish target, each finished by an outside session with its own async.finish() and commit, drained, verified',
   '{"tasks": 100000, "finishers": 4}', NULL),
  ('demo.stress_step_tree_select', 'stress: flow',
   'flow per-step overhead: 100k PERFORM 0 steps spread over a 100 node tree, 10 levels deep',
   '{"steps": 100000}', NULL),
  ('demo.stress_queue', 'stress: async',
   'queue mode: N tasks without a query claimed by consumer steps with async.get_tasks_wait(), acknowledged (mode ack) or fetch and forget (mode fetch); checks exactly once delivery and the pool tracker',
   '{"tasks": 100000, "consumers": 4, "mode": "ack"}', NULL),
  ('demo.stress_async_callbacks', 'stress: async',
   'N yielded tasks finished by simulated callbacks 0..3s later',
   '{"steps": 300, "max_delay_ms": 3000, "fail_pct": 5}', '{"fail_pct": 30}'),
  ('demo.etl_nightly', 'orchestration',
   'generate source -> extract -> data quality gate -> dims -> per-day fact load -> marts + analyze -> publish',
   '{"orders": 20000, "days": 14}', '{"inject_bad_rows": true}'),
  ('demo.matview_refresh', 'orchestration',
   'refresh dependent materialized views in order, independent ones in parallel, then snapshot',
   '{"sleep_ms": 500}', NULL),
  ('demo.partition_maintenance', 'orchestration',
   'create daily partitions ahead, ingest, drop partitions past retention, analyze',
   '{"days_ahead": 7, "retain_days": 14}', NULL),
  ('demo.backfill_chunked', 'orchestration',
   'backfill a new column in key-range chunks, verify, enforce NOT NULL',
   '{"rows": 200000, "chunk": 10000}', NULL),
  ('demo.tenant_fanout', 'orchestration',
   'one child flow per tenant (extract -> transform -> load), then summarize',
   '{"tenants": 12}', '{"tenants": 12, "fail_tenant": "t03"}'),
  ('demo.wait_for_upstream', 'orchestration',
   'sensor waits (deferring, not blocking) for another system''s export, then consumes it',
   '{"export_delay_s": 8}', '{"never_export": true, "max_attempts": 5}'),
  ('demo.timeout_and_cleanup', 'orchestration',
   'a job exceeds its 5s timeout; the continue_on_failure cleanup still runs and publish is skipped (needs current pgasync: older versions finish timed-out tasks as CANCELED and skip the cleanup)',
   '{}', NULL),
  ('demo.best_effort_fanout', 'orchestration',
   'notify 40 partners, tolerate failures, report what needs a retry',
   '{"partners": 40, "fail_pct": 15}', NULL),
  ('demo.paginated_fetch', 'orchestration',
   'API pagination: each page''s response pushes the next page as a step of the same node; verify checks every page was fetched once. late_page makes a response arrive after its step timed out: the node fails and the late push is refused',
   '{"accounts": 100, "max_pages": 30}', '{"late_page": 2}'),
  ('demo.cleanup', 'maintenance',
   'remove the data the demos leave behind (demo_wh tables, run-time tables, sensor state, async batch task history); {"results": true} also clears stress results',
   '{}', NULL)
ON CONFLICT (flow) DO UPDATE SET
  category = excluded.category,
  description = excluded.description,
  example_arguments = excluded.example_arguments,
  failure_arguments = excluded.failure_arguments;

/* stress results with the run's status, newest first */
CREATE OR REPLACE VIEW demo.v_stress_results AS
  SELECT r.*, f.processed - f.created AS flow_duration
  FROM demo.stress_results r
  LEFT JOIN flow.flow f USING (flow_id)
  ORDER BY r.stress_result_id DESC;


/* ===========================================================================
 * install / uninstall
 * ======================================================================== */

/* create (or refresh) the demo targets, the callback pump and every demo
 * flow.  Child flows (steps_to_flow) are configured before their parents.
 */
CREATE OR REPLACE PROCEDURE demo.install() AS
$$
BEGIN
  CALL demo.configure_targets();

  /* finishes simulated callbacks; async re-reads loop routines every cycle */
  PERFORM async.push_routine('LOOP', 'demo.callback_pump()');

  CALL demo.configure_pipeline();
  CALL demo.configure_showcase();
  CALL demo.configure_nested();
  CALL demo.configure_fake_page();
  CALL demo.configure_stress_step_fanout();
  CALL demo.configure_stress_dag_wide();
  CALL demo.configure_stress_dag_deep();
  CALL demo.configure_stress_subflow_child();
  CALL demo.configure_stress_subflows();
  CALL demo.configure_stress_async_raw();
  CALL demo.configure_stress_pool_contention();
  CALL demo.configure_stress_async_callbacks();
  CALL demo.configure_stress_async_insert();
  CALL demo.configure_stress_step_tree();
  CALL demo.configure_stress_async_select();
  CALL demo.configure_stress_async_finish();
  CALL demo.configure_stress_step_tree_select();
  CALL demo.configure_stress_queue();
  CALL demo.configure_etl_nightly();
  CALL demo.configure_matview_refresh();
  CALL demo.configure_partition_maintenance();
  CALL demo.configure_backfill_chunked();
  CALL demo.configure_tenant_sync();
  CALL demo.configure_tenant_fanout();
  CALL demo.configure_wait_for_upstream();
  CALL demo.configure_timeout_and_cleanup();
  CALL demo.configure_best_effort_fanout();
  CALL demo.configure_paginated_fetch();
  CALL demo.configure_cleanup();
END;
$$ LANGUAGE plpgsql;

/* remove every demo.* flow, its nodes and its run history, and stop the
 * callback pump.  Refuses while a demo flow is running (cancel it first).
 * The demo targets are left in place (they are part of the shared async
 * configuration and may be in use), as are the demo routines and tables.
 */
CREATE OR REPLACE PROCEDURE demo.uninstall() AS
$$
DECLARE
  _running INT;
BEGIN
  SELECT count(*) INTO _running
  FROM flow.flow
  WHERE flow LIKE 'demo.%' AND processed IS NULL;

  IF _running > 0
  THEN
    RAISE EXCEPTION 'demo: % demo flow run(s) still running; cancel them first',
      _running;
  END IF;

  DELETE FROM flow.arguments a
  USING flow.flow f
  WHERE a.flow_id = f.flow_id AND f.flow LIKE 'demo.%';

  DELETE FROM flow.flow WHERE flow LIKE 'demo.%';

  /* cascades to flow_node and dependency_configuration */
  DELETE FROM flow.flow_configuration WHERE flow LIKE 'demo.%';

  /* nodes are shared between flows: only remove ones no flow still uses */
  DELETE FROM flow.node n
  WHERE
    n.node LIKE 'demo.%'
    AND NOT EXISTS (SELECT 1 FROM flow.flow_node fn WHERE fn.node = n.node);

  UPDATE async.control SET
    loop_routines = array_remove(loop_routines, 'demo.callback_pump()');

  DELETE FROM demo.pending_callback;
  DELETE FROM demo.pf_page;
END;
$$ LANGUAGE plpgsql;

/* the session's own setting again: loaded in an interactive session, the
 * warning level above would otherwise hide every notice that follows,
 * async.main()'s startup messages included
 */
RESET client_min_messages;
