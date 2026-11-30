/*
 * pgflow demo flows
 * =================
 *
 * Demonstration and stress-test flows for pgasync + pgflow.  Install into a
 * database that already has async, flow (and optionally pgflow_api):
 *
 *   psql -v ON_ERROR_STOP=1 -f demo_flows.sql
 *
 * Idempotent: re-running replaces routines and flow configurations.  Every
 * flow takes optional JSON arguments (see demo.catalog or the README); run
 * one with defaults from the UI with {} or from SQL:
 *
 *   SELECT flow.create_flow('etl_nightly', '{}');
 *   SELECT demo.launch('stress_dag_wide', 5);         -- 5 concurrent runs
 *   SELECT * FROM demo.stress_results ORDER BY 1 DESC; -- stress measurements
 *
 * Objects:
 *   schema demo     routines, the simulated callback service, stress results
 *   schema demo_wh  a small synthetic warehouse the "real work" flows operate on
 *
 * Targets (created/merged into the async configuration, existing targets and
 * pools are preserved):
 *   SELF         general work in this database (normally created by async)
 *   DEMO_WIDE    32 concurrent slots, used for throughput tests
 *   DEMO_NARROW  2 concurrent slots, used to show pool contention
 *   DEMO_ASYNC   asynchronous finish: tasks yield until something calls
 *                async.finish / flow.finish (callbacks, child flows)
 */

\set ON_ERROR_STOP 1
SET client_min_messages = warning;

CREATE SCHEMA IF NOT EXISTS demo;
CREATE SCHEMA IF NOT EXISTS demo_wh;

/* ---------------------------------------------------------------------------
 * targets
 * ------------------------------------------------------------------------- */

DO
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
    SELECT COALESCE(
      self_connection_string,
      format('host=localhost user=%s dbname=%s', current_user, current_database()))
    INTO _cs
    FROM async.control;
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
        AND t.target NOT IN ('SELF', 'DEMO_WIDE', 'DEMO_NARROW', 'DEMO_ASYNC')),
      '[]'::JSONB)
    || jsonb_build_array(
      jsonb_build_object('target', 'SELF', 'connection_string', _cs,
        'max_concurrency', COALESCE(_self_conc, 8)),
      jsonb_build_object('target', 'DEMO_WIDE', 'connection_string', _cs,
        'max_concurrency', 32),
      jsonb_build_object('target', 'DEMO_NARROW', 'connection_string', _cs,
        'max_concurrency', 2),
      jsonb_build_object('target', 'DEMO_ASYNC', 'connection_string', _cs,
        'max_concurrency', 50, 'asynchronous_finish', true)),
    'concurrency_pools',
    COALESCE((
      SELECT jsonb_agg(to_jsonb(p))
      FROM async.concurrency_pool p
      WHERE p.concurrency_pool NOT IN (SELECT target FROM async.target)),
      '[]'::JSONB));

  PERFORM async.configure(_cfg);
END;
$targets$;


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


/* ---------------------------------------------------------------------------
 * simulated callback service (for asynchronous-finish targets)
 *
 * Tasks on DEMO_ASYNC yield when their query returns and stay unfinished until
 * someone calls async.finish().  Routines that model "fire a request, get a
 * callback later" register the task here with a due time; demo.callback_pump()
 * runs inside the orchestrator loop (an async LOOP routine) and finishes due
 * tasks in bulk, as an external service would by calling flow.finish().
 * ------------------------------------------------------------------------- */

CREATE TABLE IF NOT EXISTS demo.pending_callback
(
  task_id BIGINT PRIMARY KEY,
  due TIMESTAMPTZ NOT NULL,
  fail BOOL NOT NULL DEFAULT false,
  message TEXT
);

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

CREATE OR REPLACE PROCEDURE demo.callback_pump() AS
$$
DECLARE
  r RECORD;
BEGIN
  FOR r IN
    WITH due AS
    (
      DELETE FROM demo.pending_callback
      WHERE task_id IN (
        SELECT task_id
        FROM demo.pending_callback
        WHERE due <= clock_timestamp()
        ORDER BY due
        LIMIT 2000)
      RETURNING task_id, fail, message
    )
    SELECT fail, min(message) AS message, array_agg(task_id) AS task_ids
    FROM due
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

SELECT async.push_routine('LOOP', 'demo.callback_pump()');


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

SELECT flow.configure_flow('stress_step_fanout', $j$
{
  "nodes": [
    {"node": "ssf_fanout", "target": "DEMO_WIDE",
     "node_routine": "demo.ssf_plan", "step_routine": "demo.work",
     "all_steps_must_complete": false},
    {"node": "ssf_report", "target": "SELF", "routine": "demo.stress_report",
     "dependencies": [{"parent": "ssf_fanout", "continue_on_failure": true}]}
  ]
}$j$);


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

SELECT flow.configure_flow('stress_dag_wide', demo.dag_config('sdw', 12, 10, 50));


/* --- stress_dag_deep --------------------------------------------------------
 * A 60 node chain: measures per-hop scheduling latency (wall time / 60).
 *   sleep_ms (0)
 */
SELECT flow.configure_flow('stress_dag_deep', jsonb_build_object('nodes',
  (
    SELECT jsonb_agg(n)
    FROM
    (
      SELECT jsonb_build_object(
        'node', format('sdd_%s', lpad(i::TEXT, 3, '0')),
        'target', 'SELF',
        'routine', 'demo.work',
        'dependencies',
        CASE WHEN i > 1 THEN jsonb_build_array(jsonb_build_object('parent',
          format('sdd_%s', lpad((i - 1)::TEXT, 3, '0'))))
        END) AS n
      FROM generate_series(1, 60) i
      UNION ALL
      SELECT '{"node": "sdd_report", "target": "SELF", "routine": "demo.stress_report",
        "dependencies": [{"parent": "sdd_060", "continue_on_failure": true}]}'::JSONB
    ) q
  )));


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
  WHILE _waited < 600 AND EXISTS (
    SELECT 1 FROM async.task_running
    WHERE task_data->>'demo_batch' = 'sar-' || _args.flow_id)
  LOOP
    PERFORM pg_sleep(0.5);
    _waited := _waited + 1;
  END LOOP;

  CALL demo.record_stress(_args, 'sar-' || _args.flow_id,
    'raw async tasks' || CASE WHEN _waited > 0 THEN ', report waited for drain' ELSE '' END);
END;
$$ LANGUAGE plpgsql;

SELECT flow.configure_flow('stress_async_raw', $j$
{
  "nodes": [
    {"node": "sar_push", "target": "SELF", "routine": "demo.sar_push"},
    {"node": "sar_wait", "target": "SELF", "routine": "demo.sar_wait",
     "node_timeout": "30 minutes",
     "dependencies": [{"parent": "sar_push"}]},
    {"node": "sar_report", "target": "SELF", "routine": "demo.sar_report",
     "dependencies": [{"parent": "sar_wait"}]}
  ]
}$j$);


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

SELECT flow.configure_flow('stress_pool_contention', $j$
{
  "nodes": [
    {"node": "spc_start", "target": "SELF", "routine": "demo.noop"},
    {"node": "spc_wide", "target": "DEMO_WIDE",
     "node_routine": "demo.spc_plan_wide", "step_routine": "demo.work",
     "dependencies": [{"parent": "spc_start"}]},
    {"node": "spc_narrow", "target": "DEMO_NARROW",
     "node_routine": "demo.spc_plan_narrow", "step_routine": "demo.work",
     "dependencies": [{"parent": "spc_start"}]},
    {"node": "spc_report", "target": "SELF", "routine": "demo.stress_report",
     "dependencies": [{"parent": "spc_wide", "continue_on_failure": true},
                      {"parent": "spc_narrow", "continue_on_failure": true}]}
  ]
}$j$);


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

SELECT flow.configure_flow('stress_async_callbacks', $j$
{
  "nodes": [
    {"node": "sac_requests", "target": "DEMO_ASYNC", "synchronous": true,
     "node_routine": "demo.sac_plan", "step_routine": "demo.sac_request",
     "all_steps_must_complete": false, "track_yielded": "none",
     "step_timeout": "5 minutes"},
    {"node": "sac_report", "target": "SELF", "routine": "demo.stress_report",
     "dependencies": [{"parent": "sac_requests", "continue_on_failure": true}]}
  ]
}$j$);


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

SELECT flow.configure_flow('stress_subflow_child', $j$
{
  "nodes": [
    {"node": "ssc_a", "target": "SELF", "routine": "demo.work"},
    {"node": "ssc_b", "target": "SELF", "routine": "demo.work",
     "dependencies": [{"parent": "ssc_a"}]},
    {"node": "ssc_c", "target": "SELF", "routine": "demo.work",
     "dependencies": [{"parent": "ssc_b"}]}
  ]
}$j$);

SELECT flow.configure_flow('stress_subflows', $j$
{
  "nodes": [
    {"node": "ssub_spawn", "target": "DEMO_ASYNC", "synchronous": true,
     "node_routine": "demo.ssub_plan", "steps_to_flow": "stress_subflow_child"},
    {"node": "ssub_report", "target": "SELF", "routine": "demo.stress_report",
     "dependencies": [{"parent": "ssub_spawn", "continue_on_failure": true}]}
  ]
}$j$);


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
  TRUNCATE demo_wh.stg_customer;
  INSERT INTO demo_wh.stg_customer SELECT * FROM demo_wh.src_customer;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.etl_extract_orders(_args flow.callback_arguments_t) AS
$$
BEGIN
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
  REFRESH MATERIALIZED VIEW demo_wh.mv_daily_sales;
  REFRESH MATERIALIZED VIEW demo_wh.mv_region_daily;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.etl_analyze(_args flow.callback_arguments_t) AS
$$
BEGIN
  ANALYZE demo_wh.dim_customer;
  ANALYZE demo_wh.fact_order;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.etl_publish(_args flow.callback_arguments_t) AS
$$
BEGIN
  INSERT INTO demo_wh.etl_run_log(flow_id, orders_loaded, customers_loaded, notes)
  SELECT _args.flow_id,
    (SELECT count(*) FROM demo_wh.stg_order),
    (SELECT count(*) FROM demo_wh.stg_customer),
    'published'
  ON CONFLICT (flow_id) DO UPDATE SET finished = now(), notes = 'republished';
END;
$$ LANGUAGE plpgsql;

SELECT flow.configure_flow('etl_nightly', $j$
{
  "nodes": [
    {"node": "etl_generate_source", "target": "SELF", "routine": "demo.etl_generate_source"},
    {"node": "etl_extract_customers", "target": "SELF", "routine": "demo.etl_extract_customers",
     "dependencies": [{"parent": "etl_generate_source"}]},
    {"node": "etl_extract_orders", "target": "SELF", "routine": "demo.etl_extract_orders",
     "dependencies": [{"parent": "etl_generate_source"}]},
    {"node": "etl_validate", "target": "SELF", "routine": "demo.etl_validate",
     "dependencies": [{"parent": "etl_extract_customers"}, {"parent": "etl_extract_orders"}]},
    {"node": "etl_load_dim", "target": "SELF", "routine": "demo.etl_load_dim",
     "dependencies": [{"parent": "etl_validate"}]},
    {"node": "etl_load_fact", "target": "DEMO_WIDE",
     "node_routine": "demo.etl_plan_fact", "step_routine": "demo.etl_load_fact_day",
     "dependencies": [{"parent": "etl_load_dim"}]},
    {"node": "etl_refresh_marts", "target": "SELF", "routine": "demo.etl_refresh_marts",
     "dependencies": [{"parent": "etl_load_fact"}]},
    {"node": "etl_analyze", "target": "SELF", "routine": "demo.etl_analyze",
     "dependencies": [{"parent": "etl_load_fact"}]},
    {"node": "etl_publish", "target": "SELF", "routine": "demo.etl_publish",
     "dependencies": [{"parent": "etl_refresh_marts"},
                      {"parent": "etl_analyze", "continue_on_failure": true}]}
  ]
}$j$);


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
  _mv TEXT := 'demo_wh.' || replace(_args.node, 'mvr_', 'mv_');
BEGIN
  CALL demo.sleep_ms(demo.arg_num(_args, 'sleep_ms', 0));
  EXECUTE 'REFRESH MATERIALIZED VIEW ' || _mv;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.mv_snapshot(_args flow.callback_arguments_t) AS
$$
BEGIN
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

SELECT flow.configure_flow('matview_refresh', $j$
{
  "nodes": [
    {"node": "mvr_daily_sales", "target": "SELF", "routine": "demo.mv_refresh"},
    {"node": "mvr_monthly_sales", "target": "SELF", "routine": "demo.mv_refresh",
     "dependencies": [{"parent": "mvr_daily_sales"}]},
    {"node": "mvr_region_daily", "target": "SELF", "routine": "demo.mv_refresh"},
    {"node": "mvr_customer_ltv", "target": "SELF", "routine": "demo.mv_refresh"},
    {"node": "mvr_snapshot", "target": "SELF", "routine": "demo.mv_snapshot",
     "dependencies": [{"parent": "mvr_monthly_sales"}, {"parent": "mvr_region_daily"},
                      {"parent": "mvr_customer_ltv"}]}
  ]
}$j$);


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
  EXECUTE format(
    'CREATE TABLE IF NOT EXISTS demo_wh.%I PARTITION OF demo_wh.event '
    'FOR VALUES FROM (%L) TO (%L)',
    'event_' || to_char(_day, 'YYYYMMDD'), _day, _day + 1);
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.pm_ingest_today(_args flow.callback_arguments_t) AS
$$
BEGIN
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
  ANALYZE demo_wh.event;
END;
$$ LANGUAGE plpgsql;

SELECT flow.configure_flow('partition_maintenance', $j$
{
  "nodes": [
    {"node": "pm_ensure_parent", "target": "SELF", "routine": "demo.pm_ensure_parent"},
    {"node": "pm_create_partitions", "target": "SELF",
     "node_routine": "demo.pm_plan_partitions", "step_routine": "demo.pm_create_partition",
     "dependencies": [{"parent": "pm_ensure_parent"}]},
    {"node": "pm_ingest_today", "target": "SELF", "routine": "demo.pm_ingest_today",
     "dependencies": [{"parent": "pm_create_partitions"}]},
    {"node": "pm_drop_expired", "target": "SELF",
     "node_routine": "demo.pm_plan_drop", "step_routine": "demo.pm_drop_partition",
     "dependencies": [{"parent": "pm_create_partitions"}]},
    {"node": "pm_analyze", "target": "SELF", "routine": "demo.pm_analyze",
     "dependencies": [{"parent": "pm_ingest_today"}, {"parent": "pm_drop_expired"}]}
  ]
}$j$);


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
  ALTER TABLE demo_wh.account ALTER COLUMN balance_cents SET NOT NULL;
END;
$$ LANGUAGE plpgsql;

SELECT flow.configure_flow('backfill_chunked', $j$
{
  "nodes": [
    {"node": "bf_prepare", "target": "SELF", "routine": "demo.bf_prepare"},
    {"node": "bf_backfill", "target": "DEMO_WIDE",
     "node_routine": "demo.bf_plan_chunks", "step_routine": "demo.bf_chunk",
     "dependencies": [{"parent": "bf_prepare"}]},
    {"node": "bf_verify", "target": "SELF", "routine": "demo.bf_verify",
     "dependencies": [{"parent": "bf_backfill"}]},
    {"node": "bf_enforce", "target": "SELF", "routine": "demo.bf_enforce",
     "dependencies": [{"parent": "bf_verify"}]}
  ]
}$j$);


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

  IF _tenant = _args.flow_arguments->>'fail_tenant' AND _args.node = 'ts_transform'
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

SELECT flow.configure_flow('tenant_sync', $j$
{
  "nodes": [
    {"node": "ts_extract", "target": "SELF", "routine": "demo.tenant_stage"},
    {"node": "ts_transform", "target": "SELF", "routine": "demo.tenant_stage",
     "dependencies": [{"parent": "ts_extract"}]},
    {"node": "ts_load", "target": "SELF", "routine": "demo.tenant_stage",
     "dependencies": [{"parent": "ts_transform"}]}
  ]
}$j$);

SELECT flow.configure_flow('tenant_fanout', $j$
{
  "nodes": [
    {"node": "tf_tenants", "target": "DEMO_ASYNC", "synchronous": true,
     "node_routine": "demo.tf_list_tenants", "steps_to_flow": "tenant_sync"},
    {"node": "tf_summarize", "target": "SELF", "routine": "demo.tf_summarize",
     "dependencies": [{"parent": "tf_tenants"}]}
  ]
}$j$);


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

SELECT flow.configure_flow('wait_for_upstream', $j$
{
  "nodes": [
    {"node": "wfu_upstream_export", "target": "SELF", "routine": "demo.wfu_upstream"},
    {"node": "wfu_wait_for_export", "target": "SELF", "routine": "demo.wfu_sensor",
     "node_timeout": "10 minutes"},
    {"node": "wfu_consume", "target": "SELF", "routine": "demo.wfu_consume",
     "dependencies": [{"parent": "wfu_upstream_export"}, {"parent": "wfu_wait_for_export"}]}
  ]
}$j$);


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

SELECT flow.configure_flow('timeout_and_cleanup', $j$
{
  "nodes": [
    {"node": "tc_long_job", "target": "SELF", "routine": "demo.tc_long_job",
     "node_timeout": "5 seconds"},
    {"node": "tc_cleanup", "target": "SELF", "routine": "demo.work",
     "dependencies": [{"parent": "tc_long_job", "continue_on_failure": true}]},
    {"node": "tc_publish", "target": "SELF", "routine": "demo.work",
     "dependencies": [{"parent": "tc_long_job"}]}
  ]
}$j$);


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
  CALL flow.push_steps(_args.flow_id, _args.node, _steps);
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE PROCEDURE demo.bef_notify(_args flow.callback_arguments_t) AS
$$
BEGIN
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
  SELECT
    count(*) AS total,
    count(*) FILTER (WHERE failed) AS failed,
    string_agg(step_arguments->>'partner', ', ' ORDER BY step_arguments->>'partner')
      FILTER (WHERE failed) AS failed_partners
  INTO r
  FROM flow.v_flow_task
  WHERE flow_id = _args.flow_id AND node = 'bef_notify' AND NOT is_node;

  PERFORM async.log(format('demo best_effort_fanout #%s: %s of %s partners notified%s',
    _args.flow_id, r.total - r.failed, r.total,
    COALESCE('; retry: ' || r.failed_partners, '')));
END;
$$ LANGUAGE plpgsql;

SELECT flow.configure_flow('best_effort_fanout', $j$
{
  "nodes": [
    {"node": "bef_notify", "target": "DEMO_WIDE",
     "node_routine": "demo.bef_plan", "step_routine": "demo.bef_notify",
     "all_steps_must_complete": false},
    {"node": "bef_report", "target": "SELF", "routine": "demo.bef_report",
     "dependencies": [{"parent": "bef_notify"}]}
  ]
}$j$);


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
SELECT flow.configure_flow('demo_pipeline', $j$
{
  "nodes": [
    {"node": "demo_extract", "target": "SELF", "routine": "demo.extract"},
    {"node": "demo_transform", "target": "SELF", "empty": false,
     "node_routine": "demo.transform", "step_routine": "demo.transform_part",
     "steps": [{"part": 1}, {"part": 2}, {"part": 3},
               {"part": 4}, {"part": 5}, {"part": 6}],
     "dependencies": [{"parent": "demo_extract"}]},
    {"node": "demo_load", "target": "SELF", "routine": "demo.load",
     "dependencies": [{"parent": "demo_transform"}]},
    {"node": "demo_report", "target": "SELF", "routine": "demo.report",
     "dependencies": [{"parent": "demo_load", "continue_on_failure": true}]}
  ]
}$j$);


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

INSERT INTO demo.catalog(flow, category, description, example_arguments, failure_arguments)
VALUES
  ('demo_pipeline', 'basics',
   'extract -> 6 parallel transform steps -> load -> report',
   '{}', '{"fail_part": 3}'),
  ('stress_step_fanout', 'stress: flow',
   'one node pushes N dynamic steps on a 32 slot target',
   '{"steps": 500, "sleep_ms": 0}', '{"steps": 500, "fail_pct": 10}'),
  ('stress_dag_wide', 'stress: flow',
   '122 node DAG (12 layers x 10), 1-2 dependencies per node',
   '{"sleep_ms": 0}', '{"fail_pct": 5}'),
  ('stress_dag_deep', 'stress: flow',
   '60 node chain: wall time / 60 = per-hop scheduling latency',
   '{"sleep_ms": 0}', NULL),
  ('stress_subflows', 'stress: flow',
   'fan out into N child flows (steps_to_flow), each a 3 node chain',
   '{"children": 50}', NULL),
  ('stress_async_raw', 'stress: async',
   'push N raw async tasks (select 0 / pg_sleep), wait for drain, measure',
   '{"tasks": 2000, "sleep_ms": 0}', NULL),
  ('stress_pool_contention', 'stress: async',
   '400 short steps on a 32 slot target alongside 40 slow steps on a 2 slot target',
   '{"wide_steps": 400, "narrow_steps": 40}', NULL),
  ('stress_async_callbacks', 'stress: async',
   'N yielded tasks finished by simulated callbacks 0..3s later',
   '{"steps": 300, "max_delay_ms": 3000, "fail_pct": 5}', '{"fail_pct": 30}'),
  ('etl_nightly', 'orchestration',
   'generate source -> extract -> data quality gate -> dims -> per-day fact load -> marts + analyze -> publish',
   '{"orders": 20000, "days": 14}', '{"inject_bad_rows": true}'),
  ('matview_refresh', 'orchestration',
   'refresh dependent materialized views in order, independent ones in parallel, then snapshot',
   '{"sleep_ms": 500}', NULL),
  ('partition_maintenance', 'orchestration',
   'create daily partitions ahead, ingest, drop partitions past retention, analyze',
   '{"days_ahead": 7, "retain_days": 14}', NULL),
  ('backfill_chunked', 'orchestration',
   'backfill a new column in key-range chunks, verify, enforce NOT NULL',
   '{"rows": 200000, "chunk": 10000}', NULL),
  ('tenant_fanout', 'orchestration',
   'one child flow per tenant (extract -> transform -> load), then summarize',
   '{"tenants": 12}', '{"tenants": 12, "fail_tenant": "t03"}'),
  ('wait_for_upstream', 'orchestration',
   'sensor waits (deferring, not blocking) for another system''s export, then consumes it',
   '{"export_delay_s": 8}', '{"never_export": true, "max_attempts": 5}'),
  ('timeout_and_cleanup', 'orchestration',
   'a job exceeds its 5s timeout; cleanup should still run and publish is skipped (see README: timed-out tasks currently finish as CANCELED, which flow does not process)',
   '{}', NULL),
  ('best_effort_fanout', 'orchestration',
   'notify 40 partners, tolerate failures, report what needs a retry',
   '{"partners": 40, "fail_pct": 15}', NULL)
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
