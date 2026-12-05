/* flow.push_steps(): steps only join a node that is still running.
 * Run by test/regress.sh (section steps) on a fresh install with no
 * orchestrator running; :cs is a connection string back to this database,
 * for the concurrent cases.  The session finishing a node poses as the
 * orchestrator (async.control.pid), since only it may finish tasks.  Prints
 * PASS/FAIL lines and a final "<n> of <m> passed".
 */
\set ON_ERROR_STOP 1
\pset format unaligned
\pset tuples_only on
SET client_min_messages = warning;

CREATE TEMP TABLE results (name TEXT, ok BOOL, got TEXT);

INSERT INTO async.target(target, max_concurrency, connection_string, asynchronous_finish)
VALUES ('PS_ASYNC', 4, 'dbname=none', true);

CREATE PROCEDURE public.ps_noop(_args flow.callback_arguments_t) AS
$$ BEGIN END; $$ LANGUAGE plpgsql;

SELECT flow.configure_flow('ps.pages',
  '{"nodes": [{"node": "ps_fetch", "target": "PS_ASYNC", "routine": "public.ps_noop"}]}');

/* the run's steps as "page:state" in page order */
CREATE FUNCTION pg_temp.steps(_flow_id BIGINT) RETURNS TEXT AS
$$
  SELECT COALESCE(string_agg(
    format('%s:%s', step_arguments->>'page',
      CASE
        WHEN processed IS NULL THEN 'pending'
        WHEN failed THEN 'failed'
        ELSE 'done'
      END),
    ' ' ORDER BY (step_arguments->>'page')::INT), '<none>')
  FROM flow.v_flow_task
  WHERE flow_id = _flow_id AND NOT is_node;
$$ LANGUAGE SQL;

CREATE FUNCTION pg_temp.node_task(_flow_id BIGINT) RETURNS BIGINT AS
$$
  SELECT task_id FROM flow.v_flow_task WHERE flow_id = _flow_id AND is_node;
$$ LANGUAGE SQL;

/* finish a task as the orchestrator would, from another connection */
CREATE FUNCTION pg_temp.finish_sql(_task_id BIGINT, _status TEXT) RETURNS TEXT AS
$f$
  SELECT format(
    $q$DO $d$ BEGIN
         UPDATE async.control SET pid = pg_backend_pid();
         PERFORM async.finish_internal(array[%s]::BIGINT[], %L, 'test', %L, NULL);
       END $d$$q$,
    _task_id, _status, CASE WHEN _status != 'FINISHED' THEN 'test failure' END);
$f$ LANGUAGE SQL;

SELECT dblink_connect('ps_a', :'cs');
SELECT dblink_connect('ps_b', :'cs');

/* --- a running node takes steps, once ------------------------------------ */
SELECT flow.create_flow('ps.pages', '{}') AS f1 \gset
CALL flow.push_steps(:f1, 'ps_fetch', array['{"page": 1}']::JSONB[]);
CALL flow.push_steps(:f1, 'ps_fetch', array['{"page": 2}']::JSONB[]);
CALL flow.push_steps(:f1, 'ps_fetch', array['{"page": 2}']::JSONB[]);

INSERT INTO results VALUES
  ('a running node takes pushed steps; a repeated page is pushed once',
    pg_temp.steps(:f1) = '1:pending 2:pending', pg_temp.steps(:f1)),
  ('the pushing node waits for its steps',
    (SELECT yield_upon_finish FROM async.task WHERE task_id = pg_temp.node_task(:f1)),
    NULL);

/* --- a finished node refuses them ---------------------------------------- */
SELECT dblink_exec('ps_b', pg_temp.finish_sql(pg_temp.node_task(:f1), 'FAILED'));

INSERT INTO results VALUES
  ('a failed node fails its pending steps',
    pg_temp.steps(:f1) = '1:failed 2:failed', pg_temp.steps(:f1));

/* a late callback for page 2 pushing page 3 */
SELECT COALESCE(max(server_log), 0) AS log_mark FROM async.server_log \gset
CALL flow.push_steps(:f1, 'ps_fetch', array['{"page": 3}']::JSONB[]);

INSERT INTO results VALUES
  ('a late push to a failed node is refused',
    pg_temp.steps(:f1) = '1:failed 2:failed', pg_temp.steps(:f1)),
  ('the refusal is logged',
    EXISTS (
      SELECT 1 FROM async.server_log
      WHERE
        server_log > :log_mark
        AND level = 'WARNING'
        AND message = format('flow %s node ps_fetch is not running; 1 step(s) not pushed', :f1)),
    NULL);

/* --- pushing while the node finishes, push first -------------------------
 * the push holds the node until it commits; the node then fails the new step
 * along with the others
 */
SELECT flow.create_flow('ps.pages', '{}') AS f2 \gset
CALL flow.push_steps(:f2, 'ps_fetch', array['{"page": 1}']::JSONB[]);

SELECT dblink_exec('ps_a', 'BEGIN');
SELECT dblink_exec('ps_a', format(
  $q$CALL flow.push_steps(%s, 'ps_fetch', array['{"page": 2}']::JSONB[])$q$, :f2));
SELECT dblink_send_query('ps_b', pg_temp.finish_sql(pg_temp.node_task(:f2), 'FAILED'));
SELECT pg_sleep(0.3);
SELECT dblink_is_busy('ps_b') = 1 AS waited \gset
SELECT dblink_exec('ps_a', 'COMMIT');
SELECT count(*) FROM dblink_get_result('ps_b') AS r(x TEXT);
SELECT count(*) FROM dblink_get_result('ps_b') AS r(x TEXT);

INSERT INTO results VALUES
  ('push first: the finishing node waits for the push',
    :'waited'::BOOL, NULL),
  ('push first: the pushed step fails with its node',
    pg_temp.steps(:f2) = '1:failed 2:failed', pg_temp.steps(:f2));

/* --- pushing while the node finishes, finish first -----------------------
 * the push waits for the finish to commit, then refuses
 */
SELECT flow.create_flow('ps.pages', '{}') AS f3 \gset
CALL flow.push_steps(:f3, 'ps_fetch', array['{"page": 1}']::JSONB[]);

SELECT dblink_exec('ps_b', 'BEGIN');
SELECT dblink_exec('ps_b', pg_temp.finish_sql(pg_temp.node_task(:f3), 'FAILED'));
SELECT dblink_send_query('ps_a', format(
  $q$CALL flow.push_steps(%s, 'ps_fetch', array['{"page": 2}']::JSONB[])$q$, :f3));
SELECT pg_sleep(0.3);
SELECT dblink_is_busy('ps_a') = 1 AS waited \gset
SELECT dblink_exec('ps_b', 'COMMIT');

/* the push's outcome: its command status, or the error it raised */
SELECT COALESCE(
  (SELECT string_agg(x, ',') FROM dblink_get_result('ps_a', false) AS r(x TEXT)),
  dblink_error_message('ps_a')) AS push_result \gset
SELECT count(*) FROM dblink_get_result('ps_a', false) AS r(x TEXT);

INSERT INTO results VALUES
  ('finish first: the push waits for the finish',
    :'waited'::BOOL, NULL),
  ('finish first: the push succeeds without error',
    :'push_result' = 'CALL', :'push_result'),
  ('finish first: the pushed step is refused',
    pg_temp.steps(:f3) = '1:failed', pg_temp.steps(:f3));

/* --- a node that succeeded refuses them too ------------------------------ */
SELECT flow.create_flow('ps.pages', '{}') AS f4 \gset
SELECT dblink_exec('ps_b', pg_temp.finish_sql(pg_temp.node_task(:f4), 'FINISHED'));
CALL flow.push_steps(:f4, 'ps_fetch', array['{"page": 1}']::JSONB[]);

INSERT INTO results VALUES
  ('a finished node refuses pushed steps',
    pg_temp.steps(:f4) = '<none>', pg_temp.steps(:f4));

SELECT dblink_disconnect('ps_a');
SELECT dblink_disconnect('ps_b');
UPDATE async.control SET pid = NULL;

SELECT format('%s %s%s', CASE WHEN ok THEN 'PASS' ELSE 'FAIL' END, name,
  CASE WHEN ok THEN '' ELSE E'\n     got: ' || COALESCE(got, '<null>') END)
FROM results;

SELECT format('%s of %s passed', count(*) FILTER (WHERE ok), count(*)) FROM results;
