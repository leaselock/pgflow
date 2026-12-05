/* flow.active_runs(): which active runs and steps match given criteria.
 * Run by test/regress.sh (section active) on a fresh install with no
 * orchestrator running: runs and steps are created and stay pending, and
 * "finished" is simulated by setting processed.  Prints PASS/FAIL lines and
 * a final "<n> of <m> passed".
 */
\set ON_ERROR_STOP 1
\pset format unaligned
\pset tuples_only on
SET client_min_messages = warning;

CREATE TEMP TABLE results (name TEXT, ok BOOL, got TEXT);

INSERT INTO async.target(target, max_concurrency, connection_string, asynchronous_finish)
VALUES
  ('RT_SYNC', 4, 'dbname=none', false),
  ('RT_ASYNC', 4, 'dbname=none', true);

CREATE PROCEDURE public.rt_noop(_args flow.callback_arguments_t) AS
$$ BEGIN END; $$ LANGUAGE plpgsql;

SELECT flow.configure_flow('rt.child',
  '{"nodes": [{"node": "c1", "target": "RT_SYNC", "routine": "public.rt_noop"}]}');
SELECT flow.configure_flow('rt.parent',
  '{"nodes": [{"node": "p1", "target": "RT_ASYNC", "routine": "public.rt_noop",
               "steps_to_flow": "rt.child", "synchronous": true}]}');
SELECT flow.configure_flow('rt.other',
  '{"nodes": [{"node": "o1", "target": "RT_SYNC", "routine": "public.rt_noop"}]}');

/* a parent listing two items, its steps for them, a child run of the first
 * step and a grandchild under that; an unrelated run naming item a itself;
 * a finished run naming it too
 */
SELECT flow.create_flow('rt.parent',
  '{"properties": [{"id": "a"}, {"id": "b", "tag": {"my key": {"z": 7}}}]}') AS p \gset
CALL flow.push_steps(:p, 'p1',
  array['{"id": "a"}', '{"id": "b", "month": 3}']::JSONB[]);
SELECT flow.create_child_flow('rt.child', '{"id": "a"}', :p,
  (SELECT task_id FROM flow.v_flow_task
   WHERE flow_id = :p AND step_arguments = '{"id": "a"}')) AS c \gset
SELECT flow.create_child_flow('rt.child', '{"id": "a", "part": 1}', :c, NULL) AS g \gset
SELECT flow.create_flow('rt.other', '{"id": "a"}') AS o \gset
SELECT flow.create_flow('rt.other', '{"id": "a", "old": true}') AS done \gset
UPDATE flow.flow SET processed = now() WHERE flow_id = :done;

/* one line per row: flow_id|flow_path|node|step_arguments|matched_path */
CREATE FUNCTION pg_temp.rows(_criteria JSONB, _flow TEXT, _deep BOOL) RETURNS TEXT AS
$$
  SELECT COALESCE(string_agg(
    format('%s|%s|%s|%s|%s', flow_id, flow_path, node, step_arguments,
      matched_path), ' ; '), '<none>')
  FROM flow.active_runs(_criteria, _flow, _deep);
$$ LANGUAGE SQL;

INSERT INTO results
SELECT name, got IS NOT DISTINCT FROM expect, got
FROM (VALUES
  ('shallow: own arguments only, child path from its parent',
    pg_temp.rows('{"id": "a"}', NULL, false),
    format('%s|{%s,%s}|||$ ; %s|{%s,%s,%s}|||$ ; %s|{%s}|||$',
      :c, :p, :c, :g, :p, :c, :g, :o, :o)),
  ('shallow: a parent listing the item is not found',
    pg_temp.rows('{"id": "b"}', NULL, false),
    '<none>'),
  ('deep: the parent''s list, its step, and the runs themselves',
    pg_temp.rows('{"id": "a"}', NULL, true),
    format('%1$s|{%1$s}|||$.properties[0] ; %1$s|{%1$s}|p1|{"id": "a"}|$ ; '
      '%2$s|{%1$s,%2$s}|||$ ; %3$s|{%1$s,%2$s,%3$s}|||$ ; %4$s|{%4$s}|||$',
      :p, :c, :g, :o)),
  ('deep: narrowed to one flow',
    pg_temp.rows('{"id": "b"}', 'rt.parent', true),
    format('%1$s|{%1$s}|||$.properties[1] ; %1$s|{%1$s}|p1|{"id": "b", "month": 3}|$', :p)),
  ('deep: criteria with an object value (no prefilter)',
    pg_temp.rows('{"tag": {"my key": {"z": 7}}}', NULL, true),
    format('%1$s|{%1$s}|||$.properties[1]', :p)),
  ('deep: several keys must match in the same object',
    pg_temp.rows('{"id": "b", "month": 3}', NULL, true),
    format('%1$s|{%1$s}|p1|{"id": "b", "month": 3}|$', :p)),
  ('deep: numbers compare by value (3.0 = 3)',
    pg_temp.rows('{"month": 3.0}', NULL, true),
    format('%1$s|{%1$s}|p1|{"id": "b", "month": 3}|$', :p)),
  ('deep: a key needing quotes in the path',
    (SELECT matched_path FROM flow.active_runs('{"z": 7}', NULL, true)),
    '$.properties[1].tag."my key"'),
  ('no criteria: every active run of a flow, no path',
    pg_temp.rows(NULL, 'rt.other', false),
    format('%1$s|{%1$s}|||', :o)),
  ('no criteria, deep: runs only, steps aren''t listed',
    (SELECT count(*)::TEXT FROM flow.active_runs(NULL, 'rt.parent', true)),
    '1'),
  ('finished runs are not active',
    (SELECT count(*)::TEXT FROM flow.active_runs('{"old": true}', NULL, true)),
    '0')
) v(name, got, expect);

/* a finished step drops out; its run, still listing the item, stays */
UPDATE async.task SET processed = now(), consumed = now()
WHERE
  (task_data->>'flow_id')::BIGINT = :p
  AND task_data->'step_arguments' = '{"id": "b", "month": 3}';

INSERT INTO results
SELECT name, got IS NOT DISTINCT FROM expect, got
FROM (VALUES
  ('a finished step is not active',
    pg_temp.rows('{"id": "b"}', 'rt.parent', true),
    format('%1$s|{%1$s}|||$.properties[1]', :p))
) v(name, got, expect);

SELECT format('%s %s%s', CASE WHEN ok THEN 'PASS' ELSE 'FAIL' END, name,
  CASE WHEN ok THEN '' ELSE E'\n     got: ' || COALESCE(got, '<null>') END)
FROM results;

SELECT format('%s of %s passed', count(*) FILTER (WHERE ok), count(*)) FROM results;
