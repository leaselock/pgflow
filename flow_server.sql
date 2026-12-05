/* extends async.sql into dependency chain processing and directly interacts
 * with its structures.
 */

/* PostgreSQL 16 or later: the libraries use its syntax (subqueries in FROM
 * without an alias, any_value()), so refuse older servers up front rather
 * than failing partway through
 */
DO
$pg_version$
BEGIN
  IF current_setting('server_version_num')::INT < 160000
  THEN
    RAISE EXCEPTION 'flow needs PostgreSQL 16 or later; this server is %',
      current_setting('server_version');
  END IF;
END;
$pg_version$;

DO
$bootstrap$
BEGIN

BEGIN
  PERFORM 1 FROM async.client_control;
EXCEPTION WHEN undefined_table THEN
  RAISE EXCEPTION 'Please install async client library first';
END;

BEGIN
  PERFORM 1 FROM flow.arguments LIMIT 0;
EXCEPTION WHEN undefined_table THEN
  RAISE EXCEPTION 'Please install flow client library first';
END;

BEGIN
  PERFORM 1 FROM flow.flow_configuration LIMIT 0;
  RETURN;
EXCEPTION WHEN undefined_table THEN NULL;
END;


/* Configures processing chain */
CREATE TABLE flow.flow_configuration
(
  flow TEXT PRIMARY KEY,
  concurrency_group_routine TEXT 
    CHECK (concurrency_group_routine SIMILAR TO '[a-z]+[a-z_0-9]*.?[a-z_0-9]*'),
  /* optional JSON schema (the subset flow.json_schema_check() accepts) that
   * flow.create_flow() validates the flow arguments against
   */
  argument_schema JSONB
);

/* 
 * organizes work in dependency terms against a thing as instanced in the flow 
 * itself. Can have work in itself (which runs first) as well as underlying 
 * concurrent.  work is complete when all underlying steps are complete.
 */
CREATE TABLE flow.node
(
  node TEXT PRIMARY KEY CHECK (node SIMILAR TO '[a-z]+[a-z_0-9]*.?[a-z_0-9]*'), 

  target TEXT REFERENCES async.target ON UPDATE CASCADE ON DELETE CASCADE,

  /* callback to invoke.  presumed to be node unless given differently 
   * for example, if many nodes hit the same target.
   */
  /* use this as callback */
  routine TEXT DEFAULT NULL,
  /* use this as callback if node (priority over 'routine') */
  node_routine TEXT DEFAULT NULL,
  /* use this as callback if step (priority over 'routine') */
  step_routine TEXT DEFAULT NULL,

  priority INT,

  /* if set true, any step failing will immedaitely cause this node to stop 
   * processing (and cancel any work if there is any )
   */
  all_steps_must_complete BOOL DEFAULT true,

  /* task will immediately resolve complete when scheduled.  Set to true when
   * all interesting processing is within the steps themselves.  It's tempting
   * to assume this if there are steps, but frequently the node may itself push
   * steps dynamically.
   */
  empty BOOL DEFAULT false,

  /* If not null, each step will create a flow based on its own arguments.
   * There may not be any configured steps in that case.
   */
  steps_to_flow TEXT,

  /* overrides target asynchronous flag.  Set true when steps are configured
   * in the node locally.  If the node target is synchronous, this does nothing.
   */
  synchronous BOOL DEFAULT FALSE,

  /* nodes and steps can be configured to have a maximum run time.  If not set,
   * the target timeout will be checked and finally the async.control timneout
   * is used to establish maximum run time.
   */
  node_timeout INTERVAL,

  step_timeout INTERVAL,

  /* if false, asynchronous steps that yield waiting response will not be 
   * counted for concurrency.
   *
   * 'target' will fall back to track_concurrency_yielded on async.target
   */
  track_yielded TEXT DEFAULT 'steps' CHECK (track_yielded IN (
    'node', 'steps', 'all', 'none', 'target')),

  /* If not null, the node runs this flow, with its own flow arguments, as a
   * child flow and finishes when it does: failed if the child flow did not
   * succeed (see flow.flow_succeeded()).  The node has no routine or steps,
   * and its target must finish asynchronously.
   */
  node_to_flow TEXT

);

CREATE INDEX ON flow.node(target);

/* ataches a node to a flow. */
CREATE TABLE flow.flow_node
(
  flow TEXT REFERENCES flow.flow_configuration 
    ON UPDATE CASCADE ON DELETE CASCADE,
  node TEXT REFERENCES flow.node ON UPDATE CASCADE ON DELETE CASCADE,

  /* true if there are no paths from parent to any child that cross
   * through a continue_on_failure dependency, false if unknown or known to 
   * be false.  Can be computed from dependences, and is used to prevent 
   * creating 'DOA' tasks if they are not needed for dependency reasons.
   *
   * this is set up during configuration.
   */
  terminate_on_failure BOOL,  

  PRIMARY KEY (flow, node)
);

CREATE TABLE flow.dependency_configuration
(
  flow TEXT REFERENCES flow.flow_configuration ON DELETE CASCADE,
  parent TEXT REFERENCES flow.node(node) ON DELETE CASCADE,
  child TEXT REFERENCES flow.node(node) ON DELETE CASCADE,  

  continue_on_failure BOOL DEFAULT FALSE,

  PRIMARY KEY(flow, parent, child)
);

/* resident 1,2,3.. differentiated only by arguments and no external 
 * dependencies. 
 */
CREATE TABLE flow.step
(
  node TEXT REFERENCES flow.node ON UPDATE CASCADE ON DELETE CASCADE,
  arguments JSONB,

  PRIMARY KEY (node, arguments)
);

/* do not run these nodes concurrently
 *
 * XXX: not implemented
 */
CREATE TABLE flow.mutex
(
  left_node TEXT REFERENCES flow.node ON UPDATE CASCADE ON DELETE CASCADE,
  right_node TEXT REFERENCES flow.node ON UPDATE CASCADE ON DELETE CASCADE,
  PRIMARY KEY (left_node, right_node)
);

CREATE INDEX ON flow.mutex(right_node);

CREATE TABLE flow.flow
(
  flow_id BIGSERIAL PRIMARY KEY,
  flow TEXT NOT NULL REFERENCES flow.flow_configuration,
  arguments JSONB,
  created TIMESTAMPTZ DEFAULT now(),
  processed TIMESTAMPTZ,

  /* if created from a step, when the flow resolves, go back and mark that 
   * step complete as well.
   */
  parent_task_id BIGINT,

  /* if non-null, nodes not in this list will not be processed. */
  only_these_nodes TEXT[],

  /* if created from a step, parent_flow_id is here for purposes of fast
   * joining.
   */
  parent_flow_id BIGINT,

  /* cache a few variables in the flow itself when processed to speed lookups */
  count_nodes INT,

  count_finished_nodes INT,

  count_failed_nodes INT,

  first_error TEXT,

  /* tasks run at this priority. overrides node priority if not null */
  force_priority INT,

  /* set when processed: true if the run's imaginary 'end' node could run,
   * i.e. every leaf node (no children in the run) finished.  See
   * flow.flow_succeeded().
   */
  succeeded BOOL
  
);

CREATE INDEX ON flow.flow(flow);
CREATE INDEX ON flow.flow(parent_task_id);
CREATE INDEX ON flow.flow(flow_id) WHERE processed IS NULL;


CREATE TABLE flow.dependency
(
  flow_id BIGINT REFERENCES flow.flow ON DELETE CASCADE,
  parent TEXT REFERENCES flow.node ON DELETE CASCADE,
  child TEXT REFERENCES flow.node ON DELETE CASCADE,

  continue_on_failure BOOL,

  PRIMARY KEY(flow_id, parent, child)
);

CREATE INDEX ON flow.dependency(child, flow_id);

CREATE TYPE flow.task_wrapper_t AS
(
  node TEXT,
  step_arguments JSONB
);



/* 
 * extend the task table so that the same exact step can not be implemented 
 * two or more times in the same flow.
 */
CREATE UNIQUE INDEX IF NOT EXISTS task_running_flow_idx ON async.task_running
  ( 
    (((task_data)->>'flow_id')::BIGINT),
    ((task_data)->>'node'),
    ((task_data)->'step_arguments')
  )
WHERE ((task_data)->>'flow_id')::BIGINT IS NOT NULL;  

CREATE UNIQUE INDEX IF NOT EXISTS task_complete_flow_idx ON async.task_complete
  ( 
    (((task_data)->>'flow_id')::BIGINT),
    ((task_data)->>'node'),
    ((task_data)->'step_arguments')
  )
WHERE ((task_data)->>'flow_id')::BIGINT IS NOT NULL;  

CREATE INDEX ON async.task_running(
  (((task_data)->>'flow_id')::BIGINT),
  ((task_data)->>'node')) 
WHERE 
  processed IS NULL
  AND ((task_data)->>'flow_id')::BIGINT IS NOT NULL;


END;
$bootstrap$;

DO
$code$
BEGIN

BEGIN
  PERFORM 1 FROM flow.flow_configuration LIMIT 0;
EXCEPTION WHEN undefined_table THEN
  RAISE EXCEPTION 'Flow server library incorrectly installed';
  RETURN;
END;

CREATE OR REPLACE FUNCTION flow.finish_parent() RETURNS TRIGGER AS
$$
DECLARE 
  s RECORD;
BEGIN
  IF old.processed IS NOT NULL
  THEN
    RETURN new;
  END IF;

  /* runs inside the orchestrator's transaction (marking the run processed):
   * an error here would leave the run open and come back every cycle.  If
   * success can't be determined, log it and leave succeeded NULL: a node
   * parent then fails, since an unknown outcome is not a success.
   */
  BEGIN
    new.succeeded := flow.flow_succeeded(new.flow_id);
  EXCEPTION WHEN OTHERS THEN
    PERFORM async.log(
      'WARNING',
      format(
        'Unable to determine whether flow %s succeeded: %s',
        new.flow_id,
        SQLERRM));
    new.succeeded := NULL;
  END;

  SELECT INTO s * FROM flow.v_flow_status_internal WHERE flow_id = new.flow_id;

  /* The parent stands in for the child flow's 'end'.  A node parent
   * ('node_to_flow') fails if the child flow did not succeed, so the parent
   * flow's own dependencies (continue_on_failure and all) take it from there.
   * A step parent ('steps_to_flow') always finishes: the steps variant does
   * not carry error state up (yet).
   *
   * The message must start with 'via finishing of flow': see
   * flow.cancel_child_flows().
   */
  PERFORM async.finish(
    array[new.parent_task_id],
    CASE WHEN t.is_node AND NOT COALESCE(new.succeeded, false)
      THEN 'FAILED'
      ELSE 'FINISHED'
    END::async.finish_status_t,
    CASE
      WHEN t.is_node AND new.succeeded IS NULL
        THEN format(
          'via finishing of flow %s: unable to determine whether it '
          'succeeded',
          new.flow_id)
      WHEN t.is_node AND NOT new.succeeded
        THEN format(
          'via finishing of flow %s: it did not succeed%s',
          new.flow_id,
          COALESCE(' (' || s.first_error || ')', ''))
      ELSE format('via finishing of flow %s', new.flow_id)
    END)
  FROM flow.v_flow_task t
  WHERE
    task_id = new.parent_task_id
    AND processed IS NULL;

  new.count_nodes = s.count_nodes;
  new.count_finished_nodes = s.count_finished_nodes;
  new.first_error = s.first_error;
  new.count_failed_nodes = s.count_failed_nodes;


  RETURN new;
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE TRIGGER on_flow_update
  BEFORE INSERT OR UPDATE ON flow.flow
  FOR EACH ROW WHEN (
    new.processed IS NOT NULL
  )  
  EXECUTE PROCEDURE flow.finish_parent();


/* A task that started child flows ('node_to_flow' or 'steps_to_flow') and
 * ended without finishing, for example on a timeout or a cancel, cancels
 * those flows, so they do not keep running with no one to report to.  Not
 * when the task was finished by its child flow (flow.finish_parent()): that
 * flow is the one being processed.
 */
CREATE OR REPLACE FUNCTION flow.cancel_child_flows() RETURNS TRIGGER AS
$$
BEGIN
  /* runs inside the orchestrator's transaction: an error here would undo
   * the task's completion, and come back every cycle.  Not being able to
   * cancel a child run is not worth that: the child run finishes on its own
   * (finishing its parent task is then a no-op), so log it and carry on.
   */
  BEGIN
    PERFORM flow.cancel(f.flow_id)
    FROM flow.flow f
    WHERE
      f.parent_task_id = new.task_id
      AND f.processed IS NULL;
  EXCEPTION WHEN OTHERS THEN
    PERFORM async.log(
      'WARNING',
      format(
        'Unable to cancel the child flows of task %s: %s',
        new.task_id,
        SQLERRM));
  END;

  RETURN new;
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE TRIGGER on_flow_parent_task_complete
  AFTER INSERT OR UPDATE ON async.task
  FOR EACH ROW WHEN (
    new.processed IS NOT NULL
    AND new.finish_status IS DISTINCT FROM 'FINISHED'
    AND (new.task_data->>'flow_id') IS NOT NULL
    AND NOT COALESCE(new.processing_error, '') LIKE 'via finishing of flow%'
  )
  EXECUTE PROCEDURE flow.cancel_child_flows();


CREATE OR REPLACE FUNCTION flow.is_node(_step_arguments JSONB) RETURNS BOOL AS
$$
  SELECT _step_arguments = '{}'::JSONB;
$$ LANGUAGE SQL IMMUTABLE;


/* if there is a routine set in the flow to calculate concurrency group, do so */
CREATE OR REPLACE FUNCTION flow.concurrency_group(
  _flow_id BIGINT,
  _node TEXT,
  concurrency_group OUT TEXT) RETURNS TEXT AS
$$
DECLARE
  r RECORD;
  _routine TEXT;
BEGIN
  SELECT INTO r 
    concurrency_group_routine,
    arguments
  FROM flow.flow_configuration
  JOIN flow.flow f USING(flow)
  WHERE 
    flow_id = _flow_id
    AND concurrency_group_routine IS NOT NULL;

  IF NOT FOUND
  THEN
    RETURN;
  END IF;

  _routine := format(
    'SELECT %s(%s, %s)',
    quote_ident(r.concurrency_group_routine),
    _flow_id,
    quote_literal(_node));

  EXECUTE _routine INTO concurrency_group;
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE FUNCTION flow.configure_callback(
  _callback TEXT,
  _flow_id BIGINT,
  _flow TEXT,
  _node TEXT,
  _step_arguments JSONB,
  _steps_to_flow TEXT,
  _priority INT) RETURNS TEXT AS
$$
  SELECT 
    CASE WHEN _callback = '' THEN ''
    ELSE format(
      'CALL %s((%s, %s, flow.args(%s), %s, %s::JSONB, ##flow.TASK_ID##)::flow.callback_arguments_t)',
      _callback,
      _flow_id,
      quote_literal(_flow),
      _flow_id,
      quote_literal(_node),
      quote_literal(_step_arguments))
    END
  WHERE _steps_to_flow IS NULL OR flow.is_node(_step_arguments)
  UNION ALL SELECT format(
    'SELECT flow.create_child_flow(%s, %s::jsonb, %s, ##flow.TASK_ID##, %s)',
    quote_literal(_steps_to_flow),
    quote_literal(_step_arguments),
    _flow_id,
    quote_nullable(_priority))
  WHERE NOT (_steps_to_flow IS NULL OR flow.is_node(_step_arguments))
$$ LANGUAGE SQL IMMUTABLE;


CREATE OR REPLACE FUNCTION flow.task_data(
  _flow_id BIGINT,
  _node TEXT,
  _step_arguments JSONB) RETURNS TEXT AS
$$
  SELECT jsonb_build_object(
    'flow_id', _flow_id,
    'node', _node,
    'step_arguments', _step_arguments);
$$ LANGUAGE SQL IMMUTABLE;


/* extends the async.task to have the json stored elements be produced as 
 * columns.  They are likely going to be indexed, so it's good to formalize
 * access to them.
 */ 
CREATE OR REPLACE VIEW flow.v_flow_task AS 
  SELECT 
    (task_data->>'flow_id')::BIGINT AS flow_id,
    task_data->>'node' AS node,
    task_data->'step_arguments' AS step_arguments,
    flow.is_node(task_data->'step_arguments') AS is_node,  
    t.*
  FROM async.task t
  /* important guard for partial index */
  WHERE (task_data->>'flow_id')::BIGINT IS NOT NULL;


/* A run succeeds if its imaginary 'end' node could run: 'end' depends on
 * every leaf node (a node no other node in the run depends on), with no
 * continue_on_failure, so the run succeeds when every leaf finished.  A
 * failure that a continue_on_failure child recovered from is not a leaf, so
 * it does not count.  A run with tasks still open is being cancelled and did
 * not succeed; a run that pushed no tasks at all did.
 *
 * Only meaningful once the run is processed (flow.finish_parent() stores it
 * in flow.flow.succeeded).
 */
CREATE OR REPLACE FUNCTION flow.flow_succeeded(_flow_id BIGINT) RETURNS BOOL AS
$$
  SELECT
    CASE
      /* Tasks still open: the run is being cancelled.  A run finishes
       * normally (flow.async_loop()) only once none of its tasks is open,
       * but flow.cancel() marks the run processed first and cancels its
       * open tasks afterwards, so this is how a cancel looks from
       * flow.finish_parent().  A cancelled run did not succeed, whatever
       * its nodes had done so far.  (Called on a run still in progress,
       * this also answers false: not decided yet.)
       */
      WHEN EXISTS (
        SELECT 1 FROM flow.v_flow_task t
        WHERE t.flow_id = _flow_id AND t.processed IS NULL) THEN false

      /* No tasks at all: flow.create_flow() pushed no root tasks (a flow
       * with no nodes, say) and finished the run on the spot.  Nothing ran,
       * so nothing failed: it succeeded.  Without this branch, the leaf
       * check below would find every leaf "never ran" and call it failed.
       */
      WHEN NOT EXISTS (
        SELECT 1 FROM flow.v_flow_task t
        WHERE t.flow_id = _flow_id) THEN true

      /* The run finished normally: it succeeded if its imaginary 'end'
       * node could run, i.e. no leaf node failed to finish.  Only leaves
       * matter: a failed node with children has either been recovered from
       * (a continue_on_failure child ran) or has passed its failure down
       * (its children are DOA, or were never pushed), so its outcome
       * reaches the leaves either way.
       */
      ELSE NOT EXISTS (
        SELECT 1
        FROM flow.flow f
        JOIN flow.flow_node fn ON fn.flow = f.flow
        /* the node's own task only: its status already accounts for its
         * steps (all_steps_must_complete) 
         */
        LEFT JOIN flow.v_flow_task t ON
          t.flow_id = f.flow_id
          AND t.node = fn.node
          AND t.is_node
        WHERE
          f.flow_id = _flow_id
          /* a leaf: nothing in this run depends on it.  flow.dependency is
           * this run's own copy of the dependencies, made when it was
           * created, so reconfiguring the flow since doesn't change it 
           */
          AND NOT EXISTS (
            SELECT 1 FROM flow.dependency d
            WHERE d.flow_id = f.flow_id AND d.parent = fn.node)
          /* and it did not finish:
           *   - t.failed: FAILED, TIMED_OUT, CANCELED or DOA.  A node left
           *     out by only_these_nodes ran as EMPTY, which finishes and
           *     is not failed, so it counts as finished
           *   - no task: never pushed.  Downstream of a failure,
           *     terminate_on_failure skips pushing DOA tasks, so a missing
           *     task means the failure reached this leaf 
           */
          AND (t.task_id IS NULL OR t.failed))
    END;
$$ LANGUAGE SQL STABLE;


/* Where _criteria matches inside _document: the shortest JSON path to an
 * object containing it (jsonb @>), or no row.  Without _deep only the
 * document itself is tested ('$').  A NULL _criteria matches every document,
 * with a NULL path.  Paths are SQL/JSON paths: $.properties[2].
 */
CREATE OR REPLACE FUNCTION flow.json_match(
  _document JSONB,
  _criteria JSONB,
  _deep BOOL,
  path OUT TEXT) RETURNS SETOF TEXT AS
$$
  WITH RECURSIVE n(path, value) AS
  (
    SELECT '$'::TEXT, _document
    UNION ALL
    SELECT n.path || e.step, e.value
    FROM n
    CROSS JOIN LATERAL
    (
      SELECT
        '.' || CASE
          WHEN o.key ~ '^[A-Za-z_][A-Za-z0-9_]*$' THEN o.key
          ELSE to_jsonb(o.key)::TEXT  /* quoted */
        END AS step,
        o.value
      FROM jsonb_each(
        CASE WHEN jsonb_typeof(n.value) = 'object' THEN n.value END) o
      UNION ALL
      SELECT format('[%s]', a.i - 1), a.value
      FROM jsonb_array_elements(
        CASE WHEN jsonb_typeof(n.value) = 'array' THEN n.value END)
        WITH ORDINALITY a(value, i)
    ) e
    WHERE
      _deep
      AND _criteria IS NOT NULL
  )
  SELECT CASE WHEN _criteria IS NOT NULL THEN n.path END
  FROM n
  WHERE
    (_criteria IS NULL AND n.path = '$')
    OR (jsonb_typeof(n.value) = 'object' AND n.value @> _criteria)
  ORDER BY length(n.path), n.path
  LIMIT 1;
$$ LANGUAGE SQL IMMUTABLE;


/* The active (unprocessed: pending or running) runs working on something:
 * the runs whose arguments contain _criteria (jsonb @>), optionally only
 * runs of flow _flow.  For admission checks before flow.create_flow() ("is
 * this property already being ingested?"), for operators and the console.
 *
 *   _criteria  NULL matches every run (with _flow: every run of that flow)
 *   _deep      false: only the runs' top-level arguments, which is fast.
 *              true: also any depth of the arguments (a property inside a
 *              parent's list of properties), and the unfinished steps of
 *              the active runs, which holds work a node derived while the
 *              run ran (months pushed as steps).  Slower: it reads every
 *              unfinished step of the runs searched, so narrow it with
 *              _flow where possible.  Steps are searched only with criteria.
 *
 * One row per matching run, and one per matching step (node and
 * step_arguments set, NULL for a match in the run's own arguments).
 * flow_path is the chain of runs from the top-level run down to this one;
 * matched_path is where the criteria matched, in the run's arguments or in
 * step_arguments.  Work a node has not yet derived exists nowhere and can't
 * be found: check for the run itself (_flow, no criteria).  Admission is
 * still the caller's: take a lock first, so that two callers can't both see
 * nothing running.
 */
CREATE OR REPLACE FUNCTION flow.active_runs(
  _criteria JSONB DEFAULT NULL,
  _flow TEXT DEFAULT NULL,
  _deep BOOL DEFAULT false,
  flow_id OUT BIGINT,
  flow OUT TEXT,
  parent_flow_id OUT BIGINT,
  flow_path OUT BIGINT[],
  node OUT TEXT,
  step_arguments OUT JSONB,
  created OUT TIMESTAMPTZ,
  matched_path OUT TEXT) RETURNS SETOF RECORD AS
$$
  WITH RECURSIVE active AS MATERIALIZED
  (
    SELECT f.flow_id, f.flow, f.parent_flow_id, f.created, f.arguments
    FROM flow.flow f
    WHERE
      f.processed IS NULL
      AND (_flow IS NULL OR f.flow = _flow)
  ),
  /* A deep search walks every document it tests, which is slow over many
   * steps.  When every value of the criteria is a scalar, the same test
   * is a jsonpath ($.** ? (@."id" == $v1 && ...)) that jsonb_path_exists()
   * runs much faster, and only documents that pass are walked to find the
   * path.  Criteria with object or array values are walked as they are.
   */
  prefilter AS MATERIALIZED
  (
    SELECT
      format('$.** ? (%s)', string_agg(
        format('@.%s == $v%s', to_jsonb(c.key)::TEXT, c.i), ' && '))::JSONPATH
        AS path,
      jsonb_object_agg('v' || c.i, c.value) AS vars
    FROM jsonb_each(CASE WHEN _deep THEN _criteria END)
      WITH ORDINALITY c(key, value, i)
    HAVING
      count(*) > 0
      AND bool_and(jsonb_typeof(c.value) NOT IN ('object', 'array'))
  ),
  matches AS MATERIALIZED
  (
    /* in the run's own arguments */
    SELECT a.flow_id, NULL::TEXT AS node, NULL::JSONB AS step_arguments, m.path
    FROM active a
    LEFT JOIN prefilter q ON true
    CROSS JOIN LATERAL flow.json_match(a.arguments, _criteria, _deep) m
    WHERE q.path IS NULL OR jsonb_path_exists(a.arguments, q.path, q.vars)
    UNION ALL
    /* in the arguments of a step not yet finished */
    SELECT a.flow_id, t.node, t.step_arguments, m.path
    FROM active a
    JOIN flow.v_flow_task t ON t.flow_id = a.flow_id
    LEFT JOIN prefilter q ON true
    CROSS JOIN LATERAL flow.json_match(t.step_arguments, _criteria, true) m
    WHERE
      _deep
      AND _criteria IS NOT NULL
      AND t.processed IS NULL
      AND NOT t.is_node
      AND (q.path IS NULL OR jsonb_path_exists(t.step_arguments, q.path, q.vars))
  ),
  /* from each matching run up to its top-level run */
  up AS
  (
    SELECT f.flow_id AS start, f.parent_flow_id, ARRAY[f.flow_id] AS path
    FROM (SELECT DISTINCT m.flow_id FROM matches m) s
    JOIN flow.flow f ON f.flow_id = s.flow_id
    UNION ALL
    SELECT up.start, p.parent_flow_id, p.flow_id || up.path
    FROM up
    JOIN flow.flow p ON p.flow_id = up.parent_flow_id
    WHERE p.flow_id != ALL(up.path)  /* never loops; cheap insurance */
  ),
  paths AS
  (
    SELECT DISTINCT ON (up.start) up.start, up.path
    FROM up
    ORDER BY up.start, array_length(up.path, 1) DESC
  )
  SELECT
    a.flow_id,
    a.flow,
    a.parent_flow_id,
    p.path,
    m.node,
    m.step_arguments,
    a.created,
    m.path
  FROM matches m
  JOIN active a ON a.flow_id = m.flow_id
  JOIN paths p ON p.start = m.flow_id
  ORDER BY a.flow_id, m.node NULLS FIRST, m.path;
$$ LANGUAGE SQL STABLE;


/* Creates and sends tasks to async for processing.  It's tempting to locally 
 * record tasks for tracking purposes to simplify dependency lookups over the 
 * task table, but this introduces race conditions crossing the asynchronous
 * call boundary, for example task might compute before the local transaction
 * resolves.
 *
 * XXX: needs to trap error and fail flow if failed on unique constraint --
 * can happen if task cancels.
 */
CREATE OR REPLACE FUNCTION flow.push_tasks(
  _flow_id BIGINT,
  _tasks flow.task_wrapper_t[],
  _run_type async.task_run_type_t DEFAULT 'EXECUTE',
  _source TEXT DEFAULT NULL) RETURNS VOID AS 
$$
DECLARE
  r RECORD;
BEGIN
  PERFORM
    async.push_tasks(array_agg(
      (
        flow.task_data(
          _flow_id,
          t.node,
          t.step_arguments),
        n.target,
        COALESCE(f.force_priority, n.priority),
        flow.configure_callback(
          CASE 
            /* empty nodes that execute (they have static steps) do no work */
            WHEN flow.is_node(t.step_arguments) AND n.empty THEN 'flow.no_op'
            WHEN flow.is_node(t.step_arguments) AND n.node_to_flow IS NOT NULL
              THEN 'flow.run_node_flow'
            WHEN flow.is_node(t.step_arguments)
              THEN COALESCE(n.node_routine, n.routine, n.node)
            ELSE COALESCE(n.step_routine, n.routine, n.node)
          END,
          _flow_id,
          flow,
          node,
          step_arguments,
          n.steps_to_flow,
          COALESCE(f.force_priority, n.priority)),
        flow.concurrency_group(_flow_id, node),
        CASE WHEN flow.is_node(t.step_arguments)
          THEN n.node_timeout
          ELSE n.step_timeout
        END,
        CASE n.track_yielded
          WHEN 'all' THEN true
          WHEN 'none' THEN false
          WHEN 'node' THEN flow.is_node(t.step_arguments)
          WHEN 'steps' THEN NOT flow.is_node(t.step_arguments)
        END
      )::async.task_push_t ORDER BY ordinality),
    CASE
      WHEN _run_type = 'EXECUTE' AND t.step_arguments = '{}' AND n.synchronous
        THEN 'EXECUTE_NOASYNC'
      ELSE _run_type
    END,
    _source)
  FROM flow.flow f
  CROSS JOIN
  (
    SELECT
      node,
      step_arguments,
      ordinality
    FROM unnest(_tasks) WITH ORDINALITY t(node, step_arguments)
    WHERE NOT EXISTS (
      SELECT 1
      FROM flow.v_flow_task vt
      WHERE
        vt.flow_id = _flow_id
        AND vt.node = t.node
        AND vt.step_arguments = t.step_arguments
    )
  ) t
  JOIN flow.node n USING(node)
  WHERE f.flow_id = _flow_id
  GROUP BY CASE
      WHEN _run_type = 'EXECUTE' AND t.step_arguments = '{}' AND n.synchronous
        THEN 'EXECUTE_NOASYNC'
      ELSE _run_type
    END;

  /* static steps, only for nodes that are actually executing: a node pushed
   * EMPTY (not in only_these_nodes) or DOA (failed upstream) is already
   * resolved and its steps must not run
   */
  FOR r IN
    SELECT
      node,
      array_agg(arguments) args
    FROM unnest(_tasks) t
    JOIN flow.step USING(node)
    WHERE 
      flow.is_node(step_arguments)
      AND EXISTS (
        SELECT 1 FROM flow.v_flow_task vt
        WHERE 
          vt.flow_id = _flow_id
          AND vt.node = t.node
          AND vt.is_node
          AND vt.processed IS NULL)
    GROUP BY 1
  LOOP
    CALL flow.push_steps(
      _flow_id,
      r.node,
      r.args);
  END LOOP;
END;
$$ LANGUAGE PLPGSQL;






/* for a parent node, gives each child node and for those nodes if child
 * dependency requirements are met, so that child tasks can be queued.
 *
 * problem, node child eligible brfore steps complete
 */
CREATE OR REPLACE FUNCTION flow.node_child_dependencies(
  _flow_id BIGINT,
  _parent TEXT,
  child OUT TEXT,
  eligible OUT BOOL,
  run_type OUT async.task_run_type_t,
  ineligible_parents OUT TEXT[]) RETURNS SETOF RECORD AS
$$
  SELECT
    d.child,
    /* check both node and steps if any */
    count(*) FILTER (WHERE t.processed IS NULL) = 0,
    CASE 
      WHEN bool_or(t.failed AND NOT d2.continue_on_failure) THEN 'DOA'
      /* an empty node with static steps must run (as a no-op) to wait for
       * them; otherwise it resolves before its steps and swallows failures
       */
      WHEN n.empty AND NOT EXISTS (
        SELECT 1 FROM flow.step s WHERE s.node = n.node) THEN 'EMPTY'
      WHEN f.only_these_nodes IS NULL THEN 'EXECUTE'
      WHEN d.child = ANY(f.only_these_nodes) THEN 'EXECUTE'
      ELSE 'EMPTY'
    END::async.task_run_type_t,  
    array_agg(d2.parent) FILTER (WHERE t.processed IS NULL)
  FROM flow.dependency d
  JOIN flow.flow f ON f.flow_id = _flow_id
  JOIN flow.node n ON d.child = n.node
  JOIN flow.dependency d2 ON 
    d2.flow_id = d.flow_id
    AND d2.child = d.child
  LEFT JOIN flow.v_flow_task t ON 
    t.flow_id = d.flow_id
    AND t.node = d2.parent
    AND t.is_node
  WHERE 
    d.parent = _parent
    AND d2.child = d.child
    AND d.flow_id = _flow_id
  GROUP BY 1, n.node, n.empty, f.only_these_nodes;
$$ LANGUAGE SQL;



/* push eligible tasks from dependency.
 *
 * This is a very special routine that runs inside the async orchestration
 * process, and is used to push tasks based on dependency processing.  Great
 * care must be taken for this routine not to fail, although errors are trapped,
 * it's good to be polite.
 */
CREATE OR REPLACE FUNCTION flow.task_complete() RETURNS TRIGGER AS 
$$
DECLARE
  _flow flow.flow;
  ft flow.v_flow_task;
  _last_step BOOL;
  _failed_step BOOL;
  _first_failure TEXT;
BEGIN
  SELECT INTO ft * FROM flow.v_flow_task WHERE task_id = new.task_id;

  /* look up the flow. if it's not there, we have bigger problems and will
   * punt.
   */
  SELECT INTO _flow * FROM flow.flow WHERE flow_id = ft.flow_id;

  IF NOT FOUND 
  THEN
    /* something or someone nuked the flow record.  Time to punt */
    PERFORM async.log(
      'WARNING',
      format(
        'Unable to find requeseted flow_id %s during task_complete trigger',
        ft.flow_id));
    RETURN NEW;
  END IF;

  IF _flow.processed IS NOT NULL
  THEN
    /* flow is considered to be finished in terms of processing, so, punt. */
    RETURN NEW;
  END IF;

  IF NOT ft.is_node
  THEN
    /* Look for failure from all steps trigger and bail if it is deteted.
     */
    IF new.processing_error LIKE 'Failed due to failure of node%'
    THEN
      RETURN new;
    END IF;

    PERFORM 1 FROM flow.v_flow_task t
    WHERE 
      flow_id = ft.flow_id
      AND node = ft.node
      AND NOT is_node
      AND processed IS NULL
    LIMIT 1;

    _last_step := NOT FOUND;
  END IF;

  IF NOT ft.is_node AND _last_step
  THEN
    IF (SELECT all_steps_must_complete FROM flow.node n WHERE n.node = ft.node)
    THEN
      _failed_step := EXISTS (
        SELECT 1 
        FROM flow.v_flow_task
        WHERE
          flow_id = ft.flow_id
          AND node = ft.node
          AND processed IS NOT NULL
          AND NOT is_node
          AND failed);
    ELSE 
      _failed_step := false;
    END IF;
    /* all steps mark finished. resolve the node which will then cascade 
     * dependency processing.  Node finish status is based this step status.
     */
    PERFORM async.finish_internal(
      array[t.task_id], 
      CASE WHEN _failed_step AND n.all_steps_must_complete 
        THEN 'FAILED'
        ELSE 'FINISHED'
      END::async.finish_status_t, 
      'task complete last step',
      CASE WHEN _failed_step AND n.all_steps_must_complete 
        THEN format('Steps did not complete from %s', ft.processing_error)
      END,
      NULL::INTERVAL)
    FROM flow.v_flow_task t
    JOIN flow.node n USING(node)
    WHERE
      flow_id = ft.flow_id
      AND node = ft.node
      AND processed IS NULL
      AND is_node;      
  ELSEIF NOT ft.is_node AND ft.failed 
  THEN
    /* node requires all steps to run and a step failed.  this means:
     * 1. halt any other running steps attached to this node. 
     * 2. marked other tasks as ineligible for processing
     */
    IF (
      SELECT all_steps_must_complete 
      FROM flow.node n
      WHERE n.node = ft.node)
    THEN
      PERFORM async.finish_internal(
        array_agg(task_id),
        'FAILED'::async.finish_status_t,
        'task complete failed',
        format(
          'Failed due to failure of node %s step %s via %s', 
          ft.node, 
          ft.step_arguments,
          ft.processing_error),
        NULL::INTERVAL)
      FROM flow.v_flow_task t
      WHERE 
        t.flow_id = ft.flow_id
        AND t.node = ft.node
        AND NOT is_node
        AND t.step_arguments != ft.step_arguments
        AND t.processed IS NULL
      HAVING COUNT(*) > 0;

      /* Mark the node finished with failure. */
      PERFORM async.finish_internal(
        array[t.task_id], 
        'FAILED'::async.finish_status_t, 
        'task complete last step',
        format('Steps did not complete from %s', ft.processing_error),
        NULL::INTERVAL)
      FROM flow.v_flow_task t
      JOIN flow.node n USING(node)
      WHERE
        flow_id = ft.flow_id
        AND node = ft.node
        AND processed IS NULL
        AND is_node;        
    END IF;
  ELSEIF ft.is_node
  THEN
    IF ft.failed
    THEN
      /* If there are any running steps underneath this node, fail them out
       * immediately.  This is unusual, since node completion would generally 
       * be based on steps completing.  Timeout and manual cancel would be 
       * reasons why this might occur.
       */
      PERFORM async.finish_internal(
        array_agg(task_id),
        'FAILED'::async.finish_status_t,
        'cascaded node failure',
        format(
          'Failed due to failure of node %s via %s', 
          ft.node, 
          ft.processing_error),
        NULL::INTERVAL)
      FROM flow.v_flow_task t
      JOIN flow.node n ON 
        n.node = ft.node
        AND t.node = n.node
      WHERE 
        t.flow_id = ft.flow_id
        AND NOT is_node
        AND t.processed IS NULL
      HAVING COUNT(*) > 0;
    END IF;

    /* The node did not have any steps (or did and failed), or this is the last
     * step to resolve. time to process node dependencies...introduce new task
     * if there are no other unmet dependencies.
     *
     * Upon failure, this is also a convenient time to push children with 
     * mandatory dependencies to parent out DOA, mainly so that if there is 
     * downstream 'run after errors' nodes, the dependency queue will trace down 
     * to them.  This can and will cascade to multiple trigger calls. However,
     * if the node is known to have no children with 'continue on failure'
     * set, dependencies will not be processed.
     */

    IF NOT ft.failed OR NOT (
      SELECT terminate_on_failure 
      FROM flow.flow_node fn
      WHERE 
        fn.flow = _flow.flow
        AND fn.node = ft.node)
    THEN
      PERFORM flow.push_tasks(
        ft.flow_id,
        array_agg(DISTINCT t),
        run_type,
        _source := format(
          'node complete (from task_id %s)',
          ft.task_id))
      FROM
      (
        SELECT 
          run_type,
          (child, '{}')::flow.task_wrapper_t t
        FROM flow.node_child_dependencies(ft.flow_id, ft.node)
        WHERE eligible
      ) q
      GROUP BY run_type;
    END IF;
  END IF;  
  RETURN new;
END;
$$ LANGUAGE PLPGSQL;

/* directly attaches to async table for dependency processing 
 * 
 * Trigger proceses task completion to cascade dependency effects 
 */
CREATE OR REPLACE TRIGGER on_flow_task_complete 
  AFTER INSERT OR UPDATE ON async.task 
  FOR EACH ROW WHEN (
    /* do not fire trigger unless... 
     *
     * ...task is completing and...
     */
    new.processed IS NOT NULL
    AND NOT COALESCE(new.processing_error, '') LIKE 'Failed due to failure of node%'
    /* ...this is a task attached to flow  and ... */
    AND (new.task_data->>'flow_id') IS NOT NULL
    /* this is not a failure that itself is trigger fired */    
    AND new.finish_status IN ('FINISHED', 'FAILED', 'TIMED_OUT', 'DOA')
  )  
  EXECUTE PROCEDURE flow.task_complete();


/* clean up processes when orchestator starts */
CREATE OR REPLACE PROCEDURE flow.async_startup() AS
$$
DECLARE
  /* pgasync major versions this flow release works with */
  _supported_async INT[] := ARRAY[1, 2, 3, 4, 5];
  _async_version TEXT := (SELECT version FROM async.client_control);
BEGIN
  IF NOT split_part(_async_version, '.', 1)::INT = ANY(_supported_async)
  THEN
    RAISE EXCEPTION 'flow % does not support pgasync % (supported major versions: %)',
      (SELECT version FROM flow.control),
      _async_version,
      array_to_string(_supported_async, ', ');
  END IF;

  PERFORM async.log('Performing flow cleanup');

  PERFORM flow.cancel(flow_id) 
  FROM flow.flow 
  WHERE flow.processed IS NULL;
END;
$$ LANGUAGE PLPGSQL;

/* mark flows finished */
CREATE OR REPLACE PROCEDURE flow.async_loop() AS
$$
DECLARE
  _finished BIGINT[];
BEGIN
  WITH f AS
  (
    UPDATE flow.flow SET processed = clock_timestamp() 
    WHERE flow_id IN (
      SELECT flow_id
      FROM
      (
        SELECT flow_id, 
          (
            SELECT task_id 
            FROM flow.v_flow_task t 
            WHERE 
              t.flow_id = f.flow_id 
              AND processed IS NULL LIMIT 1
          ) FROM flow.flow f WHERE processed IS NULL
      )
      WHERE task_id IS NULL
    )
    RETURNING flow_id
    
  )
  SELECT array_agg(flow_id) INTO _finished FROM f;

  IF array_upper(_finished, 1) >= 1
  THEN
    PERFORM async.log(
      format('Finishing flow_ids %s via flow complete', _finished));
  END IF; 
END;
$$ LANGUAGE PLPGSQL;

PERFORM async.push_routine('STARTUP', 'flow.async_startup()');
PERFORM async.push_routine('LOOP', 'flow.async_loop()');



CREATE OR REPLACE FUNCTION flow.configure_flow(
  _flow_name TEXT,
  _configuration JSONB,
  _append BOOL DEFAULT FALSE) RETURNS VOID AS
$$
DECLARE 
  r RECORD;
  _flow_configuration JSONB;

  _concurrency_group_routine TEXT 
    DEFAULT _configuration->>'concurrency_group_routine';

  _argument_schema JSONB 
    DEFAULT NULLIF(_configuration->'argument_schema', 'null');
BEGIN
  IF _argument_schema IS NOT NULL
  THEN
    PERFORM flow.json_schema_check(_argument_schema);
  END IF;


  /* Configure async module hooks */
  PERFORM async.push_routine('STARTUP', 'flow.async_startup()');
  PERFORM async.push_routine('LOOP', 'flow.async_loop()');

  CREATE TEMP TABLE tmp_flow (LIKE flow.flow_configuration) ON COMMIT DROP;
  CREATE TEMP TABLE tmp_node (LIKE flow.node) ON COMMIT DROP;

  ALTER TABLE tmp_node ADD COLUMN dependencies JSONB;
  ALTER TABLE tmp_node ADD COLUMN steps JSONB[];

  CREATE TEMP TABLE tmp_dependency (
    LIKE flow.dependency_configuration) ON COMMIT DROP;
  CREATE TEMP TABLE tmp_step (LIKE flow.step) ON COMMIT DROP;
  CREATE TEMP TABLE tmp_mutex (LIKE flow.mutex) ON COMMIT DROP;

  _flow_configuration := COALESCE(_configuration->'flow', '{}'::JSONB) ||
    format('{"flow": "%s"}', _flow_name)::JSONB;

  INSERT INTO tmp_flow SELECT * FROM jsonb_populate_record(
    null::tmp_flow,
    _flow_configuration);

  INSERT INTO tmp_node SELECT * FROM jsonb_populate_recordset(
    null::tmp_node,
    _configuration->'nodes');

  FOR r IN SELECT * FROM tmp_node
  LOOP
    INSERT INTO tmp_dependency
      SELECT (jsonb_populate_record(null::tmp_dependency, d)).*
      FROM 
      (
        SELECT to_jsonb(j) || format(
          '{"child": "%s", "flow": "%s"}',
          r.node,
          _flow_name)::JSONB AS d
        FROM jsonb_populate_recordset(
          null::tmp_dependency,
          r.dependencies) j
      ) q;  

    INSERT INTO tmp_step
      SELECT (jsonb_populate_record(null::tmp_step, s)).*
      FROM 
      (
        SELECT jsonb_build_object(
          'node', r.node,
          'arguments', s) AS s
        FROM unnest(r.steps) s
      ) q;
  END LOOP;

  INSERT INTO flow.flow_configuration SELECT * FROM tmp_flow
    ON CONFLICT DO NOTHING;

  UPDATE flow.flow_configuration SET 
    concurrency_group_routine = _concurrency_group_routine,
    /* with _append, an omitted schema keeps the current one */
    argument_schema = CASE
      WHEN _append AND NOT _configuration ? 'argument_schema' 
        THEN argument_schema
      ELSE _argument_schema
    END
  WHERE flow = _flow_name;

  INSERT INTO flow.node (node)
  SELECT t.node FROM tmp_node t
  WHERE node NOT IN (SELECT node FROM flow.node);

  INSERT INTO flow.flow_node
    SELECT _flow_name, node FROM tmp_node 
    ON CONFLICT DO NOTHING;

  UPDATE flow.node n SET
    target = COALESCE(t.target, n.target),
    priority = COALESCE(t.priority, n.priority),
    all_steps_must_complete = 
      COALESCE(t.all_steps_must_complete, n.all_steps_must_complete),
    empty = COALESCE(t.empty, n.empty),
    steps_to_flow = COALESCE(t.steps_to_flow, n.steps_to_flow),
    node_to_flow = t.node_to_flow,
    routine = t.routine,
    node_routine = t.node_routine,
    step_routine = t.step_routine,
    synchronous = COALESCE(t.synchronous, n.synchronous),
    node_timeout = t.node_timeout,
    step_timeout = t.step_timeout,
    track_yielded = COALESCE(t.track_yielded, n.track_yielded)
  FROM tmp_node t
  WHERE t.node = n.node;

  INSERT INTO flow.dependency_configuration (flow, parent, child)
  SELECT flow, parent, child FROM tmp_dependency t
  WHERE (flow, parent, child) NOT IN (
    SELECT flow, parent, child FROM flow.dependency_configuration);

  UPDATE flow.dependency_configuration d SET
    continue_on_failure 
      = COALESCE(t.continue_on_failure, d.continue_on_failure)
  FROM tmp_dependency t
  WHERE (t.flow, t.parent, t.child) = (d.flow, d.parent, d.child);

  INSERT INTO flow.step SELECT * FROM tmp_step
    ON CONFLICT DO NOTHING;

  INSERT INTO flow.mutex SELECT * FROM tmp_mutex
    ON CONFLICT DO NOTHING;    

  IF NOT _append
  THEN
    DELETE FROM flow.flow_node
    WHERE flow = _flow_name AND node NOT IN (
      SELECT node from tmp_node);

    DELETE FROM flow.dependency_configuration 
    WHERE 
      flow = _flow_name
      AND (flow, parent, child) NOT IN (
        SELECT flow, parent, child FROM tmp_dependency);

    DELETE FROM flow.step 
    WHERE 
      (node, arguments) NOT IN (SELECT node, arguments FROM tmp_step)
      AND node IN (SELECT node FROM tmp_node);

    /* only clean up nodes if they are not attached to ANY flow */
    DELETE FROM flow.node WHERE node NOT IN (
      SELECT node FROM flow.flow_node);

  END IF;    

  PERFORM flow.check_node_to_flow(_flow_name);

  /* optimize the optimizations! */
  PERFORM flow.set_terminate_on_failure(_flow_name);

  DROP TABLE tmp_flow;
  DROP TABLE tmp_node;
  DROP TABLE tmp_dependency;
  DROP TABLE tmp_step;
  DROP TABLE tmp_mutex;

END;
$$ LANGUAGE PLPGSQL;


/* configure time checks for flows that run other flows:
 *
 * - a 'node_to_flow' node does nothing but run its flow: no routine, no
 *   steps, not empty or synchronous, and a target that finishes
 *   asynchronously (the node waits, yielded, for the child flow)
 * - no flow may run itself, directly or through other flows, by either
 *   'node_to_flow' or 'steps_to_flow'.  Nodes are shared between flows, so
 *   the whole graph is checked, not just _flow.
 *
 * A child flow that is not configured yet is allowed (flows can be configured
 * in any order); running the node then fails with 'Missing flow
 * configuration'.
 */
CREATE OR REPLACE FUNCTION flow.check_node_to_flow(_flow TEXT) RETURNS VOID AS
$$
DECLARE
  r RECORD;
  _cycle TEXT[];
BEGIN
  FOR r IN
    SELECT n.*, t.asynchronous_finish, t.target IS NOT NULL AS target_found
    FROM flow.flow_node fn
    JOIN flow.node n USING(node)
    LEFT JOIN async.target t ON t.target = n.target
    WHERE
      fn.flow = _flow
      AND n.node_to_flow IS NOT NULL
  LOOP
    IF r.routine IS NOT NULL OR r.node_routine IS NOT NULL
      OR r.step_routine IS NOT NULL OR r.steps_to_flow IS NOT NULL
      OR r.empty OR r.synchronous
      OR EXISTS (SELECT 1 FROM flow.step s WHERE s.node = r.node)
    THEN
      PERFORM async.log(
        'ERROR',
        format(
          'node %s runs flow %s (node_to_flow): it can not also have a '
          'routine, steps, steps_to_flow, empty or synchronous',
          r.node,
          r.node_to_flow));
    END IF;

    IF r.target_found AND NOT COALESCE(r.asynchronous_finish, false)
    THEN
      PERFORM async.log(
        'ERROR',
        format(
          'node %s runs flow %s (node_to_flow): its target %s must finish '
          'asynchronously (async.target.asynchronous_finish)',
          r.node,
          r.node_to_flow,
          r.target));
    END IF;
  END LOOP;

  WITH RECURSIVE edge AS
  (
    SELECT DISTINCT fn.flow AS parent, x.child
    FROM flow.flow_node fn
    JOIN flow.node n USING(node)
    CROSS JOIN LATERAL (VALUES (n.node_to_flow), (n.steps_to_flow)) x(child)
    WHERE x.child IS NOT NULL
  ),
  walk(start, child, path) AS
  (
    SELECT parent, child, ARRAY[parent, child]
    FROM edge
    UNION ALL
    SELECT w.start, e.child, w.path || e.child
    FROM walk w
    JOIN edge e ON e.parent = w.child
    WHERE w.child <> w.start               /* found a cycle: stop */
      AND NOT e.child = ANY(w.path[2:])    /* a loop not through start */
  )
  SELECT path INTO _cycle
  FROM walk
  WHERE child = start
  ORDER BY cardinality(path)
  LIMIT 1;

  IF _cycle IS NOT NULL
  THEN
    PERFORM async.log(
      'ERROR',
      format(
        'flows can not run themselves (via node_to_flow or steps_to_flow): '
        '%s',
        array_to_string(_cycle, ' -> ')));
  END IF;
END;
$$ LANGUAGE PLPGSQL;


CREATE OR REPLACE FUNCTION flow.configuration() RETURNS JSONB AS
$$
  SELECT jsonb_build_object(
    'flow', (SELECT jsonb_agg(f) FROM flow.flow_configuration f),
    'nodes', (SELECT jsonb_agg(n) FROM flow.node n),
    'steps', (SELECT jsonb_agg(s) FROM flow.step s),
    'dependencies', (SELECT jsonb_agg(d) FROM flow.dependency_configuration d),
    'mutexes', (SELECT jsonb_agg(m) FROM flow.mutex m));
$$ LANGUAGE SQL;



/* walks dependencies collecting facts as it goes. used to support configure
 * time processing, cylic checks, and other dependency analysis that will 
 * move processing from runtime to configure time.
 *
 * 'parents' means will walk from parents to children, while is appropriate 
 *    when doing depth checks, or anything that cascades state from top down.
 *
 *  anything requiring child up tracking, can't be directly returned from this
 *  function, for example, terminates_on_failure -- wrappers have to handle 
 *  that.
 */
CREATE OR REPLACE FUNCTION flow.walk_flow(
  _flow TEXT,
  parent OUT TEXT,
  child OUT TEXT,
  tree OUT TEXT[],
  continue_on_failure OUT BOOL, /* via dependency */
  depth OUT INT, /* depth to support cyclic checks */ 
  node OUT flow.node) RETURNS SETOF RECORD AS 
$$
  WITH RECURSIVE nodes AS
  ( 
    SELECT 
      dc.parent, 
      n.node AS child, 
      array[n.node] AS tree, 
      dc.continue_on_failure, 
      1 AS depth, 
      n 
    FROM flow.node n
    JOIN flow.flow_node fn USING(node)
    LEFT JOIN flow.dependency_configuration dc ON 
      n.node = dc.child
      AND dc.flow = fn.flow
    WHERE 
      fn.flow = _flow
      AND dc.parent IS NULL
    UNION ALL SELECT 
      dc.parent, 
      dc.child,
      nodes.tree || nc.node,
      dc.continue_on_failure,
      nodes.depth + 1,
      nc
    FROM nodes
    JOIN flow.dependency_configuration dc ON 
      dc.parent = nodes.child
      AND dc.flow = _flow
    JOIN flow.node nc ON nc.node = dc.child
    JOIN flow.flow_node fn USING(node, flow) 
    WHERE 
      fn.flow = _flow
      and nodes.depth <= 100
  )
  SELECT * FROM nodes;
$$ LANGUAGE SQL;

/* A node 'terminates on failure' unless a failure there could still lead to
 * work running through a continue_on_failure dependency: i.e. unless it is
 * the child of such a dependency, or an ancestor (or the parent itself) of
 * one.  Equivalent to the earlier walk_flow() based version, but computed
 * with set based reachability instead of enumerating every root-to-node path,
 * which grew exponentially (and was then joined quadratically) on densely
 * connected flows.
 */
CREATE OR REPLACE FUNCTION flow.set_terminate_on_failure(
  _flow TEXT) RETURNS VOID AS
$$
BEGIN
  WITH RECURSIVE cof AS
  (
    SELECT parent, child
    FROM flow.dependency_configuration
    WHERE flow = _flow AND continue_on_failure
  ),
  ancestors(node) AS
  (
    SELECT parent FROM cof
    UNION
    SELECT dc.parent
    FROM flow.dependency_configuration dc
    JOIN ancestors a ON dc.child = a.node
    WHERE dc.flow = _flow
  ),
  affected AS
  (
    SELECT child AS node FROM cof
    UNION
    SELECT node FROM ancestors
  )
  UPDATE flow.flow_node fn SET 
    terminate_on_failure = NOT EXISTS (
      SELECT 1 FROM affected a WHERE a.node = fn.node)
  WHERE fn.flow = _flow;
END;
$$ LANGUAGE PLPGSQL;

END;
$code$;