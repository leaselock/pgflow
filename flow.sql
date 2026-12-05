
/* Implements client side interfaces and and stanard structures for flow 
 * library. 
*/


/* Refuses to load over an existing install that still needs its upgrade
 * file: flow_upgrade.sql must be loaded before flow.sql (see "Upgrading" in
 * README.md).  _major is this file's major version; keep it equal to the
 * version stamp at the end of the file (dist/build.sh checks).
 */
DO
$version_check$
DECLARE
  _major INT := 3;
  _installed TEXT := '1.0';  /* 1.0 installs have no flow.control */
BEGIN
  IF to_regclass('flow.arguments') IS NULL
  THEN
    RETURN;  /* fresh install */
  END IF;

  IF to_regclass('flow.control') IS NOT NULL
  THEN
    SELECT COALESCE(version, '1.0') INTO _installed FROM flow.control;
  END IF;

  IF split_part(_installed, '.', 1)::INT < _major
  THEN
    RAISE EXCEPTION 'flow % is installed: load flow_upgrade.sql before flow.sql to upgrade it to %.x',
      _installed, _major;
  END IF;
END;
$version_check$;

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
  RETURN;
EXCEPTION WHEN undefined_table THEN NULL;
END;

CREATE SCHEMA flow;

/* 
 * flow arguments are cached client side.
 */
CREATE TABLE flow.arguments
(
  flow_id BIGINT PRIMARY KEY,
  arguments JSONB
);

CREATE TYPE flow.callback_arguments_t AS
(
  flow_id BIGINT,
  flow TEXT,
  flow_arguments JSONB,
  node TEXT,
  step_arguments JSONB,
  task_id BIGINT
);

CREATE DOMAIN flow.flow_priority_t AS INT CHECK (value BETWEEN -99 AND 99);

/* installed version (major.minor), set at the end of this script.  See
 * "Upgrading" in README.md: schema changes for existing installs are in
 * upgrade/<major>.0.sql, loaded through flow_upgrade.sql before this file.
 */
CREATE TABLE flow.control
(
  version TEXT
);

CREATE UNIQUE INDEX control_singleton ON flow.control((1));
INSERT INTO flow.control DEFAULT VALUES;

END;
$bootstrap$;

DO
$code$
BEGIN

BEGIN
  PERFORM 1 FROM flow.arguments LIMIT 0;
EXCEPTION WHEN undefined_table THEN
  RAISE EXCEPTION 'Flow client library incorrectly installed';
  RETURN;
END;


/* 
 * Some nodes initialize steps on the fly.  To avoid race conditions they have 
 * to be pushed as any other task...the steps much be confirmed before the node
 * resolves.
 *
 * _flush_transaction_when_client: flow.finish() will attempt to flush 
 *    transaction changes so that the server does not race to push tasks 
 *    that may race to start before the calling transaction resolves.  This will
 *    not work if there is error handling outside of this proceure.  Suppressing
 *    the commit will allow for upper level error handling to occur. 
 */
CREATE OR REPLACE PROCEDURE flow.push_steps(
  _flow_id BIGINT,  
  _node TEXT,
  _arguments JSONB[],
  _flush_transaction_when_client BOOL DEFAULT TRUE,
  _yield_upon_finish BOOL DEFAULT TRUE) AS
$$
DECLARE
  _node_running BOOL;
BEGIN
  IF (SELECT client_only FROM async.client_control)
  THEN
    IF _flush_transaction_when_client
    THEN
      COMMIT;
    END IF;

    PERFORM dblink_exec(
      async.server(), 
      format(
        'CALL flow.push_steps(%s, %s, %s, %s, %s)',
        quote_literal($1),
        quote_literal($2),
        quote_literal($3),
        quote_literal($4),
        quote_literal($5)));

    RETURN;
  END IF; 

  IF _yield_upon_finish 
  THEN
    UPDATE flow.v_flow_task SET yield_upon_finish = true
    WHERE 
      flow_id = _flow_id
      AND node = _node 
      AND is_node
      AND processed IS NULL
      AND yield_upon_finish IS NOT TRUE
      AND array_upper(_arguments, 1) >= 1;
  END IF;

  /* Steps only join a node that is still running.  A callback arriving after
   * its step timed out, or after the node failed or was cancelled, would
   * otherwise start work that nothing waits for (and, when paginating, keep
   * pushing more of it).  The share lock holds the node open until this
   * transaction commits: a node finishing at the same moment either waits and
   * then fails these steps along with itself, or has already finished and
   * they are refused here.  The yield update above comes first so that
   * concurrent pushers never upgrade a share lock.
   *
   * async.task is partitioned on processed, so a node that finished while
   * this waited has moved partitions, and the lock fails with a
   * serialization error rather than finding nothing.  Either way, the node
   * is not running.
   */
  BEGIN
    PERFORM 1 FROM flow.v_flow_task
    WHERE
      flow_id = _flow_id
      AND node = _node
      AND is_node
      AND processed IS NULL
    FOR SHARE;

    _node_running := FOUND;
  EXCEPTION WHEN serialization_failure THEN
    _node_running := false;
  END;

  IF NOT _node_running
  THEN
    PERFORM async.log(
      'WARNING',
      format(
        'flow %s node %s is not running; %s step(s) not pushed',
        _flow_id,
        _node,
        COALESCE(array_upper(_arguments, 1), 0)));

    RETURN;
  END IF;

  PERFORM flow.push_tasks(
    _flow_id,
   array_agg((_node, a)::flow.task_wrapper_t),
   _source := 'push steps')
  FROM unnest(_arguments) a;
END;    
$$ LANGUAGE PLPGSQL;


/* Return arguments from the flow.  If they are not in the local cache, go get
 * them from the orchestrator.
 */
CREATE OR REPLACE FUNCTION flow.args(
  _flow_id BIGINT,
  args OUT JSONB) RETURNS JSONB AS
$$
DECLARE
  q TEXT;
BEGIN
  SELECT INTO args arguments
  FROM flow.arguments
  WHERE flow_id = _flow_id;

  IF FOUND
  THEN
    RETURN;
  END IF;

  IF (SELECT client_only FROM async.client_control)
  THEN
    SELECT INTO args * FROM dblink(
      async.server(), 
      format(
        'SELECT arguments FROM flow.flow WHERE flow_id = %s',
        _flow_id)) AS R(j JSONB);
  ELSE
    SELECT INTO args arguments
    FROM flow.flow 
    WHERE flow_id = _flow_id;
  END IF;

  INSERT INTO flow.arguments
  SELECT _flow_id, args
  ON CONFLICT DO NOTHING;
END;
$$ LANGUAGE PLPGSQL;

/* 
 * Will finish 'in-process' node. Useful when the node is set asynchronous, but
 * it is deterimined an asynchronous finish is not needed.
 */
CREATE OR REPLACE PROCEDURE flow.finish(
  _args flow.callback_arguments_t,
  _failed BOOL DEFAULT false,
  _error_message TEXT DEFAULT NULL,
  _flush_transaction_when_client BOOL DEFAULT true) AS
$$
BEGIN
  IF (SELECT client_only FROM async.client_control)
  THEN
    IF _flush_transaction_when_client
    THEN
      COMMIT;
    END IF;

    PERFORM dblink_exec(
      async.server(), 
      format(
        'CALL flow.finish(%s::flow.callback_arguments_t, %s, %s)',
        quote_literal($1),
        quote_literal($2),
        quote_nullable($3)));

    RETURN;
  END IF; 

  PERFORM async.finish(
    array[_args.task_id],
    CASE WHEN _failed THEN 'FAILED' ELSE 'FINISHED' END::async.finish_status_t,
      _error_message);
  
END;
$$ LANGUAGE PLPGSQL;


/* fast path for bulk finish by task id array */
CREATE OR REPLACE PROCEDURE flow.finish(
  _task_ids BIGINT[],
  _failed BOOL DEFAULT false,
  _error_message TEXT DEFAULT NULL,
  _flush_transaction_when_client BOOL DEFAULT true) AS
$$
BEGIN
  IF (SELECT client_only FROM async.client_control)
  THEN
    IF _flush_transaction_when_client
    THEN
      COMMIT;
    END IF;

    PERFORM dblink_exec(
      async.server(), 
      format(
        'CALL flow.finish(%s::BIGINT[], %s, %s)',
        quote_literal($1),
        quote_literal($2),
        quote_nullable($3)));

    RETURN;
  END IF; 

  PERFORM async.finish(
    _task_ids,
    CASE WHEN _failed THEN 'FAILED' ELSE 'FINISHED' END::async.finish_status_t,
      _error_message);
  
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE PROCEDURE flow.defer(
  _args flow.callback_arguments_t,
  _duration INTERVAL) AS
$$
BEGIN
  IF (SELECT client_only FROM async.client_control)
  THEN
    PERFORM dblink_exec(
      async.server(), 
      format(
        'CALL flow.defer(%s, %s)',
        quote_literal($1),
        quote_nullable($2)));

    RETURN;
  END IF; 

  PERFORM async.defer(
    array[_args.task_id],
   _duration);
END;
$$ LANGUAGE PLPGSQL;



/* Marks a flow and all attached tasks as ineligible to run. Any tasks
 * running synchronously will be cancelled.
 */
CREATE OR REPLACE FUNCTION flow.cancel(
  _flow_id BIGINT) RETURNS VOID AS
$$
DECLARE
  _task_ids BIGINT[];
BEGIN
  IF (SELECT client_only FROM async.client_control)
  THEN
    PERFORM * FROM dblink(
      async.server(), 
      format('SELECT 0 FROM flow.cancel(%s)', $1)) AS R(V INT);

    RETURN;
  END IF; 

  PERFORM async.log(format('Canceling flow %s', _flow_id));

  SELECT INTO _task_ids array_agg(task_id) 
  FROM flow.v_flow_task 
  WHERE 
    flow_id = _flow_id
    AND processed IS NULL;

  UPDATE flow.flow SET processed = clock_timestamp()
  WHERE flow_id = _flow_id;

  IF array_upper(_task_ids, 1) >= 1
  THEN
    /* If all tasks are complete, flow need to be marked cancelled only. 
     *
     * Having no tasks to cancel should be quite rare in regular practice as 
     * the cancel would have to have lost the race to the last task finishing. 
     * More likely, an open flow with no extant tasks would be due to bad state 
     * management or external manipulation of the task table.
     */
     PERFORM async.cancel(_task_ids, 'flow cancel');
  END IF;

  /* cancel child flows (if any) */
  PERFORM flow.cancel(flow_id)
  FROM flow.flow
  WHERE 
    parent_flow_id = _flow_id
    AND processed IS NULL;
END;
$$ LANGUAGE PLPGSQL;



/* sets priority of a running flow, its child runs and theirs.  Tasks and
 * child runs created while this runs read the priority before it commits and
 * keep the old one (priority only orders dispatch, so they still run); a
 * second call puts them right, and creates no such stragglers itself, since
 * the first call's priority is committed by then.
 */
CREATE OR REPLACE FUNCTION flow.set_priority(
  _flow_id BIGINT,
  _priority flow.flow_priority_t) RETURNS VOID AS
$$
BEGIN
  IF (SELECT client_only FROM async.client_control)
  THEN
    PERFORM * FROM dblink(
      async.server(), 
      format('SELECT 0 FROM flow.set_priority(%s, %s)', $1, $2)) AS R(V INT);

    RETURN;
  END IF; 

  /* do not prioritize flows that are finished */
  PERFORM 1 FROM flow.flow WHERE flow_id = _flow_id AND processed IS NULL;

  IF NOT FOUND
  THEN
    RETURN;
  END IF;

  UPDATE flow.flow SET force_priority = _priority
  WHERE 
    flow_id = _flow_id
    AND processed IS NULL
    AND force_priority IS DISTINCT FROM _priority;

  /* adjust flow.  A task that finishes meanwhile moves to another partition
   * of async.task, and an UPDATE waiting on it can't follow it there
   * (serialization_failure): try again, when the finished task no longer
   * matches
   */
  FOR _try IN 1..100
  LOOP
    BEGIN
      UPDATE flow.v_flow_task SET priority = _priority 
      WHERE 
        flow_id = _flow_id
        AND processed IS NULL
        AND priority != _priority;
      EXIT;
    EXCEPTION WHEN serialization_failure THEN
      IF _try = 100 THEN RAISE; END IF;
    END;
  END LOOP;

  /* adjust child flows, and theirs: a child flow can run flows too */
  PERFORM flow.set_priority(f.flow_id, _priority)
  FROM flow.flow f
  WHERE
    f.parent_flow_id = _flow_id
    AND f.processed IS NULL;    
END;
$$ LANGUAGE PLPGSQL;


/* sets priority of a single step of a running flow.  If that step is configured
 * 'steps_to_flow', the attached flow will be prioritized as well.
 */
CREATE OR REPLACE FUNCTION flow.set_step_priority(
  _flow_id BIGINT,
  _task_id BIGINT,
  _priority flow.flow_priority_t) RETURNS VOID AS
$$

BEGIN
  IF (SELECT client_only FROM async.client_control)
  THEN
    PERFORM * FROM dblink(
      async.server(), 
      format('SELECT 0 FROM flow.set_step_priority(%s, %s, %s)', $1, $2, $3)) 
        AS R(V INT);
    RETURN;
  END IF; 

  /* XXX: only the orchestrator can directly adjust tasks */

  /* do not prioritize flows that are finished */
  PERFORM 1 FROM flow.flow WHERE flow_id = _flow_id AND processed IS NULL;

  IF NOT FOUND
  THEN
    RETURN;
  END IF;  

  /* the task may finish meanwhile (see set_priority) */
  BEGIN
    UPDATE flow.v_flow_task SET priority = _priority 
    WHERE 
      flow_id = _flow_id
      AND task_id = _task_id
      AND processed IS NULL
      AND priority != _priority
      AND NOT is_node;
  EXCEPTION WHEN serialization_failure THEN
    NULL;  /* finished: nothing left to prioritize */
  END;

  /* reprioritize any child flows */
  PERFORM flow.set_priority(flow_id, _priority)
  FROM flow.flow
  WHERE 
    parent_flow_id = _flow_id
    AND parent_task_id = _task_id
    AND processed IS NULL;
END;
$$ LANGUAGE PLPGSQL;


/* nodes reachable from _node (including itself) in a flow run's dependency
 * graph.  Set based: unlike flow.walk_flow() it does not enumerate paths, so
 * it stays cheap on densely connected flows.
 */
CREATE OR REPLACE FUNCTION flow.descendants(
  _flow_id BIGINT,
  _node TEXT) RETURNS TABLE (node TEXT) AS
$$
BEGIN
  /* plpgsql (late bound) so the client library installs without the
   * server tables
   */
  RETURN QUERY
    WITH RECURSIVE d(n) AS
    (
      SELECT _node
      UNION
      SELECT dep.child
      FROM flow.dependency dep
      JOIN d ON dep.parent = d.n
      WHERE dep.flow_id = _flow_id
    )
    SELECT d.n FROM d;
END;
$$ LANGUAGE PLPGSQL STABLE;

/* Re-run a finished flow.
 *   _node NULL: the whole flow; all tasks are discarded and the root nodes
 *               are queued again (previously the tasks were deleted but
 *               nothing was re-queued, so the flow never ran).
 *   _node set:  that node is re-run and everything downstream of it is reset.
 *               Its static steps are pushed again (they are deleted along
 *               with its dynamic steps).
 */
CREATE OR REPLACE FUNCTION flow.restart_flow(
  _flow_id BIGINT,
  _node TEXT DEFAULT NULL) RETURNS VOID AS
$$
DECLARE 
  _flow TEXT;
  _static_steps JSONB[];
BEGIN
  /* clear cached results so status is computed live while re-running */
  UPDATE flow.flow SET 
    processed = NULL,
    count_nodes = NULL,
    count_finished_nodes = NULL,
    count_failed_nodes = NULL,
    first_error = NULL
  WHERE processed IS NOT NULL AND flow_id = _flow_id
  RETURNING flow INTO _flow;

  IF NOT FOUND
  THEN
    PERFORM async.log(
      'ERROR', 
      format('Flow %s does not exist or is not finished', _flow_id));
  END IF;

  IF _node IS NULL
  THEN
    DELETE FROM flow.v_flow_task WHERE flow_id = _flow_id;
    PERFORM flow.push_root_tasks(_flow_id, 'restart flow');
    RETURN;
  END IF;

  /* discard downstream tasks and this node's steps; keep the node task */
  DELETE FROM flow.v_flow_task t
  WHERE 
    flow_id = _flow_id
    AND 
    (
      t.node IN (
        SELECT d.node FROM flow.descendants(_flow_id, _node) d
        WHERE d.node != _node)
      OR (t.node = _node AND NOT t.is_node)
    );

  PERFORM async.restart_task(task_id)
  FROM flow.v_flow_task
  WHERE 
    flow_id = _flow_id
    AND node = _node
    AND is_node;

  SELECT array_agg(arguments) INTO _static_steps
  FROM flow.step 
  WHERE node = _node;

  IF _static_steps IS NOT NULL
  THEN
    CALL flow.push_steps(_flow_id, _node, _static_steps);
  END IF;
END;
$$ LANGUAGE PLPGSQL;

END;
$code$;




/* callback used for 'empty' nodes that have static steps: the node does no
 * work itself but stays open until its steps complete
 */
CREATE OR REPLACE PROCEDURE flow.no_op(
  _args flow.callback_arguments_t) AS
$$
BEGIN
  NULL;
END;
$$ LANGUAGE PLPGSQL;

/* callback for a node configured with 'node_to_flow': runs that flow as a
 * child of this node, with the node's own flow arguments.  The node's target
 * finishes asynchronously, so the node waits (yielded) until the child flow
 * is processed; flow.finish_parent() then finishes it, failed if the child
 * did not succeed.
 */
CREATE OR REPLACE PROCEDURE flow.run_node_flow(
  _args flow.callback_arguments_t) AS
$$
BEGIN
  PERFORM flow.create_node_flow(
    _args.flow_id,
    _args.node,
    _args.flow_arguments,
    _args.task_id);
END;
$$ LANGUAGE PLPGSQL;

/* creates the child flow of a 'node_to_flow' node: looks the child flow up
 * in the node's configuration, which lives on the orchestrator.
 */
CREATE OR REPLACE FUNCTION flow.create_node_flow(
  _flow_id BIGINT,
  _node TEXT,
  _arguments JSONB,
  _task_id BIGINT,
  flow_id OUT BIGINT) RETURNS BIGINT AS
$$
DECLARE
  _child TEXT;
BEGIN
  IF (SELECT client_only FROM async.client_control)
  THEN
    SELECT INTO flow_id * FROM dblink(
      async.server(),
      format(
        'SELECT * FROM flow.create_node_flow(%s, %s, %s, %s)',
        _flow_id,
        quote_literal(_node),
        quote_nullable(_arguments),
        _task_id))
      AS R(V BIGINT);
    RETURN;
  END IF;

  SELECT node_to_flow INTO _child FROM flow.node WHERE node = _node;

  IF _child IS NULL
  THEN
    /* the configuration changed while the task waited: fail the task */
    PERFORM async.log(
      'ERROR',
      format('node %s is not configured with node_to_flow', _node));
  END IF;

  flow_id := flow.create_child_flow(_child, _arguments, _flow_id, _task_id);
END;
$$ LANGUAGE PLPGSQL;

/* creates a child run of a task in run _parent_flow_id: the run of a
 * 'node_to_flow' node or of a 'steps_to_flow' step.  The parent run is given
 * rather than looked up from the parent task: the task runs as soon as the
 * orchestrator sends it, which can be before the orchestrator commits it, so
 * create_flow() may not see it yet.  Without the parent run, cancels and
 * priority changes would not reach the child run.  The child runs at
 * _force_priority, else at the parent run's forced priority, if any.
 */
CREATE OR REPLACE FUNCTION flow.create_child_flow(
  _flow TEXT,
  _arguments JSONB,
  _parent_flow_id BIGINT,
  _parent_task_id BIGINT,
  _force_priority INT DEFAULT NULL,
  flow_id OUT BIGINT) RETURNS BIGINT AS
$$
BEGIN
  IF (SELECT client_only FROM async.client_control)
  THEN
    SELECT INTO flow_id * FROM dblink(
      async.server(),
      format(
        'SELECT * FROM flow.create_child_flow(%s, %s, %s, %s, %s)',
        quote_literal(_flow),
        quote_nullable(_arguments),
        _parent_flow_id,
        _parent_task_id,
        quote_nullable(_force_priority)))
      AS R(V BIGINT);
    RETURN;
  END IF;

  flow_id := flow.create_flow(
    _flow,
    COALESCE(_arguments, '{}'),
    _parent_task_id := _parent_task_id,
    _force_priority := COALESCE(
      _force_priority,
      (
        SELECT p.force_priority
        FROM flow.flow p
        WHERE p.flow_id = _parent_flow_id
      )));

  UPDATE flow.flow c SET parent_flow_id = _parent_flow_id
  WHERE
    c.flow_id = create_child_flow.flow_id
    AND c.parent_flow_id IS NULL;
END;
$$ LANGUAGE PLPGSQL;

/* queue the root nodes (no dependencies) of a flow run */
CREATE OR REPLACE FUNCTION flow.push_root_tasks(
  _flow_id BIGINT,
  _source TEXT DEFAULT 'create flow') RETURNS VOID AS
$$
DECLARE
  f RECORD;  /* not flow.flow: that table does not exist on client installs */
BEGIN
  SELECT * INTO f FROM flow.flow WHERE flow_id = _flow_id;

  PERFORM flow.push_tasks(
    _flow_id,
    array_agg((node, '{}')::flow.task_wrapper_t),
    run_type,
    _source)
  FROM
  (
    SELECT 
      fn.node,
      CASE 
        /* an empty node with static steps must still run (as a no-op) so
         * that it waits for, and reports, its steps
         */
        WHEN n.empty AND NOT EXISTS (
          SELECT 1 FROM flow.step s WHERE s.node = n.node) THEN 'EMPTY'
        WHEN f.only_these_nodes IS NULL THEN 'EXECUTE'
        WHEN fn.node = ANY(f.only_these_nodes) THEN 'EXECUTE'
        ELSE 'EMPTY'
      END::async.task_run_type_t AS run_type
    FROM flow.flow_node fn
    JOIN flow.node n USING(node)
    WHERE 
      fn.flow = f.flow
      AND NOT EXISTS (
        SELECT 1 FROM flow.dependency d2
        WHERE 
          d2.flow_id = _flow_id
          AND d2.child = fn.node
      )
  ) q
  GROUP BY run_type;
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE FUNCTION flow.create_flow(
  _flow TEXT,
  _arguments JSONB,
  _only_these_nodes TEXT[] DEFAULT NULL, 
  _add_parents BOOL DEFAULT FALSE, /* XXX: not implemented */
  _add_children BOOL DEFAULT FALSE, /* XXX: not implemented */
  _parent_task_id BIGINT DEFAULT NULL,
  _force_priority INT DEFAULT NULL, /* run all nodes at this priority */
  flow_id OUT BIGINT) RETURNS BIGINT AS
$$
BEGIN
  IF (SELECT client_only FROM async.client_control)
  THEN
     SELECT INTO flow_id * FROM dblink(
      async.server(), 
      format(
        'SELECT * FROM flow.create_flow(%s, %s, %s, %s, %s, %s, %s)', 
        quote_literal($1), 
        quote_literal($2), 
        quote_nullable($3), 
        quote_nullable($4), 
        quote_nullable($5), 
        quote_nullable($6), 
        quote_nullable($7))) 
        AS R(V INT);
    RETURN;
  END IF; 

  PERFORM flow.validate_arguments(_flow, _arguments);

  INSERT INTO flow.flow(flow, 
    arguments, parent_task_id, only_these_nodes, parent_flow_id, force_priority)
  SELECT 
    _flow,
    _arguments,
    _parent_task_id,
    _only_these_nodes,
    t.flow_id,
    /* force priority can be directly specfified, or inherited from the 
     * creating parent step if there is one.
     */
    COALESCE(_force_priority, t.priority)
  FROM flow.flow_configuration
  LEFT JOIN flow.v_flow_task t ON
    t.task_id = _parent_task_id
  WHERE flow = _flow
  RETURNING flow.flow_id INTO create_flow.flow_id;

  IF NOT FOUND THEN
    /* not server logged intentionally since this is a end user invokable 
     * routine.
     */
    RAISE EXCEPTION 'Missing flow configuration %', _flow;
  END IF;

  /* Copy the dependency configuration into the flow_id based instance, so that
   * dependences 'as processed' are preserved. 
   */
  INSERT INTO flow.dependency SELECT 
    create_flow.flow_id,
    parent,
    child,
    continue_on_failure
  FROM flow.dependency_configuration dc
  WHERE dc.flow = _flow;

  /* Push task from nodes that have no parent */
  PERFORM flow.push_root_tasks(create_flow.flow_id);

  /* do we actually have to do anything? */
  IF NOT EXISTS (
    SELECT 1 FROM flow.v_flow_task t
    WHERE t.flow_id = create_flow.flow_id)
  THEN
    PERFORM async.log(
      'WARNING', 
      format(
        'Auto finishing empty flow %s',
        create_flow.flow_id));

    UPDATE flow.flow f SET processed = clock_timestamp()
    WHERE f.flow_id = create_flow.flow_id;
  END IF;
END;
$$ LANGUAGE PLPGSQL;




/*
 * Flow argument schemas: a small JSON Schema validator in plpgsql.
 *
 * Supports a documented subset of JSON Schema, enough to check flow arguments
 * and to describe a form for them:
 *
 *   type (string, number, integer, boolean, object, array, null, or a list)
 *   enum, const
 *   minimum, maximum, exclusiveMinimum, exclusiveMaximum
 *   minLength, maxLength, pattern (PostgreSQL regular expression, unanchored)
 *   format: date, date-time, time, uuid, interval
 *   properties, required, additionalProperties (boolean or schema)
 *   items (schema), minItems, maxItems, uniqueItems
 *   annotations: title, description, default, examples, $schema, $comment,
 *     and any key starting with "x-" (hints for user interfaces)
 *
 * flow.json_schema_check() rejects a schema that uses anything else, so no
 * part of a schema is silently ignored.  Defaults are not applied to the
 * arguments; they're for user interfaces.
 */
CREATE OR REPLACE FUNCTION flow.json_schema_check(
  _schema JSONB,
  _path TEXT DEFAULT '#') RETURNS VOID AS
$$
DECLARE
  _key TEXT;
  _value JSONB;
  _types TEXT[] := ARRAY[
    'string', 'number', 'integer', 'boolean', 'object', 'array', 'null'];
BEGIN
  IF jsonb_typeof(_schema) = 'boolean'
  THEN
    RETURN;
  END IF;

  IF jsonb_typeof(_schema) IS DISTINCT FROM 'object'
  THEN
    RAISE EXCEPTION 'argument schema %: a schema must be an object', _path;
  END IF;

  FOR _key, _value IN SELECT * FROM jsonb_each(_schema)
  LOOP
    CASE
      WHEN _key IN ('title', 'description', 'default', 'examples', '$schema',
        '$comment') OR _key LIKE 'x-%'
      THEN
        NULL;

      WHEN _key = 'type'
      THEN
        IF NOT (
          (jsonb_typeof(_value) = 'string' AND (_value #>> '{}') = ANY(_types))
          OR (jsonb_typeof(_value) = 'array' AND jsonb_array_length(_value) > 0
            AND NOT EXISTS (
              SELECT 1 FROM jsonb_array_elements(_value) t
              WHERE jsonb_typeof(t) != 'string' OR NOT (t #>> '{}') = ANY(_types))))
        THEN
          RAISE EXCEPTION 'argument schema %/type: expected one of % or a list of them',
            _path, array_to_string(_types, ', ');
        END IF;

      WHEN _key = 'enum'
      THEN
        IF jsonb_typeof(_value) != 'array' OR jsonb_array_length(_value) = 0
        THEN
          RAISE EXCEPTION 'argument schema %/enum: expected a non-empty array', _path;
        END IF;

      WHEN _key = 'const'
      THEN
        NULL;

      WHEN _key IN ('minimum', 'maximum', 'exclusiveMinimum', 'exclusiveMaximum')
      THEN
        IF jsonb_typeof(_value) != 'number'
        THEN
          RAISE EXCEPTION 'argument schema %/%: expected a number', _path, _key;
        END IF;

      WHEN _key IN ('minLength', 'maxLength', 'minItems', 'maxItems')
      THEN
        IF jsonb_typeof(_value) != 'number' OR (_value #>> '{}')::NUMERIC < 0
          OR (_value #>> '{}')::NUMERIC != trunc((_value #>> '{}')::NUMERIC)
        THEN
          RAISE EXCEPTION 'argument schema %/%: expected a non-negative integer',
            _path, _key;
        END IF;

      WHEN _key = 'pattern'
      THEN
        IF jsonb_typeof(_value) != 'string'
        THEN
          RAISE EXCEPTION 'argument schema %/pattern: expected a string', _path;
        END IF;

        BEGIN
          PERFORM '' ~ (_value #>> '{}');
        EXCEPTION WHEN invalid_regular_expression THEN
          RAISE EXCEPTION 'argument schema %/pattern: invalid regular expression: %',
            _path, SQLERRM;
        END;

      WHEN _key = 'format'
      THEN
        IF (_value #>> '{}') IS NULL OR jsonb_typeof(_value) != 'string'
          OR NOT (_value #>> '{}') = ANY(ARRAY[
            'date', 'date-time', 'time', 'uuid', 'interval'])
        THEN
          RAISE EXCEPTION 'argument schema %/format: supported formats are date, date-time, time, uuid, interval',
            _path;
        END IF;

      WHEN _key = 'uniqueItems'
      THEN
        IF jsonb_typeof(_value) != 'boolean'
        THEN
          RAISE EXCEPTION 'argument schema %/uniqueItems: expected a boolean', _path;
        END IF;

      WHEN _key = 'required'
      THEN
        IF jsonb_typeof(_value) != 'array' OR EXISTS (
          SELECT 1 FROM jsonb_array_elements(_value) r
          WHERE jsonb_typeof(r) != 'string')
        THEN
          RAISE EXCEPTION 'argument schema %/required: expected an array of property names',
            _path;
        END IF;

      WHEN _key = 'properties'
      THEN
        IF jsonb_typeof(_value) != 'object'
        THEN
          RAISE EXCEPTION 'argument schema %/properties: expected an object', _path;
        END IF;

        PERFORM flow.json_schema_check(p.value, _path || '/properties/' || p.key)
        FROM jsonb_each(_value) p;

      WHEN _key IN ('additionalProperties', 'items')
      THEN
        PERFORM flow.json_schema_check(_value, _path || '/' || _key);

      ELSE
        RAISE EXCEPTION 'argument schema %: "%" is not supported (see flow.json_schema_check())',
          _path, _key;
    END CASE;
  END LOOP;
END;
$$ LANGUAGE PLPGSQL IMMUTABLE;


/* Returns the ways _value fails _schema (empty when it's valid).  The schema
 * is assumed to have passed flow.json_schema_check().  Paths are JSONPath
 * style: $.tables[2].name
 */
CREATE OR REPLACE FUNCTION flow.json_schema_errors(
  _schema JSONB,
  _value JSONB,
  _path TEXT DEFAULT '$') RETURNS TEXT[] AS
$$
DECLARE
  _errors TEXT[] := '{}';
  _type TEXT := jsonb_typeof(_value);
  _types TEXT[];
  _text TEXT;
  _number NUMERIC;
  _key TEXT;
  _item JSONB;
  _i INT;
BEGIN
  IF jsonb_typeof(_schema) = 'boolean'
  THEN
    IF _schema = 'false'
    THEN
      RETURN ARRAY[format('%s: not allowed', _path)];
    END IF;

    RETURN _errors;
  END IF;

  IF _type = 'number'
  THEN
    _number := (_value #>> '{}')::NUMERIC;
  ELSEIF _type = 'string'
  THEN
    _text := _value #>> '{}';
  END IF;

  /* type: integer is a number with no fraction; number accepts integers */
  IF _schema ? 'type'
  THEN
    _types := CASE jsonb_typeof(_schema->'type')
      WHEN 'array' THEN ARRAY(
        SELECT jsonb_array_elements_text(_schema->'type'))
      ELSE ARRAY[_schema->>'type']
    END;

    IF NOT (
      _type = ANY(_types)
      OR (_type = 'number' AND 'integer' = ANY(_types)
        AND _number = trunc(_number)))
    THEN
      /* nothing else is meaningful for a value of the wrong type */
      RETURN ARRAY[format('%s: expected %s, got %s',
        _path,
        array_to_string(_types, ' or '),
        CASE
          WHEN _type = 'number' AND _number != trunc(_number) THEN 'a number with a fraction'
          ELSE _type
        END)];
    END IF;
  END IF;

  IF _schema ? 'enum' AND NOT EXISTS (
    SELECT 1 FROM jsonb_array_elements(_schema->'enum') e WHERE e = _value)
  THEN
    _errors := _errors || format('%s: must be one of %s',
      _path,
      (SELECT string_agg(e::TEXT, ', ') FROM jsonb_array_elements(_schema->'enum') e));
  END IF;

  IF _schema ? 'const' AND _schema->'const' != _value
  THEN
    _errors := _errors || format('%s: must be %s', _path, _schema->'const');
  END IF;

  IF _type = 'number'
  THEN
    IF _number < (_schema->>'minimum')::NUMERIC
    THEN
      _errors := _errors || format('%s: must be at least %s', _path, _schema->'minimum');
    END IF;

    IF _number > (_schema->>'maximum')::NUMERIC
    THEN
      _errors := _errors || format('%s: must be at most %s', _path, _schema->'maximum');
    END IF;

    IF _number <= (_schema->>'exclusiveMinimum')::NUMERIC
    THEN
      _errors := _errors || format('%s: must be greater than %s',
        _path, _schema->'exclusiveMinimum');
    END IF;

    IF _number >= (_schema->>'exclusiveMaximum')::NUMERIC
    THEN
      _errors := _errors || format('%s: must be less than %s',
        _path, _schema->'exclusiveMaximum');
    END IF;
  END IF;

  IF _type = 'string'
  THEN
    IF length(_text) < (_schema->>'minLength')::INT
    THEN
      _errors := _errors || format('%s: must be at least %s characters',
        _path, _schema->'minLength');
    END IF;

    IF length(_text) > (_schema->>'maxLength')::INT
    THEN
      _errors := _errors || format('%s: must be at most %s characters',
        _path, _schema->'maxLength');
    END IF;

    IF _schema ? 'pattern' AND NOT _text ~ (_schema->>'pattern')
    THEN
      _errors := _errors || format('%s: must match %s', _path, _schema->'pattern');
    END IF;

    IF _schema ? 'format'
    THEN
      BEGIN
        CASE _schema->>'format'
          WHEN 'date' THEN
            IF _text !~ '^\d{4}-\d{2}-\d{2}$' THEN RAISE invalid_datetime_format; END IF;
            PERFORM _text::DATE;
          WHEN 'date-time' THEN
            IF _text !~ '^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}' THEN RAISE invalid_datetime_format; END IF;
            PERFORM _text::TIMESTAMPTZ;
          WHEN 'time' THEN
            IF _text !~ '^\d{2}:\d{2}' THEN RAISE invalid_datetime_format; END IF;
            PERFORM _text::TIMETZ;
          WHEN 'uuid' THEN
            PERFORM _text::UUID;
          WHEN 'interval' THEN
            PERFORM _text::INTERVAL;
        END CASE;
      EXCEPTION WHEN data_exception THEN
        _errors := _errors || format('%s: not a valid %s', _path, _schema->>'format');
      END;
    END IF;
  END IF;

  IF _type = 'object'
  THEN
    FOR _key IN
      SELECT jsonb_array_elements_text(_schema->'required')
    LOOP
      IF NOT _value ? _key
      THEN
        _errors := _errors || format('%s: missing required property "%s"', _path, _key);
      END IF;
    END LOOP;

    FOR _key, _item IN SELECT * FROM jsonb_each(_value)
    LOOP
      IF _schema->'properties' ? _key
      THEN
        _errors := _errors || flow.json_schema_errors(
          _schema->'properties'->_key, _item, _path || '.' || _key);
      ELSEIF _schema ? 'additionalProperties'
      THEN
        IF _schema->'additionalProperties' = 'false'
        THEN
          _errors := _errors || format('%s: unknown property "%s"', _path, _key);
        ELSE
          _errors := _errors || flow.json_schema_errors(
            _schema->'additionalProperties', _item, _path || '.' || _key);
        END IF;
      END IF;
    END LOOP;
  END IF;

  IF _type = 'array'
  THEN
    IF jsonb_array_length(_value) < (_schema->>'minItems')::INT
    THEN
      _errors := _errors || format('%s: must have at least %s items',
        _path, _schema->'minItems');
    END IF;

    IF jsonb_array_length(_value) > (_schema->>'maxItems')::INT
    THEN
      _errors := _errors || format('%s: must have at most %s items',
        _path, _schema->'maxItems');
    END IF;

    IF (_schema->>'uniqueItems')::BOOL
      AND (SELECT count(DISTINCT e) FROM jsonb_array_elements(_value) e)
        < jsonb_array_length(_value)
    THEN
      _errors := _errors || format('%s: items must be unique', _path);
    END IF;

    IF _schema ? 'items'
    THEN
      FOR _i IN 0 .. jsonb_array_length(_value) - 1
      LOOP
        _errors := _errors || flow.json_schema_errors(
          _schema->'items', _value->_i, format('%s[%s]', _path, _i));
      END LOOP;
    END IF;
  END IF;

  RETURN _errors;
END;
$$ LANGUAGE PLPGSQL IMMUTABLE;


/* Raises an error listing every problem when _arguments don't match _flow's
 * argument schema.  Does nothing when the flow has no schema.  NULL
 * arguments are checked as {}.
 */
CREATE OR REPLACE FUNCTION flow.validate_arguments(
  _flow TEXT,
  _arguments JSONB) RETURNS VOID AS
$$
DECLARE
  _schema JSONB;
  _errors TEXT[];
BEGIN
  SELECT argument_schema INTO _schema
  FROM flow.flow_configuration
  WHERE flow = _flow;

  IF _schema IS NULL
  THEN
    RETURN;
  END IF;

  _errors := flow.json_schema_errors(_schema, COALESCE(_arguments, '{}'));

  IF cardinality(_errors) > 0
  THEN
    RAISE EXCEPTION 'Invalid arguments for flow %: %',
      _flow, array_to_string(_errors, '; ')
    USING
      ERRCODE = 'invalid_parameter_value',
      DETAIL = array_to_string(_errors, E'\n');
  END IF;
END;
$$ LANGUAGE PLPGSQL STABLE;


/* the installed version: keep this the last statement in the file.
 * dist/build.sh reads the version from this line.
 */
UPDATE flow.control SET version = '3.2';
