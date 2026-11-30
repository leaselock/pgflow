
/* Implements client side interfaces and and stanard structures for flow 
 * library. 
*/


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

  PERFORM flow.push_tasks(
    _flow_id,
   array_agg((_node, a)::flow.task_wrapper_t),
   _source := 'push steps')
  FROM unnest(_arguments) a;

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



/* sets priority of a running flow. */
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
    AND force_priority != _priority;  

  /* adjust flow */
  UPDATE flow.v_flow_task SET priority = _priority 
  WHERE 
    flow_id = _flow_id
    AND processed IS NULL
    AND priority != _priority;

  /* adjust child flow */  
  UPDATE flow.v_flow_task t SET priority = _priority 
  FROM flow.flow f
  WHERE
    f.parent_flow_id = _flow_id
    AND t.flow_id = f.flow_id
    AND t.processed IS NULL
    AND t.priority != _priority;    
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

  UPDATE flow.v_flow_task SET priority = _priority 
  WHERE 
    flow_id = _flow_id
    AND task_id = _task_id
    AND processed IS NULL
    AND priority != _priority
    AND NOT is_node;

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


