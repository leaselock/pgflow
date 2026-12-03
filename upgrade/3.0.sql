/* flow 3.0
 *   - flow.node.node_to_flow: a node that runs a flow as its child
 *   - flow.flow.succeeded: whether a processed run succeeded (every leaf
 *     node finished)
 *
 * Skips itself on a fresh install (flow_server.sql and flow.sql create the
 * latest schema) and on installs already at 3.0 or later.  Plain DDL/DML
 * only: this runs before flow.sql, so library functions may be old versions.
 */
DO
$upgrade$
DECLARE
  _major INT;
BEGIN
  IF to_regclass('flow.arguments') IS NULL
  THEN
    RETURN;  /* fresh install */
  END IF;

  SELECT split_part(version, '.', 1)::INT INTO _major FROM flow.control;

  IF COALESCE(_major, 1) >= 3
  THEN
    RETURN;
  END IF;

  RAISE NOTICE 'flow: upgrading to 3.0';

  /* server installs only */
  IF to_regclass('flow.flow_configuration') IS NOT NULL
  THEN
    ALTER TABLE flow.node ADD COLUMN IF NOT EXISTS node_to_flow TEXT;
    ALTER TABLE flow.flow ADD COLUMN IF NOT EXISTS succeeded BOOL;

    /* child runs that lost their parent run to a race in create_flow()
     * (see flow.create_child_flow()), while their parent task is still on
     * record
     */
    UPDATE flow.flow c SET parent_flow_id = (t.task_data->>'flow_id')::BIGINT
    FROM async.task t
    WHERE
      c.parent_flow_id IS NULL
      AND c.parent_task_id IS NOT NULL
      AND t.task_id = c.parent_task_id
      AND t.task_data->>'flow_id' IS NOT NULL;
  END IF;

  UPDATE flow.control SET version = '3.0';
END;
$upgrade$;
