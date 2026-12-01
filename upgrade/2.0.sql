/* flow 2.0
 *   - flow.control: records the installed version (1.0 installs have none)
 *   - flow.flow_configuration.argument_schema: optional JSON schema for the
 *     flow arguments
 *
 * Skips itself on a fresh install (flow_server.sql and flow.sql create the
 * latest schema) and on installs already at 2.0 or later.  Plain DDL/DML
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

  IF to_regclass('flow.control') IS NOT NULL
  THEN
    SELECT split_part(version, '.', 1)::INT INTO _major FROM flow.control;
  END IF;

  IF COALESCE(_major, 1) >= 2
  THEN
    RETURN;
  END IF;

  RAISE NOTICE 'flow: upgrading to 2.0';

  CREATE TABLE IF NOT EXISTS flow.control
  (
    version TEXT
  );

  CREATE UNIQUE INDEX IF NOT EXISTS control_singleton ON flow.control((1));
  INSERT INTO flow.control SELECT WHERE NOT EXISTS (SELECT FROM flow.control);

  /* server installs only */
  IF to_regclass('flow.flow_configuration') IS NOT NULL
  THEN
    ALTER TABLE flow.flow_configuration
      ADD COLUMN IF NOT EXISTS argument_schema JSONB;
  END IF;

  UPDATE flow.control SET version = '2.0';
END;
$upgrade$;
