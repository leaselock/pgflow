/*
 * pgflow console roles: a security setup, kept apart from deployments.
 * Whoever administers roles runs this once per server (roles are server
 * wide), from any database; it needs CREATEROLE (on RDS, the master user):
 *
 *   psql -v ON_ERROR_STOP=1 -v auth_password='...' -f pgflow_roles.sql
 *   ui/local/pgflow-local.sh createroles      # the same, from the script
 *
 * auth_password (optional) sets pgflow_authenticator's password, the login
 * PostgREST uses.  Running it again only adds what's missing (and sets the
 * password when given).  pgflow_api.sql, the deployable part, only checks
 * that these roles exist and never changes them.  The self-contained docker
 * stack and private cluster run this file themselves.
 *
 *   pgflow_authenticator  LOGIN role PostgREST connects as
 *   pgflow_anon           requests without a token
 *   pgflow_viewer         read only
 *   pgflow_operator       viewer + run / cancel / restart, pause / resume
 *   pgflow_admin          operator + configuration
 */

DO
$roles$
DECLARE
  r TEXT;
  g RECORD;
  _missing TEXT[] := '{}';
  _can_create BOOL := (
    SELECT rolsuper OR rolcreaterole FROM pg_roles WHERE rolname = current_user);
BEGIN
  FOREACH r IN ARRAY array[
    'pgflow_authenticator', 'pgflow_anon', 'pgflow_viewer', 'pgflow_operator', 'pgflow_admin']
  LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r)
    THEN
      _missing := _missing || r;
    END IF;
  END LOOP;

  IF cardinality(_missing) > 0 AND NOT _can_create
  THEN
    RAISE EXCEPTION 'the pgflow console roles don''t exist yet (missing: %), and % can''t create roles',
      array_to_string(_missing, ', '), current_user
    USING HINT = 'Run this as a role with CREATEROLE (on RDS, the master user).';
  END IF;

  FOREACH r IN ARRAY _missing
  LOOP
    IF r = 'pgflow_authenticator'
    THEN
      /* its password: psql -v auth_password=... with this file, or
       * ALTER ROLE pgflow_authenticator PASSWORD '...'
       */
      CREATE ROLE pgflow_authenticator LOGIN NOINHERIT;
    ELSE
      EXECUTE format('CREATE ROLE %I NOLOGIN', r);
    END IF;
  END LOOP;

  /* memberships: operator and admin build on the levels below them, and
   * PostgREST's login switches to whichever role a request runs as
   */
  FOR g IN
    SELECT * FROM (VALUES
      ('pgflow_viewer', 'pgflow_operator'),
      ('pgflow_operator', 'pgflow_admin'),
      ('pgflow_anon', 'pgflow_authenticator'),
      ('pgflow_viewer', 'pgflow_authenticator'),
      ('pgflow_operator', 'pgflow_authenticator'),
      ('pgflow_admin', 'pgflow_authenticator')) v(role, member)
    WHERE NOT EXISTS (
      SELECT 1
      FROM pg_auth_members m
      JOIN pg_roles gr ON gr.oid = m.roleid
      JOIN pg_roles mr ON mr.oid = m.member
      WHERE gr.rolname = v.role AND mr.rolname = v.member)
  LOOP
    BEGIN
      EXECUTE format('GRANT %I TO %I', g.role, g.member);
    EXCEPTION WHEN insufficient_privilege THEN
      RAISE EXCEPTION 'can''t grant % to % as %', g.role, g.member, current_user
      USING HINT = 'Run this as a role with CREATEROLE (on RDS, the master user).';
    END;
  END LOOP;
END;
$roles$;

/* A ceiling on every console request.  PostgREST applies the settings of
 * the role a request runs as, so a runaway query is cancelled rather than
 * holding a snapshot open for minutes, which keeps vacuum from cleaning
 * async's busiest tables and makes every later query slower.  The console's
 * own queries take well under a second.
 */
ALTER ROLE pgflow_anon SET statement_timeout = '30s';
ALTER ROLE pgflow_viewer SET statement_timeout = '30s';
ALTER ROLE pgflow_operator SET statement_timeout = '30s';
ALTER ROLE pgflow_admin SET statement_timeout = '30s';

\if :{?auth_password}
ALTER ROLE pgflow_authenticator PASSWORD :'auth_password';
\echo 'pgflow roles: ready; pgflow_authenticator''s password set (PostgREST logs in with it: give the console the same value, PGFLOW_AUTH_PASSWORD)'
\else
\echo 'pgflow roles: ready; pgflow_authenticator''s password NOT set or changed (no -v auth_password).'
\echo '  A new role has no password, so PostgREST can''t log in until it has one.  Set it with:'
\echo '    psql -v auth_password=''...'' -f pgflow_roles.sql     or     ALTER ROLE pgflow_authenticator PASSWORD ''...'''
\endif
