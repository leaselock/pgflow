#!/bin/bash
# Optional demo and stress-test flows (sql/demo_flows.sql) so a fresh install
# has something to run.  Disable with PGFLOW_DEMO=false (only matters on first
# initialization).  To (re)install them on an existing database:
#   psql -h localhost -p 5433 -U postgres -d flowdb -f sql/demo_flows.sql
# Written to work whether the entrypoint executes or sources it.

if [ "${PGFLOW_DEMO:-true}" != "true" ]; then
  echo "pgflow init: demo flows skipped"
elif [ ! -f /pgflow/api/demo_flows.sql ]; then
  echo "pgflow init: /pgflow/api/demo_flows.sql not found, demo flows skipped"
else
  psql -X -q -v ON_ERROR_STOP=1 --username "${POSTGRES_USER:-postgres}" \
    --dbname "${POSTGRES_DB:-flowdb}" -o /dev/null \
    -f /pgflow/api/demo_flows.sql \
  && echo "pgflow init: demo flows installed (see demo.catalog)" \
  || { echo "pgflow init: demo flows FAILED" >&2; false; }
fi
