#!/bin/bash
# Optional demo and stress-test code (sql/demo_flows.sql).  This only loads
# the demo routines and tables; the demo.* flows themselves are created and
# dropped on demand from the console (Flows -> Install demo flows, admin role)
# or with CALL demo.install() / CALL demo.uninstall().  Skip loading the code
# with PGFLOW_DEMO=false (only matters on first initialization).  To (re)load
# it on an existing database:
#   psql -h localhost -p 5433 -U postgres -d flowdb -f sql/demo_flows.sql
# Written to work whether the entrypoint executes or sources it.

if [ "${PGFLOW_DEMO:-true}" != "true" ]; then
  echo "pgflow init: demo code skipped"
elif [ ! -f /pgflow/api/demo_flows.sql ]; then
  echo "pgflow init: /pgflow/api/demo_flows.sql not found, demo code skipped"
else
  psql -X -q -v ON_ERROR_STOP=1 --username "${POSTGRES_USER:-postgres}" \
    --dbname "${POSTGRES_DB:-flowdb}" -o /dev/null \
    -f /pgflow/api/demo_flows.sql \
  && echo "pgflow init: demo code loaded (install the flows from the console or CALL demo.install())" \
  || { echo "pgflow init: demo code FAILED" >&2; false; }
fi
