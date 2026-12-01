# pgflow console

A web UI for managing the [pgasync](https://github.com/merlinm/pgasync) and
[pgflow](https://github.com/merlinm/pgflow) libraries without calling database
routines by hand.

It has two parts:

* **`sql/pgflow_api.sql`**: a `pgflow_api` schema of views and
  `SECURITY DEFINER` functions that wrap the library routines, plus roles. This
  is the only schema that PostgREST exposes.
* **`web/`**: a static single-page app (plain HTML/JS, no build step) that
  talks to PostgREST. Graphs are drawn in the browser with a vendored copy of
  viz.js (Graphviz compiled to WebAssembly), so no CDN is needed.

```
browser ──> nginx (web/ + /api proxy) ──> PostgREST ──> pgflow_api ──> async / flow
```

![Run detail for a running flow: status-colored DAG with pan and zoom, node table and tasks](../docs/screenshots/run-detail-running.png)

## What you can do

| Area | View | Operator | Admin |
|---|---|---|---|
| Dashboard | orchestrator status, task/flow counters, 60‑minute throughput, busy workers, recent runs | pause / resume orchestrator | start / stop orchestrator |
| Flow runs | filterable list, run detail with a live DAG (status‑colored), node and step tables, errors, child flows, library graphviz source | run a flow (arguments, priority, node subset), cancel, re‑run, restart from a node, set flow/step priority | |
| Flows | configured flows, dependency graph, node settings, recent runs | run | create / edit flow configuration (JSON with live graph preview, validation and cycle check) |
| Tasks | filter by state, failed, target, flow, query text, source; task detail | finish / fail / cancel tasks (bulk), restart standalone tasks | push ad‑hoc tasks |
| Targets & pools | targets with load stats, pool usage, workers, orchestrator settings | | edit the async configuration (control, targets, pools), test target connections, toggle debug log |
| Server log | live tail with filter (`async.tail_once`) | | |

### Screenshots

| | |
|---|---|
| ![Dashboard](../docs/screenshots/dashboard.png) | ![Flow runs](../docs/screenshots/flow-runs.png) |
| Dashboard: orchestrator status, counters, throughput, workers | Flow runs, filterable by flow and status |
| ![ETL run](../docs/screenshots/run-detail-etl.png) | ![Failed run](../docs/screenshots/run-detail-failed.png) |
| A finished nightly ETL run with per-day load steps | A failed run: the failing step's error and cancelled descendants |
| ![Flows](../docs/screenshots/flows.png) | ![Flow configuration](../docs/screenshots/flow-config.png) |
| Configured flows | Flow configuration graph and node settings |
| ![Flow editor](../docs/screenshots/flow-editor.png) | ![Tasks](../docs/screenshots/tasks.png) |
| Flow editor: JSON with live graph preview and validation | Tasks across all flows, with bulk actions |
| ![Targets and pools](../docs/screenshots/targets.png) | ![Server log](../docs/screenshots/server-log.png) |
| Targets, pools and orchestrator settings (viewer: passwords masked) | Live server log |

## Quick start (self-contained, Docker)

`deploy/docker-compose.yml` runs everything, including its own Postgres:

```sh
cd deploy
docker compose up -d
open http://localhost:8080
PGRST_JWT_SECRET=pgflow-dev-secret-change-me-0123456789abcdef \
  ../scripts/make_token.py pgflow_admin      # paste on the Connection page
```

| Service | What it does |
|---|---|
| `db` | Postgres 19 (`PGFLOW_PG_VERSION`, 18 or later). On first start, `deploy/initdb/` installs async, flow and `pgflow_api` from the library source tree, sets the `pgflow_authenticator` password, creates the `SELF` target and loads the demo code (`sql/demo_flows.sql`; install the flows from the console). Reachable from the host on port 5433 (`psql -h localhost -p 5433 -U postgres flowdb`). |
| `orchestrator` | Keeps `CALL async.main()` running, retrying every 5s. It stands in for a pg_cron watchdog. With it running, the UI's **Stop** acts as a restart; use **Pause** to halt work. |
| `postgrest` | The API, connected as `pgflow_authenticator`. |
| `web` | nginx serving the UI and proxying `/api/`. |

Default credentials are for development only: superuser `postgres`/`postgres`,
`pgflow_authenticator`/`pgflow`, and a fixed JWT secret. Override them in
`deploy/.env` (see `.env.example`).

* **Library location:** the library SQL is mounted from the source tree. The
  defaults assume `lib/flow/ui/deploy` sits next to `lib/async`. Set
  `PGFLOW_ASYNC_DIR` / `PGFLOW_FLOW_DIR` for other layouts.
* **When install runs:** initialization only happens when the database volume
  is empty. After changing the libraries, either rebuild from scratch
  (`docker compose down -v && docker compose up -d`, which deletes all
  data) or apply the changed scripts by hand through port 5433.
* **Data directory:** Postgres 18+ images keep data in
  `/var/lib/postgresql/<major>/docker`, so the `pgsql` volume is mounted at
  `/var/lib/postgresql`. Changing `PGFLOW_PG_VERSION` starts a new, empty
  cluster next to the old one. It doesn't migrate data; use `pg_upgrade` or a
  dump/restore for that.
* **Demo flows:** see below; `PGFLOW_DEMO=false` skips loading the demo code.

To point the UI at an existing database instead, use
`docker-compose.external.yml` (PostgREST + nginx only). It's described below.

## Demo and stress-test flows

`sql/demo_flows.sql` defines a set of example and stress-test flows. Loading it
only creates the code: schemas `demo` (routines and results) and `demo_wh` (a
small synthetic warehouse). The Docker stack loads it on first start. To load
it into any pgflow database, or reload it after changes:

```sh
psql -h localhost -p 5433 -U postgres -d flowdb -f sql/demo_flows.sql
```

The flows themselves are created on demand. In the console an admin uses
**Flows → Install demo flows** (and **Drop demo flows** to remove them); from
SQL it's `CALL demo.install()` and `CALL demo.uninstall()`. Every flow and node
is named `demo.<name>`, and each flow is configured by its own procedure,
`demo.configure_<name>()`. A flow's page shows that configuration procedure
and the source of every node and step routine (**Code** panel).

Installing merges four targets into the async configuration, keeping the
existing ones:

| Target | Purpose |
|---|---|
| `SELF` | general work in this database |
| `DEMO_WIDE` | 32 concurrent slots, for throughput tests |
| `DEMO_NARROW` | 2 slots, to show pool contention |
| `DEMO_ASYNC` | asynchronous finish: tasks yield until a callback or child flow finishes them |

It also registers a simulated callback service, `demo.callback_pump()`, as an
async `LOOP` routine. It finishes yielded `DEMO_ASYNC` tasks when they're due,
the way an external system calling `flow.finish()` would.

Dropping removes every `demo.*` flow, its nodes and its run history, and
unregisters the callback pump. It refuses while a demo run is still running.
The demo targets, routines and tables stay, so the flows can be reinstalled at
any time.

Run any demo from the UI (**Flows → Run**) with `{}` for defaults, or with the
arguments below. `SELECT * FROM demo.catalog` lists them all, with example and
failure-inducing arguments.

| Flow | What it exercises | Arguments (defaults) |
|---|---|---|
| `demo.stress_step_fanout` | one node pushing N dynamic steps | `steps` 500, `sleep_ms` 0, `fail_pct` 0 |
| `demo.stress_dag_wide` | 122 node layered DAG, many ready nodes at once | `sleep_ms`, `fail_pct` |
| `demo.stress_dag_deep` | 60 node chain: per-hop scheduling latency | `sleep_ms` |
| `demo.stress_subflows` | N child flows via `steps_to_flow` | `children` 50 |
| `demo.stress_async_raw` | N raw async tasks (`SELECT 0` / `pg_sleep`), bypassing flow | `tasks` 2000, `sleep_ms` 0, `target` |
| `demo.stress_pool_contention` | 32-slot and 2-slot targets side by side | `wide_steps` 400, `narrow_steps` 40, `*_sleep_ms` |
| `demo.stress_async_callbacks` | N yielded tasks finished by callbacks | `steps` 300, `max_delay_ms` 3000, `fail_pct` 5 |
| `demo.stress_async_insert` | async per-task overhead: N tiny single-row `INSERT` tasks (into `demo_wh.async_insert_test`) pushed straight onto the queue with `async.push_tasks`, drained, then verified | `rows` 100000, `target` |
| `demo.stress_step_tree` | N dynamic steps spread over a 100 node tree, 10 levels deep | `steps` 100000, `sleep_ms`, `fail_pct` |
| `demo.stress_async_select` | async per-task overhead with no work: N literal `SELECT 0` tasks pushed with `async.push_tasks`, drained, then verified | `tasks` 100000, `target` |
| `demo.stress_step_tree_select` | flow per-step overhead: `demo.stress_step_tree` with every step calling `demo.noop` (`PERFORM 0`) | `steps` 100000 |
| `demo.stress_queue` | queue mode: N tasks without a query claimed by consumer steps with `CALL async.get_tasks_wait()`, acknowledged (`mode` `ack`, target `DEMO_QUEUE_ACK`) or fetch and forget (`fetch`, `DEMO_QUEUE_FETCH`); verifies exactly once delivery and that the pool tracker returns to zero | `tasks` 100000, `consumers` 4, `batch` 500, `mode` ack |
| `demo.etl_nightly` | source → extract → data-quality gate → dims → per-day fact load → marts / analyze → publish | `orders` 20000, `days` 14, `inject_bad_rows` |
| `demo.matview_refresh` | dependent materialized views refreshed in order | `sleep_ms` |
| `demo.partition_maintenance` | create daily partitions ahead, ingest, drop past retention | `days_ahead` 7, `retain_days` 14, `history_days` 21 |
| `demo.backfill_chunked` | chunked column backfill, verify, enforce NOT NULL | `rows` 200000, `chunk` 10000 |
| `demo.tenant_fanout` | one child flow per tenant, then a summary | `tenants` 12, `fail_tenant` |
| `demo.wait_for_upstream` | sensor that defers (not blocks) until another system is ready | `export_delay_s` 8, `poll_s` 2, `max_attempts` 15, `never_export` |
| `demo.timeout_and_cleanup` | node timeout with a `continue_on_failure` cleanup | `job_s` 30 |
| `demo.best_effort_fanout` | partial success with `all_steps_must_complete: false` | `partners` 40, `fail_pct` 15 |
| `demo.pipeline` | the original small example | `fail_part` |
| `demo.cleanup` | removes the data the demos leave behind: truncates the `demo_wh` tables, drops `demo_wh.event` / `demo_wh.account`, empties the materialized views and sensor/callback state, and deletes finished async-only stress batch tasks. Refuses while another demo flow runs. Flow configurations and run history stay | `results` (false): also clear `demo.stress_results` |

Other useful pieces:

* **`demo.work`** is the generic "select 0 / pg_sleep" routine (`sleep_ms`,
  `jitter`, `fail_pct`); use it as `routine` in your own test flows.
* **`demo.dag_config(prefix, layers, width, extra_parent_pct)`** generates
  layered DAG configurations, for example
  `SELECT flow.configure_flow('big_dag', demo.dag_config('bd', 20, 10, 50))`.
* **`demo.tree_config(prefix, depth, nodes [, step_routine])`** generates a
  tree configuration (level l has about 2l-1 nodes, one parent each), as used
  by `demo.stress_step_tree` and `demo.stress_step_tree_select`.
* **`SELECT demo.launch('demo.stress_dag_wide', 10)`** starts 10 concurrent runs.
* **Stress results:** each stress flow ends with a report node that writes to
  `demo.stress_results` and to the server log: tasks, failures, wall time,
  tasks/s, queue latency (avg and p95) and run time.

100,000 task runs, 2026-11-30, PostgreSQL 19 in Docker Desktop on an Apple
M3 laptop (8 CPUs, 8 GB), one flow at a time, nothing polling the database.
Method, caveats and a comparison with other queues are in the pgasync
README's Performance section.

| Flow | Result |
|---|---|
| `demo.stress_async_select` | 7,500–10,400 tasks/s processed once plans are realigned, about 7,000 average with `light_maintenance_sleep` at 5 seconds and no manual `ANALYZE` (per-second peaks to 12,800); pushed at 90,000–103,000 tasks/s |
| `demo.stress_async_insert` | about 10% below `stress_async_select` measured back to back |
| `demo.stress_step_tree_select` | about 56% of the async rate measured back to back: flow's per-step overhead |
| `demo.stress_queue` | `ack` mode about 5,900 tasks/s, `fetch` mode about 3,700 tasks/s with 4 consumers; every task delivered exactly once, pool tracker back to zero |

Both async stress demos record the push rate next to the processing rate in
their `demo.stress_results` notes (`demo.push_rate()`).

Earlier baselines, measured on an idle orchestrator (PG16 in a small
container, one flow at a time):

| Flow | Arguments | Tasks | Seconds | Tasks/s |
|---|---|---|---|---|
| `demo.stress_dag_deep` | defaults | 60 | 0.24 | ~250 (≈4 ms per hop) |
| `demo.stress_dag_wide` | defaults | 121 | 0.29 | ~410 |
| `demo.stress_step_fanout` | `steps` 2000 | 2001 | 2.3 | ~870 |
| `demo.stress_async_raw` | `tasks` 10000 | 10000 | 11.2 | ~890 |
| `demo.stress_async_callbacks` | `steps` 1000, `max_delay_ms` 2000 | 1001 | 3.5 | ~290 |
| `demo.stress_subflows` | `children` 100 | 401 | 1.1 | ~360 |

With all demos running at once (23 flows), per-hop latency on the deep chain
rose from about 4 ms to about 225 ms.

### Library behaviour the demos surface

* **Timed-out tasks used to skip their dependents, and `flow.defer()` could
  be lost under load.** Both are fixed in current pgasync (`reap_tasks`; see
  `lib/patches/PATCHES.md`). A database installed before the fix still has
  them until the scripts are re-run. The async stress demos' verify / report
  nodes still wait for their batch to drain themselves, so they stay correct
  on older installs.
* **Dense DAGs are slow to configure.** `flow.configure_flow` runs
  `walk_flow`, which enumerates every root-to-node path, and
  `set_terminate_on_failure` is roughly quadratic in those. A 12×10 layered DAG
  with at most 2 parents per node (~2,300 paths) configures in ~0.3 s; with up
  to 3 parents per node it effectively doesn't finish.
* **Children can start before their parents' completion is visible.** The
  orchestrator dispatches dependent tasks in the same cycle that marks their
  parents finished, and commits at the end of that cycle. Data a parent wrote
  is committed (it ran on its own connection), but async/flow bookkeeping can
  briefly lag; the stress report waits for it to settle.
* **Concurrent ETL runs share staging.** `etl_nightly` uses shared staging
  tables, as most warehouses do, so run one at a time.

## Console performance

The console polls every 5 seconds, so its queries run constantly while a page
is open. On a large task history they can compete with the orchestrator:

* **Task counts are cached per minute.** The dashboard and throughput chart
  read `pgflow_stats.task_minute`, maintained by `pgflow_stats.rollup()`,
  which `pgflow_api.sql` registers as an async `LOOP` routine (PostgREST reads
  are read only, so the readers can't maintain it). Each finished task is
  counted once, keyed by `task_id` with a watermark; readers add only the live
  tail (tasks above the watermark, mostly under a minute old). The rollup runs
  every 5 seconds (every second while catching up), 50,000 task ids per run.
  It adds about 15 µs per orchestrator cycle and a few milliseconds per run
  during a 100k burst. With 4 million tasks of history, the chart query takes
  about 1.6 ms and the dashboard about 3 ms (2.4 s and 0.18 s originally).
  In an A/B test (100,000 `SELECT 0` tasks, 4 runs each, `ANALYZE` after
  each push) throughput averaged 8,264 tasks/s with the rollup and 8,546
  without, a 3% difference inside the run-to-run spread (7,564–9,255); the
  median per-second rate was identical (9,680). Every cached count matched a
  full scan (4.8 million tasks).
* **The Tasks grid reads by index.** It needs `async.interval_pretty()` to be
  `IMMUTABLE` (current pgasync); otherwise "latest 100 tasks" sorts the whole
  history (about 4 s on 700k tasks).
* **Close idle console tabs when benchmarking.** Each open page adds requests
  every 5 seconds.
* **Docker:** `deploy/docker-compose.yml` gives the database a 1 GB `/dev/shm`
  (`PGFLOW_SHM_SIZE`). Docker's 64 MB default ran out under stress tests.

## Install against an existing database

### 1. Database

Install the libraries as usual (as the owner role), then the API schema:

```sh
psql -d flowdb -f async/async.sql -f async/async_server.sql -f async/async_ui.sql
psql -d flowdb -f flow/flow.sql   -f flow/flow_server.sql   -f flow/flow_ui.sql
psql -d flowdb -v ON_ERROR_STOP=1 -f sql/pgflow_api.sql
psql -d flowdb -c "ALTER ROLE pgflow_authenticator PASSWORD '…'"
```

`pgflow_api.sql` is idempotent, so re-run it after upgrading the libraries.
It needs PostgreSQL 16+, the same as `flow_ui.sql`. The bundled Docker stack uses 19.

Optional but recommended: keep the orchestrator alive with pg_cron
(`sql/pg_cron_watchdog.sql`). The UI's **Start** button launches
`CALL async.main()` in a detached dblink session. That's handy, but a cron
watchdog survives restarts.

### 2. PostgREST + web

With Docker:

```sh
cd deploy
# set PGFLOW_DB_URI and PGRST_JWT_SECRET in .env (see .env.example)
docker compose -f docker-compose.external.yml up -d   # UI on http://localhost:8080
```

Without Docker, run PostgREST with `deploy/postgrest.conf`, and serve `web/`
from any static server. Either proxy `/api/` to PostgREST (see
`deploy/nginx.conf`) or open the UI once with `?api=http://host:3000` (the URL
is remembered in the browser; PostgREST allows CORS by default).

### 3. Sign in

PostgREST authenticates with a JWT whose `role` claim names one of the roles:

| Role | Can |
|---|---|
| `pgflow_viewer` | read everything (connection-string passwords are masked) |
| `pgflow_operator` | viewer + run / cancel / restart / reprioritize flows, cancel / restart tasks, pause / resume |
| `pgflow_admin` | operator + edit flow and async configuration, push tasks, start / stop orchestrator |

Mint a token and paste it on the **Connection** page:

```sh
PGRST_JWT_SECRET=… scripts/make_token.py pgflow_operator --hours 12 --sub alice
```

For SSO, put an auth proxy in front of nginx that issues or injects a JWT
signed with the same secret (or configure PostgREST with your IdP's JWKS and a
role claim), and forward it as `Authorization: Bearer …`. Leave the token field
empty in that case.

## Security notes

* Web roles get no table privileges in `async` / `flow`. They read through
  `pgflow_api` views and change state only through `pgflow_api` functions,
  each of which checks the caller's role (`pgflow_api.require()`).
* Viewers get `USAGE` on the `async` and `flow` schemas only because the
  library's own views call helper functions that Postgres permission-checks
  against the caller. PostgREST never exposes those schemas.
* The `SECURITY DEFINER` functions run as the installing role and pin
  `search_path` to the dblink schema plus `pg_temp`.
* **Push task** runs arbitrary SQL on a target with the target's credentials,
  so it's admin-only.
* Every state change is written to `async.server_log` with the requesting role.

## Behaviour worth knowing

* **Async configuration is all-or-nothing.** `async.configure()` deletes any
  target or pool missing from the document, and deleting a target cascades
  to its task history. The UI always sends the full configuration and asks you
  to confirm removals. The API refuses to drop targets that flow nodes use.
* **Restart vs re-run.** *Restart from here* (`flow.restart_flow`) re-runs a
  node that already ran, plus everything downstream, inside the same run. It
  works only on nodes that ran (Finished/Failed). *Re-run* starts a new run with
  the same arguments. Calling `flow.restart_flow` without a node deletes the
  run's tasks without re-queuing the roots, so the API doesn't expose that.
* **Omitted keys keep old values.** `flow.configure_flow` keeps a node's
  existing value for any omitted key (for example `empty`), so the editor always
  writes booleans explicitly. Also, an `empty: true` node resolves immediately,
  so failures in its steps don't fail the flow; give the node a routine
  instead if step failures should propagate.
* **Saving a flow without "append"** removes nodes, dependencies and static
  steps that aren't in the document, the same as `flow.configure_flow`.
* The library view `async.v_server_info` parses an older timing log format.
  `pgflow_api.server_info.status` derives load from the current
  `tasks/sec: N timing (us) <segment>: N …` lines instead. It handles both the
  `total:` style and the per-segment `async.timer` style. The segments are
  exposed as `loop_timing` and shown on the dashboard.
* **Finish / fail** (`finish_tasks`) resolves unfinished tasks through
  `async.finish`, exactly as a callback calling `flow.finish` would. Use it for
  tasks on asynchronous-finish targets left YIELDED by a callback that never
  arrives.
* `async.main()` creates a built-in `SELF` target. `configure_async` keeps it
  even when the submitted document omits it.
* The node option `track_yielded` (`steps` default, `node`, `all`, `none`,
  `target`) is shown on the flow page and accepted by the flow editor.

## API reference (PostgREST endpoints)

Views (GET, with the usual PostgREST filtering): `whoami`, `server_info`,
`control`, `dashboard`, `task_throughput`, `targets`, `concurrency_pools`,
`workers`, `tasks`, `server_log`, `flow_runs`, `flow_run_nodes`,
`flow_run_dependencies`, `flow_run_tasks`, `flow_configs`, `flow_config_nodes`,
`flow_config_dependencies`.

RPC (`/rpc/<name>`):

| Function | Role |
|---|---|
| `flow_config(_flow)`, `flow_graphviz(_flow_id)`, `tail_log(_after_id, _grep, _limit)` | viewer |
| `run_flow(_flow, _arguments, _only_these_nodes, _priority)`, `rerun_flow(_flow_id)`, `cancel_flow(_flow_id)`, `restart_flow(_flow_id, _node)`, `set_flow_priority(_flow_id, _priority)`, `set_step_priority(_flow_id, _task_id, _priority)`, `cancel_tasks(_task_ids, _message)`, `finish_tasks(_task_ids, _failed, _message)`, `restart_task(_task_id)`, `pause_orchestrator()`, `resume_orchestrator()` | operator |
| `configure_flow(_flow, _configuration, _append)`, `async_config()`, `configure_async(_configuration)`, `push_task(…)`, `test_target(_target)`, `start_orchestrator(_force)`, `stop_orchestrator()`, `set_debug_log(_enabled)` | admin |

Example:

```sh
curl -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"_flow":"nightly_load","_arguments":{"day":"2026-11-30"}}' \
  http://localhost:8080/api/rpc/run_flow
```

## Layout

```
sql/pgflow_api.sql         API schema, roles, grants
sql/pg_cron_watchdog.sql   optional orchestrator watchdog
sql/demo_flows.sql         demo and stress-test code (schemas demo, demo_wh); demo.install() creates the flows
web/                       index.html, app.js, app.css, vendor/viz-global.js (MIT)
deploy/docker-compose.yml  self-contained stack (db, orchestrator, postgrest, web)
deploy/docker-compose.external.yml  postgrest + web against an existing database
deploy/initdb/             first-boot install scripts for the db container
deploy/                    nginx.conf, postgrest.conf, .env.example
scripts/make_token.py      JWT helper (stdlib only)
```
