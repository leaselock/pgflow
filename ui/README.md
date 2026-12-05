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

![A flow run in the console: the graph fills in as nodes start and finish](../docs/screenshots/flow-run.gif)

## What you can do

| Area | View | Operator | Admin |
|---|---|---|---|
| Dashboard | orchestrator status, task/flow counters, 60‑minute throughput, worker slots by state (overall and for the busiest targets, and how many concurrency pools are at their limit while tasks wait), recent runs, the oldest snapshot in the database (shown after 10 seconds, flagged after a minute: while it's held, vacuum can't clean up after the orchestrator) | pause / resume orchestrator | start / stop orchestrator |
| Flow runs | filterable list (runs started by another run's flow node hidden unless asked for, or a flow or ID is filtered on; runs started by steps always listed), run detail with a live DAG (status‑colored; flow nodes can be expanded in place, child runs included), node and step tables, errors, child flows, library graphviz source | run a flow (arguments, priority, node subset), cancel, re‑run, restart from a node, set flow/step priority | |
| Flows | configured flows, dependency graph (flow nodes can be expanded in place), node settings, recent runs, the last run next to Run (kept current); several flows picked and run at once, each with its default arguments (a flow whose schema requires an argument with no default can't be picked; a single pick opens the usual run dialog); picking a node in the graph finds its row and shows its routine (its step routine when it has none) | run |
| Nodes | a node's page (linked from flow and target pages): its configuration, flows, routines with source, static steps and their arguments, and its last 20 runs, each opening the run with the node picked to show its tasks | | | create / edit flow configuration (JSON with live graph preview, validation and cycle check) |
| Tasks | filter by state, failed, target, flow, query text, source; internal tasks (async's plumbing on `async.self`, and system tasks at priority ‑99, shown as SYS) hidden unless "show internal" is ticked; task detail | finish / fail / cancel tasks (bulk), restart standalone tasks, run a task's query again as a new task (not internal tasks) | push ad‑hoc tasks |
| Targets & pools | targets with load stats, pool usage (limit in force, and whether it was set for now), workers, orchestrator settings; a target's page: its configuration, load, the flow nodes that run on it, what its workers are running, links to its tasks; a pool's page (pools made on the fly too, while they have work): its limit and where it comes from, what made it, what runs in it and what waits for it, next to run first | set a pool's limit until the orchestrator restarts (or back to the configured one) | edit the async configuration (control, targets, pools), test target connections, toggle debug log |
| Server log | live tail with filter (`async.tail_once`) | | |

### Screenshots

| | |
|---|---|
| ![Running flow](../docs/screenshots/run-detail-running.png) | ![Flow code](../docs/screenshots/flow-code.png) |
| A run in progress: status-colored graph with pan and zoom, node table and tasks | Code panel: the flow's configuration procedure and its node and step routines, looked up on the orchestrator or, over dblink, on the targets, with PL/pgSQL highlighting |
| ![Run form](../docs/screenshots/run-form.png) | ![Failed run](../docs/screenshots/run-detail-failed.png) |
| Run a flow: a form built from its argument schema, kept in sync with the JSON | A failed run: the failing step's error and cancelled descendants |
| ![Dashboard](../docs/screenshots/dashboard.png) | ![Flow runs](../docs/screenshots/flow-runs.png) |
| Dashboard: orchestrator status, counters, throughput, workers | Flow runs, filterable by flow and status |
| ![ETL run](../docs/screenshots/run-detail-etl.png) | ![Flows](../docs/screenshots/flows.png) |
| A finished nightly ETL run with per-day load steps | Configured flows |
| ![Flow configuration](../docs/screenshots/flow-config.png) | ![Flow editor](../docs/screenshots/flow-editor.png) |
| Flow configuration graph and node settings | Flow editor: JSON with live graph preview and validation |
| ![Tasks](../docs/screenshots/tasks.png) | ![Targets and pools](../docs/screenshots/targets.png) |
| Tasks across all flows, with bulk actions | Targets, pools and orchestrator settings (viewer: passwords masked) |
| ![Server log](../docs/screenshots/server-log.png) | |
| Live server log | |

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
| `db` | Postgres 19 (`PGFLOW_PG_VERSION`, 18 or later). Reachable from the host on port 5433 (`psql -h localhost -p 5433 -U postgres flowdb`). |
| `installer` | Runs `deploy/install.sh` on every `up`, then exits. Installs async, flow and `pgflow_api` from the library source tree if they are missing, keeps the `pgflow_authenticator` password in sync, creates the `SELF` target if it doesn't exist and loads the demo code (`sql/demo_flows.sql`; install the flows from the console). The other services wait for it to succeed. |
| `orchestrator` | Keeps `CALL async.main()` running, retrying every 5s. It stands in for a pg_cron watchdog. With it running, the UI's **Stop** acts as a restart; use **Pause** to halt work. |
| `postgrest` | The API, connected as `pgflow_authenticator`. |
| `web` | nginx serving the UI and proxying `/api/`. |

Default credentials are for development only: superuser `postgres`/`postgres`,
`pgflow_authenticator`/`pgflow`, and a fixed JWT secret. Override them in
`deploy/.env` (see `.env.example`).

* **Library location:** the library SQL is mounted from the source tree. The
  defaults assume the `pgflow` and `pgasync` repositories are cloned side by
  side (`src/pgflow`, `src/pgasync`). Set `PGFLOW_ASYNC_DIR` /
  `PGFLOW_FLOW_DIR` in `deploy/.env` for other layouts (for example
  `PGFLOW_ASYNC_DIR=../../../async`). A path that doesn't exist stops
  `docker compose up` with `bind source path does not exist`; a directory
  without the expected files makes the installer fail and name the setting
  to fix.
* **When install runs:** the installer runs on every `up` and installs
  whatever is missing, so after a failed start fix the cause and run
  `docker compose up -d` again; the volume doesn't need to be reset. If
  `up` reports `service "installer" didn't complete successfully`, the
  reason is in `docker compose logs installer`. After changing the
  libraries, re-apply them with `docker compose run --rm installer --upgrade`
  (the scripts upgrade in place). This is safe with work in flight: a live
  orchestrator is paused while the scripts run and resumed afterwards, even if
  they fail, so running tasks and flows carry on. One you paused yourself
  stays paused. `docker compose down -v` still rebuilds
  from scratch, deleting all data.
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

Every demo flow except the two child flows (`demo.stress_subflow_child` and
`demo.tenant_sync`, whose arguments come from their parent) has an
[argument schema](../README.md#argument-schemas) listing its arguments, with
defaults, ranges and descriptions. **Run** shows them as a form next to the
JSON, and unknown or out-of-range arguments are rejected before the run
starts. The schemas use `"additionalProperties": false`, so a misspelt
argument is an error rather than silently ignored.

Installing merges the demo targets into the async configuration, keeping the
existing ones:

| Target | Purpose |
|---|---|
| `SELF` | general work in this database |
| `DEMO_WIDE` | 32 concurrent slots, for throughput tests |
| `DEMO_NARROW` | 2 slots, to show pool contention |
| `DEMO_ASYNC` | asynchronous finish: tasks yield until a callback or child flow finishes them |
| `DEMO_QUEUE_ACK` | queue mode, fetch and acknowledge: tasks without a query, claimed with `async.get_tasks_wait()` and finished with `async.finish()` (2,000 slots, 5 minute timeout) |
| `DEMO_QUEUE_FETCH` | queue mode, fetch and forget: claiming finishes the task (2,000 slots) |
| `config` | the user database of `demo.fake_page` (4 slots) |
| `analysis` | the warehouse controller of `demo.fake_page` (6 slots) |
| `analysis_node_01` .. `analysis_node_10` | the 10 servers under `analysis` that precalculate `demo.fake_page`'s KPIs, each for about 10% of the customers (4 slots each) |
| `analysis_dispatch` | asynchronous finish: `demo.fake_page`'s KPI block flow nodes wait here for their runs (20 slots) |

It also registers a simulated callback service, `demo.callback_pump()`, as an
async `LOOP` routine. It finishes yielded `DEMO_ASYNC` tasks when they're due,
the way an external system calling `flow.finish()` would.

Dropping removes every `demo.*` flow, its nodes and its run history, and
unregisters the callback pump. It refuses while a demo run is still running.
The demo targets, routines and tables stay, so the flows can be reinstalled at
any time.

Run any demo from the UI (**Flows → Run**) with `{}` for defaults, or with the
arguments below. `SELECT * FROM demo.catalog` lists them, with example and
failure-inducing arguments. (`demo.stress_subflow_child` and
`demo.tenant_sync` are child flows, started by `demo.stress_subflows` and
`demo.tenant_fanout`.)

**Basics and orchestration patterns** (real SQL on the synthetic warehouse in
`demo_wh`):

The orchestration flows that would otherwise finish in a second or two take a
`pace_ms` argument: each node waits about that long (steps half as long, since
they run in parallel), so a run takes 15-30 seconds and can be watched in the
console. Its default is sized per flow; `{"pace_ms": 0}` runs at full speed.
The stress flows aren't paced.

| Flow | What it shows | Arguments (defaults) |
|---|---|---|
| `demo.showcase` | a nightly-ETL shaped flow that's easy to watch (it only sleeps, about 45s by default): 4 parallel extracts meet at validation, then 12 parallel daily fact steps, remote enrichment and scoring that wait for callbacks (yielded steps and a yielded node), a failure recovered by a fallback (`continue_on_failure`), a run of `demo.showcase_region` per region from the steps of one node (`steps_to_flow`; the south region's run fails, and the node finishes anyway) and a failure that ends its branch; reconcile and publish follow, then a period close that runs as a flow node (`demo.showcase_close`: archive, verify, snapshot, close books). The CRM branch ends the run Failed; `{"failures": false}` runs clean. The GIF at the top of this README | `sleep_ms` 2500, `jitter` true, `failures` true, `fail_pct` 0 |
| `demo.nested` | flow nodes (`node_to_flow`) two levels deep: two regions (`demo.nested_region`, each with a `demo.nested_quality` flow node inside) and a partner feed (`demo.nested_partner`) run as flows of their own; click a flow node to open its run. A schema check fails and is recovered inside every quality run; the partner run fails, so its node fails and a fallback recovers it one level up. The top run succeeds, with failures inside it | `sleep_ms` 1500, `jitter` true, `failures` true, `fail_pct` 0 |
| `demo.fake_page` | a page build ten levels deep and up to six wide over a user database (`config`), a warehouse controller (`analysis`) and the 10 servers under it that precalculate the warehouse's KPIs. 8 of its nodes are KPI blocks (revenue, sales, marketing, product, retention, support, operations, finance), each a flow node running `demo.fake_page_kpi_block`: partition the customers on `analysis`, then 10 shards of about 10% of the customers each, one per server (`shard_01` on `analysis_node_01` .. `shard_10` on `analysis_node_10`), each computing in batches (dynamic steps), then a finalize on `analysis` that gates on all 10 shards and verifies the block. 40,000 steps a run by default; about 5 minutes | `sleep_ms` 2000, `steps` 500 (batches per shard), `step_sleep_ms` 300, `jitter` true, `fail_pct` 0 (nodes only) |
| `demo.pipeline` | the original small example: extract → 6 parallel transform steps → load → report | `fail_part` |
| `demo.etl_nightly` | generate source → extract → data-quality gate → dims → per-day fact load → marts / analyze → publish | `orders` 20000, `days` 14, `inject_bad_rows`, `step_sleep_ms` 0, `pace_ms` 2500 |
| `demo.matview_refresh` | dependent materialized views refreshed in order, independent ones in parallel, then a snapshot | `sleep_ms` 0, `pace_ms` 5000 |
| `demo.partition_maintenance` | create daily partitions ahead, ingest, drop past retention, analyze | `days_ahead` 7, `retain_days` 14, `history_days` 21, `rows` 5000, `pace_ms` 3000 |
| `demo.backfill_chunked` | backfill a new column in key-range chunks, verify, enforce NOT NULL | `rows` 200000, `chunk` 10000, `sleep_ms` 0, `pace_ms` 4000 |
| `demo.tenant_fanout` | one child flow per tenant (extract → transform → load), then a summary | `tenants` 12, `fail_tenant`, `sleep_ms` 300 |
| `demo.wait_for_upstream` | a sensor that defers (not blocks) until another system's export is ready | `export_delay_s` 8, `poll_s` 2, `max_attempts` 15, `never_export` |
| `demo.timeout_and_cleanup` | a job exceeds its timeout; a `continue_on_failure` cleanup still runs, publish is skipped | `job_s` 30 |
| `demo.best_effort_fanout` | partial success with `all_steps_must_complete: false`, then a report of what to retry | `partners` 40, `fail_pct` 15, `latency_ms` 150, `pace_ms` 6000 |
| `demo.paginated_fetch` | API pagination: page 1 of each account is a request on an asynchronous-finish target, and each response pushes the next page as a step of the same node until the last page; verify checks every page was fetched exactly once. With `late_page`, that page of account 1 responds after its 5 s `step_timeout`: the node fails and the late response's push is refused (logged in `async.server_log`) | `accounts` 100, `max_pages` 30, `max_delay_ms` 300, `late_page` 0 |

**Stress tests, async** (the four ways async runs tasks; see the pgasync
README's "Four ways to run a task"):

| Flow | What it measures | Arguments (defaults) |
|---|---|---|
| `demo.stress_async_select` | async's per-task overhead with no work: N literal `SELECT 0` tasks pushed with `async.push_tasks`, drained, verified | `tasks` 100000, `target` `DEMO_WIDE` |
| `demo.stress_async_insert` | the same with a single-row `INSERT` per task (into `demo_wh.async_insert_test`), every row verified | `rows` 100000, `target` |
| `demo.stress_async_raw` | N raw tasks (`SELECT 0` or `pg_sleep`), then a sensor waits for them | `tasks` 2000, `sleep_ms` 0, `target`, `priority` |
| `demo.stress_async_callbacks` | N steps on an asynchronous-finish target, finished by simulated callbacks 0..max_delay later | `steps` 300, `max_delay_ms` 3000, `fail_pct` 5 |
| `demo.stress_pool_contention` | a 32 slot and a 2 slot target side by side | `wide_steps` 400, `narrow_steps` 40, `wide_sleep_ms` 20, `narrow_sleep_ms` 200 |
| `demo.stress_queue` | queue mode: N tasks without a query claimed by consumer steps with `CALL async.get_tasks_wait()`, acknowledged (`mode` `ack`) or fetch and forget (`fetch`); verifies exactly once delivery and that the pool tracker returns to zero | `tasks` 100000, `consumers` 4, `batch` 500, `mode` ack |

**Stress tests, flow:**

| Flow | What it measures | Arguments (defaults) |
|---|---|---|
| `demo.stress_step_fanout` | one node pushing N dynamic steps | `steps` 500, `sleep_ms` 0, `fail_pct` 0 |
| `demo.stress_step_tree` | N dynamic steps spread over a 100 node tree, 10 levels deep | `steps` 100000, `sleep_ms` 0, `fail_pct` 0 |
| `demo.stress_step_tree_select` | flow's per-step overhead: the same tree, every step `demo.noop` (`PERFORM 0`) | `steps` 100000 |
| `demo.stress_subflows` | N child flows via `steps_to_flow`, each a 3 node chain | `children` 50, `sleep_ms` 0 |
| `demo.stress_dag_wide` | per-hop scheduling with many ready nodes: a 122 node layered DAG | `sleep_ms` 0, `fail_pct` 0 |
| `demo.stress_dag_deep` | per-hop scheduling latency: a 60 node chain | `sleep_ms` 0 |

**Maintenance:**

| Flow | What it does | Arguments (defaults) |
|---|---|---|
| `demo.cleanup` | removes the data the demos leave behind: truncates the `demo_wh` tables, drops `demo_wh.event` / `demo_wh.account`, empties the materialized views, sensor / callback state and the queue log, and deletes finished async-only stress batch tasks. Refuses while another demo flow runs. Flow configurations and run history stay | `results` false: also clear `demo.stress_results` |

Other useful pieces:

* **`demo.work`** is the generic "select 0 / pg_sleep" routine (`sleep_ms`,
  `jitter`, `fail_pct`); use it as `routine` in your own test flows.
  **`demo.noop`** does nothing (`PERFORM 0`).
* **`demo.dag_config(prefix, layers, width, extra_parent_pct)`** generates
  layered DAG configurations, for example
  `SELECT flow.configure_flow('big_dag', demo.dag_config('bd', 20, 10, 50))`.
* **`demo.tree_config(prefix, depth, nodes [, step_routine])`** generates a
  tree configuration (level l has about 2l-1 nodes, one parent each), as used
  by `demo.stress_step_tree` and `demo.stress_step_tree_select`.
* **`SELECT demo.launch('demo.stress_dag_wide', 10)`** starts 10 concurrent runs.
* **Stress results:** each stress flow ends with a report node that writes to
  `demo.stress_results` and to the server log: tasks, failures, wall time,
  tasks/s, queue latency (avg and p95) and run time. The async stress demos
  also record the push rate (`demo.push_rate()`), separately from the
  processing rate.

### Stress test results

100,000 tasks per run (two runs each), 2026-11-30, PostgreSQL 19 in Docker
Desktop on an Apple M3 laptop (8 CPUs, 8 GB), one flow at a time. Steady is
the median per-second finish rate; aggregate (tasks ÷ wall time) also counts
the first seconds of each burst, while plans catch up (see the pgasync
README's "Query plans after a burst"). Method and a comparison with other
queues are in the pgasync README's Performance section.

| Flow | Arguments | Steady tasks/s | Peak second | Aggregate tasks/s | Wall time |
|---|---|---|---|---|---|
| `demo.stress_async_select` | `tasks` 100000 | 9,200–9,800 | 10,100–11,000 | 7,400–8,800 | 11–14 s |
| `demo.stress_async_raw` | `tasks` 100000 | 8,800–9,800 | 10,600–10,800 | 6,500–6,600 | 15 s |
| `demo.stress_async_insert` | `rows` 100000 | 7,300–7,500 | 9,600–9,800 | 5,700 | 18 s |
| `demo.stress_queue` | `mode` ack | 8,000–8,300 | 9,100 | 6,800–7,000 | 14–15 s |
| `demo.stress_queue` | `mode` fetch | 4,300–7,100 | 8,900–9,100 | 5,100–5,900 | 17–20 s |
| `demo.stress_step_fanout` | `steps` 100000 | 6,800 | 7,800–7,900 | 4,700–5,000 | 20–21 s |
| `demo.stress_step_tree_select` | `steps` 100000 | 3,200–4,500 | 3,500–6,900 | 3,000–4,500 | 22–33 s |
| `demo.stress_step_tree` | `steps` 100000 | 3,300–3,400 | 3,700 | 3,200–3,300 | 30–31 s |
| `demo.stress_async_callbacks` | `steps` 100000, `fail_pct` 0 | 2,500–2,700 | 3,200–3,400 | 2,100–2,300 | 44–47 s |
| `demo.stress_subflows` | `children` 25000 (100,000 tasks) | 850–900 | 1,100–1,200 | 840–920 | 108–119 s |
| `demo.stress_dag_deep` | defaults (61 tasks) | | | | 0.2–0.3 s: about 4 ms per hop |
| `demo.stress_dag_wide` | defaults (122 tasks) | | | | 0.2–0.3 s |

The async demos push their 100,000 tasks at 80,000–103,000 tasks/s.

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

The console polls while a page is open: every second on a run, every 2
seconds on the lists and the dashboard. The interval adapts to the database's
work: a refresh may take up to a third of the time, so a refresh that costs
the database 900 ms puts the next one about 2.7 s away, and the interval
returns to its base as refreshes get cheaper. Refreshes never overlap. The
cost is PostgREST's transaction time, which it reports with
`server-timing-enabled` (set in `deploy/postgrest.conf`, the Docker stacks and
`pgflow-local.sh`); without it, the console uses the time to the response
headers, which includes the network. Hover over "auto refresh" to see the
interval and the last refresh's cost.

On a large task history the queries can still compete with the orchestrator:

* **Task counts come from pgasync.** The dashboard and throughput chart read
  `async.task_minute` through `async.minute_counts()` (pgasync 3.0; see
  [Task counts](../../async/README.md#task-counts) there): finished and failed
  tasks per minute, counted once by the orchestrator, plus a live tail.
  Housekeeping tasks (priority -99) aren't counted. With 4 million tasks of
  history the chart query takes about 1.6 ms and the dashboard about 3 ms
  (2.4 s and 0.18 s without the counts). Consoles before pgasync 3.0 kept
  their own copy in a `pgflow_stats` schema; deploying the API removes it and
  the async routines it registered.
* **The Tasks grid reads by index.** It needs `async.interval_pretty()` to be
  `IMMUTABLE` (current pgasync); otherwise "latest 100 tasks" sorts the whole
  history (about 4 s on 700k tasks).
* **Close idle console tabs when benchmarking.** Each open page adds requests
  every second or two. Hidden tabs don't refresh.
* **Docker:** `deploy/docker-compose.yml` gives the database a 1 GB `/dev/shm`
  (`PGFLOW_SHM_SIZE`). Docker's 64 MB default ran out under stress tests.

## Quick start without Docker (Linux, macOS, Windows with WSL)

`local/pgflow-local.sh` runs the console (PostgREST and the web console) on
your machine, against an existing database or a private sandbox cluster, and
optionally an orchestrator, all as background processes.

You need `psql`, `python3`, `curl` and the PostgREST binary:

* **macOS:** `brew install postgresql@17 postgrest`.
* **Linux, and Windows through WSL (Ubuntu):** `sudo apt install
  postgresql postgresql-contrib python3 curl`, then download
  `postgrest-<version>-linux-static-x86-64.tar.xz` from the
  [PostgREST releases](https://github.com/PostgREST/postgrest/releases) and
  put the binary on the PATH (or point `POSTGREST_BIN` at it). Run
  everything inside WSL; Windows browsers reach the console at
  `http://localhost:8080`.

The script works two ways, and they install very differently.

**On an existing server, the console is an add-on.** pgasync and pgflow have
their own install and deploy (for example `bin/deploy.sh` in ingestdb); the
script never installs or upgrades them there. It only adds the console:
PostgREST, the web console and, if it's missing, the console API
(`sql/pgflow_api.sql`). That takes three separate steps, each done by whoever
is responsible for it:

1. **Libraries** (their own deploy): pgasync 5.x and pgflow 2.x in the
   database. The console API checks the versions and refuses older ones.
2. **Roles, once per server** (whoever administers roles; needs
   `CREATEROLE`, on RDS the master user). The console's five roles
   (`pgflow_authenticator`, `pgflow_anon`, `pgflow_viewer`, `pgflow_operator`,
   `pgflow_admin`) and the authenticator's password are a security setup and
   are never created or changed by a deploy:

   ```sh
   PGHOST=db.internal PGUSER=<admin> PGPASSWORD=... PGFLOW_AUTH_PASSWORD=... local/pgflow-local.sh createroles
   # or: psql -v auth_password='...' -f sql/pgflow_roles.sql
   ```

   It creates only what's missing and sets the password only when one is
   given (at a terminal it asks; empty leaves it as it is).
3. **Console API** (a deploy, as the role that owns the schemas):

   ```sh
   PGHOST=db.internal PGUSER=me PGPASSWORD=... PGDATABASE=orchestrator \
     PGFLOW_SET_ROLE=flow_owner local/pgflow-local.sh upgrade
   ```

   `upgrade` loads `pgflow_api.sql` in one transaction. It checks that the
   roles exist and refuses (pointing at step 2) if not, and it touches no
   role or password. `PGFLOW_SET_ROLE` runs `SET ROLE` right after
   connecting, in every session the script opens except PostgREST's, so the
   login (an IAM or personal one) and the role that deploys are independent,
   and several logins can share one security context.

Then run the console:

```sh
PGHOST=db.internal PGUSER=me PGPASSWORD=... PGDATABASE=orchestrator \
  PGFLOW_AUTH_PASSWORD=... local/pgflow-local.sh console
```

`console` starts only PostgREST and the web console: nothing installed, no
orchestrator, nothing changed in the database. PostgREST logs in as
`pgflow_authenticator`, so `PGFLOW_AUTH_PASSWORD` is the password set in
step 2. `start` does the same, but also loads a missing console API (step 3)
and starts an orchestrator when none is running on the database. Starting a
second one would be harmless at first, since the runner calls
`async.main()` without forcing, but it retries every 5 seconds and would take
over when the database's own orchestrator stopped; `PGFLOW_ORCHESTRATOR=no`
rules it out. `stop` only stops an orchestrator this script started.

**A private cluster is a sandbox**, like the Docker stack: the script runs
`initdb` once in a directory you choose and starts and stops that server
itself (port 5434, local connections only, no passwords). It installs
everything there: libraries, roles, demo code and an orchestrator.

```sh
PGFLOW_PGDATA=$HOME/.pgflow/data local/pgflow-local.sh start
```

**First run.** With no database configured, `start` and `console` ask how to
reach PostgreSQL: an existing server first (host, port, user, password, a
role to `SET` after connecting, database; tested straight away), and a
private cluster if you decline or the server can't be reached. They offer to
save the answer to `local/local.env` (readable only by you, since it can hold
the password). Without a terminal (scripts, CI) they don't ask and use the
environment and `local/local.env`.

Open `http://localhost:8080` and sign in with a token:

```sh
local/pgflow-local.sh token pgflow_admin
```

| Command | Does |
|---|---|
| `console` | PostgREST and the web console only: nothing installed, no orchestrator |
| `start` | existing server: also load a missing console API and run an orchestrator if none is running. Private cluster: create it and install everything |
| `stop` | stop what it started (the orchestrator's session too, and the private cluster) |
| `restart`, `status` | |
| `upgrade` | existing server: load or update the console API only. Private cluster: everything. Pauses the orchestrator meanwhile |
| `createroles` | create the console's roles and set the authenticator's password: a separate security step, as a login with `CREATEROLE` (once per server) |
| `token [role] [hours]` | print a console token signed with `PGRST_JWT_SECRET` |
| `logs [orchestrator\|postgrest\|web\|postgres]` | follow a log |
| `psql` | psql into the database |

Settings live in `local/local.env` (see `local/local.env.example`): the
database connection (the standard `PGHOST`, `PGPORT`, `PGUSER`,
`PGPASSWORD`; the database is `PGFLOW_DB`, else `PGDATABASE` unless it names
a system database like `postgres`, else `flowdb`, and `start` says which), `PGFLOW_ANON_ACCESS`, `PGRST_JWT_SECRET`, ports, and
`PGFLOW_ASYNC_DIR` if pgasync isn't next to pgflow. Logs and pid files go in
`local/run/`.

Things to know:

* **The console listens on 127.0.0.1.** Set `PGFLOW_WEB_HOST=0.0.0.0` to reach
  it from other machines; some WSL network setups need it for Windows
  browsers too.
* **The web server is `local/serve.py`**, a small Python server (standard
  library only) that serves `web/` and forwards `/api/` to PostgREST, as
  nginx does in Docker. It can serve HTTPS ([HTTPS](#https), below). It's meant for one person's use; for anything more,
  put nginx or another web server in front with `deploy/nginx.conf` as the
  model.
* **Stopping ends the orchestrator's session**, the same as stopping its
  container: tasks still running are treated as failed when it starts again.
  Use **Pause** in the console to let work drain first.

## Install against an existing database

### 1. Database

Install the libraries as usual (as the owner role). Then the console, in two
separate steps: the roles, once per server, by whoever administers roles
(needs `CREATEROLE`), and the API schema, by the owner role:

```sh
psql -d flowdb -f async/async_upgrade.sql -f async/async.sql -f async/async_server.sql -f async/async_ui.sql
psql -d flowdb -f flow/flow_upgrade.sql -f flow/flow.sql -f flow/flow_server.sql -f flow/flow_ui.sql

psql -d flowdb -v ON_ERROR_STOP=1 -v auth_password='…' -f sql/pgflow_roles.sql   # role administrator
psql -d flowdb -v ON_ERROR_STOP=1 -1 -f sql/pgflow_api.sql                        # owner role
```

`pgflow_api.sql` only checks that the roles exist; it never creates or
changes one.

Loading it again replaces the views and functions in place
(`CREATE OR REPLACE`); views are only dropped when a release changes their
columns. Two things follow:

* **Deploy as the same role every time** (the one that owns the schemas, for
  example with `PGFLOW_SET_ROLE`). Only a view's owner can replace it, so a
  load that ran as another role leaves views the next load can't replace
  ("must be owner of view …"). To repair that, the role that owns them hands
  them over: `ALTER VIEW pgflow_api.<view> OWNER TO <owner role>`.
* **A long console query holds its view.** Replacing the view waits for it,
  and everything after queues behind that wait. `pgflow-local.sh upgrade`
  gives up after 10 seconds (`lock_timeout`) and rolls back; run it again
  once the query has finished.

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

Without Docker, run PostgREST with `deploy/postgrest.conf` (keep
`server-timing-enabled`: the console paces its refresh by it), and serve `web/`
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

#### Access without a token

By default every user needs a token. A deployment can instead let requests
without a token view, or view and operate. The setting is PostgREST's
anonymous role; admin always needs a token.

| `PGFLOW_ANON_ACCESS` | PostgREST anonymous role | Without a token |
|---|---|---|
| `anon` (default) | `pgflow_anon` | nothing: the console asks for a token |
| `viewer` | `pgflow_viewer` | read everything (passwords masked) |
| `operator` | `pgflow_operator` | viewer + run / cancel / restart / reprioritize, pause / resume |

To let anyone who reaches the console operate it without a token (Docker):

```sh
cd ui/deploy
echo 'PGFLOW_ANON_ACCESS=operator' >> .env     # or viewer, or anon to turn it off
docker compose up -d postgrest                 # recreates PostgREST with the new role
```

Reload the console: the sidebar shows **anonymous (operate)** and the
Connection page says what's allowed without a token. Pasting a token still
works and gives that token's role, including admin.

Outside Docker, set PostgREST's `db-anon-role` (or `PGRST_DB_ANON_ROLE`) to
`pgflow_viewer` or `pgflow_operator` and restart PostgREST. Nothing changes in
the database.

* **Admin always needs a token.** Every permission check goes through
  `pgflow_api.has_level()`, which refuses admin to a web request without an
  `Authorization` header, whatever the anonymous role is. Even
  `PGFLOW_ANON_ACCESS=admin` gives only view and operate without a token.
* **Anonymous `operator` means anyone who can reach the console can change
  running work.** Keep it to demos and trusted networks; the stack publishes
  port 8080 on every interface, so for a demo on a laptop consider
  `PGFLOW_WEB_PORT=127.0.0.1:8080`. Actions taken without a token aren't tied
  to a person.
* **For real users, prefer a proxy** that injects a token per user (above).

## HTTPS

The console serves plain HTTP by default. Given a certificate and key, it
serves HTTPS on the same port instead (`PGFLOW_WEB_PORT`), and redirects
plain HTTP requests to that port to `https://` on the same host and port.
Tokens travel in every request's `Authorization` header, so use HTTPS
whenever the console is reachable from other machines.

The certificate file is the chain in PEM: the server's certificate first,
then any intermediates (certbot's `fullchain.pem`). The key is PEM and
unencrypted (certbot's `privkey.pem`). TLS 1.2 and later.

**Without Docker** (`local/pgflow-local.sh`): set both in `local/local.env`,
as absolute paths (relative ones resolve from wherever the script is run),
then `start`:

```sh
PGFLOW_WEB_CERT=/home/flow/certs/fullchain.pem
PGFLOW_WEB_KEY=/home/flow/certs/privkey.pem
```

`start` prints the `https://` URL, and `status` checks the console over
HTTPS. After a renewal, `kill -HUP $(cat local/run/web.pid)` loads the new
files without dropping connections (a certbot `--deploy-hook` can do it). If
they don't load (a key that doesn't match the certificate, a half-written
file), the console keeps serving the old certificate and logs why in
`run/web.log`. `local/serve.py` takes the same files directly as `--cert` and
`--key`.

Running the console on a server this way:

1. **Make the key readable by the console's user.** `serve.py` runs as
   whoever runs `pgflow-local.sh`, and certbot keeps its files under
   root-only directories (`/etc/letsencrypt/live` and `archive`). Copy them
   out on every renewal with a deploy hook, which also reloads the console:

   ```sh
   #!/bin/sh
   # /etc/letsencrypt/renewal-hooks/deploy/pgflow-console (chmod +x); certbot
   # runs it as root after each renewal, with RENEWED_LINEAGE set
   install -m 644 -o flow "$RENEWED_LINEAGE/fullchain.pem" /home/flow/certs/fullchain.pem
   install -m 600 -o flow "$RENEWED_LINEAGE/privkey.pem" /home/flow/certs/privkey.pem
   kill -HUP "$(cat /home/flow/pgflow/ui/local/run/web.pid)"
   ```

   Run it once by hand (`RENEWED_LINEAGE=/etc/letsencrypt/live/flow.example.com`)
   for the first copy; the `kill` fails harmlessly while the console isn't
   running yet.
2. **Listen on the network:** `PGFLOW_WEB_HOST=0.0.0.0`. The console
   listens on 127.0.0.1 by default.
3. **Pick a port.** Ports below 1024 (443) need root, which the console
   shouldn't run as. Keep 8080, or use `PGFLOW_WEB_PORT=8443`, and forward
   443 to it in the firewall or load balancer if the URL should have no port.
4. **Set a real `PGRST_JWT_SECRET`** (`openssl rand -base64 48`). The default
   is public, and anyone who knows it can mint an admin token.
5. **Choose `PGFLOW_ANON_ACCESS` deliberately**
   ([Access without a token](#access-without-a-token)). `operator` lets
   anyone who reaches the console change running work; `anon` makes every
   user sign in with a token.
6. **Keep it running:** `pgflow-local.sh start` launches background
   processes. The orchestrator's runner retries `async.main()` on its own,
   but PostgREST and the web server aren't restarted if they exit, and
   nothing starts again after a reboot. Run `start` from a systemd unit or
   an `@reboot` cron entry, and watch `status`.

**Docker:** layer `deploy/docker-compose.tls.yml` on either compose file. It
mounts `deploy/nginx-tls.conf` in place of `nginx.conf`, and the two files
into the `web` container:

```sh
cd ui/deploy
PGFLOW_WEB_CERT=/path/fullchain.pem PGFLOW_WEB_KEY=/path/privkey.pem \
  docker compose -f docker-compose.yml -f docker-compose.tls.yml up -d
```

To make it stick, put both variables in `deploy/.env` along with
`COMPOSE_FILE=docker-compose.yml:docker-compose.tls.yml`, so plain
`docker compose` commands include it. Files are mounted as they are when the
container is created, so after a renewal run
`docker compose up -d --force-recreate web`.

For a development certificate your browser trusts, `mkcert localhost
127.0.0.1` makes one (after `mkcert -install`). A self-signed certificate
works too, with a browser warning.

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
`control`, `dashboard`, `task_throughput`, `targets`, `concurrency_pools`, `pool_summary`,
`workers`, `tasks`, `server_log`, `flow_runs`, `flow_run_nodes`,
`flow_run_dependencies`, `flow_run_tasks`, `flow_configs`, `flow_config_nodes`,
`flow_config_dependencies`, `node_steps`.

RPC (`/rpc/<name>`):

| Function | Role |
|---|---|
| `flow_config(_flow)`, `flow_graphviz(_flow_id)`, `node_runs(_node, _limit)`, `pool_tasks(_pool, _limit)`, `tail_log(_after_id, _grep, _limit)` | viewer |
| `run_flow(_flow, _arguments, _only_these_nodes, _priority)`, `run_flows(_flows)` (each with its default arguments; all or none), `rerun_flow(_flow_id)`, `cancel_flow(_flow_id)`, `restart_flow(_flow_id, _node)`, `set_flow_priority(_flow_id, _priority)`, `set_step_priority(_flow_id, _task_id, _priority)`, `cancel_tasks(_task_ids, _message)`, `finish_tasks(_task_ids, _failed, _message)`, `restart_task(_task_id)`, `invoke_task_query(_task_id)`, `pause_orchestrator()`, `resume_orchestrator()` | operator |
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
deploy/docker-compose.yml  self-contained stack (db, installer, orchestrator, postgrest, web)
deploy/docker-compose.external.yml  postgrest + web against an existing database
deploy/install.sh          installer service script (installs/upgrades the libraries)
deploy/docker-compose.tls.yml  HTTPS for the web service (with nginx-tls.conf)
deploy/                    nginx.conf, nginx-tls.conf, postgrest.conf, .env.example
scripts/make_token.py      JWT helper (stdlib only)
local/pgflow-local.sh      run the stack without docker (start, stop, status, upgrade, token, ...)
local/serve.py             static files + /api proxy for local/pgflow-local.sh (stdlib only)
local/local.env.example    settings for local/pgflow-local.sh
```
