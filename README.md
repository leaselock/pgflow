# pgflow: orchestrate postgres commands through a dependency framework

[![test](https://github.com/merlinm/pgflow/actions/workflows/test.yml/badge.svg)](https://github.com/merlinm/pgflow/actions/workflows/test.yml)

pgflow runs stored procedures as the nodes of a dependency graph (a DAG). A
flow is configured once with JSON and can then be run any number of times with
different arguments. Each node starts when its parents finish. When a node
fails, its descendants are cancelled unless the dependency says to continue.
Work fans out into parallel steps, and those steps can launch whole child flows.

pgflow is built on [pgasync](https://github.com/merlinm/pgasync), which runs
the procedures in the background over dblink, on the orchestrator's own
database or on any database it can reach. Like async, it is 100% SQL.

![A flow run in the pgflow console: two extracts meet at validation, eight daily fact steps run in parallel, marts and statistics rejoin at publish](docs/screenshots/flow-run.gif)

*`demo.showcase` running in the [web console](ui/README.md): nodes turn blue as they start and green as they finish.*

## Contents

* [Features](#features)
* [Why pgflow?](#why-pgflow)
* [Concepts](#concepts)
* [Requirements](#requirements)
* [Installation](#installation)
* [Quick start](#quick-start)
* [Configuring flows](#configuring-flows)
* [Writing callbacks](#writing-callbacks)
* [API](#api)
* [Patterns](#patterns)
* [Monitoring](#monitoring)
* [Web console](#web-console)
* [Demo flows](#demo-flows)
* [Testing](#testing)
* [Current state and open research](#current-state-and-open-research)
* [Known limitations](#known-limitations)
* [FAQ](#faq)

## Features

* **Run batched commands in the background** through the pgasync library.
* **Organize tasks into a dependency framework**, so work starts and is
  cancelled automatically.
* **Fan out work.** Static steps live in the configuration and dynamic steps
  are pushed at run time. Each step can also start a child flow.
* **Tolerate failure**, with `continue_on_failure` per dependency and
  `all_steps_must_complete` per node.
* **Run on any target async knows.** Callbacks can complete synchronously, or
  asynchronously through an external callback such as a Lambda function.
* **Check arguments** against an optional JSON schema per flow, on the
  server, for every run; the console turns the schema into a form (see
  [Argument schemas](#argument-schemas)).
* **Control runs:** priorities, timeouts, deferral (sensors), cancel and
  restart from any node.
* **Draw flow diagrams** in graphviz, coloured by live status.
* **Few dependencies:** nothing beyond pgasync and dblink.
* **Simple configuration and usage**, plus an optional web console.

## Why pgflow?

pgflow is a workflow engine that lives in the database it orchestrates. The
reasons are pgasync's (see
[Why do this in the database?](https://github.com/merlinm/pgasync#why-do-this-in-the-database)):
no infrastructure beyond PostgreSQL, the record of intent next to the data,
state that is queryable, and the database calling services rather than
being called by them. On top of that, pgflow brings:

* **Flows are data.** A flow's definition is JSON in a table and each run is
  a row, so runs can be started, inspected, reprioritized and cancelled with
  SQL, from a trigger, a `pg_cron` job or another flow. Cancelling a run of
  hundreds of nodes, child flows included, is one call.
* **Dependencies that understand databases.** Each node runs on a target with
  its own concurrency limit, so a graph that fans out to ten shard servers
  never asks more of each server than it's configured to take.
* **Large graphs stay manageable.** A flow node turns part of the graph into a
  flow of its own, configured, run and watched on its own, and
  `steps_to_flow` fans a list of work out into child flows that are admitted
  before they reach any target.

**Who it's for.** The same fleets as pgasync: dependency-ordered SQL work over
dozens or hundreds of PostgreSQL databases (warehouse loads, KPI batches,
partition maintenance, per-tenant processing) by people who would rather keep
it in SQL than run a separate scheduler. `demo.fake_page` in the
[demo flows](#demo-flows) is a representative shape: a warehouse controller
partitioning work out to ten shard servers per KPI block, with a gate on each
block.

## Concepts

### Flow

A flow is a named DAG of nodes, defined with `flow.configure_flow()`. Running it
with `flow.create_flow()` creates a *flow instance* with its own `flow_id` and
JSON arguments. The same flow can run many times, concurrently if the work
allows.

A run **succeeds** when its imaginary *end* node could run. *End* depends on
every leaf node (a node nothing else in the run depends on), without
`continue_on_failure`. So a run succeeds when every leaf finished. A failure
that a `continue_on_failure` child recovered from isn't a leaf, so it doesn't
count. A cancelled run doesn't succeed. When a run is processed, the result is
stored in `flow.flow.succeeded`, and the web console shows the run as Finished,
Failed or Cancelled from it.

### Node

A node is a dependency organized step in a flow. By default, the node's name
is the stored procedure it invokes (the *callback*), and that procedure runs on
the node's async **target**. A node can name a different routine with
`routine`, or separate routines for the node and its steps with `node_routine`
and `step_routine`, so many nodes can share one procedure.

Node and routine names must be valid identifiers that aren't reserved words
(`extract` won't work, `extract_day` will).

Node names are **global**: a node configured in two flows is the same node,
with the same target and routine, but its dependencies are per flow.

### Step

A node can also contain a set of steps, which run after the node routine has
run (if there is one). Steps run in no particular order and concurrently, up
to the limits of the target and pool. Each step carries a JSON object of
arguments that distinguishes it from the others. A node finishes once its own
routine and all of its steps have finished.

* **Static steps** are listed in the configuration (`"steps": [{...}, ...]`).
* **Dynamic steps** are pushed by the node's routine at run time with
  `flow.push_steps()`, for example one step per partition, tenant or day.

### Dependency

A dependency is a `parent → child` edge. A child starts when all of its parents
have finished successfully. When a parent fails, the child and its descendants
are cancelled (*DOA*), unless the edge has `"continue_on_failure": true`, in
which case the child runs anyway.

### Callback routine

pgflow (unlike the async library) does not execute arbitrary queries. It only
runs stored procedures that take one argument of type `flow.callback_arguments_t`:

```sql
CREATE TYPE flow.callback_arguments_t AS
(
  flow_id BIGINT,         /* as created by create_flow() */
  flow TEXT,              /* as created by configure_flow() */
  flow_arguments JSONB,   /* as passed to create_flow() */
  node TEXT,              /* this node of the processing chain */
  step_arguments JSONB,   /* arguments of this step; '{}' for the node itself */
  task_id BIGINT          /* async task id */
);
```

The arguments identify the processing context, so the procedure has the
information it needs to do its work. A callback succeeds by returning and fails
by raising an exception. On a target with `asynchronous_finish`, it completes
when something calls `flow.finish()`.

In pgasync's terms, flow tasks always have a routine: a node or step on a
normal target is style 1 ("run") and on an asynchronous-finish target style 2
("start, then wait for a callback"). The other two styles, tasks without a
routine fetched by an external consumer, are pgasync only. See
[Four ways to run a task](../async/README.md#four-ways-to-run-a-task) for
the trade-offs.

### Sub-flows

A node with `"steps_to_flow": "child_flow"` turns each of its steps into a run
of `child_flow`, with the step arguments as that flow's arguments. The step
completes when the child flow completes. A node can push the steps dynamically
(one child flow per tenant, say). The node's target must have
`asynchronous_finish` set and the node must be `"synchronous": true`, so that
the steps wait for their child flows while the node routine itself completes
normally.

### Flow nodes

A node with `"node_to_flow": "child_flow"` runs `child_flow` as a child of the
node, with the node's own flow arguments, and finishes when that run is
processed. If the child run [did not succeed](#flow), the node fails, and the
parent flow's dependencies take it from there, `continue_on_failure` included.
The node stands in for the child run's *end*. This keeps large graphs
manageable: a part of the graph becomes a flow of its own, configured,
watched and run on its own, and its internal failures stay inside it unless
they reach its end.

```json
{"node": "finance.close_period", "target": "CORE_ASYNC", "node_to_flow": "finance.period_close",
 "dependencies": [{"parent": "finance.publish"}]}
```

* **The node does nothing but run its flow.** It has no routine, steps,
  `steps_to_flow`, `empty` or `synchronous`. The library calls
  `flow.run_node_flow` for it.
* **The target must have `asynchronous_finish`.** The node's task creates the
  child run and waits for it, yielded and holding no worker. `track_yielded`
  defaults to counting steps only, so the waiting node doesn't use a slot of
  its target's concurrency.
* **The child flow's argument schema must accept the parent's arguments.**
  They are passed through unchanged. If the child's schema rejects them, the
  node fails as it starts, with `Invalid arguments for flow child_flow`.
* **Flows can't run themselves.** `configure_flow` rejects a configuration in
  which a flow reaches itself through `node_to_flow` or `steps_to_flow`,
  directly or through other flows. A child flow that isn't configured yet is
  allowed: flows can be configured in any order.
* **Timeouts and cancels reach the child.** A node that times out or is
  cancelled cancels its child run (so does a step that started a child run).
  Cancelling a child run fails its node. Cancelling the parent run cancels its
  child runs, and theirs. `flow.set_priority` also reaches every level.

Compared with `steps_to_flow`: the steps variant runs many child flows from
one node, one per step (a large list of simple work), and a step always
finishes when its child run does, whether or not the run succeeded.
`node_to_flow` runs one child flow and passes its outcome on.

### Empty nodes

A node with `"empty": true` runs no routine of its own. Use it as a join point,
or for a node whose work is all in its static steps.

## Requirements

* **PostgreSQL 16 or later.** The scripts use its syntax (subqueries in
  `FROM` without an alias, `any_value()`), and the server scripts refuse
  older servers.
* **pgasync**, installed first: `async.sql` everywhere, `async_server.sql` on the
  orchestration server.
* **dblink**, which comes with pgasync.

pgflow is tested on PostgreSQL 16, 17, 18 and 19, in CI on every push
(see [Testing](#testing)).

## Installation

| File | Install on | Purpose |
|---|---|---|
| `flow_upgrade.sql` | wherever `flow.sql` goes, just before it | schema changes for existing installs ([Upgrading](#upgrading)); does nothing on a fresh install |
| `flow.sql` | every database where flows are created or callbacks run (server and clients) | callback type, client API (`create_flow`, `push_steps`, `finish`, …) |
| `flow_server.sql` | the orchestration server | tables, configuration, the engine (hooks into `async.main()`) |
| `flow_ui.sql` | the orchestration server (optional, recommended) | status views, `graphviz()`, `flows()`, `task_list()` |

Install pgasync first, then the flow files in the order above. The scripts are
idempotent, so re-running them upgrades functions and views in place (see
[Upgrading](#upgrading) for schema changes). Pick the
mode that fits your environment.

### 1. Docker: everything, with the web console and demo flows

`ui/deploy` starts PostgreSQL 19 with async and flow installed, an orchestrator,
PostgREST, the web console and (optionally) the demo code. The demo flows
themselves are installed from the console: **Flows → Install demo flows**,
then run `demo.showcase` to watch one fill in:

```sh
# pgflow and pgasync cloned side by side (else set PGFLOW_ASYNC_DIR in .env)
cd ui/deploy
cp .env.example .env       # change PGRST_JWT_SECRET for anything non-local
docker compose up -d
open http://localhost:8080
psql -h localhost -p 5433 -U postgres flowdb      # password: postgres
```

Variants, such as running the console against an existing database
(`docker-compose.external.yml`) or choosing a PostgreSQL version with
`PGFLOW_PG_VERSION`, are covered in the [console README](ui/README.md).

### 2. Into an existing database (scripts)

Server, callbacks and targets all live in one database.

```sh
psql -d mydb -v ON_ERROR_STOP=1 \
  -f ../async/async_upgrade.sql -f ../async/async.sql -f ../async/async_server.sql -f ../async/async_ui.sql \
  -f flow_upgrade.sql -f flow.sql -f flow_server.sql -f flow_ui.sql
```

Configure async with at least a target the callbacks can run on, start the
orchestrator (see
[pgasync: running the orchestrator](https://github.com/merlinm/pgasync#running-the-orchestrator)),
and you're ready for the [quick start](#quick-start).

```sql
SELECT async.configure('{
  "control": {"self_connection_string": "host=localhost dbname=mydb user=flow_owner password=..."},
  "targets": [{"target": "SELF",
               "connection_string": "host=localhost dbname=mydb user=flow_owner password=...",
               "max_concurrency": 16}]
}');
```

```sh
# keep the orchestrator running: pg_cron, or an external loop
psql -d mydb -c "SELECT cron.schedule('async', '* * * * *', 'CALL async.main()')"
```

### 3. Dedicated orchestration server, with client and target databases

The orchestrator and flow state live in their own database, and callbacks run
in the application databases.

```sh
# orchestration server
psql -d orchestrator -f async_upgrade.sql -f async.sql -f async_server.sql -f async_ui.sql \
                     -f flow_upgrade.sql -f flow.sql -f flow_server.sql -f flow_ui.sql

# each database where callbacks run or flows are started
psql -d appdb -f async_upgrade.sql -f async.sql -f flow_upgrade.sql -f flow.sql
psql -d appdb -c "SELECT async.server('host=orch.internal dbname=orchestrator user=... password=...')"
```

* **Configure each application database as an async target** on the server,
  and point the nodes at it.
* **Client calls forward to the server.** In a client database,
  `flow.create_flow()`, `flow.push_steps()`, `flow.finish()` and
  `flow.defer()` forward to the server over dblink. Flow arguments are cached
  locally in `flow.arguments`.
* **`flow.push_steps()` and `flow.finish()` commit the caller's transaction**
  before forwarding (`_flush_transaction_when_client`), so the server never
  sees steps for work that isn't committed yet. Pass `false` if your callback
  has its own exception handling.

### 4. Bundled scripts

`dist/build.sh` concatenates the sources (run the async one too):

```sh
(cd ../async/dist && ./build.sh) && (cd dist && ./build.sh)
psql -d mydb -f ../async/dist/scripts/async_server_full.sql -f dist/scripts/flow_server_full.sql
psql -d appdb -f ../async/dist/scripts/async_client_full.sql -f dist/scripts/flow_client_full.sql
```

### 5. As extensions (self-managed servers)

Both libraries are on PGXN ([async](https://pgxn.org/dist/async/),
[flow](https://pgxn.org/dist/flow/)).

```sh
pgxn install async && pgxn install flow          # from PGXN, or from checkouts:
make -C ../async install && make install         # PG_CONFIG=... if needed
```

```sql
CREATE EXTENSION flow CASCADE;          -- server database (creates async and dblink)
CREATE EXTENSION flow_client CASCADE;   -- client databases (creates async_client)
```

The same caveats apply as for async, including how the server reaches itself
(`SET async.self_connection_string` before `CREATE EXTENSION` when the
default won't do; see pgasync's
[How the server reaches itself](https://github.com/merlinm/pgasync#how-the-server-reaches-itself)):

* **`CREATE EXTENSION` needs a superuser**, and the objects live in the
  `flow` and `async` schemas, which can't be moved.
* **`pg_dump` doesn't dump extension table data**, so flow configuration and
  history would be missing from logical backups unless the tables are
  registered with `pg_extension_config_dump()`.
* **Upgrades use `ALTER EXTENSION flow UPDATE`.** See [Upgrading](#upgrading).

For most installs the plain scripts (modes 2–4) are simpler.

### 6. Managed cloud (RDS, Cloud SQL, Azure, …)

Use mode 2 or 3 with the plain scripts. dblink is available on all the major
platforms. Connection strings need passwords, because the orchestrator isn't a
superuser there. Use pg_cron, where it's offered, to keep `async.main()` running.

### Upgrading

flow follows the scheme described in
[pgasync: Upgrading](../async/README.md#upgrading). In short:

* **Versions are `major.minor`**, shared by the client and server parts. The
  installed version is in `flow.control`. A minor version only changes
  functions and views; re-running the scripts installs it. A major version
  changes the schema (tables, composite types, dropped functions or changed
  signatures) and comes with an upgrade file.
* **`flow_upgrade.sql` loads before `flow.sql`.** `dist/build.sh` builds it
  from `upgrade/<major>.0.sql`, one file per major version, and it's
  committed. Each part skips itself on a fresh install (the scripts create the
  latest schema directly) and on an install that already has it, so it's safe
  to load on every deploy:

  ```sh
  psql -d mydb -v ON_ERROR_STOP=1 \
    -f ../async/async_upgrade.sql -f ../async/async.sql -f ../async/async_server.sql -f ../async/async_ui.sql \
    -f flow_upgrade.sql -f flow.sql -f flow_server.sql -f flow_ui.sql
  ```

  A deploy is still a list of SQL files loaded in order; add
  `flow_upgrade.sql` to the list ahead of `flow.sql` on servers and clients.
  If it's left out, `flow.sql` stops before changing anything:
  `flow 1.0 is installed: load flow_upgrade.sql before flow.sql to upgrade it
  to 2.x`.
* **Extensions update with `ALTER EXTENSION flow UPDATE`.** `dist/build.sh`
  writes the install script for the current version and an update script from
  each version listed in its `RELEASED` variable. Each update script is the
  full script, since loading it again is always safe. (Extension scripts
  silence notices, so the "upgrading" notice only shows for plain scripts.)
* **flow checks the pgasync version when the orchestrator starts.**
  `flow.async_startup()` refuses to start when pgasync's major version isn't
  one this flow release supports (currently 1 to 5). flow and pgasync are versioned
  separately.

| Version | Changes |
|---|---|
| 3.1 | works with pgasync 5.x, which the console API now needs (finish requests are no longer tasks, so it stops filtering them out); `demo.stress_async_finish` |
| 3.2 | `flow.active_runs()`: the active runs (and, deep, their unfinished steps) whose arguments match given criteria, for admission checks before `create_flow()`; `push_steps()` only adds steps to a node that is still running (a late callback, after a timeout or the node's failure, is refused and logged) |
| 2.2 | works with pgasync 4.x |
| 2.1 | works with pgasync 3.x |
| 2.0 | `flow.control` records the installed version; `flow.flow_configuration.argument_schema` ([argument schemas](#argument-schemas)) |
| 1.0 | first release (no version recorded) |

### Patches

`../patches` contains fixes for bugs found while building the console (restart
from the root, empty nodes with steps, configure time on dense graphs, defer
races, …). See [PATCHES.md](../patches/PATCHES.md). Behaviour that depends on
them is marked **†** below. To apply:

```sh
cd lib/async && git apply ../patches/async-fixes.patch
cd ../flow   && git apply ../patches/flow-fixes.patch
# re-run the scripts (or dist/build.sh) on your databases; ../patches/verify/verify.sh checks the result
```

## Quick start

```sql
-- three callbacks
CREATE PROCEDURE extract_day(a flow.callback_arguments_t) AS $$
BEGIN
  RAISE NOTICE 'extracting %', a.flow_arguments->>'day';
END $$ LANGUAGE plpgsql;

CREATE PROCEDURE load_partition(a flow.callback_arguments_t) AS $$
BEGIN
  PERFORM pg_sleep(1);   -- a.step_arguments->>'part' says which one
END $$ LANGUAGE plpgsql;

CREATE PROCEDURE publish_report(a flow.callback_arguments_t) AS $$
BEGIN NULL; END $$ LANGUAGE plpgsql;

-- extract_day -> load_parts (4 parallel steps) -> publish_report
SELECT flow.configure_flow('daily_load', '{
  "nodes": [
    {"node": "extract_day", "target": "SELF"},
    {"node": "load_parts", "target": "SELF", "routine": "load_partition", "empty": true,
     "steps": [{"part": 1}, {"part": 2}, {"part": 3}, {"part": 4}],
     "dependencies": [{"parent": "extract_day"}]},
    {"node": "publish_report", "target": "SELF",
     "dependencies": [{"parent": "load_parts"}]}
  ]
}');

-- run it
SELECT flow.create_flow('daily_load', '{"day": "2026-11-30"}');

-- watch it
SELECT flow_id, flow, complete, count_finished_nodes, count_nodes, first_error
FROM flow.v_flow_status ORDER BY flow_id DESC LIMIT 5;

SELECT node, status, steps_finished, steps FROM flow.v_flow_node_status WHERE flow_id = 1;
--      node      |  status  | steps_finished | steps
-- extract_day    | Finished |              0 |     0
-- load_parts     | Finished |              4 |     4
-- publish_report | Finished |              0 |     0
```

## Configuring flows

```sql
flow.configure_flow(_flow_name TEXT, _configuration JSONB, _append BOOL DEFAULT false)
```

```json
{
  "concurrency_group_routine": "my_schema.pick_pool",
  "nodes": [
    {
      "node": "load_fact",
      "target": "WAREHOUSE",
      "node_routine": "etl.plan_fact",
      "step_routine": "etl.load_fact_day",
      "dependencies": [{"parent": "load_dim"}, {"parent": "audit", "continue_on_failure": true}],
      "steps": [{"day": "2026-11-29"}, {"day": "2026-11-30"}],
      "priority": 0,
      "node_timeout": "10 minutes",
      "step_timeout": "2 minutes"
    }
  ]
}
```

### Node keys

| Key | Default | Meaning |
|---|---|---|
| `node` | required | name; lower case, `[a-z][a-z_0-9]*`, optionally schema qualified. Also the default routine name |
| `target` | — | async target the callbacks run on |
| `routine` | node name | callback for both the node and its steps |
| `node_routine` / `step_routine` | `routine` | separate callbacks for the node task and for step tasks |
| `dependencies` | `[]` | `[{"parent": "...", "continue_on_failure": false}]` |
| `steps` | `[]` | static steps: an array of JSON objects (each must differ and must not be `{}`) |
| `empty` | false | don't run a node routine; the node is just its steps, or a join point |
| `all_steps_must_complete` | true | when a step fails, fail the node and cancel the remaining steps; if false, the node succeeds regardless |
| `steps_to_flow` | — | each step runs this flow as a child flow ([sub-flows](#sub-flows)) |
| `node_to_flow` | — | the node runs this flow, with its own arguments, and fails if that run does not succeed ([flow nodes](#flow-nodes)) |
| `synchronous` | false | treat the node task as synchronous even on an `asynchronous_finish` target (steps still use the target's mode) |
| `priority` | 0 | task priority, lower first (−99…99 when set at run time) |
| `node_timeout` / `step_timeout` | target / async default | maximum run time |
| `track_yielded` | `steps` | which yielded (waiting) tasks keep their concurrency slot: `node`, `steps`, `all`, `none`, or `target` (use the target's setting) |

`concurrency_group_routine` (flow level) names a function
`(flow_id BIGINT, node TEXT) RETURNS TEXT` that picks the async concurrency
pool for a node's tasks (node and steps) when they're pushed. Returning NULL
leaves the tasks in the target's own pool. Because the pool is chosen per
run and per node, it can throttle work by something only known at run time,
across every run of every flow that uses the routine. For example, to allow
only a few concurrent calls per external API account, whichever flow or run
makes them:

```sql
CREATE FUNCTION api_account_pool(_flow_id BIGINT, _node TEXT) RETURNS TEXT AS
$$
  SELECT format('%s.%s', arguments->>'property_id', arguments->>'company_id')
  FROM flow.flow
  WHERE
    flow_id = _flow_id
    AND _node LIKE '%.fetch_%';     -- only the API-calling nodes
$$ LANGUAGE SQL;

SELECT flow.configure_flow('ingest_property', '{
  "concurrency_group_routine": "api_account_pool",
  "nodes": [ ... ]
}');
```

A pool that isn't defined in async's `concurrency_pools` configuration gets
`async.control.default_concurrency_pool_workers` slots (4 by default); define
it there to size it explicitly.

### Argument schemas

`argument_schema` (flow level, optional) is a JSON schema for the flow's
arguments. `flow.create_flow()` checks the arguments against it on the
server, so every run is checked, whether it's started from SQL, from a client
database, as a child flow or from the console. Invalid arguments raise
`invalid_parameter_value` (SQLSTATE 22023) listing every problem, and the run
isn't created. NULL arguments are checked as `{}`. Flows without a schema
aren't checked.

```sql
SELECT flow.configure_flow('load_day', '{
  "argument_schema": {
    "type": "object",
    "required": ["day"],
    "properties": {
      "day": {"type": "string", "format": "date", "description": "business day to load"},
      "tables": {"type": "array", "items": {"type": "string"}, "uniqueItems": true},
      "mode": {"enum": ["full", "incremental"], "default": "incremental"},
      "batch_size": {"type": "integer", "minimum": 1, "maximum": 100000, "default": 5000}
    },
    "x-order": ["day", "tables", "mode", "batch_size"],
    "additionalProperties": false
  },
  "nodes": [ ... ]
}');

SELECT flow.create_flow('load_day', '{"day": "2026-13-01", "mode": "fast"}');
-- ERROR:  Invalid arguments for flow load_day: $.day: not a valid date; $.mode: must be one of "full", "incremental"
```

The check is a small validator written in PL/pgSQL, so it needs no
extensions. It supports this subset of JSON Schema:

| Keywords | Notes |
|---|---|
| `type` | `string`, `number`, `integer`, `boolean`, `object`, `array`, `null`, or a list of them. A number with no fraction counts as an integer |
| `enum`, `const` | |
| `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum` | numbers |
| `minLength`, `maxLength`, `pattern` | `pattern` is a PostgreSQL regular expression, unanchored as in JSON Schema |
| `format` | `date`, `date-time`, `time`, `uuid`, `interval`: the value must convert to the PostgreSQL type |
| `properties`, `required`, `additionalProperties` | `additionalProperties` may be `false` or a schema |
| `items`, `minItems`, `maxItems`, `uniqueItems` | `items` is a single schema for every element |
| `title`, `description`, `default`, `examples`, `$schema`, `$comment`, `x-…` | annotations, not checked. `x-` keys are free for user interface hints |

* **Unsupported keywords are rejected** when the flow is configured
  (`flow.json_schema_check()`), so no part of a schema is silently ignored.
  That includes `$ref`, `anyOf`, `oneOf`, `allOf`, `not`, `if` and
  `patternProperties`.
* **Defaults aren't applied.** The arguments the flow receives are exactly the
  ones passed; `default` is for user interfaces.
* **Reconfiguring replaces the schema** like `concurrency_group_routine`; an
  omitted `argument_schema` removes it. With `_append := true`, an omitted
  schema keeps the current one.
* **The console builds a form from the schema** when it's an object with
  `properties`: text, number, date and time inputs, checkboxes for booleans,
  and a list for `enum`; other property types get a small JSON box. The form
  starts from the schema's `default` values, and the JSON text sits beside it,
  kept in sync both ways: edit a field and the JSON follows, edit the JSON
  and the form follows once it parses. Keys the form doesn't know are kept.
  The server checks the arguments either way.
* **`x-order`** (a list of property names) sets the form's field order.
  jsonb doesn't keep keys in the order they were written, so without it the
  fields appear in jsonb's order.
* **`flow.json_schema_errors(schema, value)`** returns the problems as an
  array without raising, for checking arguments ahead of time.

### Things to know

* **Reconfiguring replaces the flow's nodes, dependencies and steps** with the
  document. With `_append := true`, it only adds.
* **Some keys keep their old value when omitted.** For `target`, `priority`,
  `empty`, `all_steps_must_complete`, `steps_to_flow`, `synchronous`,
  `track_yielded` and `continue_on_failure`, an omitted key keeps the old value
  rather than resetting to the default. To clear one, set it explicitly.
* **Nodes are shared between flows.** Changing a node's target or routine in one
  flow changes it everywhere that node is used.
* **Read the current configuration back** with `flow.configuration()` (all
  flows) or the `flow.v_flow_configuration` view.
* **Configuration doesn't affect running flows.** Each instance copies its
  dependencies when it's created.

## Writing callbacks

A plain node: do the work and return. Raise an exception to fail.

```sql
CREATE PROCEDURE etl.refresh_marts(a flow.callback_arguments_t) AS $$
BEGIN
  REFRESH MATERIALIZED VIEW CONCURRENTLY mart.daily_sales;
END $$ LANGUAGE plpgsql;
```

**Dynamic fan-out:** push one step per unit of work from the node routine. The
steps run with `step_routine`, and the node finishes when they all have.

```sql
CREATE PROCEDURE etl.plan_fact(a flow.callback_arguments_t) AS $$
BEGIN
  CALL flow.push_steps(a.flow_id, a.node,
    (SELECT array_agg(jsonb_build_object('day', d::date))
     FROM generate_series(current_date - 13, current_date, '1 day') d));
END $$ LANGUAGE plpgsql;

CREATE PROCEDURE etl.load_fact_day(a flow.callback_arguments_t) AS $$
BEGIN
  INSERT INTO fact_orders SELECT * FROM stage_orders
  WHERE order_ts::date = (a.step_arguments->>'day')::date;
END $$ LANGUAGE plpgsql;
```

**Sensor or polling:** check a condition, and defer instead of holding a worker
while waiting. The task runs again after the interval. Bound the total wait
with `node_timeout`.

```sql
CREATE PROCEDURE etl.wait_for_export(a flow.callback_arguments_t) AS $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM export_log WHERE day = (a.flow_arguments->>'day')::date)
  THEN
    CALL flow.defer(a, '30 seconds');
  END IF;
END $$ LANGUAGE plpgsql;
```

**External completion:** on an `asynchronous_finish` target the callback only
hands the work off, and the external system reports back.

```sql
CREATE PROCEDURE ext.start_job(a flow.callback_arguments_t) AS $$
BEGIN
  PERFORM ext.submit_job(a.task_id, a.step_arguments);   -- e.g. aws_lambda.invoke(... 'Event')
END $$ LANGUAGE plpgsql;

-- later, from the job (directly or via any database with flow.sql installed):
CALL flow.finish(ARRAY[12345]::BIGINT[]);                          -- success
CALL flow.finish(ARRAY[12345]::BIGINT[], true, 'upstream 500');   -- failure
```

**Reading flow arguments** in code that doesn't have the callback arguments at
hand: `flow.args(flow_id)`.

## API

All of these are in `flow.sql`, so they work on the server and, by forwarding,
in client databases.

| Routine | Purpose |
|---|---|
| `flow.configure_flow(_flow_name, _configuration JSONB, _append BOOL DEFAULT false)` | create or replace a flow definition |
| `flow.configuration() RETURNS JSONB` | all flow definitions, in `configure_flow` format |
| `flow.create_flow(_flow, _arguments JSONB, _only_these_nodes TEXT[] DEFAULT NULL, …, _force_priority INT DEFAULT NULL) RETURNS BIGINT` | run a flow; returns `flow_id`. `_only_these_nodes` runs a subset (other nodes count as done); `_force_priority` runs every task at one priority |
| `flow.cancel(_flow_id)` | cancel a running flow, its tasks and its child flows |
| `flow.restart_flow(_flow_id, _node TEXT DEFAULT NULL)` | re-run from `_node` (the node and its descendants), or the whole flow when `_node` is NULL **†** |
| `flow.set_priority(_flow_id, _priority)` | change the priority of a flow's pending tasks, its child runs and theirs, and of work they create later (from client databases **†**). Work created at the same moment can miss it; calling it again catches up |
| `flow.set_step_priority(_flow_id, _task_id, _priority)` | change one task's priority (from client databases **†**) |
| `CALL flow.push_steps(_flow_id, _node, _arguments JSONB[], _flush_transaction_when_client DEFAULT true, _yield_upon_finish DEFAULT true)` | add steps to a running node; with `_yield_upon_finish`, the node waits for them. A step can push more steps to its own node (pagination: each page pushes the next). Steps for a node that isn't running are refused, with a warning in `async.server_log` |
| `CALL flow.finish(_args flow.callback_arguments_t, _failed DEFAULT false, _error_message DEFAULT NULL, …)` | complete the task identified by callback arguments |
| `CALL flow.finish(_task_ids BIGINT[], _failed DEFAULT false, _error_message DEFAULT NULL, …)` | complete tasks by id (external callbacks) |
| `CALL flow.defer(_args, _duration INTERVAL)` | re-run this task after `_duration` |
| `flow.args(_flow_id) RETURNS JSONB` | the flow's arguments (cached on clients) |
| `flow.graphviz(_flow_id) RETURNS TEXT` | DOT source for the flow, coloured by status (`flow_ui.sql`) |

`create_flow` was called `run_flow` in older versions of this README.

**`set_priority` and work created at the same moment.** A task or child run
that is created while `set_priority` is running reads the flow's priority
before the change commits, and keeps the old one. Priority only orders
dispatch, so such work still runs; it just doesn't move up (or down) the
queue. Calling `set_priority` a second time puts it right: the second call
re-applies the priority to everything unfinished, and work created during it
already sees the new value.

`flow.flow_succeeded(_flow_id) RETURNS BOOL` (server) applies the
[success rule](#flow) to a processed run; `flow.flow.succeeded` stores it.

### Finding active runs

```sql
flow.active_runs(_criteria JSONB DEFAULT NULL, _flow TEXT DEFAULT NULL, _deep BOOL DEFAULT false)
  RETURNS SETOF RECORD   -- (server)
```

Lists the active runs (not yet processed: pending or running) whose
arguments match `_criteria`, for questions like "is something already
running for this property?" before calling `create_flow()`.

* **Shallow (the default)** matches a run's own arguments by jsonb
  containment (`arguments @> _criteria`). It's fast: one look at each active
  run.
* **Deep (`_deep := true`)** finds the criteria anywhere: in an object at any
  depth of a run's arguments (such as an item in a list), and in the
  arguments of the run's unfinished steps. A run that lists an item in its
  arguments but hasn't pushed its steps yet is found too. Deep reads every
  unfinished step of the active runs, so it costs more (about 100 ms per
  100,000 unfinished steps).
* **`_criteria` NULL** lists every active run (of `_flow`, when given).
* **`_flow`** limits the search to runs of one flow. Child runs are found
  under their own flow's name.

Each row is a match, so a run can appear more than once (its arguments, and
some of its steps):

| Column | Meaning |
|---|---|
| `flow_id`, `flow`, `parent_flow_id`, `created` | the run |
| `flow_path` | the run's ancestry, top-level run first, ending with `flow_id` |
| `node`, `step_arguments` | the matching step; NULL when the run's arguments matched |
| `matched_path` | where the match is, as a jsonpath (`$` is the whole document, `$.properties[1]` an item); NULL without criteria |

```sql
-- is property 42 being worked on anywhere, at any level?
SELECT flow_id, flow, flow_path, node, matched_path
FROM flow.active_runs('{"property_id": 42}', _deep := true);
```

Numbers match by value (`3.0` matches `3`). When there are several keys,
they must all match in the same object.

## Patterns

### Run one at a time

To keep a family of flows from running concurrently (or more than *n* at a
time), give their top-level node a target, or a
[concurrency pool](#node-keys), with `max_concurrency` 1 (or *n*), and keep
yielded tasks counted (`concurrency_track_yielded` on the target, or the
node's `track_yielded`). A node that waits for its child runs then keeps its
slot while they run, and the next run's node waits in the queue, in priority
order. Nothing is refused: every run created still runs, in turn.

### Admission: don't start what's already running

Deciding whether to create a run at all is the caller's job, since the rule
is usually about the arguments ("not if this property is already being
loaded"), not just the flow's name. Serialize the callers, look for matching
work with `flow.active_runs()`, apply your own rules, then create:

```sql
CREATE FUNCTION etl.start_load(_property_id INT, flow_id OUT BIGINT) RETURNS BIGINT AS
$$
BEGIN
  /* without the lock, two callers can both find nothing and both create */
  PERFORM pg_advisory_xact_lock(hashtext('etl.start_load'));

  IF EXISTS (
    SELECT 1 FROM flow.active_runs(
      jsonb_build_object('property_id', _property_id), _deep := true))
  THEN
    RETURN;   -- already running or queued: flow_id is NULL
  END IF;

  flow_id := flow.create_flow('etl.load', jsonb_build_object('property_id', _property_id));
END;
$$ LANGUAGE plpgsql;
```

The two combine: admission decides what gets created, and targets and pools
decide how much of it runs at once.

## Monitoring

`flow_ui.sql` provides:

| Object | Shows |
|---|---|
| `flow.v_flow_status` | one row per flow instance: `complete`, node counts (total, finished, failed), first error, run time, arguments |
| `flow.v_flow_node_status` | one row per node of each instance: status, target, step counts (pending, running, finished, failed), timing |
| `flow.v_flow_task_status` | node and step tasks with async state |
| `flow.v_flow_task` | `async.task` joined with flow ids, node and step arguments (`flow_server.sql`) |
| `flow.v_flow_configuration` | configured nodes, targets, routines and dependencies |
| `flow.flows(_limit)` / `flow.task_list(_flow_id)` | the same as JSON, for UIs |
| `flow.graphviz(_flow_id)` | DOT graph; render with `dot -Tsvg` or the console |

```sql
-- what failed in the last day?
SELECT flow_id, flow, count_failed_nodes, first_error FROM flow.v_flow_status
WHERE count_failed_nodes > 0 ORDER BY flow_id DESC LIMIT 20;

-- render a flow
\copy (SELECT flow.graphviz(42)) TO '/tmp/flow42.dot'
-- $ dot -Tsvg /tmp/flow42.dot > flow42.svg
```

## Web console

[`ui/`](ui/README.md) is a browser console over PostgREST for pgflow and
pgasync. It covers flow runs (live graphs with pan and zoom, node and step
status), starting, cancelling, restarting and re-prioritizing flows, a flow
editor with validation and cycle checks, tasks, targets and pools, and the
orchestrator. Access is role based: viewer, operator or admin.

| | |
|---|---|
| ![Running flow](docs/screenshots/run-detail-running.png) | ![ETL run](docs/screenshots/run-detail-etl.png) |
| A run in progress: the live graph, coloured by status | A finished nightly ETL run: per-day load steps, a tolerated failure edge |
| ![Flow code](docs/screenshots/flow-code.png) | ![Run form](docs/screenshots/run-form.png) |
| Code panel: node and step routines, found on the orchestrator or the targets, highlighted | Starting a run: a form built from the flow's argument schema, beside the JSON |
| ![Flow runs](docs/screenshots/flow-runs.png) | ![Dashboard](docs/screenshots/dashboard.png) |
| Flow runs, filterable by flow and status | Orchestrator dashboard |
| ![Failed run](docs/screenshots/run-detail-failed.png) | ![Flows](docs/screenshots/flows.png) |
| A failed run: the failing step's error, cancelled descendants | Configured flows |
| ![Flow configuration](docs/screenshots/flow-config.png) | ![Flow editor](docs/screenshots/flow-editor.png) |
| Flow configuration graph and node table | Flow editor (JSON, validated server-side) |
| ![Tasks](docs/screenshots/tasks.png) | ![Targets and pools](docs/screenshots/targets.png) |
| Tasks across all flows | Targets, pools and orchestrator settings |

## Demo flows

`ui/sql/demo_flows.sql` defines 33 example flows. The Docker stack loads the
demo code by default; the flows are created from the console (**Flows →
Install demo flows**) or with `CALL demo.install()`. There are stress tests for both libraries: 10k-task fan-outs,
wide and deep DAGs, sub-flow fan-out, pool contention and async callbacks.
There are also common orchestration patterns: nightly ETL with a data-quality
gate, ordered materialized-view refreshes, partition maintenance, chunked
backfills, per-tenant sub-flows, sensors, timeouts with cleanup,
best-effort fan-out, API pagination (each page's response pushes the next),
and flow nodes nested two levels deep (`demo.nested`). `SELECT * FROM demo.catalog` lists them with their
arguments, and the [console README](ui/README.md#demo-and-stress-test-flows) describes each one.

## Testing

`test/regress.sh` is the regression suite for both libraries. It covers:

* a fresh install, and an upgrade from the previous release compared with a fresh install;
* the guards against loading scripts out of order;
* a client-only database talking to the server over dblink;
* the argument schema validator, `flow.active_runs()` and `flow.push_steps()`;
* the demo flows end to end on a running orchestrator, including nested
  flow nodes, `set_priority`, and late responses;
* the console's access levels.

`test/ci.sh [version]` starts the docker stack in `ui/deploy` on a fresh
database of that PostgreSQL version, under its own compose project and ports
so it runs beside a development stack. It waits for the orchestrator, runs
the suite, and removes the stack. CI runs it on PostgreSQL 16, 17, 18 and 19
on every push (`.github/workflows/test.yml`), with pgasync's main branch
checked out beside this repository; pgasync's own CI runs the same suite.

```bash
test/ci.sh 17                 # one version, fresh stack
test/regress.sh               # against the running console stack
test/regress.sh install schema active   # some sections only
```

`test/bench.sh` measures throughput and latency with the stress flows on a
database with a running orchestrator (the console stack's, by default):

```bash
test/bench.sh                         # every workload, 20,000 tasks each
TASKS=100000 MARKDOWN=1 test/bench.sh select fanout
```

For each workload it reports the steady, peak and aggregate rates, and the
time from push to start. It also reports the orchestrator's cycle time from
its own timer, the `async.timer()` segments logged to `async.server_log`.
Results are in pgasync's
[Performance](https://github.com/merlinm/pgasync#performance) section.

## Current state and open research

pgflow runs on pgasync and shares its open questions: susceptibility to bloat
when maintenance is interrupted under high volume (the principal one), a
single orchestrator with no failover, tasks in flight presumed failed when
the orchestrator restarts (so a failed step's work may in fact have
committed: steps should be idempotent, or able to detect a repeat), and
inline retention. See pgasync's
[Current state and open research](https://github.com/merlinm/pgasync#current-state-and-open-research).
Specific to pgflow:

* **Bookkeeping costs throughput.** Every step also updates its flow's state,
  so flows keep a third to two thirds of the raw async rate depending on the
  graph's shape (about 6,800 steps/s fanned out from one node, about 3,300
  over a 100 node tree, about 220 child flows/s; see pgasync's
  [Performance](https://github.com/merlinm/pgasync#performance)). For work
  that takes seconds to minutes per step, this is rarely the limit.
* **Synchronous and asynchronous targets trade guarantees against scale**, as
  in pgasync: a synchronous node's state is exactly its connection's, while
  asynchronous-finish targets (flow nodes, external callbacks) scale further
  and rely on timeouts and callbacks to reconcile.

## Known limitations

* **`walk_flow()` cost grows with the number of paths** through the graph, so
  very dense DAGs configure slowly. The patches remove the worst case.
* **Mutexes (`flow.mutex`) and `_add_parents` / `_add_children` aren't
  implemented.**
* **Unpatched issues** are listed in [PATCHES.md](../patches/PATCHES.md#not-patched-design-decisions-to-make).

## FAQ

**Q: Will pgflow ever invoke non-procedure targets? What about running an HTTP
request?**

A: It's very unlikely pgflow will ever support invoking non-procedure targets.
That would make the library more complex and add dependencies. However, the
procedures invoked from pgflow can take just about any action the rich
postgres extension ecosystem supports (http, aws_lambda, postgres_fdw, …).

**Q: What's the difference between nodes and steps?**

A: Nodes are for organizing dependencies. Steps are for processing lists of
things that sit at the same dependency level.

**Q: What is the minimum version of postgres pgflow can run on?**

A: PostgreSQL 16, whose syntax the scripts use (subqueries in `FROM` without
an alias, `any_value()`). It's tested on 16 and 19.

**Q: Does pgflow include an administrative interface?**

A: Yes. [`ui/`](ui/README.md) is a web console built on PostgREST, with JWT
authentication and viewer, operator and admin roles. The library was designed
so an interface could be bolted directly on: the console is a thin
`pgflow_api` schema over the same functions and views documented here.

**Q: What kinds of considerations are there for invoking endpoints with
third-party libraries that can run a very long time?**

A: pgflow, through pgasync, runs every query in the background. But a
long-running procedure that calls into another library (say, through
pgsql-http) ties down a pgasync connection for as long as that external
routine runs. Furthermore, many extensions and other third-party libraries
don't respond properly to cancel. It may be better to configure the target as
asynchronous, so the response isn't waited for; the external routine reports
back with `flow.finish()` when it's done.

**Q: Can AWS Lambda functions be invoked?**

A: Yes! Lambda functions can be invoked synchronously or asynchronously. For
asynchronous invocation, use an `asynchronous_finish` target, pass `task_id` to
the function, and have the function call `flow.finish()` when it completes.

**Q: A child node ran even though its parent failed. Why?**

A: The dependency has `continue_on_failure` set. That's the intended way to
model "best effort" parents, such as statistics or notifications.

## License

See [LICENSE](LICENSE).
