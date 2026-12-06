#!/bin/bash
# Throughput and latency of pgasync and pgflow, from the stress flows in
# ui/sql/demo_flows.sql, on a database with a running orchestrator (the
# docker stack's by default; test/ci.sh with KEEP_STACK=1 gives a fresh one).
#
#   test/bench.sh                  # every workload, 20,000 tasks each
#   TASKS=100000 test/bench.sh     # bigger runs
#   test/bench.sh select latency   # only the named workloads
#
# Workloads, each run alone, one after the other:
#
#   select insert queue finish fanout tree
#             a burst of TASKS tasks (or steps), reported as
#               steady     median of the per-second finish counts (first and
#                          last second left out: they are partial)
#               peak       the busiest second
#               aggregate  tasks / wall time, first push to last finish
#               per task   1 / steady: the orchestrator's time per task
#               cycle      the orchestrator's own timer (async.timer
#                          segments, logged to async.server_log every 0.1 s
#                          while it works): median cycle time and its two
#                          biggest segments, in microseconds
#   latency   200 single SELECT 0 tasks pushed 50 ms apart, so each meets an
#             idle orchestrator: push to start and push to finish, median and
#             95th percentile
#   deep      a 60 node chain: time per hop from one node's finish to the
#             next one's
#
# Everything is measured inside the server, from task timestamps and the
# orchestrator's timer.  There is deliberately no per-statement
# instrumentation (pg_stat_statements and the like): the orchestrator's
# statements take microseconds, and tracking them costs more than they do.
#
# Environment: PGHOST PGPORT PGUSER PGPASSWORD (localhost 5433 postgres
# postgres), PGFLOW_DB (flowdb), TASKS (20000), MARKDOWN=1 for tables to
# paste.

set -u

export PGHOST="${PGHOST:-localhost}" PGPORT="${PGPORT:-5433}"
export PGUSER="${PGUSER:-postgres}" PGPASSWORD="${PGPASSWORD:-postgres}"
DB="${PGFLOW_DB:-flowdb}"
N="${TASKS:-20000}"
WORKLOADS="${*:-select insert queue finish fanout tree latency deep}"
MD="${MARKDOWN:-}"

q() { psql -X -qtA -v ON_ERROR_STOP=1 -d "$DB" -c "$1"; }

running=$(q "SELECT count(*) FROM async.control c JOIN pg_stat_activity a ON a.pid = c.pid" 2>/dev/null)
[ "$running" = 1 ] || { echo "no orchestrator running on $DB at $PGHOST:$PGPORT"; exit 2; }
q "CALL demo.install()" >/dev/null 2>&1 || { echo "CALL demo.install() failed"; exit 2; }

spec() {  # workload -> "flow|arguments|description"
  case "$1" in
    select) echo "demo.stress_async_select|{\"tasks\": $N}|\`SELECT 0\` tasks";;
    insert) echo "demo.stress_async_insert|{\"rows\": $N}|single-row \`INSERT\` tasks";;
    queue)  echo "demo.stress_queue|{\"tasks\": $N, \"consumers\": 4, \"mode\": \"ack\"}|queue mode, 4 consumers acknowledging";;
    finish) echo "demo.stress_async_finish|{\"tasks\": $N, \"finishers\": 4}|asynchronous finish, 4 finisher sessions";;
    fanout) echo "demo.stress_step_fanout|{\"steps\": $N}|flow: one node, dynamic steps";;
    tree)   echo "demo.stress_step_tree|{\"steps\": $N}|flow: steps over a 100 node tree";;
    deep)   echo "demo.stress_dag_deep|{}|flow: 60 node chain";;
    *)      return 1;;
  esac
}

# run a flow to the end -> flow id, or a message and status 1
run_flow() {  # flow arguments
  local id r i
  id=$(q "SELECT flow.create_flow('$1', '$2')" 2>&1)
  case "$id" in ''|*[!0-9]*) echo "$id"; return 1;; esac
  for i in $(seq 1 3600); do
    r=$(q "SELECT processed IS NOT NULL, COALESCE(succeeded, false) FROM flow.flow WHERE flow_id = $id")
    case "$r" in t*) break;; esac
    sleep 0.5
  done
  [ "$r" = "t|t" ] || { echo "#$id did not succeed: $(q "SELECT first_error FROM flow.flow WHERE flow_id = $id")"; return 1; }
  echo "$id"
}

# the tasks of a run, first push to last finish: the batch of the workloads
# that push async tasks themselves (demo_batch), else the tasks of the run
# and its child runs, less its own reporting node
tasks_of() {  # flow id -> SQL for (entered, consumed, processed)
  echo "
    WITH f AS (
      SELECT flow_id FROM flow.flow WHERE flow_id = $1 OR parent_flow_id = $1
    ), b AS (
      SELECT entered, consumed, processed FROM async.task
      WHERE task_data->>'demo_batch' LIKE '%-$1' AND processed IS NOT NULL
    )
    SELECT * FROM b
    UNION ALL
    SELECT entered, consumed, processed FROM async.task
    WHERE (task_data->>'flow_id')::BIGINT IN (SELECT flow_id FROM f) AND processed IS NOT NULL
      AND task_data->>'node' NOT LIKE '%report' AND NOT EXISTS (SELECT 1 FROM b)"
}

echo "pgasync $(q "SELECT version FROM async.control"), pgflow $(q "SELECT version FROM flow.control"), PostgreSQL $(q "SHOW server_version"); $N tasks per burst"
header=""

for w in $WORKLOADS; do
  # ------------------------------------------------------------------------
  if [ "$w" = latency ]; then
    tag="lat-$$-$(date +%s)"
    q "DO \$\$
      BEGIN
        FOR i IN 1..200 LOOP
          PERFORM async.push_tasks(array[async.task('SELECT 0', 'DEMO_WIDE',
            jsonb_build_object('demo_batch', '$tag'))]);
          COMMIT;
          PERFORM pg_sleep(0.05);
        END LOOP;
      END \$\$" >/dev/null || { echo "latency: push failed"; continue; }
    for i in $(seq 1 120); do
      [ "$(q "SELECT count(*) FROM async.task WHERE task_data->>'demo_batch' = '$tag' AND processed IS NULL")" = 0 ] && break
      sleep 0.5
    done
    out=$(q "
      SELECT format('%s|%s|%s|%s|%s',
        count(*),
        round((percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM consumed - entered)) * 1000)::NUMERIC, 1),
        round((percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM consumed - entered)) * 1000)::NUMERIC, 1),
        round((percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM processed - entered)) * 1000)::NUMERIC, 1),
        round((percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM processed - entered)) * 1000)::NUMERIC, 1))
      FROM async.task WHERE task_data->>'demo_batch' = '$tag' AND processed IS NOT NULL")
    IFS='|' read -r n s50 s95 f50 f95 <<< "$out"
    if [ -n "$MD" ]; then
      echo
      echo "| Latency, $n single \`SELECT 0\` tasks 50 ms apart | Median | 95th percentile |"
      echo "|---|---|---|"
      echo "| push to start | $s50 ms | $s95 ms |"
      echo "| push to finish | $f50 ms | $f95 ms |"
    else
      printf '%-8s %s single SELECT 0 tasks 50 ms apart: push to start %s ms (p95 %s), push to finish %s ms (p95 %s)\n' \
        "$w" "$n" "$s50" "$s95" "$f50" "$f95"
    fi
    header=""
    continue
  fi

  s=$(spec "$w") || { echo "unknown workload $w"; exit 2; }
  flow=${s%%|*}; rest=${s#*|}; args=${rest%%|*}; what=${rest#*|}

  # ------------------------------------------------------------------------
  if [ "$w" = deep ]; then
    id=$(run_flow "$flow" "$args") || { echo "$w: $id"; continue; }
    # per hop: from a node's finish to the next node's finish, so the gap the
    # orchestrator adds between dependent nodes, plus the (empty) node's run
    out=$(q "
      SELECT format('%s|%s|%s', count(*),
        round((percentile_cont(0.5) WITHIN GROUP (ORDER BY gap) * 1000)::NUMERIC, 1),
        round((percentile_cont(0.95) WITHIN GROUP (ORDER BY gap) * 1000)::NUMERIC, 1))
      FROM (
        SELECT extract(epoch FROM processed - lag(processed) OVER (ORDER BY processed)) gap
        FROM ($(tasks_of "$id")) t
      ) x WHERE gap IS NOT NULL")
    IFS='|' read -r n h50 h95 <<< "$out"
    if [ -n "$MD" ]; then
      echo
      echo "| Dependency hops, $what | Median | 95th percentile |"
      echo "|---|---|---|"
      echo "| one node's finish to the next one's ($n hops) | $h50 ms | $h95 ms |"
    else
      printf '%-8s %s: %s hops, %s ms per hop (p95 %s)\n' "$w" "$what" "$n" "$h50" "$h95"
    fi
    header=""
    continue
  fi

  # ------------------------------------------------------------------------
  # a burst on plans made for an empty table runs slowly until the table
  # is analyzed (README: Query plans after a burst); analyze it first
  q "ANALYZE async.task_running" >/dev/null
  id=$(run_flow "$flow" "$args") || { echo "$w: $id"; continue; }
  out=$(q "
    WITH t AS ($(tasks_of "$id")
    ), w AS (
      SELECT min(entered) lo, max(processed) hi, count(*) n FROM t
    ), per_second AS (
      SELECT date_trunc('second', processed) s, count(*) c
      FROM t GROUP BY 1
    ), inner_seconds AS (
      SELECT c FROM per_second, w
      WHERE s > date_trunc('second', lo) AND s < date_trunc('second', hi)
    ), timer AS (
      SELECT l.server_log, m[1] seg, m[2]::INT us
      FROM async.server_log l, w,
        regexp_matches(substring(l.message FROM 'timing \(us\) (.*)'), '(\w+):\s+(\d+)', 'g') m
      WHERE l.message LIKE 'tasks/sec:%' AND l.happened BETWEEN w.lo AND w.hi
    ), cycle AS (
      SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY total) us
      FROM (SELECT sum(us) total FROM timer GROUP BY server_log) x
    ), segments AS (
      SELECT seg, percentile_cont(0.5) WITHIN GROUP (ORDER BY us) us
      FROM timer GROUP BY seg
    ), steady AS (
      SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY c) c FROM inner_seconds
    )
    SELECT format('%s|%s|%s|%s|%s|%s|%s|%s',
      w.n,
      round(extract(epoch FROM w.hi - w.lo)::NUMERIC, 1),
      (SELECT c FROM steady),
      (SELECT max(c) FROM per_second),
      round(w.n / NULLIF(extract(epoch FROM w.hi - w.lo), 0)),
      round(1000000.0 / NULLIF((SELECT c FROM steady), 0)),
      round((SELECT us FROM cycle)),
      (SELECT string_agg(seg || ' ' || round(us), ', ' ORDER BY us DESC)
       FROM (SELECT * FROM segments ORDER BY us DESC LIMIT 2) x))
    FROM w")
  IFS='|' read -r n wall steady peak agg per cyc segs <<< "$out"
  # too short a run has no inner seconds or timer lines
  steady=${steady:--} per=${per:--} cyc=${cyc:--} segs=${segs:--}
  if [ -n "$MD" ]; then
    if [ -z "$header" ]; then
      echo
      echo "| Burst of $N | Steady | Peak second | Aggregate | Per task | Orchestrator cycle (median) |"
      echo "|---|---|---|---|---|---|"
      header=1
    fi
    echo "| $what | $steady tasks/s | $peak | $agg | $per µs | $cyc µs ($segs) |"
  else
    printf '%-8s %s: %s tasks in %ss\n' "$w" "$what" "$n" "$wall"
    printf '         steady %s/s (%s us per task), peak %s/s, aggregate %s/s\n' "$steady" "$per" "$peak" "$agg"
    printf '         orchestrator cycle %s us (median); biggest segments: %s\n' "$cyc" "$segs"
  fi
done
