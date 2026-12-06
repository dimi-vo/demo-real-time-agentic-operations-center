# Hints

Patterns for the Flink statements you write during the hackathon. The names are placeholders:
put in your own tables, columns and agents.

## Filter before you call the agent

```sql
INSERT INTO `my_decisions`
SELECT
  s.`event_time`,
  s.`id`,
  a.`agent_response`
FROM (
  SELECT *
  FROM `my_events`
  WHERE `my_status` = 'HIGH'
) s,
LATERAL TABLE(AI_RUN_AGENT(
  'my_agent',
  JSON_OBJECT(
    KEY 'id' VALUE s.`id`,
    KEY 'details' VALUE s.`details`
  )
)) AS a(`agent_status`, `agent_response`);
```

**Why.** Each row that reaches `AI_RUN_AGENT` is one agent call, which takes seconds and spends
model tokens. With the `WHERE` in a subquery under the `LATERAL` join, rows are filtered before
the call. You could put the `WHERE` after the `LATERAL` join instead and get the same rows, but
then the planner decides whether the filter runs before the call or after it.

**What you get.** The agent sees only the rows you want an answer for. Fewer calls go out, the
statement keeps up with its input, and no answer gets thrown away.

## Take the state at the end of the window

```sql
INSERT INTO `my_windows`
WITH joined AS (
  SELECT
    s.`event_time`,
    s.`my_count`,
    st.`my_state`
  FROM `my_samples` s
  JOIN `my_states` FOR SYSTEM_TIME AS OF s.`event_time` AS st
    ON s.`my_key` = st.`my_key`
)
SELECT
  window_start,
  window_end,
  SUM(`my_count`) AS `my_count`,
  LAST_VALUE(`my_state`) AS `my_state`
FROM TABLE(TUMBLE(TABLE joined, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
GROUP BY window_start, window_end;
```

**Why.** A window turns many rows into one. Counts add up with `SUM`, but a column that
describes a state, such as which version was live, holds one value per row, and the window has
to pick one. `LAST_VALUE` takes it from the window's last row: the state when the window
closed. If the state changed during the window, you get the newer value.

`LAST_VALUE` means last in the order rows reach the aggregation, not latest by event time. The
two are the same when the source is read in order, for example a topic with one partition
written by one producer. With several partitions, "last" can be any row near the end of the
window. It also skips nulls, each column on its own.

**What you get.** One row per window, with its totals and the state at its end. Whoever reads
the row, an agent or a dashboard, acts on what is live now, not on a state that has already
been replaced.
