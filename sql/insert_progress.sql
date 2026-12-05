-- The platform's running score: answer_key against the four decision tables, into progress
-- (sql/sink_progress.sql says what each count means). The platform team's Terraform starts
-- this INSERT after the tables and the model, in every environment, and it runs all workshop
-- long; no lab writes progress (D-076).
--
-- Matching. An anomaly gets at most one decision. A later decision on the same anomaly counts
-- nowhere, neither as an answer nor as a false alarm. Every match is within a service_name, so
-- an incident id and a ServiceNow ticket id, which share the INC prefix, never meet.
-- - The two metric services have a decisions table each, web_gateway_decisions and
--   payments_decisions (D-091). The CTE metric_decisions reads them as one, through a UNION
--   ALL, so their incidents and false alarms are matched and scored in one place. Their keys,
--   (window_end, service_name), never collide: each table holds one service.
-- - An incident's decision is the metric_decisions row for its service on the earliest
--   window, by window_end, that overlaps [started_at, deadline). A window that starts at or
--   after the deadline holds only data from after the moment the incident would have ended by
--   itself, so it comes too late. This is event time, never wall-clock time: a replay writes
--   every decision again with today's Kafka timestamp, and it can still score perfectly.
-- - metric_decisions has no window_start, so the overlap test is window_end > started_at
--   and window_end - 10 s < deadline. The 10 s is the window size of labs 2.2 and 2.5, written
--   into this statement by hand: a lab with another window size would need it changed here.
-- - A ticket's decision is the checkout_decisions row with its ticket_id, and a finding's is the
--   code_security_decisions row with its finding_id, with no time condition. Each of those
--   tables is keyed by the item's own event_time and id, so it holds one row per item.
-- A decision is a false alarm when it does something (ROLLBACK, INVESTIGATE_UPSTREAM, SCALE_OUT
-- or PATCH) and matches no anomaly at all: no incident whose span its window overlaps, no ticket
-- or finding it names. A later decision on an anomaly already answered is not one.
--
-- Regular joins, not interval joins. An interval join drops what arrives behind the watermark,
-- so the decisions of a lab started late would come too late to join: they would count as false
-- alarms, and the anomalies they answer would stay unanswered. A plain deadline column can't
-- bound an interval join anyway (the planner silently falls back to a regular join), and a
-- deduplication after the join could still produce updates. Regular joins and an aggregation
-- that retracts handle a late lab, and a tombstone too: the decision tables are upsert tables,
-- so a tombstone from `uv run reset` reaches this INSERT as a DELETE, the joins and the rank
-- take that decision back out, and the counts drop. It sets no state time-to-live, so that the
-- joins remember every row a tombstone may take back out; a count does not drop when 24 h
-- retention deletes old records from a topic.
--
-- No offset hints: answer_key and the four decision tables all start at the earliest offset by
-- default, as in lab 6.1, so a start counts everything the topics hold. `uv run reset`
-- deletes every statement that names a lab agent, tool or connection, even in a string, so this
-- statement names none of them.
--
-- Not checked live: run EXPLAIN on it. It should show regular joins, a rank that retracts, anti
-- joins for the false alarms and an aggregation into an upsert sink, with no interval join.
INSERT INTO `progress`
WITH
  anomalies AS (
    SELECT `trace_id`, `service_name`, `expected_action`, `started_at`, `deadline`
    FROM `answer_key`
    WHERE `ended_at` IS NULL
  ),
  metric_decisions AS (
    -- The two section 4 tables as one: their keys never collide, since service_name differs.
    SELECT `window_end`, `service_name`, `action` FROM `web_gateway_decisions`
    UNION ALL
    SELECT `window_end`, `service_name`, `action` FROM `payments_decisions`
  ),
  incident_decisions AS (
    -- Each incident's earliest overlapping window.
    SELECT `service_name`, `trace_id`, `action`
    FROM (
      SELECT a.`service_name`, a.`trace_id`, d.`action`,
        ROW_NUMBER() OVER (PARTITION BY a.`service_name`, a.`trace_id` ORDER BY d.`window_end` ASC) AS rn
      FROM anomalies a
      JOIN metric_decisions d
        ON d.`service_name` = a.`service_name`
       AND d.`window_end` > a.`started_at`
       AND d.`window_end` - INTERVAL '10' SECOND < a.`deadline`
    )
    WHERE rn = 1
  ),
  scored AS (
    -- One row per anomaly. A comparison with a missing decision is null, so it counts in
    -- anomaly only.
    SELECT a.`service_name`, 1 AS anomaly,
      CASE WHEN i.`action` = a.`expected_action` THEN 1 ELSE 0 END AS correct,
      CASE WHEN i.`action` <> a.`expected_action` THEN 1 ELSE 0 END AS wrong,
      0 AS false_alarm
    FROM anomalies a
    LEFT JOIN incident_decisions i
      ON i.`service_name` = a.`service_name` AND i.`trace_id` = a.`trace_id`
    WHERE a.`service_name` IN ('web-gateway', 'payments')
    UNION ALL
    SELECT a.`service_name`, 1,
      CASE WHEN t.`action` = a.`expected_action` THEN 1 ELSE 0 END,
      CASE WHEN t.`action` <> a.`expected_action` THEN 1 ELSE 0 END,
      0
    FROM anomalies a
    LEFT JOIN `checkout_decisions` t ON t.`ticket_id` = a.`trace_id`
    WHERE a.`service_name` = 'checkout'
    UNION ALL
    SELECT a.`service_name`, 1,
      CASE WHEN p.`action` = a.`expected_action` AND COALESCE(p.`patch_status`, '') <> 'FAILED' THEN 1 ELSE 0 END,
      CASE WHEN p.`action` <> a.`expected_action` OR p.`patch_status` = 'FAILED' THEN 1 ELSE 0 END,
      0
    FROM anomalies a
    LEFT JOIN `code_security_decisions` p ON p.`finding_id` = a.`trace_id`
    WHERE a.`service_name` = 'code-security'
    UNION ALL
    -- One row per false alarm: a decision that does something and matches no anomaly.
    SELECT d.`service_name`, 0, 0, 0, 1
    FROM metric_decisions d
    WHERE d.`action` IN ('ROLLBACK', 'INVESTIGATE_UPSTREAM')
      AND NOT EXISTS (
        SELECT 1 FROM anomalies a
        WHERE a.`service_name` = d.`service_name`
          AND d.`window_end` > a.`started_at`
          AND d.`window_end` - INTERVAL '10' SECOND < a.`deadline`
      )
    UNION ALL
    SELECT 'checkout', 0, 0, 0, 1
    FROM `checkout_decisions` t
    WHERE t.`action` IN ('ROLLBACK', 'SCALE_OUT', 'INVESTIGATE_UPSTREAM')
      AND NOT EXISTS (
        SELECT 1 FROM anomalies a
        WHERE a.`service_name` = 'checkout' AND a.`trace_id` = t.`ticket_id`
      )
    UNION ALL
    SELECT 'code-security', 0, 0, 0, 1
    FROM `code_security_decisions` p
    WHERE p.`action` = 'PATCH'
      AND NOT EXISTS (
        SELECT 1 FROM anomalies a
        WHERE a.`service_name` = 'code-security' AND a.`trace_id` = p.`finding_id`
      )
  )
SELECT
  `service_name`,
  SUM(anomaly) AS `anomalies`,
  SUM(correct) AS `correct`,
  SUM(wrong) AS `wrong_action`,
  SUM(false_alarm) AS `false_alarms`
FROM scored
GROUP BY `service_name`;
