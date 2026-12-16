-- The platform's running score: answer_key against the four decision tables, into progress
-- (sql/sink_progress.sql says what each count means). `uv run create-statements` starts this
-- INSERT after the tables and the model, in every environment, and it runs all workshop long;
-- no lab writes progress (D-076).
--
-- Matching. An anomaly gets at most one decision. A later decision on the same anomaly counts
-- nowhere, neither as an answer nor as a false alarm. Every match is within a service_name, so
-- an incident id and a ServiceNow ticket id, which share the INC prefix, never meet.
-- - The two metric services have a decisions table each, web_gateway_decisions and
--   payments_decisions (D-091). The CTE metric_decisions reads them as one, through a UNION
--   ALL, so their incidents and false alarms are matched and scored in one place. Neither table
--   has a service_name, since each holds one service (D-098), so each branch writes its table's
--   service as a literal, as the checkout and code-security branches below do. The two
--   literals differ in length, and Flink types such a pair as a VARCHAR, not a blank-padded
--   CHAR, as seen live for the CASE of D-025, so 'payments' matches answer_key's 'payments'.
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
-- A finding's PATCH is right only with a commit_sha: one without it failed (D-094), and counts as
-- a wrong action, whatever the answer key expected.
-- A decision whose action is null, a failed call or an answer that did not parse (D-097), counts
-- as a wrong action: an anomaly's action is wrong when it has a decision (the decision's key is
-- not null) whose action IS DISTINCT FROM the expected one, which a null is. A plain <> would be
-- null for a null action, and the anomaly would look unanswered.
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
-- so a tombstone from `uv run reset --use-case` reaches this INSERT as a DELETE, the joins and
-- the rank take that decision back out, and the counts drop. It sets no state time-to-live, so
-- that the joins remember every row a tombstone may take back out; a count does not drop when
-- 24 h retention deletes old records from a topic.
--
-- No offset hints: answer_key and the four decision tables all start at the earliest offset by
-- default, as in lab 6.1, so a start counts everything the topics hold. `uv run reset --all`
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
    -- The two section 4 tables as one, each row with its table's service (D-098).
    SELECT `window_end`, 'web-gateway' AS `service_name`, `action` FROM `web_gateway_decisions`
    UNION ALL
    SELECT `window_end`, 'payments', `action` FROM `payments_decisions`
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
    -- One row per anomaly. An anomaly with no decision counts in anomaly only.
    SELECT a.`service_name`, 1 AS anomaly,
      CASE WHEN i.`action` = a.`expected_action` THEN 1 ELSE 0 END AS correct,
      CASE WHEN i.`trace_id` IS NOT NULL AND i.`action` IS DISTINCT FROM a.`expected_action` THEN 1 ELSE 0 END AS wrong,
      0 AS false_alarm
    FROM anomalies a
    LEFT JOIN incident_decisions i
      ON i.`service_name` = a.`service_name` AND i.`trace_id` = a.`trace_id`
    WHERE a.`service_name` IN ('web-gateway', 'payments')
    UNION ALL
    SELECT a.`service_name`, 1,
      CASE WHEN t.`action` = a.`expected_action` THEN 1 ELSE 0 END,
      CASE WHEN t.`ticket_id` IS NOT NULL AND t.`action` IS DISTINCT FROM a.`expected_action` THEN 1 ELSE 0 END,
      0
    FROM anomalies a
    LEFT JOIN `checkout_decisions` t ON t.`ticket_id` = a.`trace_id`
    WHERE a.`service_name` = 'checkout'
    UNION ALL
    SELECT a.`service_name`, 1,
      CASE WHEN p.`action` = a.`expected_action` AND (p.`action` <> 'PATCH' OR p.`commit_sha` IS NOT NULL) THEN 1 ELSE 0 END,
      CASE WHEN p.`finding_id` IS NOT NULL
        AND (p.`action` IS DISTINCT FROM a.`expected_action` OR (p.`action` = 'PATCH' AND p.`commit_sha` IS NULL))
        THEN 1 ELSE 0 END,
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
