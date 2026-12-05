-- 4.3 Every payments anomaly to the health agent. Lab 4.3 is two INSERTs, one per use case
-- (D-072): web-gateway/05_insert_web_gateway_decisions.sql for web-gateway's error-rate breaches,
-- and this one for every window the ARIMA detector flags on payments, in latency or in traffic. It
-- reads service_health, where only payments has rows, and no other INSERT reads it, so no window
-- reaches two agents. It writes payments_decisions, payments' own decisions table (D-091).
--
-- The trigger is worked out once, in the derived table, and goes both into the agent's input
-- (the Trigger line) and into the trigger column. Traffic comes first: a window whose traffic
-- is flagged is a traffic problem, whatever latency is doing, so it is TRAFFIC_LOW or
-- TRAFFIC_HIGH, and a window is LATENCY_HIGH only when its traffic is not flagged. The derived
-- table names the columns the agent reads, then the trigger, rather than adding it to a
-- SELECT *.
--
-- The input has one shape for every trigger: the latency with its forecast and upper bound,
-- the request count with its forecast and band, and the last change. The two detectors share
-- their configuration and their windows (lab 2.5), so they warm up together, and a flagged row
-- has every forecast and bound set. The Target line is N/A unless the agent rolls back, which
-- NULLIF turns into a null target.
--
-- Same shape as web-gateway/05_insert_web_gateway_decisions.sql, which explains the rest: the
-- filter sits below the LATERAL join (one agent call per anomalous row), the table is read from the
-- earliest offset (a start replays up to 24 hours of anomalies through the model, D-071), and a
-- failed or out-of-set answer becomes INVALID.
INSERT INTO `payments_decisions`
SELECT
  h.`window_end`,
  h.`service_name`,
  'health_agent',
  h.`trigger`,
  CASE
    WHEN a.`agent_status` = 'SUCCESS'
      AND UPPER(TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Action:\*{0,2}\s*([^\n]+)', 1)))
          IN ('ROLLBACK', 'INVESTIGATE_UPSTREAM', 'OBSERVE')
      THEN UPPER(TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Action:\*{0,2}\s*([^\n]+)', 1)))
    ELSE 'INVALID'
  END,
  NULLIF(TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Target:\*{0,2}\s*([^\n]+)', 1)), 'N/A'),
  TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Reason:\*{0,2}\s*([\s\S]+?)$', 1)),
  a.`agent_response`
FROM (
  SELECT
    `window_end`,
    `service_name`,
    `tier`,
    `avg_latency_ms`,
    `expected_latency_ms`,
    `latency_upper_bound`,
    `traffic_count`,
    `expected_traffic_count`,
    `traffic_lower_bound`,
    `traffic_upper_bound`,
    `last_change`,
    `seconds_since_deploy`,
    `previous_version`,
    CASE
      WHEN `traffic_status` = 'LOW' THEN 'TRAFFIC_LOW'
      WHEN `traffic_status` = 'HIGH' THEN 'TRAFFIC_HIGH'
      ELSE 'LATENCY_HIGH'
    END AS `trigger`
  FROM `service_health` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
  WHERE `latency_status` = 'HIGH' OR `traffic_status` IN ('HIGH', 'LOW')
) h,
LATERAL TABLE(AI_RUN_AGENT(
  'health_agent',
  CONCAT(
    'SERVICE ', h.`service_name`, ' (', h.`tier`, ')\n',
    'Trigger: ', h.`trigger`, '\n',
    'Average Latency: ', CAST(ROUND(h.`avg_latency_ms`, 1) AS STRING), ' ms',
    '  Expected: ', CAST(ROUND(h.`expected_latency_ms`, 1) AS STRING), ' ms',
    '  Expected Upper Bound: ', CAST(ROUND(h.`latency_upper_bound`, 1) AS STRING), ' ms\n',
    'Traffic Count: ', CAST(h.`traffic_count` AS STRING),
    '  Expected Traffic Count: ', CAST(ROUND(h.`expected_traffic_count`, 0) AS STRING),
    '  Expected Band: ', CAST(ROUND(h.`traffic_lower_bound`, 0) AS STRING),
    ' to ', CAST(ROUND(h.`traffic_upper_bound`, 0) AS STRING), '\n',
    'Last Change: ', COALESCE(h.`last_change`, 'N/A'),
    '  Seconds Since Deploy: ', CAST(h.`seconds_since_deploy` AS STRING), '\n',
    'Previous Version: ', COALESCE(h.`previous_version`, 'N/A')
  )
)) AS a(`agent_status`, `agent_response`);
