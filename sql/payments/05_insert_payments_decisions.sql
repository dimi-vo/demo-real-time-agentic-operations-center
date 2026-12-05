-- 4.3 Every payments anomaly to the health agent. Lab 4.3 is two INSERTs, one per use case
-- (D-072): web-gateway/05_insert_web_gateway_decisions.sql for web-gateway's error-rate breaches,
-- and this one for every window the ARIMA detector flags on payments, in latency or in traffic. It
-- reads service_health, where only payments has rows, and no other INSERT reads it, so no window
-- reaches two agents. It writes payments_decisions, payments' own decisions table (D-091).
--
-- If a decision looks wrong: `uv run debug-agent --use-case payments` (D-093).
--
-- The trigger is worked out once, in the innermost derived table, and goes both into the agent's
-- input (its trigger key) and into the trigger column. Traffic comes first: a window whose
-- traffic is flagged is a traffic problem, whatever latency is doing, so it is TRAFFIC_LOW or
-- TRAFFIC_HIGH, and a window is LATENCY_HIGH only when its traffic is not flagged. That derived
-- table names the columns the agent reads, then the trigger, rather than adding it to a
-- SELECT *.
--
-- The input has one shape for every trigger: one JSON object, built with JSON_OBJECT (D-092),
-- each column under its own name: the service and its tier, the trigger, the latency with its
-- forecast and upper bound, the request count with its forecast and band, and the last change.
-- The latencies are rounded to one decimal and the request forecast and band to whole
-- requests, and go in as JSON numbers. The two detectors share their configuration and their
-- windows (lab 2.5), so they warm up together, and a flagged row has every forecast and bound
-- set. A null column, such as previous_version before the first deploy, goes in as JSON null
-- (JSON_OBJECT's default, NULL ON NULL).
--
-- The object is built once, as the column agent_input of the derived table the LATERAL join
-- reads, next to the window, the service and the trigger. That derived table sits on the one
-- that works out the trigger, because a SELECT cannot use a name it gives in its own list. The
-- LATERAL join hands agent_input to AI_RUN_AGENT, and the levels above carry it unchanged into
-- payments_decisions' agent_input, so each decision records exactly what the agent was given
-- (D-093).
--
-- Same shape as web-gateway/05_insert_web_gateway_decisions.sql, which explains the rest: the
-- filter sits below the LATERAL join (one agent call per anomalous row), the table is read from the
-- earliest offset (a start replays up to 24 hours of anomalies through the model, D-071), the
-- innermost SELECT strips a code fence from the agent's JSON answer and the one above it parses
-- it once with JSON_VALUE (D-092), a target of N/A becomes a null target, and a failed, unparsable
-- or out-of-set answer becomes INVALID_CHECK_HEALTH_AGENT_OUTPUT, the health agent's own value
-- (D-093).
INSERT INTO `payments_decisions`
SELECT
  `window_end`,
  `service_name`,
  'health_agent',
  `trigger`,
  CASE
    WHEN `is_valid` AND `action` IN ('ROLLBACK', 'INVESTIGATE_UPSTREAM', 'OBSERVE') THEN `action`
    ELSE 'INVALID_CHECK_HEALTH_AGENT_OUTPUT'
  END,
  `target`,
  `reason`,
  `agent_input`,
  `raw_response`
FROM (
  SELECT
    r.`window_end`, r.`service_name`, r.`trigger`,
    UPPER(TRIM(JSON_VALUE(r.`answer`, '$.action'))) AS `action`,
    NULLIF(TRIM(JSON_VALUE(r.`answer`, '$.target')), 'N/A') AS `target`,
    TRIM(JSON_VALUE(r.`answer`, '$.reason')) AS `reason`,
    (r.`agent_status` = 'SUCCESS' AND r.`answer` IS JSON OBJECT) AS `is_valid`,
    r.`agent_input`,
    r.`agent_response` AS `raw_response`
  FROM (
    SELECT
      h.`window_end`, h.`service_name`, h.`trigger`, h.`agent_input`,
      a.`agent_status`, a.`agent_response`,
      REPLACE(REPLACE(a.`agent_response`, '```json', ''), '```', '') AS `answer`
    FROM (
      SELECT
        `window_end`,
        `service_name`,
        `trigger`,
        JSON_OBJECT(
          KEY 'service_name' VALUE `service_name`,
          KEY 'tier' VALUE `tier`,
          KEY 'trigger' VALUE `trigger`,
          KEY 'avg_latency_ms' VALUE ROUND(`avg_latency_ms`, 1),
          KEY 'expected_latency_ms' VALUE ROUND(`expected_latency_ms`, 1),
          KEY 'latency_upper_bound' VALUE ROUND(`latency_upper_bound`, 1),
          KEY 'traffic_count' VALUE `traffic_count`,
          KEY 'expected_traffic_count' VALUE ROUND(`expected_traffic_count`, 0),
          KEY 'traffic_lower_bound' VALUE ROUND(`traffic_lower_bound`, 0),
          KEY 'traffic_upper_bound' VALUE ROUND(`traffic_upper_bound`, 0),
          KEY 'last_change' VALUE `last_change`,
          KEY 'seconds_since_deploy' VALUE `seconds_since_deploy`,
          KEY 'previous_version' VALUE `previous_version`
        ) AS `agent_input`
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
      ) s
    ) h,
    LATERAL TABLE(AI_RUN_AGENT(
      'health_agent',
      h.`agent_input`
    )) AS a(`agent_status`, `agent_response`)
  ) r
) p;
