-- 4.3 Every payments anomaly to the health agent. Lab 4.3 is two INSERTs, one per use case
-- (D-072): web-gateway/07_insert_web_gateway_decisions.sql for web-gateway's error-rate breaches,
-- and this one for every window the ARIMA detector flags on payments, in latency or in traffic. It
-- reads service_health, where only payments has rows, and no other INSERT reads it, so no window
-- reaches two agents. It writes payments_decisions, payments' own decisions table (D-091), which
-- has no service_name: the table says the service (D-098). The agent is still told it, in its
-- input.
--
-- If a decision looks wrong: `uv run debug-agent --use-case payments` (D-093).
--
-- The trigger is worked out once, inside the agent's input (its trigger key), and the trigger
-- column reads it back from agent_input, so the column is exactly the trigger the agent was told.
-- Traffic comes first: a window whose traffic is flagged is a traffic problem, whatever latency
-- is doing, so it is TRAFFIC_LOW or TRAFFIC_HIGH, and a window is LATENCY_HIGH only when its
-- traffic is not flagged.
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
-- reads, next to the window. The LATERAL join hands agent_input to AI_RUN_AGENT,
-- and the outer SELECT writes it unchanged into payments_decisions' agent_input, so each decision
-- records exactly what the agent was given (D-093).
--
-- Same three levels as web-gateway/07_insert_web_gateway_decisions.sql, which explains the rest:
-- the filter sits below the LATERAL join (one agent call per anomalous row), the table is read
-- from the earliest offset (a start replays up to 24 hours of anomalies through the model,
-- D-071), the level that calls the agent strips a code fence from its JSON answer, the outer
-- SELECT reads each field once with JSON_VALUE (D-092), a target of N/A becomes a null target,
-- and the action is written as it parsed, a null one included: the readers take any action but
-- ROLLBACK, INVESTIGATE_UPSTREAM or OBSERVE as an invalid answer (D-097).
INSERT INTO `payments_decisions`
SELECT
  `window_end`,
  JSON_VALUE(`agent_input`, '$.trigger'),
  UPPER(TRIM(JSON_VALUE(`answer`, '$.action'))),
  NULLIF(TRIM(JSON_VALUE(`answer`, '$.target')), 'N/A'),
  TRIM(JSON_VALUE(`answer`, '$.reason')),
  `agent_input`,
  `raw_response`
FROM (
  SELECT
    h.`window_end`, h.`agent_input`,
    a.`agent_response` AS `raw_response`,
    REPLACE(REPLACE(a.`agent_response`, '```json', ''), '```', '') AS `answer`
  FROM (
    SELECT
      `window_end`,
      JSON_OBJECT(
        KEY 'service_name' VALUE `service_name`,
        KEY 'tier' VALUE `tier`,
        KEY 'trigger' VALUE CASE
          WHEN `traffic_status` = 'LOW' THEN 'TRAFFIC_LOW'
          WHEN `traffic_status` = 'HIGH' THEN 'TRAFFIC_HIGH'
          ELSE 'LATENCY_HIGH'
        END,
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
    FROM `service_health` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
    WHERE `latency_status` = 'HIGH' OR `traffic_status` IN ('HIGH', 'LOW')
  ) h,
  LATERAL TABLE(AI_RUN_AGENT(
    'health_agent',
    h.`agent_input`
  )) AS a(`agent_status`, `agent_response`)
) r;
