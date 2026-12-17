INSERT INTO `web_gateway_decisions`
SELECT
  `window_end`,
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
    SELECT /*+ STATE_TTL('e'='1h', 'w'='1h') */
      e.`window_end`,
      JSON_OBJECT(
        KEY 'service_name' VALUE 'web-gateway',
        KEY 'trigger' VALUE 'ERROR_RATE_HIGH',
        KEY 'error_rate_pct' VALUE ROUND(e.`error_rate` * 100, 1),
        KEY 'threshold_pct' VALUE 25,
        KEY 'error_count' VALUE e.`error_count`,
        KEY 'traffic_count' VALUE e.`traffic_count`,
        KEY 'last_change' VALUE e.`last_change`,
        KEY 'previous_version' VALUE e.`previous_version`,
        KEY 'log_lines' VALUE w.`log_lines`
      ) AS `agent_input`
    FROM `service_error_rate` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ e
    JOIN `web_gateway_log_windows` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ w
      ON e.`window_end` = w.`window_end`
    WHERE e.`error_status` = 'HIGH'
  ) h,
  LATERAL TABLE(AI_RUN_AGENT(
    'release_agent',
    h.`agent_input`,
    CAST(h.`window_end` AS STRING),
    'agent_logs'
  )) AS a(`agent_status`, `agent_response`)
) r;
