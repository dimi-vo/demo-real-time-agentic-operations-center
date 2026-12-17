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
    h.`agent_input`,
    CAST(h.`window_end` AS STRING),
    'agent_logs'
  )) AS a(`agent_status`, `agent_response`)
) r;
