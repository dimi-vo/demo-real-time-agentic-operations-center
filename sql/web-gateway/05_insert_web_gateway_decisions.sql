-- 4.3 Web-gateway's error-rate breaches to the release agent (D-067). Lab 4.3 is two INSERTs,
-- one per use case (D-072): this one for web-gateway, and payments/05_insert_payments_decisions.sql
-- for payments. Run this one first, in the order of the detection labs: lab 2.2's threshold before
-- the ARIMA labs.
--
-- It reads service_error_rate, lab 2.2's table, where only web-gateway has rows, and no other
-- INSERT reads it, so no window reaches two agents. The release agent rolls back a breach that
-- comes right after a DEPLOY with a previous version, and observes any other. It writes
-- web_gateway_decisions, web-gateway's own decisions table (D-091).
--
-- The filter sits in a derived table *below* the LATERAL join on purpose: the agent is
-- called once per HIGH row, not once per window. service_error_rate is read from the
-- earliest offset, so a start replays the table's history, up to 24 hours, through the
-- model: one call per HIGH row it holds, then the new ones as they come (D-071). After
-- `uv run reset`, which empties service_error_rate and drops the agents, the table fills
-- again as lab 2.2's INSERT replays; create the agents again (4.2) before you start this.
--
-- An agent that failed (status other than SUCCESS) or answered outside its allowed set
-- yields action = 'INVALID' (D-007); raw_response always keeps the full answer.
-- REGEXP_EXTRACT tolerates optional markdown bold (**Action:**) that models sometimes
-- emit despite the instruction.
INSERT INTO `web_gateway_decisions`
SELECT
  h.`window_end`,
  h.`service_name`,
  'release_agent',
  'ERROR_RATE_HIGH',
  CASE
    WHEN a.`agent_status` = 'SUCCESS'
      AND UPPER(TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Action:\*{0,2}\s*([^\n]+)', 1)))
          IN ('ROLLBACK', 'OBSERVE')
      THEN UPPER(TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Action:\*{0,2}\s*([^\n]+)', 1)))
    ELSE 'INVALID'
  END,
  NULLIF(TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Target:\*{0,2}\s*([^\n]+)', 1)), 'N/A'),
  TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Reason:\*{0,2}\s*([\s\S]+?)$', 1)),
  a.`agent_response`
FROM (
  SELECT *
  FROM `service_error_rate` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
  WHERE `error_status` = 'HIGH'
) h,
LATERAL TABLE(AI_RUN_AGENT(
  'release_agent',
  CONCAT(
    'SERVICE ', h.`service_name`, '\n',
    'Trigger: ERROR_RATE_HIGH\n',
    'Error Rate: ', CAST(ROUND(h.`error_rate` * 100, 1) AS STRING), ' %',
    '  Threshold: 25 %\n',
    'Errors: ', CAST(h.`error_count` AS STRING), ' of ', CAST(h.`traffic_count` AS STRING), ' requests\n',
    'Last Change: ', COALESCE(h.`last_change`, 'N/A'),
    '  Seconds Since Deploy: ', CAST(h.`seconds_since_deploy` AS STRING), '\n',
    'Previous Version: ', COALESCE(h.`previous_version`, 'N/A')
  )
)) AS a(`agent_status`, `agent_response`);
