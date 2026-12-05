-- 4.3 Web-gateway's error-rate breaches to the release agent (D-067). Lab 4.3 is two INSERTs,
-- one per use case (D-072): this one for web-gateway, and payments/05_insert_payments_decisions.sql
-- for payments. Run this one first, in the order of the detection labs: lab 2.2's threshold before
-- the ARIMA labs.
--
-- If a decision looks wrong: `uv run debug-agent --use-case web-gateway` (D-093).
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
-- The agent reads the breach as one JSON object, built with JSON_OBJECT (D-092): each column
-- under its own name, and three values worked out here: trigger, always ERROR_RATE_HIGH;
-- error_rate_pct, the error rate in percent to one decimal; and threshold_pct, 25. A null
-- column, such as previous_version before the first deploy, goes in as JSON null (JSON_OBJECT's
-- default, NULL ON NULL), and the counts and the rate as JSON numbers.
--
-- The object is built once, in the derived table with the filter, as its column agent_input,
-- next to the window and the service, the only other columns the levels above need (named, not
-- added to a SELECT *). The LATERAL join hands that column to AI_RUN_AGENT, and the levels
-- above carry it unchanged into web_gateway_decisions' agent_input, so each decision records
-- exactly what the agent was given (D-093).
--
-- The agent answers one JSON object too (D-092). The model sometimes wraps it in a ```json code
-- fence despite the prompt (seen live on 2026-12-05: every answer fenced, every one invalid), so
-- the innermost SELECT strips the fence once, with two REPLACEs and no regex: answer is the
-- response without its ```json and ```. The SELECT above it parses answer once: each field read
-- with JSON_VALUE, the action upper-cased and trimmed, the target and the reason trimmed, and a
-- target of N/A read as null. A key that is not there reads as null. is_valid says the call
-- succeeded and answer is one JSON object and nothing else: an answer with any other text around
-- the object is not, and goes the way of a failed call. The outer SELECT only decides: action is the parsed action when is_valid and it
-- is ROLLBACK or OBSERVE, and INVALID_CHECK_RELEASE_AGENT_OUTPUT otherwise (D-007), so it is never
-- null. The value names the agent whose output to check, whatever the cause (D-093).
-- raw_response always keeps the full answer.
INSERT INTO `web_gateway_decisions`
SELECT
  `window_end`,
  `service_name`,
  'release_agent',
  'ERROR_RATE_HIGH',
  CASE
    WHEN `is_valid` AND `action` IN ('ROLLBACK', 'OBSERVE') THEN `action`
    ELSE 'INVALID_CHECK_RELEASE_AGENT_OUTPUT'
  END,
  `target`,
  `reason`,
  `agent_input`,
  `raw_response`
FROM (
  SELECT
    r.`window_end`, r.`service_name`,
    UPPER(TRIM(JSON_VALUE(r.`answer`, '$.action'))) AS `action`,
    NULLIF(TRIM(JSON_VALUE(r.`answer`, '$.target')), 'N/A') AS `target`,
    TRIM(JSON_VALUE(r.`answer`, '$.reason')) AS `reason`,
    (r.`agent_status` = 'SUCCESS' AND r.`answer` IS JSON OBJECT) AS `is_valid`,
    r.`agent_input`,
    r.`agent_response` AS `raw_response`
  FROM (
    SELECT
      h.`window_end`, h.`service_name`, h.`agent_input`,
      a.`agent_status`, a.`agent_response`,
      REPLACE(REPLACE(a.`agent_response`, '```json', ''), '```', '') AS `answer`
    FROM (
      SELECT
        `window_end`,
        `service_name`,
        JSON_OBJECT(
          KEY 'service_name' VALUE `service_name`,
          KEY 'trigger' VALUE 'ERROR_RATE_HIGH',
          KEY 'error_rate_pct' VALUE ROUND(`error_rate` * 100, 1),
          KEY 'threshold_pct' VALUE 25,
          KEY 'error_count' VALUE `error_count`,
          KEY 'traffic_count' VALUE `traffic_count`,
          KEY 'last_change' VALUE `last_change`,
          KEY 'seconds_since_deploy' VALUE `seconds_since_deploy`,
          KEY 'previous_version' VALUE `previous_version`
        ) AS `agent_input`
      FROM `service_error_rate` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
      WHERE `error_status` = 'HIGH'
    ) h,
    LATERAL TABLE(AI_RUN_AGENT(
      'release_agent',
      h.`agent_input`
    )) AS a(`agent_status`, `agent_response`)
  ) r
) p;
