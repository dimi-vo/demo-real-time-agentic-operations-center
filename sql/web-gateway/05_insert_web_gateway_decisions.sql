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
-- web_gateway_decisions, web-gateway's own decisions table (D-091), which has no service_name: the
-- table says the service (D-098). The agent is still told it, in its input.
--
-- The filter sits in a derived table *below* the LATERAL join on purpose: the agent is
-- called once per HIGH row, not once per window. service_error_rate is read from the
-- earliest offset, so a start replays the table's history, up to 24 hours, through the
-- model: one call per HIGH row it holds, then the new ones as they come (D-071). After
-- `uv run reset`, which empties service_error_rate and drops the agents, the table fills
-- again as lab 2.2's INSERT replays; create the agents again (4.2) before you start this.
--
-- The agent reads the breach as one JSON object, built with JSON_OBJECT (D-092): each column
-- under its own name, and four values written here: service_name, always web-gateway, since
-- service_error_rate holds no other and has no such column (D-099); trigger, always
-- ERROR_RATE_HIGH; error_rate_pct, the error rate in percent to one decimal; and threshold_pct,
-- 25. A null
-- column, such as previous_version before the first deploy, goes in as JSON null (JSON_OBJECT's
-- default, NULL ON NULL), and the counts and the rate as JSON numbers.
--
-- The statement has three levels, each there because it names a value the level above uses
-- more than once (a SELECT cannot use a name it gives in its own list). The innermost, the one
-- with the filter, builds the object once, as agent_input, next to the window, the only other
-- column the levels above need (named, not added to a SELECT *). The LATERAL
-- join hands agent_input to AI_RUN_AGENT, and the outer SELECT writes it unchanged into
-- web_gateway_decisions' agent_input, so each decision records exactly what the agent was given
-- (D-093).
--
-- The agent answers one JSON object too (D-092). The model sometimes wraps it in a ```json code
-- fence despite the prompt (seen live on 2026-12-05: every answer fenced, every one invalid), so
-- the level that calls the agent strips the fence once, with two REPLACEs and no regex: answer is
-- the response without its ```json and ```, and raw_response the response as it came. The outer
-- SELECT reads each field of answer once, with JSON_VALUE, and writes it as it parsed: the action
-- upper-cased and trimmed, the target and the reason trimmed, and a target of N/A as null. A key
-- that is not there reads as null, and so does every key of an answer JSON_VALUE cannot parse: a
-- failed call, whose answer is Flink's error, or text before the object. Nothing here checks the
-- action against the agent's answers (D-097): the readers do. The progress statement, ops-sim,
-- the ops wall and `uv run evaluate` take any action but ROLLBACK or OBSERVE, a null one
-- included, as an invalid answer, and a wrong one. raw_response always keeps the full answer,
-- which says what went wrong.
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
    SELECT
      `window_end`,
      JSON_OBJECT(
        KEY 'service_name' VALUE 'web-gateway',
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
) r;
