-- 4.3 Web-gateway's error-rate breaches to the release agent (D-067, D-102). Lab 4.3 is two
-- INSERTs, one per use case (D-072): this one for web-gateway, and
-- payments/05_insert_payments_decisions.sql for payments. Run this one first, in the order of the
-- detection labs: lab 2.2's threshold before the ARIMA labs. The log-windows INSERT
-- (04_insert_web_gateway_log_windows.sql) must be running first: this statement joins its rows.
--
-- If a decision looks wrong: `uv run debug-agent --use-case web-gateway` (D-093).
--
-- It reads service_error_rate, lab 2.2's table, where only web-gateway has rows, and joins each
-- HIGH row to its window's log lines (web_gateway_log_windows, lab 4.3, D-102) on window_end. No
-- other INSERT reads service_error_rate, so no window reaches two agents. The release agent rolls
-- back a breach whose log lines show exceptions from web-gateway code after a DEPLOY with a
-- previous version, and observes any other, including a network fault, whose log lines are all
-- INFO (D-102). It writes web_gateway_decisions, web-gateway's own decisions table (D-091), which
-- has no service_name: the table says the service (D-098). The agent is still told it, in its input.
--
-- The join is a regular equi-join on window_end (D-102). It needs no watermark: when a HIGH row
-- and its log-window row have arrived, whatever the order, the join emits once. A regular join
-- keeps every row it has seen, so the STATE_TTL hint drops each side's rows an hour after they
-- arrive (processing time): the two rows of a window arrive seconds apart, and an hour also
-- covers starting the log-windows INSERT late. Without it Confluent Cloud warns
-- HIGH_STATE_OPERATOR_WITHOUT_TTL. An interval join, or a temporal join on the log windows (keyed
-- by a constant service_name, versioned by window_end), would also work, but both wait on
-- watermarks and the temporal join needs one on window_end in both tables; the regular join is
-- the simplest. INNER, so a breach is handed to the agent only once its log window is present,
-- which it always is (two log lines a second). Confirm on Confluent Cloud Flink that the join
-- runs and emits one row per breach (D-102).
--
-- The filter sits in a derived table *below* the LATERAL join on purpose: the agent is
-- called once per HIGH row, not once per window. Both tables are read from the
-- earliest offset, so a start replays the history, up to 24 hours, through the
-- model: one call per HIGH row it holds, then the new ones as they come (D-071). After
-- `uv run reset`, which empties service_error_rate and web_gateway_log_windows and drops the
-- agents, both tables fill again as lab 2.2's and lab 4.3's INSERTs replay; create the agents
-- again (4.2) before you start this.
--
-- The agent reads the breach as one JSON object, built with JSON_OBJECT (D-092): each column
-- under its own name, and five values written here: service_name, always web-gateway, since
-- service_error_rate holds no other and has no such column (D-099); trigger, always
-- ERROR_RATE_HIGH; error_rate_pct, the error rate in percent to one decimal; threshold_pct, 25;
-- and log_lines, the window's log from web_gateway_log_windows (D-102). A null
-- column, such as previous_version before the first deploy, goes in as JSON null (JSON_OBJECT's
-- default, NULL ON NULL), and the counts and the rate as JSON numbers.
--
-- The statement has three levels, each there because it names a value the level above uses
-- more than once (a SELECT cannot use a name it gives in its own list). The innermost, the one
-- with the join and the filter, builds the object once, as agent_input, next to the window, the
-- only other column the levels above need (named, not added to a SELECT *). The LATERAL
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
    h.`agent_input`
  )) AS a(`agent_status`, `agent_response`)
) r;
