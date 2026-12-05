-- 5.3 Every HIGH verdict to the ticket responder, and its recommendation into
-- checkout_decisions.
--
-- If a decision looks wrong: `uv run debug-agent --use-case checkout` (D-093).
--
-- The filter on HIGH lives here, in a derived table below the LATERAL join, the way
-- web-gateway/05_insert_web_gateway_decisions.sql reads error_status = 'HIGH'. Lab 5.2's router
-- writes the HIGH and the invalid verdicts to ticket_triage: an invalid one (a classifier's
-- INVALID_CHECK_..._OUTPUT value, D-093) goes there to fail safe, for people to look at, but a
-- failed classifier call gives the responder nothing to start from. So the responder is called
-- once per HIGH ticket, from both lanes, at any priority: about 0.6 a minute for the P1s, and
-- about 0.3 more for the P2 and P3 outages from the non-P1 lane. A customer
-- shouting about a discount code stops at the classifier, in ticket_backlog.
--
-- It reads ticket_triage from the earliest offset (D-071), so the HIGH verdicts written before
-- it started get a decision too: a start replays up to 24 hours of verdicts, one model call per
-- HIGH one, and so does starting it again after a stop.
--
-- checkout_decisions is the responder's own table (D-073): one decisions table per use case,
-- shaped by its input. Each row is the ticket as ticket_triage has it, its event_time, id,
-- source and subject, then the decision, what the responder was given and its full answer.
-- D-068 had this INSERT write the table the two 4.3 INSERTs then shared, where a ticket
-- decision had to fake their shape: the ticket's time as a window end, an agent and a trigger
-- that never changed, and a target that was always null, because there is never a version or a
-- replica count to give.
--
-- The ops wall and `uv run evaluate` read it; ops-sim never does. A correct metric decision
-- resolves its incident (D-065), but a ticket is about checkout, which never has an incident,
-- so nothing the responder answers changes the simulation.
--
-- The agent reads the ticket as one JSON object, built with JSON_OBJECT (D-092), as the
-- classifiers read it in 5.1: ticket_id, source, priority, subject and description, each under
-- its column's name, then the classifier's reason, so the responder starts from why the ticket
-- was called HIGH. That reason goes in as classifier_said, not reason, which is the key of the
-- responder's own answer: the input and the answer share no key, so the agent is never handed a
-- reason it could take for its own. A null column, such as the reason of a classifier answer that
-- had none, goes in as JSON null (JSON_OBJECT's default, NULL ON NULL).
--
-- The object is built once, in the derived table with the HIGH filter, as its column
-- agent_input, next to the ticket's event_time, id, source and subject, the only other columns
-- the levels above need (named, not added to a SELECT *). The LATERAL join hands that column to
-- AI_RUN_AGENT, and the levels above carry it unchanged into checkout_decisions' agent_input, so
-- each decision records exactly what the responder was given (D-093).
--
-- The agent answers one JSON object too (D-092), and the inner SELECT parses it once, as the 4.3
-- INSERTs do (see web-gateway/05_insert_web_gateway_decisions.sql): action and reason read with
-- JSON_VALUE, after the innermost SELECT has stripped a ```json code fence once, the action
-- upper-cased and trimmed, the reason trimmed, and is_valid, which says the call succeeded and the
-- answer is one JSON object and nothing else. The outer SELECT only decides: action is the parsed
-- action when is_valid and it is one of the three actions, and INVALID_CHECK_TICKET_RESPONDER_OUTPUT
-- otherwise (a failed call, or an answer with any other text around the object; D-093), so it is
-- never null. raw_response always keeps the full answer.
INSERT INTO `checkout_decisions`
SELECT
  `event_time`,
  `ticket_id`,
  `source`,
  `subject`,
  CASE
    WHEN `is_valid` AND `action` IN ('ROLLBACK', 'SCALE_OUT', 'INVESTIGATE_UPSTREAM') THEN `action`
    ELSE 'INVALID_CHECK_TICKET_RESPONDER_OUTPUT'
  END,
  `reason`,
  `agent_input`,
  `raw_response`
FROM (
  SELECT
    r.`event_time`, r.`ticket_id`, r.`source`, r.`subject`,
    UPPER(TRIM(JSON_VALUE(r.`answer`, '$.action'))) AS `action`,
    TRIM(JSON_VALUE(r.`answer`, '$.reason')) AS `reason`,
    (r.`agent_status` = 'SUCCESS' AND r.`answer` IS JSON OBJECT) AS `is_valid`,
    r.`agent_input`,
    r.`agent_response` AS `raw_response`
  FROM (
    SELECT
      tr.`event_time`, tr.`ticket_id`, tr.`source`, tr.`subject`, tr.`agent_input`,
      a.`agent_status`, a.`agent_response`,
      REPLACE(REPLACE(a.`agent_response`, '```json', ''), '```', '') AS `answer`
    FROM (
      SELECT
        `event_time`,
        `ticket_id`,
        `source`,
        `subject`,
        JSON_OBJECT(
          KEY 'ticket_id' VALUE `ticket_id`,
          KEY 'source' VALUE `source`,
          KEY 'priority' VALUE `priority`,
          KEY 'subject' VALUE `subject`,
          KEY 'description' VALUE `description`,
          KEY 'classifier_said' VALUE `reason`
        ) AS `agent_input`
      FROM `ticket_triage` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
      WHERE `severity` = 'HIGH'
    ) tr,
    LATERAL TABLE(AI_RUN_AGENT(
      'ticket_responder',
      tr.`agent_input`
    )) AS a(`agent_status`, `agent_response`)
  ) r
) p;
