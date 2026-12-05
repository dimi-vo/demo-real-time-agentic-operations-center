-- 5.3 Every HIGH verdict to the ticket responder, and its recommendation into
-- checkout_decisions.
--
-- The filter on HIGH lives here, in a derived table below the LATERAL join, the way
-- web-gateway/05_insert_web_gateway_decisions.sql reads error_status = 'HIGH'. Lab 5.2's router
-- writes the HIGH and the INVALID verdicts to ticket_triage: INVALID goes there to fail safe, for
-- people to look at, but a failed classifier call gives the responder nothing to start from. So the
-- responder is called once per HIGH ticket, from both lanes, at any priority: about 0.6 a minute
-- for the P1s, and about 0.3 more for the P2 and P3 outages from the non-P1 lane. A customer
-- shouting about a discount code stops at the classifier, in ticket_backlog.
--
-- It reads ticket_triage from the earliest offset (D-071), so the HIGH verdicts written before
-- it started get a decision too: a start replays up to 24 hours of verdicts, one model call per
-- HIGH one, and so does starting it again after a stop.
--
-- checkout_decisions is the responder's own table (D-073): one decisions table per use case,
-- shaped by its input. Each row is the ticket as ticket_triage has it, its event_time, id,
-- source and subject, then the decision. D-068 had this INSERT write the table the two 4.3
-- INSERTs then shared, where a ticket decision had to fake their shape: the ticket's
-- time as a window end, an agent and a trigger that never changed, and a target that was
-- always null, because there is never a version or a replica count to give.
--
-- The ops wall and `uv run evaluate` read it; ops-sim never does. A correct metric decision
-- resolves its incident (D-065), but a ticket is about checkout, which never has an incident,
-- so nothing the responder answers changes the simulation.
--
-- The answer is parsed as in the 4.3 INSERTs (see web-gateway/05_insert_web_gateway_decisions.sql):
-- action is the Action line when the call succeeded and that line is one of the three actions, and
-- INVALID otherwise, so it is never null. raw_response always keeps the full answer.
-- The input ends with the classifier's reason, so the responder starts from why the ticket was
-- called HIGH. Its label, "Classifier said:", holds no "Reason:": the Reason regex takes the first
-- match, so if the model echoed its input, a label with "Reason:" in it would be parsed instead of
-- its own Reason line. That reason is null when the classifier's answer had no Reason line, and
-- CONCAT returns null when any argument is null, so it falls back to N/A, as the subject and the
-- description do in 5.1's two INSERTs.
INSERT INTO `checkout_decisions`
SELECT
  tr.`event_time`,
  tr.`ticket_id`,
  tr.`source`,
  tr.`subject`,
  CASE
    WHEN a.`agent_status` = 'SUCCESS'
      AND UPPER(TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Action:\*{0,2}\s*([^\n]+)', 1)))
          IN ('ROLLBACK', 'SCALE_OUT', 'INVESTIGATE_UPSTREAM')
      THEN UPPER(TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Action:\*{0,2}\s*([^\n]+)', 1)))
    ELSE 'INVALID'
  END,
  TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Reason:\*{0,2}\s*([\s\S]+?)$', 1)),
  a.`agent_response`
FROM (
  SELECT *
  FROM `ticket_triage` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
  WHERE `severity` = 'HIGH'
) tr,
LATERAL TABLE(AI_RUN_AGENT(
  'ticket_responder',
  CONCAT(
    'TICKET ', tr.`ticket_id`, ' from ', tr.`source`, '\n',
    'Priority: ', tr.`priority`, '\n',
    'Subject: ', COALESCE(tr.`subject`, 'N/A'), '\n',
    'Description: ', COALESCE(tr.`description`, 'N/A'), '\n',
    'Classifier said: ', COALESCE(tr.`reason`, 'N/A')
  )
)) AS a(`agent_status`, `agent_response`);
