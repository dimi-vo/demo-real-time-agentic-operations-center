-- 5.1 Every P1 ticket to the P1 ticket classifier, and its verdict into ticket_verdicts.
--
-- It reads support_tickets itself and keeps the P1s in a derived table below the LATERAL join,
-- the way 5.3.1_insert_ticket_responder.sql keeps the HIGH verdicts, so the agent is called
-- once per P1, about 1.2 a minute once it has caught up, and a P2 or P3 ticket costs this lane
-- no call. 5.1.3, the non-P1 lane, takes the other tickets, with the opposite filter, in a
-- statement of its own: the P1s never wait behind the busier P2/P3 stream.
--
-- It reads from the earliest offset (D-071), so every P1 in the table gets a verdict, those
-- from before this INSERT started too: a start replays up to 24 hours of P1s through the model,
-- and so does starting it again after a stop.
--
-- Every verdict is written, LOW ones included, so the ops wall and `uv run evaluate` see each
-- one, not only the tickets that go on. The router (5.2) then sends the HIGH and INVALID
-- verdicts to ticket_triage and the LOW ones to ticket_backlog. The seven ticket columns are
-- copied as they came, so the router and the responder read one table without a join.
--
-- The answer is parsed as in the 4.3 INSERTs (see 4.3_insert_release_agent.sql): severity is
-- the Severity line when the call succeeded and that line says HIGH or LOW, and INVALID
-- otherwise, so it is never null. raw_response always keeps the full answer.
-- CONCAT returns null when any argument is null, and the agent would get no ticket to read,
-- so the subject and the description fall back to N/A, as Last Change does in 4.3. The
-- generator always sets both, and the id, the source and the priority too.
--
-- Running it twice classifies every P1 twice. To start clean, run
-- `uv run reset --use-case checkout`: it deletes every checkout statement and drops the three
-- agents, so run 5.1.0 to 5.3.1 again in the order of their numbers, each agent before its
-- INSERT.
INSERT INTO `ticket_verdicts`
SELECT
  t.`event_time`, t.`ticket_id`, t.`source`, t.`service_name`, t.`priority`, t.`subject`, t.`description`,
  CASE
    WHEN a.`agent_status` = 'SUCCESS'
      AND UPPER(TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Severity:\*{0,2}\s*([^\n]+)', 1)))
          IN ('HIGH', 'LOW')
      THEN UPPER(TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Severity:\*{0,2}\s*([^\n]+)', 1)))
    ELSE 'INVALID'
  END,
  TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Reason:\*{0,2}\s*([\s\S]+?)$', 1)),
  a.`agent_response`
FROM (
  SELECT *
  FROM `support_tickets` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
  WHERE `priority` = 'P1'
) t,
LATERAL TABLE(AI_RUN_AGENT(
  'p1_ticket_classifier',
  CONCAT(
    'TICKET ', t.`ticket_id`, ' from ', t.`source`, '\n',
    'Priority: ', t.`priority`, '\n',
    'Subject: ', COALESCE(t.`subject`, 'N/A'), '\n',
    'Description: ', COALESCE(t.`description`, 'N/A')
  )
)) AS a(`agent_status`, `agent_response`);
