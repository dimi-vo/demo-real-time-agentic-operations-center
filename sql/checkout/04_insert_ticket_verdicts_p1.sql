-- 5.1 Every P1 ticket to the P1 ticket classifier, and its verdict into ticket_verdicts.
--
-- It reads support_tickets itself and keeps the P1s in a derived table below the LATERAL join,
-- the way 11_insert_checkout_decisions.sql keeps the HIGH verdicts, so the agent is called
-- once per P1, about 1.2 a minute once it has caught up, and a P2 or P3 ticket costs this lane
-- no call. 5.1.3, the non-P1 lane, takes the other tickets, with the opposite filter, in a
-- statement of its own: the P1s never wait behind the busier P2/P3 stream.
--
-- It reads from the earliest offset (D-071), so every P1 in the table gets a verdict, those
-- from before this INSERT started too: a start replays up to 24 hours of P1s through the model,
-- and so does starting it again after a stop.
--
-- Every verdict is written, LOW ones included, so the ops wall and `uv run evaluate` see each
-- one, not only the tickets that go on. The router (5.2) then sends the HIGH and the invalid
-- verdicts to ticket_triage and the LOW ones to ticket_backlog. The seven ticket columns are
-- copied as they came, so the router and the responder read one table without a join.
--
-- The agent reads the ticket as one JSON object, built with JSON_OBJECT (D-092): ticket_id,
-- source, priority, subject and description, each under its column's name. A null column goes in
-- as JSON null (JSON_OBJECT's default, NULL ON NULL), so the agent always gets a ticket to read.
-- The generator always sets all five.
--
-- The agent answers one JSON object too (D-092), parsed as the 4.3 INSERTs parse theirs (see
-- web-gateway/05_insert_web_gateway_decisions.sql): the innermost SELECT strips a ```json code
-- fence once, and the SELECT above it reads severity and reason with JSON_VALUE, the severity
-- upper-cased and trimmed, the reason trimmed, and is_valid, which says the call succeeded and the
-- answer is one JSON object and nothing else. The outer SELECT only decides: severity is the
-- parsed severity when is_valid and it is HIGH or LOW, and INVALID_CHECK_P1_TICKET_CLASSIFIER_OUTPUT
-- otherwise (a failed call, or an answer with any other text around the object), so it is never
-- null; the value names this lane's agent (D-093). raw_response always keeps the full answer.
--
-- Running it twice classifies every P1 twice. To start clean, run `uv run reset`: it deletes
-- every lab statement and drops the agents, so run 5.1.0 to 5.3.1 again in the order of their
-- numbers, each agent before its INSERT.
INSERT INTO `ticket_verdicts`
SELECT
  `event_time`, `ticket_id`, `source`, `service_name`, `priority`, `subject`, `description`,
  CASE
    WHEN `is_valid` AND `severity` IN ('HIGH', 'LOW') THEN `severity`
    ELSE 'INVALID_CHECK_P1_TICKET_CLASSIFIER_OUTPUT'
  END,
  `reason`,
  `raw_response`
FROM (
  SELECT
    r.`event_time`, r.`ticket_id`, r.`source`, r.`service_name`, r.`priority`, r.`subject`, r.`description`,
    UPPER(TRIM(JSON_VALUE(r.`answer`, '$.severity'))) AS `severity`,
    TRIM(JSON_VALUE(r.`answer`, '$.reason')) AS `reason`,
    (r.`agent_status` = 'SUCCESS' AND r.`answer` IS JSON OBJECT) AS `is_valid`,
    r.`agent_response` AS `raw_response`
  FROM (
    SELECT
      t.`event_time`, t.`ticket_id`, t.`source`, t.`service_name`, t.`priority`, t.`subject`, t.`description`,
      a.`agent_status`, a.`agent_response`,
      REPLACE(REPLACE(a.`agent_response`, '```json', ''), '```', '') AS `answer`
    FROM (
      SELECT *
      FROM `support_tickets` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
      WHERE `priority` = 'P1'
    ) t,
    LATERAL TABLE(AI_RUN_AGENT(
      'p1_ticket_classifier',
      JSON_OBJECT(
        KEY 'ticket_id' VALUE t.`ticket_id`,
        KEY 'source' VALUE t.`source`,
        KEY 'priority' VALUE t.`priority`,
        KEY 'subject' VALUE t.`subject`,
        KEY 'description' VALUE t.`description`
      )
    )) AS a(`agent_status`, `agent_response`)
  ) r
) p;
