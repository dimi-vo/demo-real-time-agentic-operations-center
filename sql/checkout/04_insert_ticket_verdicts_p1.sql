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
-- web-gateway/05_insert_web_gateway_decisions.sql): the level that calls the agent strips a
-- ```json code fence once, and the outer SELECT reads severity and reason with JSON_VALUE and
-- writes them as they parsed, the severity upper-cased and trimmed, the reason trimmed. An answer
-- JSON_VALUE cannot parse, a failed call among them, reads as null. Nothing here checks the
-- severity (D-097): any severity but HIGH or LOW, a null one included, is an invalid verdict, which
-- the router (5.2) sends to ticket_triage to fail safe, and which the ops wall and
-- `uv run evaluate` count as wrong. raw_response always keeps the full answer.
--
-- Running it twice classifies every P1 twice. To start clean, run `uv run reset`: it deletes
-- every lab statement and drops the agents, so run 5.1.0 to 5.3.1 again in the order of their
-- numbers, each agent before its INSERT.
INSERT INTO `ticket_verdicts`
SELECT
  `event_time`, `ticket_id`, `source`, `service_name`, `priority`, `subject`, `description`,
  UPPER(TRIM(JSON_VALUE(`answer`, '$.severity'))),
  TRIM(JSON_VALUE(`answer`, '$.reason')),
  `raw_response`
FROM (
  SELECT
    t.`event_time`, t.`ticket_id`, t.`source`, t.`service_name`, t.`priority`, t.`subject`, t.`description`,
    a.`agent_response` AS `raw_response`,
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
) r;
