-- 5.1 The second lane: every P2 and P3 ticket to the non-P1 ticket classifier, and its verdict
-- into ticket_verdicts.
--
-- Real service desks run two SLAs: the P1s get a dedicated, fast lane, which 5.1.2 feeds, and
-- everything else is screened too, because reporters sometimes file a real outage low. This is
-- that second lane: 5.1.2's INSERT with the opposite filter. It reads support_tickets itself
-- and keeps every ticket but the P1s (priority <> 'P1') in a derived table below the LATERAL
-- join, so each P2 or P3 costs one call to this agent and none to the P1 one, and the other way
-- round. It runs as a statement of its own, so the P1 lane, the one with the fast SLA, never
-- waits behind this busier stream: P2 and P3 are about 70 % of the tickets, about 2.8 calls a
-- minute once it has caught up, against about 1.2 for the P1s. The two lanes share the model
-- endpoint's rate limit.
--
-- It reads from the earliest offset (D-071), like every agent INSERT, so every P2 and P3 in the
-- table gets a verdict, those from before this INSERT started too: a start replays up to 24
-- hours of P2 and P3 tickets through the model, up to about 4,000 calls, and so does starting
-- it again after a stop or a reset. support_tickets keeps 24 hours, which bounds the replay,
-- and the model is Haiku.
--
-- Its verdicts go to ticket_verdicts beside the P1 lane's, so the router (5.2) reads both lanes
-- from one table, and the priority column tells which lane wrote a row. The responder (5.3)
-- answers the HIGH tickets from both lanes: it reads every HIGH verdict in ticket_triage,
-- whatever the ticket's priority.
--
-- The columns, the parsing and the input are the P1 lane's
-- (04_insert_ticket_verdicts_p1.sql says why): the ticket goes in as one JSON object, built with
-- JSON_OBJECT, a null column as JSON null; a ```json code fence is stripped and the answer parsed
-- once, with JSON_VALUE (D-092);
-- severity is the parsed severity when the call succeeded, the answer is one JSON object and
-- nothing else, and its severity is HIGH or LOW, and INVALID_CHECK_NON_P1_TICKET_CLASSIFIER_OUTPUT
-- otherwise, this lane's own value (D-093), so it is never null; raw_response always keeps the
-- full answer.
--
-- Running it twice classifies every P2 and P3 twice. To start clean, run `uv run reset`: it
-- deletes every lab statement and drops the agents, so run 5.1.0 to 5.3.1 again in the order
-- of their numbers, each agent before its INSERT.
INSERT INTO `ticket_verdicts`
SELECT
  `event_time`, `ticket_id`, `source`, `service_name`, `priority`, `subject`, `description`,
  CASE
    WHEN `is_valid` AND `severity` IN ('HIGH', 'LOW') THEN `severity`
    ELSE 'INVALID_CHECK_NON_P1_TICKET_CLASSIFIER_OUTPUT'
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
      WHERE `priority` <> 'P1'
    ) t,
    LATERAL TABLE(AI_RUN_AGENT(
      'non_p1_ticket_classifier',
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
