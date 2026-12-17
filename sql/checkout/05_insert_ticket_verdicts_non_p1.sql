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
    ),
    t.`ticket_id`,
    'agent_logs'
  )) AS a(`agent_status`, `agent_response`)
) r;
