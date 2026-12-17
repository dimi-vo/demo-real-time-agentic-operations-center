INSERT INTO `checkout_decisions`
SELECT
  `event_time`,
  `ticket_id`,
  `source`,
  `subject`,
  UPPER(TRIM(JSON_VALUE(`answer`, '$.action'))),
  TRIM(JSON_VALUE(`answer`, '$.reason')),
  `agent_input`,
  `raw_response`
FROM (
  SELECT
    tr.`event_time`, tr.`ticket_id`, tr.`source`, tr.`subject`, tr.`agent_input`,
    a.`agent_response` AS `raw_response`,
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
    tr.`agent_input`,
    tr.`ticket_id`,
    'agent_logs'
  )) AS a(`agent_status`, `agent_response`)
) r;
