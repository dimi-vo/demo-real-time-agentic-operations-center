CREATE TABLE IF NOT EXISTS `checkout_decisions` (
  `event_time` TIMESTAMP(3) COMMENT 'When the ticket was created, copied from support_tickets',
  `ticket_id` STRING COMMENT 'The ticket id in its source: ZD-48215 for Zendesk, INC0041872 for ServiceNow',
  `source` STRING COMMENT 'Where the ticket was filed: ZENDESK or SERVICENOW',
  `subject` STRING COMMENT 'The ticket subject line',
  `action` STRING COMMENT 'The agent decision: ROLLBACK, SCALE_OUT or INVESTIGATE_UPSTREAM; anything else, null included, is an invalid answer',
  `reason` STRING COMMENT 'The agent explanation, one or two sentences',
  `agent_input` STRING COMMENT 'The JSON object the agent was given, as the INSERT passed it to AI_RUN_AGENT',
  `raw_response` STRING COMMENT 'The full agent answer, kept for debugging when parsing returns null',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND,
  PRIMARY KEY (`event_time`, `ticket_id`) NOT ENFORCED
)
DISTRIBUTED BY (`event_time`, `ticket_id`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'delete',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'kafka.retention.time' = '24 h',
  'scan.startup.mode' = 'earliest-offset',
  'value.fields-include' = 'all',
  'value.format' = 'avro-registry'
);
