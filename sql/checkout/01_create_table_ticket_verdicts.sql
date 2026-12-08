CREATE TABLE IF NOT EXISTS `ticket_verdicts` (
  `event_time` TIMESTAMP(3) COMMENT 'When the ticket was created, copied from support_tickets',
  `ticket_id` STRING COMMENT 'The ticket id in its source: ZD-48215 for Zendesk, INC0041872 for ServiceNow',
  `source` STRING COMMENT 'Where the ticket was filed: ZENDESK or SERVICENOW',
  `service_name` STRING COMMENT 'The service the ticket is about: always checkout',
  `priority` STRING COMMENT 'P1, P2 or P3, as the reporter set it: lab 5.1 writes the P1 rows from its P1 lane and the others from its non-P1 lane',
  `subject` STRING COMMENT 'The ticket subject line',
  `description` STRING COMMENT 'The ticket text: one to three sentences in English',
  `severity` STRING COMMENT 'The classifier verdict: HIGH or LOW; anything else, null included, is an invalid verdict, which lab 5.2 routes to ticket_triage',
  `reason` STRING COMMENT 'The classifier explanation, one or two sentences; lab 5.3 passes it to the responder',
  `raw_response` STRING COMMENT 'The full classifier answer, kept for debugging when parsing returns null',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'kafka.cleanup-policy' = 'delete',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'kafka.retention.time' = '24 h',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
