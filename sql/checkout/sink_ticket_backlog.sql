-- Output table: ticket_backlog (the LOW verdicts, the tickets that can wait, append-only)
--
-- SINGLE SOURCE OF TRUTH for the ticket_backlog schema. The platform team's Terraform
-- (platform-team/modules/workshop_stack/statements.tf) creates this table together with the
-- others, so it exists before section 5. Lab 5.2's router writes it: every ticket_verdicts row
-- whose severity is LOW, from either lane, P1 or not, one row per ticket. No lab reads it: a
-- LOW ticket waits for the service desk in its normal SLA, and no agent spends a call on it.
-- `uv run evaluate` reads it, to check that the router put every verdict in exactly one queue.
-- (D-050, D-089)
--
-- The columns are ticket_verdicts', copied as they are, so the three ticket tables have one
-- shape and a reader can union them: the seven ticket columns, then the verdict. severity is
-- always LOW here, which is redundant, but it keeps that one shape; reason is the classifier's
-- explanation and raw_response its full answer. Nothing here says what the ticket really is: a
-- truly HIGH one is in answer_key (D-076), so a truly HIGH ticket in this table is an outage a
-- classifier missed.
--
-- The same options as ticket_verdicts, 5 s watermark included. Read-uncommitted, as on every
-- ticket table, so a reader sees each verdict without waiting about a minute for a Flink commit
-- (D-063). Delete cleanup (not compaction) with 24h is what lets `uv run reset` and
-- `uv run reset-all` empty the topic with delete-records. One bucket keeps the order. IF NOT
-- EXISTS never changes an existing table: a changed DDL needs a DROP TABLE first.

CREATE TABLE IF NOT EXISTS `ticket_backlog` (
  `event_time` TIMESTAMP(3) COMMENT 'When the ticket was created, copied from ticket_verdicts',
  `ticket_id` STRING COMMENT 'The ticket id in its source: ZD-48215 for Zendesk, INC0041872 for ServiceNow',
  `source` STRING COMMENT 'Where the ticket was filed: ZENDESK or SERVICENOW',
  `service_name` STRING COMMENT 'The service the ticket is about: always checkout',
  `priority` STRING COMMENT 'P1, P2 or P3, as the reporter set it, copied from ticket_verdicts',
  `subject` STRING COMMENT 'The ticket subject line',
  `description` STRING COMMENT 'The ticket text: one to three sentences in English',
  `severity` STRING NOT NULL COMMENT 'The classifier verdict: always LOW, since lab 5.2 routes only the LOW verdicts here',
  `reason` STRING COMMENT 'The classifier explanation, one or two sentences',
  `raw_response` STRING COMMENT 'The full classifier answer, kept for debugging when parsing returns null',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'kafka.cleanup-policy' = 'delete',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'kafka.message-timestamp-type' = 'create-time',
  'kafka.retention.time' = '24 h',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
