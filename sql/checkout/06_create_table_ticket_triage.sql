-- Output table: ticket_triage (the verdicts that need a look, HIGH or invalid, append-only)
--
-- SINGLE SOURCE OF TRUTH for the ticket_triage schema. The platform team's Terraform
-- (platform-team/modules/workshop_stack/statements.tf) creates this table together with the
-- others, so it exists before section 5. Lab 5.2's router writes it: every ticket_verdicts row
-- whose severity is not LOW, from either lane, P1 or not, one row per ticket. Lab 5.3 reads its
-- HIGH rows: the responder agent gets one call per ticket a classifier called HIGH, and writes
-- its decision to checkout_decisions. ops-wall and `uv run evaluate` read it too. (D-050, D-068,
-- D-073, D-089)
--
-- The queue people and the responder watch. HIGH is a real outage by a classifier's reading; an
-- invalid verdict, a call that failed or an answer that did not parse, comes here too, to fail
-- safe: it might be a real outage, so it belongs where someone looks, not in ticket_backlog, where
-- the router sends the LOW verdicts. Its severity is anything but HIGH or LOW, null when the call
-- failed or the answer did not parse (D-097). The responder skips the invalid rows (5.3 filters on
-- HIGH).
--
-- The columns are ticket_verdicts', copied as they are: the seven ticket columns, so the responder
-- reads one table without a join, then the verdict: severity, HIGH or an invalid verdict here, a
-- null included; reason, the classifier's explanation, which lab 5.3
-- passes on to the responder; raw_response, the full answer. Nothing here says what the ticket
-- really is: a truly HIGH one is in answer_key (D-076), which no agent reads.
--
-- The same options as ticket_verdicts, 1 ms watermark included. Read-uncommitted matters here
-- too: a committed reader would see each verdict up to a minute late, and the responder would
-- wait that long (D-063). Delete cleanup (not compaction) with 24h is what lets
-- `uv run reset` and `uv run reset-all` empty the topic with delete-records. One bucket keeps
-- the order. IF NOT EXISTS never changes an existing table: a changed DDL needs a DROP TABLE
-- first.

CREATE TABLE IF NOT EXISTS `ticket_triage` (
  `event_time` TIMESTAMP(3) COMMENT 'When the ticket was created, copied from ticket_verdicts',
  `ticket_id` STRING COMMENT 'The ticket id in its source: ZD-48215 for Zendesk, INC0041872 for ServiceNow',
  `source` STRING COMMENT 'Where the ticket was filed: ZENDESK or SERVICENOW',
  `service_name` STRING COMMENT 'The service the ticket is about: always checkout',
  `priority` STRING COMMENT 'P1, P2 or P3, as the reporter set it, copied from ticket_verdicts',
  `subject` STRING COMMENT 'The ticket subject line',
  `description` STRING COMMENT 'The ticket text: one to three sentences in English',
  `severity` STRING COMMENT 'The classifier verdict: HIGH, or an invalid verdict (anything but HIGH or LOW, null included); lab 5.2 routes LOW to ticket_backlog',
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
