-- Output table: ticket_verdicts (both classifiers' verdict on every ticket, append-only)
--
-- SINGLE SOURCE OF TRUTH for the ticket_verdicts schema. The platform team's Terraform
-- (platform-team/modules/workshop_stack/statements.tf) creates this table together with the
-- others, so it exists before section 5. Lab 5.1's two INSERTs write it, one per SLA lane
-- (D-089): the P1 classifier's answer for each P1 ticket, and the non-P1 classifier's for each
-- P2 and P3, one row per ticket. Lab 5.2's router reads it and sends each verdict on, the HIGH
-- and the invalid ones to ticket_triage and the LOW ones to ticket_backlog. ops-wall and
-- `uv run evaluate` read it too. (D-050, D-068, D-089)
--
-- One table for both lanes, written once per ticket, and routed afterwards: an INSERT has one
-- target, so routing inside the classifiers' INSERTs would take a second model call per
-- ticket (08_insert_ticket_triage_and_backlog.sql says why).
--
-- The seven ticket columns come first, copied from support_tickets, so the router and the responder
-- read one table without a join; priority tells which classifier wrote the row. Then the verdict:
-- severity is the classifier's answer as it parsed, HIGH or LOW, and null when the call failed or
-- the answer did not parse. Anything but HIGH or LOW, a null included, is an invalid verdict
-- (D-097): the router sends it to ticket_triage, so every verdict lands in exactly one queue, and
-- no INSERT has to check it; reason is the
-- classifier's explanation, which lab 5.3 passes on to the responder; raw_response keeps the full
-- answer. Nothing here says what the ticket really is: a truly HIGH one is in answer_key (D-076),
-- which no agent reads. A ticket here twice means a lane's filter leaks, so both classifiers judged
-- it, or an INSERT ran twice.
--
-- The same options as support_tickets, 1 ms watermark included. Read-uncommitted matters here:
-- Flink commits its sink transactions about once a minute, so a committed reader of this
-- table would see each verdict up to a minute late, and the router, and the responder after
-- it, would wait that long (D-063). Delete cleanup (not compaction) with 24h is what lets
-- `uv run reset` and `uv run reset-all` empty the topic with delete-records. One bucket keeps
-- the order. IF NOT EXISTS never changes an existing table: a changed DDL needs a DROP TABLE
-- first.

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
