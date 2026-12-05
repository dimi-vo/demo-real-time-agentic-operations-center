-- Output table: checkout_decisions (the ticket responder's decision on each HIGH ticket, upsert)
--
-- SINGLE SOURCE OF TRUTH for the checkout_decisions schema. The platform team's Terraform
-- (platform-team/modules/workshop_stack/statements.tf) creates this table together with the others,
-- so it exists before section 5. This step is already done, then, and running it again is harmless:
-- IF NOT EXISTS leaves the existing table as it is. Lab 5.3 writes it: the responder agent's answer
-- for each ticket_triage row a classifier called HIGH, one row per ticket. ops-wall and
-- `uv run evaluate` read it. ops-sim does not: a ticket is about checkout, which never has an
-- incident, so nothing the responder answers changes the simulation. (D-050, D-068, D-073)
--
-- Its own table, one per use case, shaped by its input (D-073) and named after the use case
-- (D-091). D-068 had the responder write the table the two section 4 agents then shared,
-- and a ticket row had to fake their shape: the ticket's time as a window end, an agent
-- and a trigger that never changed, a target that was always null, and every reader had to tell
-- the two kinds of row apart. The security agent got its own code_security_decisions for the
-- same reason (D-070).
--
-- The ticket comes first, copied from ticket_triage: enough to say which ticket, from where, about
-- what, without a join. Not service_name (always checkout), and not the priority, the description
-- or the classifier's reason as columns, which ticket_triage holds for the same ticket_id: the ops
-- wall and `uv run evaluate` know each ticket's priority from support_tickets (D-089). Then the
-- decision: action is ROLLBACK, SCALE_OUT or INVESTIGATE_UPSTREAM when the call succeeded and the
-- answer parsed to one of them, and INVALID_CHECK_TICKET_RESPONDER_OUTPUT otherwise (D-093; never
-- null, like ticket_triage.severity); reason is the responder's explanation; agent_input is the
-- JSON object the responder was given, exactly as lab 5.3 handed it to AI_RUN_AGENT, the priority,
-- the description and the classifier's reason among its keys (D-093); raw_response keeps the full
-- answer. agent_input may be null: an INSERT is positional, so a team's own INSERT must give the
-- column a value, but NULL will do. Nothing here says what the ticket really called for: that is
-- in answer_key (D-076), which no agent reads.
--
-- No Real-Time Context Engine, unlike code_security_decisions: nothing asks about the ticket
-- decisions over MCP, so Terraform turns none on for this topic (D-073).
--
-- An upsert table, keyed by its two leading columns, event_time and ticket_id (D-076): one
-- decision per ticket, and the ticket's own event_time never changes, so running lab 5.3 a
-- second time overwrites its decisions instead of adding a second copy. Confluent Cloud
-- wants the key columns first, so the key is the leading columns and no column moved, and
-- lab 5.3 did not change. The key makes event_time and ticket_id NOT NULL, as Flink does for
-- every primary-key column (service_deployments' service_name too): ticket_triage always has
-- both, and a null one would fail the INSERT. `uv run reset` writes a tombstone for every key,
-- and Flink reads a tombstone as a DELETE of its key, so whatever is computed from this table
-- downstream (the progress statement's score) takes those decisions back out.
-- 'value.fields-include' = 'all' keeps the key columns in the value too, so ops-wall and
-- `uv run evaluate` find every column in the value as before; a tombstone has no value, so
-- only a reader that acts on one decodes the key.
--
-- Otherwise the options of ticket_triage, 5 s watermark included. Read-uncommitted matters
-- here too: a committed reader would see each decision up to a minute late (D-063), and the
-- wall, which reads a record's Kafka timestamp as the moment the responder's run ended, would
-- draw it that much later. Delete cleanup (not compaction) with 24h stays, as on
-- service_deployments: the upsert comes from the changelog mode and the key, not from
-- compaction, and `uv run reset-all` still empties the topic with delete-records, which Kafka
-- rejects on a compact-only topic. One bucket keeps the order. Not checked live: whether
-- Confluent Cloud accepts 'value.fields-include' and the key columns first. IF NOT EXISTS
-- never changes an existing table: a changed DDL needs a DROP TABLE first, and D-076 changed
-- it (platform-team/per-developer/README.md).

CREATE TABLE IF NOT EXISTS `checkout_decisions` (
  `event_time` TIMESTAMP(3) COMMENT 'When the ticket was created, copied from ticket_triage',
  `ticket_id` STRING COMMENT 'The ticket id in its source: ZD-48215 for Zendesk, INC0041872 for ServiceNow',
  `source` STRING COMMENT 'Where the ticket was filed: ZENDESK or SERVICENOW',
  `subject` STRING COMMENT 'The ticket subject line',
  `action` STRING NOT NULL COMMENT 'The responder decision: ROLLBACK, SCALE_OUT or INVESTIGATE_UPSTREAM, or INVALID_CHECK_TICKET_RESPONDER_OUTPUT when the call failed or the answer did not parse',
  `reason` STRING COMMENT 'The responder explanation, one or two sentences',
  `agent_input` STRING COMMENT 'The JSON object the responder was given, as the INSERT passed it to AI_RUN_AGENT',
  `raw_response` STRING COMMENT 'The full responder answer, kept for debugging when parsing returns null',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND,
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
