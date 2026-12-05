-- Score table: progress (the running score, one row per use case, upsert)
--
-- SINGLE SOURCE OF TRUTH for the progress schema. The platform team's Terraform
-- (platform-team/modules/workshop_stack/statements.tf) creates this table and then starts the
-- INSERT in sql/insert_progress.sql, which keeps it filled from answer_key and the four decision
-- tables. Both run in every environment, not behind deploy_labs: the score belongs to the
-- platform, like the tables, and no lab writes it. ops-wall reads it for its score table. (D-076)
--
-- One row per service_name of answer_key: web-gateway, payments, checkout and code-security.
-- There is no Total row; the wall adds the four up. Over everything the topics hold, each row
-- counts:
-- - anomalies: the anomalies in answer_key, each counted once, by its first record (ended_at
--   NULL). It is an exact count, not a judgment, so it includes the few still in flight.
-- - correct: anomalies whose decision has the expected action. The trigger is ignored: on
--   payments the action already implies it. A PATCH is correct only if the patch did not fail.
-- - wrong_action: anomalies whose decision has another action. An agent's invalid answer, its
--   INVALID_CHECK_..._OUTPUT value (D-093), counts here, and so do OBSERVE on an incident and a
--   PATCH whose patch_status is FAILED: the patch agent was unreachable, and the wall's Issues
--   panel already counts that as missed.
-- - false_alarms: decisions that match no anomaly and do something: ROLLBACK,
--   INVESTIGATE_UPSTREAM, SCALE_OUT or PATCH. OBSERVE and DISMISS are "no action", and OBSERVE
--   is the right answer to the detector's own false alarm (D-032). An INVALID_CHECK_..._OUTPUT
--   value is a failed call or an answer that did not parse, so it does nothing either.
-- An anomaly has at most one decision, and a later decision on the same anomaly counts nowhere
-- (the INSERT's header says how they are matched). A perfect score is correct = anomalies, with
-- zeros elsewhere.
--
-- No missed column. The INSERT's joins have no clock, so they can't tell an anomaly that was
-- missed from one not answered yet: anomalies - correct - wrong_action is both. No updated_at
-- column either. Flink has no value for it that stays right while rows are retracted
-- (CURRENT_TIMESTAMP is not deterministic in an updating pipeline), and the record's Kafka
-- timestamp already says when the row was last written.
--
-- An upsert table, keyed by service_name, so each new count replaces the last one. The INSERT
-- is an aggregation that retracts: when `uv run reset` writes a tombstone for every decision
-- (D-076), Flink reads each one as a DELETE and takes that decision back out of the counts, so
-- each row falls to its anomalies with zeros elsewhere, then climbs again as the replayed
-- decisions come in. 'value.fields-include' = 'all' keeps service_name in the value too, so a
-- reader finds every column there; a tombstone has no value, so only a reader that acts on one
-- decodes the key. The counts are INT NOT NULL, the type SUM gives over the INSERT's 0s and 1s.
--
-- Terraform owns the INSERT, and `uv run reset` never touches it or this table: reset deletes
-- only the statements that write the eight lab output tables or name a lab agent, tool or
-- connection, and empties or tombstones only those tables. `uv run reset-all` deletes the
-- INSERT with every other running statement and empties this topic too; the platform team's
-- next apply starts the INSERT again (platform-team/per-developer/README.md).
--
-- Delete cleanup (not compaction) with 24h, as on the decision tables: the upsert comes from the
-- changelog mode and the key, not from compaction, and `uv run reset-all` empties the topic with
-- delete-records, which Kafka rejects on a compact-only topic. A row is rewritten whenever its
-- counts change, and ops-sim adds anomalies all day, so 24 h retention never expires a live row.
-- Read-uncommitted, like the other tables. One bucket keeps the order. No watermark: nothing
-- reads this table by event time. Not checked live: whether Confluent Cloud accepts
-- 'value.fields-include' and the key column first. IF NOT EXISTS never changes an existing
-- table: a changed DDL needs a DROP TABLE first.

CREATE TABLE IF NOT EXISTS `progress` (
  `service_name` STRING NOT NULL COMMENT 'The use case this row scores, as answer_key names it: web-gateway, payments, checkout or code-security',
  `anomalies` INT NOT NULL COMMENT 'Anomalies in answer_key, each counted once by its first record, answered or not',
  `correct` INT NOT NULL COMMENT 'Anomalies whose decision has the expected action; a PATCH only if the patch did not fail',
  `wrong_action` INT NOT NULL COMMENT 'Anomalies whose decision has another action: an INVALID_CHECK_<AGENT>_OUTPUT value, OBSERVE on an incident, or a PATCH whose patch failed',
  `false_alarms` INT NOT NULL COMMENT 'Decisions that match no anomaly and do something: ROLLBACK, INVESTIGATE_UPSTREAM, SCALE_OUT or PATCH',
  PRIMARY KEY (`service_name`) NOT ENFORCED
)
DISTRIBUTED BY (`service_name`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'delete',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'kafka.retention.time' = '24 h',
  'scan.startup.mode' = 'earliest-offset',
  'value.fields-include' = 'all',
  'value.format' = 'avro-registry'
);
