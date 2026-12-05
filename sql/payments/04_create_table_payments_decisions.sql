-- Output table: payments_decisions (the health agent's decision on each payments anomaly, upsert)
--
-- SINGLE SOURCE OF TRUTH for the payments_decisions schema. The platform team's Terraform
-- (platform-team/modules/workshop_stack/statements.tf) creates this table up front. This step is
-- already done, then, and running it again is harmless: IF NOT EXISTS leaves the existing table as
-- it is. One agent writes it, in the second INSERT of lab 4.3 (05_insert_payments_decisions.sql):
-- the health agent's answer on each window the ARIMA detector flags on payments, in latency or in
-- traffic (service_health, lab 2.5). ops-sim, ops-wall and `uv run evaluate` read it. (D-050,
-- D-065, D-068, D-072, D-091)
--
-- One decisions table per use case, named after it (D-091): the release agent (lab 4.3) writes
-- web_gateway_decisions, the ticket responder (lab 5.3) checkout_decisions and the security
-- agent (lab 6.4) code_security_decisions. Until D-091 the two section 4 agents shared one
-- table, because both decide on a service window and answer in the same shape (D-073); with a
-- table each, `uv run reset --use-case payments` tombstones every key of this one and leaves
-- web-gateway's decisions alone. The two keep that shape column for column, which lets the
-- progress statement read them as one, so agent_name, trigger and service_name stay, though the
-- agent and the service are the same on every row here.
--
-- Deliberately small (D-034): what happened, who answered, what to do. Only a ROLLBACK
-- carries a target. The columns the agent read stay in `service_health` for the same
-- (service_name, window_end), where the dashboard and `uv run evaluate` join them, but the JSON
-- object built from them is kept here too, as agent_input, just before raw_response: exactly
-- what lab 4.3 handed AI_RUN_AGENT, so a decision can be read next to what its agent was given
-- (D-093). It may be null: an INSERT is positional, so a team's own INSERT must give the column
-- a value, but NULL will do.
--
-- `trigger` and `action` are quoted because they are reserved words in Flink SQL.
--
-- An upsert table, keyed by its two leading columns, window_end and service_name (D-076). Each
-- service has one agent (D-072), so the key names one decision, and running the 4.3 INSERT a
-- second time overwrites its decisions instead of adding a second copy. Confluent Cloud
-- wants the key columns first, so the key is the leading columns and no column moved, and
-- the 4.3 INSERT did not change. `uv run reset` writes a tombstone for every key, and Flink
-- reads a tombstone as a DELETE of its key, so whatever is computed from this table
-- downstream (the progress statement's score) takes those decisions back out.
-- 'value.fields-include' = 'all' keeps the key columns in the value too, so ops-sim, ops-wall
-- and `uv run evaluate` find every column in the value as before; a tombstone has no value,
-- so only a reader that acts on one decodes the key.
--
-- Delete cleanup (not compaction) with 24h stays, as on service_deployments: the upsert comes
-- from the changelog mode and the key, not from compaction, and `uv run reset-all` still
-- empties the topic with delete-records, which Kafka rejects on a compact-only topic.
-- Read-uncommitted, like the source tables. One bucket keeps the order. Not checked live:
-- whether Confluent Cloud accepts 'value.fields-include' and the key columns first.
--
-- IF NOT EXISTS never changes an existing table: a changed DDL needs a DROP TABLE first.

CREATE TABLE IF NOT EXISTS `payments_decisions` (
  `window_end` TIMESTAMP(3) NOT NULL COMMENT 'End of the service_health window the decision was made on',
  `service_name` STRING NOT NULL,
  `agent_name` STRING NOT NULL COMMENT 'health_agent',
  `trigger` STRING NOT NULL COMMENT 'LATENCY_HIGH, TRAFFIC_HIGH or TRAFFIC_LOW',
  `action` STRING NOT NULL COMMENT 'ROLLBACK, INVESTIGATE_UPSTREAM, OBSERVE, or INVALID_CHECK_HEALTH_AGENT_OUTPUT',
  `target` STRING COMMENT 'Version for a ROLLBACK, otherwise null',
  `reason` STRING COMMENT 'The agent explanation, one or two sentences',
  `agent_input` STRING COMMENT 'The JSON object the agent was given, as the INSERT passed it to AI_RUN_AGENT',
  `raw_response` STRING COMMENT 'The full agent answer, kept for debugging when parsing returns null',
  PRIMARY KEY (`window_end`, `service_name`) NOT ENFORCED
)
DISTRIBUTED BY (`window_end`, `service_name`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'delete',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'kafka.retention.time' = '24 h',
  'scan.startup.mode' = 'earliest-offset',
  'value.fields-include' = 'all',
  'value.format' = 'avro-registry'
);
