-- Source table: answer_key (simulator ground truth for every use case, append-only)
--
-- SINGLE SOURCE OF TRUTH for the answer_key schema. The platform team's Terraform
-- (platform-team/modules/workshop_stack/statements.tf) creates this table; the generator (opsgen)
-- writes to it, and the progress statement, the dashboard (ops-wall) and `uv run evaluate`
-- read from it. The .avsc copy in schemas/ is for --dry-run and the schema-vs-DDL drift test
-- only (tests/test_schema_vs_ddl.py), never for live serialization.
--
-- FOR THE PROGRESS STATEMENT, THE WALL AND EVALUATE ONLY; NO LAB AND NO AGENT READS IT. The
-- simulator knows what it injected and what each ticket and finding really calls for; the
-- detector and the agents must work it out. One topic holds the truth for every use case
-- (D-076; it replaces service_incidents, ticket_answer_key and cve_answer_key): one record for
-- everything that should reach its use case's decisions table, with the action it should get
-- there. That is every injected incident (web-gateway and payments), every truly HIGH ticket
-- (at any priority, D-089) and every critical finding (CVSS 9.0 or more), PATCH and DISMISS
-- alike, since each one reaches patch_decisions.
--
-- Anomalies only, so a record's absence says the item is a negative: a ticket with no record
-- is LOW, and a finding with no record is not critical (which cve_scans shows too). The
-- generator writes a ticket's or a finding's record on the same tick as its support_tickets or
-- cve_scans record, so the absence is reliable within a second.
--
-- Two records per incident, tied by trace_id: one when degradation starts (ended_at NULL) and
-- one when it ends (ended_at set), so the wall can still draw an incident that a correct
-- answer ended early (D-065). deadline is fixed when the incident starts, from the engine's
-- cap, and does not move when an agent ends it early. Tickets and findings get one record each.
--
-- trace_id is the anomaly's own id. Incident ids and ServiceNow ticket ids share the INC
-- prefix (INC0042, INC0041872), but every reader matches within a service_name, so they never
-- collide.
--
-- Append-only so the history can be replayed. No key columns: the generator sends the raw
-- trace_id string as the message key, and trace_id stays in the value. (DISTRIBUTED BY HASH
-- would make it a key column, which Confluent Cloud registers as an Avro key the generator
-- doesn't write; one bucket keeps the order anyway.)
--
-- delete retention (not compaction) with 24h matches service_metrics: an
-- append-only log is never compacted, and 24h caps storage per attendee.

CREATE TABLE IF NOT EXISTS `answer_key` (
  `event_time` TIMESTAMP(3) COMMENT 'When this record was written; also the Kafka record timestamp',
  `trace_id` STRING COMMENT 'The anomaly id: an incident_id (INC0042), a ticket_id (ZD-48215, INC0041872) or a finding_id (SCAN-000123)',
  `service_name` STRING COMMENT 'The key of the score: web-gateway or payments for an incident, checkout for a ticket, code-security for a finding',
  `anomaly_type` STRING COMMENT 'BAD_DEPLOY_ERRORS on web-gateway, BAD_DEPLOY or UPSTREAM_DROP on payments, HIGH_TICKET or CRITICAL_FINDING',
  `expected_action` STRING COMMENT 'What its decision should be: ROLLBACK or INVESTIGATE_UPSTREAM for an incident; ROLLBACK, SCALE_OUT or INVESTIGATE_UPSTREAM for a ticket; PATCH or DISMISS for a finding',
  `expected_trigger` STRING COMMENT 'Incidents only, what should flag it: LATENCY_HIGH or TRAFFIC_LOW in service_health, ERROR_RATE_HIGH in service_error_rate; NULL otherwise',
  `started_at` TIMESTAMP(3) COMMENT 'Incidents: when degradation began (for a bad deploy, the same tick as the deploy); tickets and findings: their event_time',
  `deadline` TIMESTAMP(3) COMMENT 'Incidents only: started_at plus the incident cap (35 s), fixed even if an agent ends it early; NULL otherwise',
  `ended_at` TIMESTAMP(3) COMMENT 'NULL on the first record of an anomaly; set on the end record of an incident',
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
