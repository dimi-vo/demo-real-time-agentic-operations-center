-- Output table: code_security_decisions (the security agent's decision on each critical finding, upsert)
--
-- SINGLE SOURCE OF TRUTH for the code_security_decisions schema. The platform team's Terraform
-- (platform-team/modules/workshop_stack/statements.tf) creates this table together with the others,
-- so it exists before section 6, and turns the Real-Time Context Engine on for its topic
-- (confluent_rtce_topic), so a coding agent can ask about the decisions. This step is already done,
-- then, and running it again is harmless: IF NOT EXISTS leaves the existing table as it is. Lab 6.4
-- writes it: the security agent's answer for each critical_cves row, one row per finding, with what
-- the patch agent on the participant's laptop answered when the security agent called it (lab 6.2's
-- tool). ops-wall reads it. (D-050, D-070, D-091)
--
-- The finding comes first, copied from critical_cves: enough to say which finding in which
-- repository, without a join. Then the decision: action is PATCH or DISMISS when the call succeeded
-- and the answer, one JSON object (D-092), says one of them, and
-- INVALID_CHECK_SECURITY_AGENT_OUTPUT otherwise (D-093; never null, like ticket_triage.severity);
-- reason is the security agent's explanation. Then the patch: patch_status is PATCHED for a PATCH
-- whose patch holds a commit, FAILED for a PATCH without one, and N/A otherwise (never null; lab
-- 6.4 works it out, so the agent is never asked to invent a commit). commit_sha and the patch's
-- start and finish are read out of the patch agent's JSON reply, which the security agent puts
-- unchanged as the patch of its answer, and are null unless they are there and parse. Last come
-- agent_input, the JSON object the security agent was given, exactly as lab 6.4 handed it to
-- AI_RUN_AGENT (D-093), and raw_response, the full answer. agent_input may be null: an INSERT is
-- positional, so a team's own INSERT must give the column a value, but NULL will do. Nothing here
-- says what the finding really called for: that is in answer_key (D-076), which no agent reads.
--
-- An upsert table, keyed by its two leading columns, event_time and finding_id (D-076): one
-- decision per finding, and the finding's own event_time never changes, so running lab 6.4 a
-- second time overwrites its decisions instead of adding a second copy. Confluent Cloud
-- wants the key columns first, so the key is the leading columns and no column moved, and
-- lab 6.4 did not change. The key makes event_time and finding_id NOT NULL, as Flink does for
-- every primary-key column (service_deployments' service_name too): critical_cves always has
-- both, and a null one would fail the INSERT. `uv run reset` writes a tombstone for every key,
-- and Flink reads a tombstone as a DELETE of its key, so whatever is computed from this table
-- downstream (the progress statement's score) takes those decisions back out.
-- 'value.fields-include' = 'all' keeps the key columns in the value too, so ops-wall and the
-- Real-Time Context Engine find every column in the value as before; a tombstone has no
-- value, so only a reader that acts on one decodes the key.
--
-- Otherwise the options of critical_cves, 5 s watermark included. Read-uncommitted matters
-- here too: a committed reader would see each decision up to a minute late (D-063), and the
-- wall would draw it that much later. Delete cleanup (not compaction) with 24h stays, as on
-- service_deployments: the upsert comes from the changelog mode and the key, not from
-- compaction, and `uv run reset-all` still empties the topic with delete-records, which Kafka
-- rejects on a compact-only topic. One bucket keeps the order. Not checked live: whether
-- Confluent Cloud accepts 'value.fields-include' and the key columns first, and what the
-- Real-Time Context Engine serves from an upsert topic. IF NOT EXISTS never changes an
-- existing table: a changed DDL needs a DROP TABLE first, and D-076 changed it
-- (platform-team/per-developer/README.md).

CREATE TABLE IF NOT EXISTS `code_security_decisions` (
  `event_time` TIMESTAMP(3) COMMENT 'When the scanner reported the finding, copied from critical_cves',
  `finding_id` STRING COMMENT 'The id of the first report of the finding: SCAN- and six digits, e.g. SCAN-000123',
  `repository` STRING COMMENT 'The repository: web-gateway, checkout, payments, ci-tools or storefront-legacy (archived)',
  `cve_id` STRING COMMENT 'The CVE, fictional: CVE-2026-4xxxx',
  `cvss_score` DOUBLE COMMENT 'CVSS score, 9.0 or more, as in critical_cves',
  `action` STRING NOT NULL COMMENT 'The security agent decision: PATCH or DISMISS, or INVALID_CHECK_SECURITY_AGENT_OUTPUT when the call failed or the answer did not parse',
  `reason` STRING COMMENT 'The security agent explanation, one or two sentences',
  `patch_status` STRING NOT NULL COMMENT 'PATCHED for a PATCH that came back with a commit, FAILED for a PATCH without one, N/A otherwise; worked out by lab 6.4, not the agent',
  `commit_sha` STRING COMMENT 'The commit the patch agent answered with, 7 hex digits; null unless parsed',
  `patch_started_at` TIMESTAMP(3) COMMENT 'When the patch agent started, from its reply; null unless parsed',
  `patch_finished_at` TIMESTAMP(3) COMMENT 'When the patch agent finished, from its reply; null unless parsed',
  `agent_input` STRING COMMENT 'The JSON object the security agent was given, as the INSERT passed it to AI_RUN_AGENT',
  `raw_response` STRING COMMENT 'The full security agent answer, kept for debugging when parsing returns null',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND,
  PRIMARY KEY (`event_time`, `finding_id`) NOT ENFORCED
)
DISTRIBUTED BY (`event_time`, `finding_id`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'delete',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'kafka.retention.time' = '24 h',
  'scan.startup.mode' = 'earliest-offset',
  'value.fields-include' = 'all',
  'value.format' = 'avro-registry'
);
