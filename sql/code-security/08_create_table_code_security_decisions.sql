CREATE TABLE IF NOT EXISTS `code_security_decisions` (
  `event_time` TIMESTAMP(3) COMMENT 'When the scanner first reported the finding, copied from cve_scans',
  `finding_id` STRING COMMENT 'The id of the first report of the finding: SCAN- and six digits, e.g. SCAN-000123',
  `repository` STRING COMMENT 'The repository: web-gateway, checkout, payments, ci-tools or storefront-legacy (archived)',
  `cve_id` STRING COMMENT 'The CVE, fictional: CVE-2026-4xxxx',
  `cvss_score` DOUBLE COMMENT 'CVSS score, 9.0 or more, copied from cve_scans',
  `action` STRING COMMENT 'The agent decision: PATCH or DISMISS; anything else, null included, is an invalid answer',
  `reason` STRING COMMENT 'The agent explanation, one or two sentences',
  `commit_sha` STRING COMMENT 'The commit the patch agent answered with, 7 hex digits; null unless parsed, so a PATCH without one failed',
  `patch_started_at` TIMESTAMP(3) COMMENT 'When the patch agent started, from its reply; null unless parsed',
  `patch_finished_at` TIMESTAMP(3) COMMENT 'When the patch agent finished, from its reply; null unless parsed',
  `agent_input` STRING COMMENT 'The JSON object the agent was given, as the INSERT passed it to AI_RUN_AGENT',
  `raw_response` STRING COMMENT 'The full agent answer, kept for debugging when parsing returns null',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND,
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
