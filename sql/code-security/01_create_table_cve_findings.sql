-- Output table: cve_findings (each finding once, as its first report, append-only)
--
-- SINGLE SOURCE OF TRUTH for the cve_findings schema. The platform team's Terraform
-- (terraform/modules/workshop_stack/statements.tf) creates this table together with the
-- others, so it exists before section 6. Lab 6.1's first statement writes it: a
-- deduplication that keeps the first report of each finding, (repository, cve_id, package),
-- out of cve_scans, column for column, since the scanner reports every finding again 1 to 3
-- times. Lab 6.1's second statement reads it and copies the critical findings into
-- critical_cves. (D-050, D-088)
--
-- The same nine columns and options as cve_scans and critical_cves, 1 ms watermark included,
-- so a finding moves as it came in and the filter after it is a plain WHERE on cvss_score.
-- Append-only works because Confluent Cloud runs a keep-the-first deduplication on a time
-- attribute insert-only, so lab 6.1 writes no retraction. Two rows with the same repository,
-- cve_id and package in here are a re-report that got through, as when lab 6.1's first
-- statement runs twice.
--
-- Read-uncommitted matters here: Flink commits its sink transactions about once a minute,
-- so a committed reader of this table would see each finding up to a minute late, and lab
-- 6.1's filter, and the security agent after it, would wait that long for every critical one
-- (D-063). Delete cleanup (not compaction) with 24h matches the source tables and is what lets
-- `uv run reset` and `uv run reset-all` empty the topic with delete-records. One bucket keeps
-- the order.
-- IF NOT EXISTS never changes an existing table: a changed DDL needs a DROP TABLE first.

CREATE TABLE IF NOT EXISTS `cve_findings` (
  `event_time` TIMESTAMP(3) COMMENT 'When the scanner first reported the finding, copied from cve_scans',
  `finding_id` STRING COMMENT 'The id of the first report of the finding: SCAN- and six digits, e.g. SCAN-000123',
  `repository` STRING COMMENT 'The repository: web-gateway, checkout, payments, ci-tools or storefront-legacy (archived)',
  `cve_id` STRING COMMENT 'The CVE, fictional: CVE-2026-4xxxx. The same CVE can be found in several repositories',
  `package` STRING COMMENT 'The vulnerable package, e.g. urllib3',
  `installed_version` STRING COMMENT 'The version the repository has',
  `fixed_version` STRING COMMENT 'The first version without the vulnerability',
  `cvss_score` DOUBLE COMMENT 'CVSS score, 0.0 to 10.0 with one decimal; critical at 9.0 or more, which lab 6.1 copies to critical_cves',
  `finding` STRING COMMENT 'What the scanner said: where the package sits and whether the vulnerable code is used',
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
