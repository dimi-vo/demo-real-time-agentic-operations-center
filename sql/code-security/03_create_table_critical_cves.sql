CREATE TABLE IF NOT EXISTS `critical_cves` (
  `event_time` TIMESTAMP(3) COMMENT 'When the scanner reported the finding, copied from cve_scans',
  `finding_id` STRING COMMENT 'The id of the first report of the finding: SCAN- and six digits, e.g. SCAN-000123',
  `repository` STRING COMMENT 'The repository: web-gateway, checkout, payments, ci-tools or storefront-legacy (archived)',
  `cve_id` STRING COMMENT 'The CVE, fictional: CVE-2026-4xxxx. The same CVE can be found in several repositories',
  `package` STRING COMMENT 'The vulnerable package, e.g. urllib3',
  `installed_version` STRING COMMENT 'The version the repository has',
  `fixed_version` STRING COMMENT 'The first version without the vulnerability',
  `cvss_score` DOUBLE COMMENT 'CVSS score, always 9.0 or more: lab 6.1 copies only the critical findings, so a lower score here is a filter leak',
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
