INSERT INTO `critical_cves`
SELECT `event_time`, `finding_id`, `repository`, `cve_id`, `package`, `installed_version`,
  `fixed_version`, `cvss_score`, `finding`
FROM `cve_findings`
WHERE `cvss_score` >= 9.0;
