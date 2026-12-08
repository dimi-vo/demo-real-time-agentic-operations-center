INSERT INTO `cve_findings`
SELECT `event_time`, `finding_id`, `repository`, `cve_id`, `package`, `installed_version`,
  `fixed_version`, `cvss_score`, `finding`
FROM (
  SELECT *,
    ROW_NUMBER() OVER (
      PARTITION BY `repository`, `cve_id`, `package`
      ORDER BY `event_time` ASC
    ) AS `rn`
  FROM `cve_scans`
)
WHERE `rn` = 1;
