INSERT INTO `code_security_decisions`
SELECT
  `event_time`, `finding_id`, `repository`, `cve_id`, `cvss_score`,
  UPPER(TRIM(JSON_VALUE(`answer`, '$.action'))),
  TRIM(JSON_VALUE(`answer`, '$.reason')),
  JSON_VALUE(`answer`, '$.patch.commit'),
  TO_TIMESTAMP(JSON_VALUE(`answer`, '$.patch.started_at'), 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z'''),
  TO_TIMESTAMP(JSON_VALUE(`answer`, '$.patch.finished_at'), 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z'''),
  `agent_input`,
  `raw_response`
FROM (
  SELECT
    f.`event_time`, f.`finding_id`, f.`repository`, f.`cve_id`, f.`cvss_score`, f.`agent_input`,
    a.`agent_response` AS `raw_response`,
    REPLACE(REPLACE(a.`agent_response`, '```json', ''), '```', '') AS `answer`
  FROM (
    SELECT
      `event_time`,
      `finding_id`,
      `repository`,
      `cve_id`,
      `cvss_score`,
      JSON_OBJECT(
        KEY 'finding_id' VALUE `finding_id`,
        KEY 'repository' VALUE `repository`,
        KEY 'cve_id' VALUE `cve_id`,
        KEY 'cvss_score' VALUE `cvss_score`,
        KEY 'package' VALUE `package`,
        KEY 'installed_version' VALUE `installed_version`,
        KEY 'fixed_version' VALUE `fixed_version`,
        KEY 'scanner_said' VALUE `finding`
      ) AS `agent_input`
    FROM `critical_cves` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
  ) f,
  LATERAL TABLE(AI_RUN_AGENT(
    'security_agent',
    f.`agent_input`,
    f.`finding_id`,
    'agent_logs'
  )) AS a(`agent_status`, `agent_response`)
) r;
