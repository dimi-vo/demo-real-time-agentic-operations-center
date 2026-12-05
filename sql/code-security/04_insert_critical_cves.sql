-- 6.1 The second statement of lab 6.1: route the critical findings. The first,
-- 02_insert_cve_findings.sql, keeps each finding once in `cve_findings`; run it before this one.
-- This statement keeps the critical findings, 9.0 and above (CVSS's own "Critical" band), so
-- only they reach the security agent and its model calls. The other findings stay in
-- cve_findings, and nothing further is done with them. It adds no wait of its own.
-- A critical score is not always a real risk: the package may be a dev dependency only, the
-- repository archived, or the vulnerable code never called. The security agent (6.3) reads
-- the scanner's sentence about where the package sits, and only then, for a real risk, calls
-- the external patch agent of 6.2.
-- `critical_cves` already exists: the platform team's Terraform created it with cve_scans' nine
-- columns (sql/code-security/03_create_table_critical_cves.sql), so this statement is all you
-- write for it. The columns are named rather than `SELECT *`, to show that a finding moves as
-- it is (an INSERT is positional).
-- It reads from the earliest offset, its table's default, so it copies every finding the
-- deduplication has kept. It calls no model; the security agent reads critical_cves from the
-- earliest offset too (D-071), so every replayed critical finding costs a model call, and a
-- PATCH a call to the patch agent.
-- Running it twice copies every finding twice. To start clean, run `uv run reset`, then both
-- statements again, the deduplication first. reset also drops the agents, the tool and the
-- connection, so create them again (6.2, 6.3) before 6.4's INSERT.
INSERT INTO `critical_cves`
SELECT `event_time`, `finding_id`, `repository`, `cve_id`, `package`, `installed_version`,
  `fixed_version`, `cvss_score`, `finding`
FROM `cve_findings`
WHERE `cvss_score` >= 9.0;
