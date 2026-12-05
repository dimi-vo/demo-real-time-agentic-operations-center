-- 6.1 Section 6, "A third architecture: code security incidents": deduplicate, then route the critical findings.
-- A scanner reports CVEs in River Shop's repositories into `cve_scans`: each report is one CVE
-- in one package in one repository, with its CVSS score. A real scanner reports a finding again
-- on every scan until it is fixed, and so does this one: about 4 new findings a minute, each
-- reported again 1 to 3 times within 10 minutes, word for word but for a new finding_id and
-- event_time, so about 12 reports a minute. Every report that reached the security agent would
-- be another model call, and for a PATCH another patch of the same package. So 6.1 is two
-- statements: this one keeps the first report of each finding in `cve_findings`, and the
-- second (04_insert_critical_cves.sql) copies the critical ones out of it into `critical_cves`.
-- Each finding then costs one agent call and at most one patch.
-- A finding is (repository, cve_id, package), never cve_id alone: the same CVE has a different
-- right answer in each repository, PATCH in payments, where the vulnerable code runs, DISMISS
-- in web-gateway, where nothing calls it. Keeping one report per CVE would lose the second
-- decision. package adds nothing here, where a CVE names one package; a real scanner can find
-- one CVE in several packages of the same repository.
-- This statement is a deduplication: ROW_NUMBER numbers each finding's reports by
-- event_time, and only the first is kept. Confluent Cloud runs it insert-only, so it can write
-- the append-only `cve_findings`, because all three of its conditions hold: cve_scans is
-- append-only, the rows are ordered ASC by a time attribute (event_time, which carries
-- cve_scans' watermark), and mini-batch is off. Insert-only has a price: Flink writes each
-- first report only once the watermark passes its event_time, when a report at least 5 s
-- later arrives, about 10 s at 12 reports a minute. The outer SELECT names the nine columns,
-- which leaves `rn` out.
-- It remembers every finding it has seen, for as long as it runs (no state time-to-live). The
-- findings are few, and a forgotten one would let its next report through as a new finding.
-- Run the two statements in order, one at a time: this deduplication, then the filter.
-- `cve_findings` already exists: the platform team's Terraform created it with cve_scans' nine
-- columns (sql/code-security/01_create_table_cve_findings.sql), so this statement is all you
-- write for it. The columns are named rather than `SELECT *`, to show that a finding moves as
-- it is (an INSERT is positional).
-- It reads from the earliest offset, its table's default, so it replays the reports ops-sim has
-- written (up to 24 hours). It calls no model.
-- Running it twice copies every finding twice. To start clean, run `uv run reset`, then both
-- statements again. reset also drops the agents, the tool and the connection, so create
-- them again (6.2, 6.3) before 6.4's INSERT.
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
