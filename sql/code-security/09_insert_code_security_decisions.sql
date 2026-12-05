-- 6.4 Every critical finding to the security agent, and its decision into code_security_decisions.
--
-- If a decision looks wrong: `uv run debug-agent --use-case code-security` (D-093).
--
-- It reads critical_cves, lab 6.1's output, from the earliest offset (D-071). Every row is one
-- call to the security agent, which calls the model, and for a PATCH the patch agent on your
-- laptop, about 6 s a patch through your tunnel (in a shared environment, the presenter's patch
-- agent and tunnel, already running). So a start, or a start again after a stop,
-- replays up to 24 hours of findings through both of them, and every finding in the table gets
-- a decision, those from before this INSERT started too. Start `uv run patch-agent` and its
-- tunnel first (in a shared environment the presenter's are already running): every finding
-- decided while it cannot be reached is written unpatched (see
-- below), every replayed one included, and stays so until a second run decides it again (see
-- the end) or `uv run reset --use-case code-security` takes it back out.
-- There is no filter here, because 6.1 already kept only the critical findings: about 1.2
-- calls a minute once it has caught up, half of them PATCH.
--
-- Every critical finding is written, DISMISS ones included, so the ops wall sees each
-- decision. The finding's time, id, repository, CVE and score are copied as they came.
--
-- The agent reads the finding as one JSON object, built with JSON_OBJECT (D-092): each column
-- under its own name, except the scanner's sentence, finding, which goes in as scanner_said. A
-- null column goes in as JSON null (JSON_OBJECT's default, NULL ON NULL), so the agent always
-- gets a finding, and the score as a JSON number: 6.1 copies only scores of 9.0 and above, never
-- a null one.
--
-- The object is built once, in the derived table that reads critical_cves, as its column
-- agent_input, next to the finding's time, id, repository, CVE and score, the only other columns
-- the levels above need (named, not added to a SELECT *). The LATERAL join hands that column to
-- AI_RUN_AGENT, and the levels above carry it unchanged into code_security_decisions'
-- agent_input, so each decision records exactly what the security agent was given (D-093).
--
-- The agent answers one JSON object too (D-092), and the inner SELECT parses it once: each field
-- read with JSON_VALUE straight on the answer, the action upper-cased and trimmed, the reason
-- trimmed, and the commit and the patch's start and finish from patch, where the agent puts the
-- patch agent's reply unchanged ({"summary":"...","commit":"3f9c2ab",
-- "started_at":"2026-12-08T11:42:03.120Z","finished_at":"2026-12-08T11:42:09.870Z","error":null}).
-- A path that is not there reads as null. The innermost SELECT first strips a ```json code fence,
-- which the model sometimes adds despite the prompt, with two REPLACEs (no regex), as the 4.3
-- INSERTs do. is_valid says the call succeeded and the stripped answer is one JSON object and
-- nothing else: an answer with any other text around the object is not, and goes the way of a
-- failed call. The outer SELECT only decides and converts: action is
-- the parsed action when is_valid and it is PATCH or DISMISS, and INVALID_CHECK_SECURITY_AGENT_OUTPUT
-- otherwise (D-093), so it is never null. raw_response always keeps the full answer.
--
-- patch_status is worked out here, not by the agent: PATCHED for a valid PATCH whose patch holds
-- a commit, FAILED for any other valid PATCH (the call failed and patch says why in its error, or
-- the reply was not copied whole), and N/A otherwise. So the agent is never asked whether the
-- patch worked, and never has to invent a commit. When patch-agent is stopped, the call fails at
-- its agent card and the answer is Flink's error, which is no JSON: INVALID_CHECK_SECURITY_AGENT_OUTPUT,
-- and N/A.
--
-- Time zones: event_time is a TIMESTAMP(3), a date and time with no zone. ops-sim writes it as
-- epoch milliseconds, so it holds the UTC time, and the ops wall reads it as UTC. The patch
-- agent writes its times in UTC too (the Z), and TO_TIMESTAMP reads a string under the UTC+0
-- time zone into a TIMESTAMP(3), whatever time zone the workspace runs your statement in. So
-- patch_started_at and patch_finished_at hold UTC like event_time, and the wall compares them
-- as they are. (TO_TIMESTAMP_LTZ would make an instant, and casting it to the column's
-- TIMESTAMP(3) would use the workspace's time zone, D-054.) The format quotes T and Z as
-- letters to match, each quote doubled inside the SQL string.
--
-- Running it twice calls the agent, and the patch agent, twice for every finding, but a second
-- run overwrites each decision instead of writing it twice: code_security_decisions is an upsert
-- table keyed by the finding's event_time and finding_id (D-076). To start clean, run
-- `uv run reset`, which deletes every decision (a tombstone per key) and drops the agents, the
-- tool and the connection; then run 6.1, 6.2, 6.3 and this INSERT again.
INSERT INTO `code_security_decisions`
SELECT
  `event_time`, `finding_id`, `repository`, `cve_id`, `cvss_score`,
  CASE
    WHEN `is_valid` AND `action` IN ('PATCH', 'DISMISS') THEN `action`
    ELSE 'INVALID_CHECK_SECURITY_AGENT_OUTPUT'
  END,
  `reason`,
  CASE
    WHEN `is_valid` AND `action` = 'PATCH' AND `commit_sha` IS NOT NULL THEN 'PATCHED'
    WHEN `is_valid` AND `action` = 'PATCH' THEN 'FAILED'
    ELSE 'N/A'
  END,
  `commit_sha`,
  TO_TIMESTAMP(`patch_started_at`, 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z'''),
  TO_TIMESTAMP(`patch_finished_at`, 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z'''),
  `agent_input`,
  `raw_response`
FROM (
  SELECT
    r.`event_time`, r.`finding_id`, r.`repository`, r.`cve_id`, r.`cvss_score`,
    UPPER(TRIM(JSON_VALUE(r.`answer`, '$.action'))) AS `action`,
    TRIM(JSON_VALUE(r.`answer`, '$.reason')) AS `reason`,
    JSON_VALUE(r.`answer`, '$.patch.commit') AS `commit_sha`,
    JSON_VALUE(r.`answer`, '$.patch.started_at') AS `patch_started_at`,
    JSON_VALUE(r.`answer`, '$.patch.finished_at') AS `patch_finished_at`,
    (r.`agent_status` = 'SUCCESS' AND r.`answer` IS JSON OBJECT) AS `is_valid`,
    r.`agent_input`,
    r.`agent_response` AS `raw_response`
  FROM (
    SELECT
      f.`event_time`, f.`finding_id`, f.`repository`, f.`cve_id`, f.`cvss_score`, f.`agent_input`,
      a.`agent_status`, a.`agent_response`,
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
      f.`agent_input`
    )) AS a(`agent_status`, `agent_response`)
  ) r
) p;
