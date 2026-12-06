-- 5.2 Route the verdicts: HIGH and invalid to ticket_triage, LOW to ticket_backlog.
-- Both classifiers write every verdict to ticket_verdicts (lab 5.1's P1 lane and its non-P1
-- lane), and this statement splits them into two queues: ticket_triage, which people and the
-- responder (5.3) watch, and ticket_backlog, which can wait. It calls no model.
--
-- Why a router after the agents, and not two INSERTs out of each agent: one model call per
-- ticket. A Confluent Cloud INSERT has exactly one target table, and no column can pick the
-- topic, since the `topic` metadata column is read-only. A statement set whose INSERTs each
-- called the agent would call it once per INSERT: Flink never reuses a LATERAL TABLE sub-plan,
-- and Confluent Cloud allows no `table.optimizer.*` option that might. So each verdict is
-- written once, and routed here afterwards. It is also the example in Confluent's statement-set
-- documentation.
--
-- An invalid verdict, any severity but HIGH or LOW, goes to triage to fail safe: a call that
-- failed, on what might be a real outage, lands in the queue that people and the responder watch,
-- not in the backlog. A failed call's severity is null (D-097), and in SQL a null is neither
-- = 'LOW' nor <> 'LOW', so the triage leg asks for a severity IS DISTINCT FROM 'LOW', which a
-- null is. The responder still answers only the HIGH rows: 5.3's INSERT filters on HIGH, so it
-- spends no call on an invalid one.
--
-- This is the repo's first statement set: EXECUTE STATEMENT SET runs its INSERTs as one
-- statement and one Flink job. Both legs start, stop, fail and restart together, from the same
-- offsets, and the two conditions are complementary, a null severity included, so every verdict
-- lands in exactly one queue for as long as the router runs. Two separate INSERTs could not
-- promise that: one could be stopped, or never started, while the other runs. The two legs
-- also share one scan of ticket_verdicts. Paste and run it as one statement, from EXECUTE to
-- END.
--
-- ticket_triage and ticket_backlog already exist: the platform team's Terraform created them
-- with ticket_verdicts' ten columns (sql/checkout/06_create_table_ticket_triage.sql and
-- 07_create_table_ticket_backlog.sql), so this statement is all you write. The columns are named
-- rather than `SELECT *`, to show that a verdict moves as it is (an INSERT is positional).
--
-- Both legs read ticket_verdicts from the earliest offset (D-071), so every verdict in the
-- table is routed, those written before the router started too: a start replays up to 24 hours
-- of verdicts, with no model call. Running it twice routes every verdict twice. To start clean,
-- run `uv run reset`, which deletes this statement too, then run 5.1.0 to 5.3.1 again in the
-- order of their numbers.
EXECUTE STATEMENT SET
BEGIN
  INSERT INTO `ticket_triage`
  SELECT `event_time`, `ticket_id`, `source`, `service_name`, `priority`, `subject`, `description`, `severity`, `reason`, `raw_response`
  FROM `ticket_verdicts` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
  WHERE `severity` IS DISTINCT FROM 'LOW';

  INSERT INTO `ticket_backlog`
  SELECT `event_time`, `ticket_id`, `source`, `service_name`, `priority`, `subject`, `description`, `severity`, `reason`, `raw_response`
  FROM `ticket_verdicts` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
  WHERE `severity` = 'LOW';
END;
