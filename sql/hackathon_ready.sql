-- Setup check table: hackathon_ready (append-only, one record)
--
-- SINGLE SOURCE OF TRUTH for the hackathon_ready schema. `uv run create-statements` creates
-- this table and then runs the INSERT in sql/insert_hackathon_ready.sql, which writes its one
-- record. Both run in every environment, without --with-solution, after the progress INSERT.
--
-- `uv run validate-setup` prints that record, and `uv run dashboard --validate-setup` shows it
-- in the browser. Reading it proves a participant's credential card, Kafka key, Schema Registry
-- key and network path, ahead of the hackathon. Neither reader needs Flink.
--
-- Infinite retention ('kafka.retention.time' = '0'; Flink takes no -1 for a duration): the
-- INSERT writes its record once, at setup, and a participant may check days later. The
-- workshop topics' 24 h would have deleted it by then. No reset touches this topic: it is in
-- none of the lists in scripts/common/topics.py. If create-statements runs the INSERT again (its
-- statement was deleted in between), the topic holds the same record twice, and both readers
-- show the latest.

CREATE TABLE IF NOT EXISTS `hackathon_ready` (
  `status` STRING NOT NULL COMMENT 'OK when the record was written by the setup INSERT',
  `details` STRING NOT NULL COMMENT 'The message a participant sees once their setup can read the cluster'
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'kafka.cleanup-policy' = 'delete',
  'kafka.retention.time' = '0',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
