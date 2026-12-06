-- Output table: web_gateway_log_windows (one row per web-gateway 10-second window, append-only)
--
-- SINGLE SOURCE OF TRUTH for the web_gateway_log_windows schema (D-102). The platform team's
-- Terraform (platform-team/modules/workshop_stack/statements.tf) creates it with the other
-- intermediate tables, so it exists before any lab. Attendees write only the INSERT in lab 4.3
-- (04_insert_web_gateway_log_windows.sql): the gateway's log lines for each 10-second window
-- rolled up into one value with TUMBLE + LISTAGG, so the window's text can be joined to its
-- error-rate row and handed to the release agent.
--
-- The 3 columns are the 3 columns of the 04 INSERT's query, in order (the INSERT is positional):
-- the window bounds and log_lines, every log message in the window joined into one string. No
-- service_name: web_gateway_logs holds only web-gateway's lines (D-099, D-102).
--
-- window_end is the row identity and the join key: the release agent's INSERT
-- (07_insert_web_gateway_decisions.sql) joins service_error_rate's HIGH rows to this table on
-- window_end, so each breach carries its own window's logs. Both tables window the same 10-second
-- tumbling boundaries (aligned to the epoch), so equal window_end means the same window.
--
-- Append-only, read-uncommitted, delete cleanup with 24 h and one bucket, like service_health:
-- the agent INSERT reads this table with a regular equi-join on window_end (not an event-time
-- operator), so no reader needs a watermark here and the bucket count does not matter. Delete
-- cleanup is what lets `uv run reset` and `uv run reset-all` empty the topic with delete-records.
--
-- Types are derived from the SQL (LISTAGG yields a nullable STRING, the window bounds are NOT
-- NULL) and are proven by the first apply: if a type is wrong, DROP TABLE
-- web_gateway_log_windows, fix this file and statements.tf together, and apply again. IF NOT
-- EXISTS never changes an existing table.

CREATE TABLE IF NOT EXISTS `web_gateway_log_windows` (
  `window_start` TIMESTAMP(3) NOT NULL COMMENT 'Start of the 10-second tumbling window',
  `window_end` TIMESTAMP(3) NOT NULL COMMENT 'End of the window, the row identity and the join key to service_error_rate',
  `log_lines` STRING COMMENT 'Every web-gateway log line in the window joined into one string, separated by | (LISTAGG); null if the window has no lines'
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
