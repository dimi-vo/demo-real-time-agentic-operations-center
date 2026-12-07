-- 4.3 The web_gateway_log_windows INSERT (D-102): web-gateway's log lines rolled up per
-- 10-second window, written continuously to the table. `web_gateway_log_windows` already
-- exists: the platform team's Terraform created it with its 3 columns
-- (sql/web-gateway/03_create_table_web_gateway_log_windows.sql), so this one statement is all you
-- write. One row per 10-second window, in the table's column order (the INSERT is positional).
--
-- It windows web_gateway_logs with the same 10-second TUMBLE as lab 2.2's error-rate rule, so a
-- log-window row and an error-rate row with the same window_end cover the same window. LISTAGG
-- joins the window's messages into one string, separated by ' | ' (its separator must be a literal,
-- so not CHR(10), D-102); the release agent's INSERT puts log_lines into agent_input. The
-- release agent reads this value next to the breach to tell a bad release (exceptions in the
-- gateway's own code) from a network fault (all INFO lines), which breaches the metrics the same
-- way but leaves the logs normal.
--
-- Reads web_gateway_logs from the earliest offset, so it replays the history ops-sim has built
-- (up to 24 hours): there is nothing to train, so the windows are right from the first row.
-- Running it twice writes every window twice. To change the query and start clean, run
-- `uv run reset`, then run the new INSERT.
--
-- LISTAGG has no ORDER BY in Flink SQL, so the lines within a window may be in any order; the
-- agent only needs to see whether any line is an exception, so order does not matter. Confirm on
-- Confluent Cloud Flink that LISTAGG is accepted as written (D-102).
INSERT INTO `web_gateway_log_windows`
SELECT
  window_start,
  window_end,
  LISTAGG(`message`, ' | ') AS log_lines
FROM TABLE(
  TUMBLE(TABLE `web_gateway_logs` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */, DESCRIPTOR(event_time), INTERVAL '10' SECOND)
)
GROUP BY window_start, window_end;
