INSERT INTO `web_gateway_log_windows`
WITH logs AS (
  SELECT * FROM `web_gateway_logs` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
)
SELECT
  window_start,
  window_end,
  LISTAGG(`message`, ' | ') AS log_lines
FROM TABLE(TUMBLE(TABLE logs, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
GROUP BY window_start, window_end;
