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
