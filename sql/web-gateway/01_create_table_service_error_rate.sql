CREATE TABLE IF NOT EXISTS `service_error_rate` (
  `window_start` TIMESTAMP(3) NOT NULL COMMENT 'Start of the 10-second tumbling window',
  `window_end` TIMESTAMP(3) NOT NULL COMMENT 'End of the window, the row identity',
  `traffic_count` INT COMMENT 'Requests in the window (SUM of the per-second traffic_count)',
  `error_count` INT COMMENT 'Failed requests in the window (SUM of the per-second error_count)',
  `error_rate` DOUBLE COMMENT 'error_count / traffic_count, from 0 to 1; null when the window has no requests',
  `error_status` STRING NOT NULL COMMENT 'HIGH when errors are at least 25 percent of the requests, else NORMAL',
  `version` STRING COMMENT 'Version live at the end of the window (temporal join, LAST_VALUE)',
  `previous_version` STRING COMMENT 'Version before it; null until the first deploy',
  `last_change` STRING COMMENT 'INITIAL, DEPLOY or ROLLBACK',
  `seconds_since_deploy` INT COMMENT 'Seconds from the last deploy to window_end',
  `detected_at` TIMESTAMP_LTZ(3) NOT NULL COMMENT 'When the rule produced this verdict (CURRENT_TIMESTAMP, an instant)'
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
