CREATE TABLE IF NOT EXISTS `service_health` (
  `service_name` STRING COMMENT 'R-Taco service this window describes',
  `window_start` TIMESTAMP(3) NOT NULL COMMENT 'Start of the 10-second tumbling window',
  `window_end` TIMESTAMP(3) NOT NULL COMMENT 'End of the window; with service_name, the row identity',
  `traffic_count` INT COMMENT 'Requests in the window (SUM of the per-second traffic_count)',
  `avg_latency_ms` DOUBLE COMMENT 'Mean of the per-second latency_ms in the window',
  `version` STRING COMMENT 'Version live at the end of the window (temporal join, LAST_VALUE)',
  `previous_version` STRING COMMENT 'Version before it; null until the first deploy',
  `last_change` STRING COMMENT 'INITIAL, DEPLOY or ROLLBACK',
  `seconds_since_deploy` INT COMMENT 'Seconds from the last deploy to window_end',
  `ready_replicas` INT COMMENT 'Ready replicas at the end of the window',
  `tier` STRING COMMENT 'CRITICAL or STANDARD',
  `latency_status` STRING NOT NULL COMMENT 'WARMING_UP, HIGH or NORMAL',
  `expected_latency_ms` DOUBLE COMMENT 'Detector forecast for avg_latency_ms; null while warming up',
  `latency_upper_bound` DOUBLE COMMENT 'Upper bound of the latency band',
  `traffic_status` STRING NOT NULL COMMENT 'WARMING_UP, HIGH, LOW or NORMAL',
  `expected_traffic_count` DOUBLE COMMENT 'Detector forecast for traffic_count',
  `traffic_lower_bound` DOUBLE COMMENT 'Lower bound of the traffic band',
  `traffic_upper_bound` DOUBLE COMMENT 'Upper bound of the traffic band',
  `detected_at` TIMESTAMP_LTZ(3) NOT NULL COMMENT 'When the detector produced this verdict (CURRENT_TIMESTAMP, an instant)'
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
