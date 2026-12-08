CREATE TABLE IF NOT EXISTS `payments_decisions` (
  `window_end` TIMESTAMP(3) NOT NULL COMMENT 'End of the 10-second window the decision was made on',
  `trigger` STRING NOT NULL COMMENT 'LATENCY_HIGH, TRAFFIC_HIGH or TRAFFIC_LOW',
  `action` STRING COMMENT 'ROLLBACK, INVESTIGATE_UPSTREAM or OBSERVE; anything else, null included, is an invalid answer',
  `target` STRING COMMENT 'Version for a ROLLBACK, otherwise null',
  `reason` STRING COMMENT 'The agent explanation, one or two sentences',
  `agent_input` STRING COMMENT 'The JSON object the agent was given, as the INSERT passed it to AI_RUN_AGENT',
  `raw_response` STRING COMMENT 'The full agent answer, kept for debugging when parsing returns null',
  PRIMARY KEY (`window_end`) NOT ENFORCED
)
DISTRIBUTED BY (`window_end`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'delete',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'kafka.retention.time' = '24 h',
  'scan.startup.mode' = 'earliest-offset',
  'value.fields-include' = 'all',
  'value.format' = 'avro-registry'
);
