CREATE TABLE IF NOT EXISTS `agent_logs_otlp` (
  `val` STRING
)
WITH (
  'value.format' = 'raw'
);
