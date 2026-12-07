-- Source table: web_gateway_logs (append-only, two raw log lines per second from web-gateway)
--
-- SINGLE SOURCE OF TRUTH for the web_gateway_logs schema (D-102). The platform team's
-- Terraform (platform-team/modules/workshop_stack/statements.tf) creates this table; the
-- generator (opsgen) serializes against whatever schema Flink registers in Schema Registry
-- from this DDL (auto.register.schemas off, use.latest.version on). The .avsc copy in schemas/
-- is for --dry-run and the schema-vs-DDL drift test only (tests/test_schema_vs_ddl.py), never
-- for live serialization.
--
-- web-gateway writes two log lines a second, each stamped inside the second it describes (tick
-- + 250 ms and + 750 ms), so a 10-second window of logs lines up with the same window of
-- service_metrics: 20 lines a window. The level is in the text, like a raw log line
-- ("INFO GET /search 200 41ms", "ERROR GET /cart 500 NullPointerException: ... at
-- CartHandler.java:88"). While a bad release degrades web-gateway the lines are ERROR, with an
-- exception in the gateway's own code; at every other time (good releases, network faults,
-- blips, baseline errors) every line is INFO. So the logs say whether a breach is the release's
-- doing: the release agent (lab 4.3) reads them to tell a bad release from a network fault,
-- which breaches the metrics the same way but leaves the logs normal (D-102).
--
-- No service_name: only web-gateway writes logs here, so the table says the service, as
-- service_error_rate does since D-099. There is no Kafka message key: a log line has no field
-- to key on, so the generator produces each record with no key (opsgen/kafka_io.py).
--
-- The watermark trails event_time by 1 ms, as service_metrics' does: one producer writes
-- the topic's one partition in order, so no line arrives late, and the tick at a window's end
-- carries the watermark past it, so lab 4.3's 10-second TUMBLE over this table (the log-windows
-- INSERT) closes on that tick.
--
-- delete retention (not compaction) with 24 h: an append-only log is never compacted, and 24 h
-- caps storage while covering a workshop day.

CREATE TABLE IF NOT EXISTS `web_gateway_logs` (
  `event_time` TIMESTAMP(3) COMMENT 'When web-gateway emitted this log line (inside the second it describes); also the Kafka record timestamp',
  `message` STRING COMMENT 'The raw log line, its level in the text: INFO for a 2xx/3xx request, ERROR with an exception from the gateway code during a bad release',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND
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
