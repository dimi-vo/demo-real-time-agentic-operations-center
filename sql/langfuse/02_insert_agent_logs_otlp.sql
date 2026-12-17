INSERT INTO `agent_logs_otlp`
SELECT CONCAT(
  '{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"streaming-agents"}}]},"scopeSpans":[{"scope":{"name":"agent_logs"},"spans":[',
  `span`,
  ']}]}]}'
)
FROM (
  SELECT JSON_OBJECT(
    KEY 'traceId' VALUE `trace_id`,
    KEY 'spanId' VALUE SUBSTRING(`trace_id`, 1, 16),
    KEY 'name' VALUE `agent_name`,
    KEY 'kind' VALUE 1,
    KEY 'startTimeUnixNano' VALUE `time_ns`,
    KEY 'endTimeUnixNano' VALUE `time_ns`,
    KEY 'attributes' VALUE JSON_ARRAY(
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.trace.name', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE `agent_name`)),
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.session.id', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE `request_id`)),
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.observation.type', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE 'agent')),
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.observation.metadata.job_id', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE `job_id`)),
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.observation.metadata.statement_name', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE `statement_name`))
    )
  ) AS `span`
  FROM (
    SELECT
      `agent_name`, `request_id`, `job_id`, `statement_name`,
      MD5(CONCAT_WS('|', `agent_name`, `request_id`)) AS `trace_id`,
      CAST(
        CAST(TIMESTAMPDIFF(SECOND, TO_TIMESTAMP_LTZ(0, 0), `row_time`) AS BIGINT) * 1000000000
        + CAST(DATE_FORMAT(`row_time`, 'SSS') AS BIGINT) * 1000000
        AS STRING
      ) AS `time_ns`
    FROM (
      SELECT
        `agent_name`, `request_id`, `job_id`, `statement_name`, `$rowtime` AS `row_time`,
        ROW_NUMBER() OVER (PARTITION BY `agent_name`, `request_id` ORDER BY `$rowtime` ASC) AS `rn`
      FROM `agent_logs` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
    )
    WHERE `rn` = 1
  )

  UNION ALL

  SELECT JSON_OBJECT(
    KEY 'traceId' VALUE `trace_id`,
    KEY 'spanId' VALUE SUBSTRING(MD5(CONCAT_WS('|', `job_id`, `request_id`, CAST(`iteration` AS STRING), `type`, `data`, `time_ns`)), 1, 16),
    KEY 'parentSpanId' VALUE SUBSTRING(`trace_id`, 1, 16),
    KEY 'name' VALUE CONCAT(`type`, ' #', CAST(`iteration` AS STRING)),
    KEY 'kind' VALUE 1,
    KEY 'startTimeUnixNano' VALUE `time_ns`,
    KEY 'endTimeUnixNano' VALUE `time_ns`,
    KEY 'attributes' VALUE JSON_ARRAY(
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.trace.name', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE `agent_name`)),
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.session.id', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE `request_id`)),
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.observation.type', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE
        CASE `type`
          WHEN 'CHAT_MESSAGES' THEN 'generation'
          WHEN 'MODEL_RESPONSE' THEN 'generation'
          WHEN 'TOOL_CALL_REQUEST' THEN 'tool'
          WHEN 'TOOL_RESPONSE' THEN 'tool'
          WHEN 'ERROR' THEN 'event'
          ELSE 'span'
        END)),
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.observation.level', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE
        CASE WHEN `type` = 'ERROR' THEN 'ERROR' ELSE 'DEFAULT' END)),
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.observation.input', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE
        CASE WHEN `type` IN ('CHAT_MESSAGES', 'TOOL_CALL_REQUEST') THEN `data` END)),
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.observation.output', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE
        CASE WHEN `type` NOT IN ('CHAT_MESSAGES', 'TOOL_CALL_REQUEST') THEN `data` END)),
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.observation.metadata.metrics', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE `metrics`)),
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.observation.metadata.iteration', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE CAST(`iteration` AS STRING))),
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.observation.metadata.job_id', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE `job_id`)),
      JSON_OBJECT(KEY 'key' VALUE 'langfuse.observation.metadata.statement_name', KEY 'value' VALUE JSON_OBJECT(KEY 'stringValue' VALUE `statement_name`))
    )
  ) AS `span`
  FROM (
    SELECT
      `agent_name`, `job_id`, `request_id`, `statement_name`, `iteration`, `type`, `data`, `metrics`,
      MD5(CONCAT_WS('|', `agent_name`, `request_id`)) AS `trace_id`,
      CAST(
        CAST(TIMESTAMPDIFF(SECOND, TO_TIMESTAMP_LTZ(0, 0), `$rowtime`) AS BIGINT) * 1000000000
        + CAST(DATE_FORMAT(`$rowtime`, 'SSS') AS BIGINT) * 1000000
        AS STRING
      ) AS `time_ns`
    FROM `agent_logs` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
  )
) s;
