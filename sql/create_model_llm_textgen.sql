-- The model every agent uses (USING MODEL `llm_textgen_model`): CSP Hosted Flink Model
-- Inference, so Confluent runs the model and there is no connection and no cloud key.
-- `uv run create-statements` fills in the model with --model (D-121); the placeholder below is
-- what it replaces.
CREATE MODEL IF NOT EXISTS `llm_textgen_model`
INPUT (prompt STRING)
OUTPUT (response STRING)
WITH (
  'provider' = 'confluent',
  'task' = 'text_generation',
  'confluent.model' = '<csp hosted model>',
  'confluent.params.max_tokens' = '50000'
);
