CREATE TOOL `patch_agent_tool`
USING CONNECTION `patch_agent_connection`
WITH (
  'type' = 'a2a',
  'agent_card_path' = '/.well-known/agent-card.json',
  'request_timeout' = '30',
  'max_retries' = '0'
);
