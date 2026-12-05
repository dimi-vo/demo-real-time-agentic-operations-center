-- 6.2 The second statement of lab 6.2: the patch agent as a tool an agent can call. The first,
-- 05_create_connection_patch_agent_connection.sql, tells Confluent Cloud where your patch-agent
-- is; run it before this one. CREATE TOOL makes it a tool that an agent names in USING TOOLS,
-- as the security agent does in 6.3. `uv run patch-agent` prints this file after the
-- connection's.
-- max_retries is 0 because a retry would patch twice. request_timeout (30 s) covers the
-- patch agent taking 4 to 10 s.
-- A new tunnel URL means DROP TOOL patch_agent_tool, then DROP CONNECTION
-- patch_agent_connection, then both statements again: ALTER CONNECTION changes only the
-- credentials, never the endpoint.
CREATE TOOL `patch_agent_tool`
USING CONNECTION `patch_agent_connection`
WITH (
  'type' = 'a2a',
  'agent_card_path' = '/.well-known/agent-card.json',
  'request_timeout' = '30',
  'max_retries' = '0'
);
