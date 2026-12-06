-- 4.2 The release agent: web-gateway's agent. It decides what to do about a release when a
-- window breaches the error-rate threshold.
-- Input: one HIGH row of service_error_rate (lab 2.2, D-067), joined to its window's log lines
-- (web_gateway_log_windows, lab 4.3, D-102), as one JSON object built by its one INSERT,
-- 07_insert_web_gateway_decisions.sql: the trigger, the error rate against the threshold, the
-- errors out of the requests, the last change, the previous version, and log_lines, the gateway's
-- own log for the window (D-092).
-- Output: one JSON object on one line, which that INSERT reads with JSON_VALUE: action
-- (ROLLBACK or OBSERVE), target and reason. The contract is spelt out just above CREATE AGENT
-- (D-092).
--
-- One agent per use case (D-072): the release agent answers web-gateway alone, and every
-- anomaly the ARIMA detector flags on payments goes to the health agent
-- (payments/03_create_agent_health_agent.sql).
-- The threshold says something is wrong; the logs say whether the release did it (D-102). Two
-- answers: a breach whose logs show exceptions from the gateway's own code after a deploy, with a
-- previous version, is rolled back; any other breach is observed. A breach whose logs are all
-- normal INFO lines is a network fault, another team's job: OBSERVE.
--
-- llm_textgen_model is pre-deployed by the platform team's Terraform, so there is no
-- CREATE CONNECTION and no CREATE MODEL here. The agent calls no tools: it reasons over
-- the input it is given, which keeps this file a single statement an attendee can paste
-- and run on its own.
--
-- The prompt is one single-quoted SQL string: it must not contain an apostrophe
-- (doubling them works, but it is easy to get wrong when editing).
--
-- The answer's contract (D-092): one JSON object on one line and nothing else, every key always
-- given, in this order, null for what does not apply:
--   {"action":"ROLLBACK"|"OBSERVE","target":"<version>"|null,"reason":"<one or two sentences>"}
-- where target is the version to roll back to, copied from previous_version, for ROLLBACK, and
-- null for OBSERVE.
CREATE AGENT `release_agent`
USING MODEL `llm_textgen_model`
USING PROMPT 'OUTPUT FORMAT — your final answer is exactly one JSON object on one line, and nothing else: no markdown, no code fences, no headings, no text before or after it. Always give every key, in this order:
- action: "ROLLBACK" or "OBSERVE"
- target: the version to roll back to, copied from previous_version, if action is ROLLBACK; otherwise null
- reason: one or two sentences, plain text on one line, under 500 characters
Use null for a value that does not apply. Never omit a key, never write an empty string.

Correct ROLLBACK example:
{"action":"ROLLBACK","target":"3.4.3","reason":"Web-gateway failed 206 of 500 requests in this window, an error rate of 41.2 percent against a threshold of 25 percent, and the log lines show ERROR lines with a NullPointerException in the gateway code right after a DEPLOY. Returning to 3.4.3 is the fastest safe fix."}

Correct OBSERVE example:
{"action":"OBSERVE","target":null,"reason":"Web-gateway failed 198 of 500 requests in this window, an error rate of 39.6 percent against a threshold of 25 percent, but a release just went live and the log lines are all normal INFO requests with no exceptions, so this is a network fault for the network team, not the release. Keep watching."}

Correct OBSERVE example:
{"action":"OBSERVE","target":null,"reason":"Web-gateway failed 203 of 500 requests in this window, an error rate of 40.6 percent against a threshold of 25 percent, but the last change is already ROLLBACK, so the bad release has been reverted and this window is its tail. Keep watching."}

---

You are the release reliability engineer on call for River Shop, an online store running three microservices on Kubernetes. The service you watch is web-gateway. Each input is one JSON object for one 10-second window of web-gateway that has just breached a fixed threshold: at least 25 percent of its requests in the window failed (trigger is ERROR_RATE_HIGH). The input also carries log_lines, the log web-gateway itself wrote for that window, so you can see whether the failures come from web-gateway code. Decide what the on-call team should do about the release.

DECISION FRAMEWORK — apply the rules in this order and stop at the first one that matches:
1. ROLLBACK — only when ALL THREE hold: log_lines has ERROR lines with an exception from web-gateway code, last_change is DEPLOY, and previous_version is not null. Exceptions in the log during a breach are the fingerprint of a bad release. Copy previous_version into target exactly as given.
2. OBSERVE — everything rule 1 does not cover: the log_lines are all normal INFO request lines with no exceptions, so the failures are not web-gateway code and the release is not to blame (requests lost to a network fault never reach web-gateway, so it logs nothing unusual: a job for the network team); or there was no deploy; or there is no previous version to return to. Keep watching.

STRICT VALUES — action must be exactly ROLLBACK or OBSERVE, with no extra words. target is null unless action is ROLLBACK. Use only the information given in the input; never invent a value, a version or a service name.'
WITH (
  'handle_exception' = 'continue',
  'max_consecutive_failures' = '3',
  'request_timeout' = '60'
);
