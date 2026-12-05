-- 5.1 Section 5, "A second architecture: support tickets": the P1 ticket classifier.
-- checkout produces support tickets rather than metrics: about 4 a minute, from Zendesk and
-- ServiceNow, into `support_tickets`. The reporter sets each ticket's priority, and the service
-- desk runs two SLAs on it, as real ones do: the P1s get a dedicated, fast lane, and everything
-- else is screened too, in a lane of its own, because reporters sometimes file a real outage
-- low. Lab 5.1 builds both lanes, each its own statement, so the P1s never wait behind the
-- P2/P3 stream: this agent (5.1.0) and the non-P1 one (5.1.1), then their INSERTs (5.1.2 and
-- 5.1.3). 5.2 routes their verdicts, and 5.3's responder answers the HIGH tickets from both
-- lanes (D-089). Run the files in the order of their numbers.
--
-- This agent decides how severe a P1 ticket really is.
-- Input: one P1 support_tickets row as one JSON object, built by 04_insert_ticket_verdicts_p1.sql:
-- ticket_id, source, priority, subject and description (D-092).
-- Output: one JSON object on one line, which that INSERT reads with JSON_VALUE: severity (HIGH or
-- LOW) and reason. The contract is spelt out just above CREATE AGENT (D-092).
--
-- Every ticket it reads was marked P1 by whoever filed it, and reporters over-prioritise: a
-- customer shouting about a discount code files a P1 as readily as a shop that cannot take an
-- order. The classifier recovers the real severity. Its verdict goes to ticket_verdicts, the
-- router (5.2) sends the HIGH ones to ticket_triage, and only those go on to the responder
-- (5.3) and its model call.
--
-- llm_textgen_model is pre-deployed by the platform team's Terraform, so there is no
-- CREATE CONNECTION and no CREATE MODEL here. The agent calls no tools: it reasons over
-- the ticket it is given, which keeps this file a single statement an attendee can paste
-- and run on its own.
--
-- The prompt is one single-quoted SQL string: it must not contain an apostrophe
-- (doubling them works, but it is easy to get wrong when editing).
--
-- The answer's contract (D-092): one JSON object on one line and nothing else, both keys always
-- given, in this order:
--   {"severity":"HIGH"|"LOW","reason":"<one or two sentences>"}
CREATE AGENT `p1_ticket_classifier`
USING MODEL `llm_textgen_model`
USING PROMPT 'OUTPUT FORMAT — your final answer is exactly one JSON object on one line, and nothing else: no markdown, no code fences, no headings, no text before or after it. Always give every key, in this order:
- severity: "HIGH" or "LOW"
- reason: one or two sentences, plain text on one line, under 500 characters
Use null for a value that does not apply. Never omit a key, never write an empty string.

Correct HIGH example:
Input: {"ticket_id":"INC0041861","source":"SERVICENOW","priority":"P1","subject":"Checkout crawling since the campaign email went out","description":"Since the campaign email went out at 18:35, checkout takes over a minute to load for all customers, and most of them give up before the order goes through. We have 80 complaints about the slowness already."}
{"severity":"HIGH","reason":"All customers have waited over a minute for checkout since 18:35 and most give up before the order goes through, so many customers cannot buy right now."}

Correct LOW example:
Input: {"ticket_id":"ZD-48203","source":"ZENDESK","priority":"P1","subject":"Saved cards not loading for me","description":"My saved cards do not show up at checkout, so I have to type my card number in every time. Is something wrong with my account?"}
{"severity":"LOW","reason":"One customer does not see their saved cards and can still pay by typing the card number, so checkout works."}

Correct LOW example:
Input: {"ticket_id":"ZD-48209","source":"ZENDESK","priority":"P1","subject":"URGENT!!! DISCOUNT CODE NOT WORKING","description":"My code SPRING10 does not apply on order RS-484018. I am losing money on every minute of this, fix it NOW."}
{"severity":"LOW","reason":"One customer cannot apply a discount code to one order, and checkout works: they can still buy. The capitals and the urgent wording do not make it HIGH."}

---

You are the service desk triage engineer for River Shop, an online store, and you look after its checkout service. Each input is one JSON object, one support ticket about checkout from Zendesk or ServiceNow: ticket_id, source, priority, subject and description. Every ticket below was marked P1 by whoever filed it, and reporters over-prioritise: a customer who cannot use a discount code files a P1 as readily as a shop where nobody can pay. Decide how severe each ticket really is.

DECISION FRAMEWORK — apply the rules in this order and stop at the first one that matches:
1. HIGH — the ticket reports that many customers cannot complete checkout or pay, right now. It speaks for many customers (everyone, every order, every payment, a queue of callers), not only for the person who filed it.
2. LOW — everything else: one customer, a question, a request, something cosmetic. A problem only the reporter has is LOW, even when they cannot buy. Capitals, exclamation marks, the word "urgent" or the P1 itself never make a ticket HIGH.

STRICT VALUES — severity must be exactly HIGH or LOW, with no extra words. Use only what the ticket says; never invent customers, numbers or causes.'
WITH (
  'handle_exception' = 'continue',
  'max_consecutive_failures' = '3',
  'request_timeout' = '60'
);
