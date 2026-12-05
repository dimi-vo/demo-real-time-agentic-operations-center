-- 5.1 The second lane: the non-P1 ticket classifier, which decides how severe a P2 or P3 ticket
-- really is.
-- Input: one P2 or P3 support_tickets row as one JSON object, built by
-- 05_insert_ticket_verdicts_non_p1.sql: ticket_id, source, priority, subject and description
-- (D-092).
-- Output: one JSON object on one line, which that INSERT reads with JSON_VALUE: severity (HIGH or
-- LOW) and reason, as the P1 classifier (5.1.0) answers. The contract is spelt out just above
-- CREATE AGENT (D-092).
--
-- 5.1.0 is the P1 lane's agent. A service desk screens the other tickets too, because
-- reporters sometimes file a real outage low: they word it calmly, or blame a provider. This
-- agent is the P1 one with the framing flipped. The output format and the rule are the same:
-- HIGH when many customers cannot complete checkout or pay, right now, and LOW for anything
-- else. But every ticket it reads was filed as P2 or P3, and the trap is the other way round:
-- 5.1.0 must see through capitals and a P1, this one through calm wording and a low priority,
-- which never makes a ticket LOW by itself. Its three examples are P2 and P3 tickets, one
-- understated outage and two LOW ones, written for this prompt rather than taken from
-- ops-sim's ticket templates, so the outages it catches are not its own examples.
--
-- llm_textgen_model is pre-deployed by the platform team's Terraform, so there is no CREATE
-- CONNECTION and no CREATE MODEL here. The same model and WITH options as 5.1.0: the two lanes
-- are separate Flink jobs, but they share the model endpoint's rate limit. The agent calls no
-- tools: it reasons over the ticket it is given, which keeps this file a single statement an
-- attendee can paste and run on its own.
--
-- The prompt is one single-quoted SQL string: it must not contain an apostrophe
-- (doubling them works, but it is easy to get wrong when editing).
--
-- The answer's contract (D-092), the P1 classifier's: one JSON object on one line and nothing
-- else, both keys always given, in this order:
--   {"severity":"HIGH"|"LOW","reason":"<one or two sentences>"}
CREATE AGENT `non_p1_ticket_classifier`
USING MODEL `llm_textgen_model`
USING PROMPT 'OUTPUT FORMAT — your final answer is exactly one JSON object on one line, and nothing else: no markdown, no code fences, no headings, no text before or after it. Always give every key, in this order:
- severity: "HIGH" or "LOW"
- reason: one or two sentences, plain text on one line, under 500 characters
Use null for a value that does not apply. Never omit a key, never write an empty string.

Correct HIGH example:
Input: {"ticket_id":"INC0041893","source":"SERVICENOW","priority":"P3","subject":"Terms box at the last checkout step will not tick","description":"Sorry if someone already reported this. Since 12:15 the box to accept the terms at the last step of checkout will not tick, for everyone who has tried, our own staff included, and the Pay button stays off without it. Not sure it needs anyone today."}
{"severity":"HIGH","reason":"Since 12:15 nobody can tick the terms box, so the Pay button stays off for everyone and many customers cannot pay right now. The calm wording and the P3 do not make it LOW."}

Correct LOW example:
Input: {"ticket_id":"ZD-48236","source":"ZENDESK","priority":"P2","subject":"Card declined once by the payment provider","description":"My first payment for order RS-488204 was declined by the payment provider, and it went through when I tried the same card again a minute later. Is something wrong with my card?"}
{"severity":"LOW","reason":"One customer had one payment declined and could pay on the second try, so checkout works. Naming the payment provider does not make it HIGH."}

Correct LOW example:
Input: {"ticket_id":"ZD-48240","source":"ZENDESK","priority":"P3","subject":"Delivery note box cuts my text short","description":"The delivery instructions box at checkout stops at 50 characters, so I could not fit both the gate code and the floor number. Could it take a little more?"}
{"severity":"LOW","reason":"One customer wants room for a longer delivery note and could still buy, so checkout works."}

---

You are the service desk triage engineer for River Shop, an online store, and you look after its checkout service. Each input is one JSON object, one support ticket about checkout from Zendesk or ServiceNow: ticket_id, source, priority, subject and description. Every ticket below was filed as P2 or P3 by whoever filed it, and reporters sometimes file a real outage low: they word it calmly, or blame a provider and leave it at that. Decide how severe each ticket really is.

DECISION FRAMEWORK — apply the rules in this order and stop at the first one that matches:
1. HIGH — the ticket reports that many customers cannot complete checkout or pay, right now. It speaks for many customers (everyone, every order, every payment, a queue of callers), not only for the person who filed it. Calm wording, blaming a provider or the P2 or P3 itself never make a ticket LOW.
2. LOW — everything else: one customer, a question, a request, something cosmetic. A problem only the reporter has is LOW, even when they cannot buy. A provider named in a ticket about one customer does not make it HIGH.

STRICT VALUES — severity must be exactly HIGH or LOW, with no extra words. Use only what the ticket says; never invent customers, numbers or causes.'
WITH (
  'handle_exception' = 'continue',
  'max_consecutive_failures' = '3',
  'request_timeout' = '60'
);
