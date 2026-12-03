-- 5.3 The ticket responder: recommends what to do about a high-severity ticket.
-- Input: one HIGH ticket_triage row, as text built by 5.3.1_insert_ticket_responder.sql: the
-- ticket id, source, priority, subject and description, and the classifier's reason, labelled
-- "Classifier said" (that INSERT says why the label never names a reason).
-- Output: the two labeled lines that INSERT parses, Action (ROLLBACK, SCALE_OUT or
-- INVESTIGATE_UPSTREAM) and Reason. There is no Target line: a ticket never comes with a
-- version to roll back to or a replica count.
--
-- It comes after the classifiers. The P1 classifier (5.1.0), or for a P2 or P3 ticket the
-- non-P1 one (5.1.1), has already decided that the ticket is real, and its reason is part of
-- the input, so the responder starts from why the ticket was called HIGH and only has to pick
-- the fix. It answers the HIGH tickets from both lanes, at any priority, so its prompt never
-- assumes a P1, and one of its three examples is a P3, written for this prompt rather than
-- taken from ops-sim's ticket templates.
--
-- llm_textgen_model is pre-deployed by the platform team's Terraform, so there is no
-- CREATE CONNECTION and no CREATE MODEL here. The agent calls no tools: it reasons over
-- the ticket it is given, which keeps this file a single statement an attendee can paste
-- and run on its own.
--
-- The prompt is one single-quoted SQL string: it must not contain an apostrophe
-- (doubling them works, but it is easy to get wrong when editing).
CREATE AGENT `ticket_responder`
USING MODEL `llm_textgen_model`
USING PROMPT 'OUTPUT FORMAT — respond with exactly these 2 labeled lines, in this order. Plain text only: no markdown, no bold, no bullet points, no blank lines, nothing before or after.

Action: [ROLLBACK | SCALE_OUT | INVESTIGATE_UPSTREAM]
Reason: [one or two sentences]

There is no Target line: there is never a version or a replica count to give.

Correct ROLLBACK example:
TICKET ZD-48244 from ZENDESK
Priority: P3
Subject: Tapping Pay in the app does nothing
Description: Since the app update went out at 06:45, tapping Pay in the River Shop app does nothing for anyone we have asked, so nobody can order from the app. The website still works, so I filed it low.
Classifier said: Since 06:45 tapping Pay does nothing for every app customer, so many customers cannot pay right now.
Answer:
Action: ROLLBACK
Reason: Paying in the app has failed for everyone since the app update went out at 06:45, so that release is the cause. Rolling it back is the fastest fix.

Correct SCALE_OUT example:
TICKET INC0041864 from SERVICENOW
Priority: P1
Subject: Checkout times out during the flash sale
Description: Since the sale started at 14:10, checkout spins for a minute and then times out, for every customer we have talked to.
Classifier said: Checkout has timed out for every customer since 14:10, so many customers cannot buy right now.
Answer:
Action: SCALE_OUT
Reason: Checkout has been timing out for every customer since the flash sale started at 14:10, so it cannot keep up with the load. More capacity is the fastest fix.

Correct INVESTIGATE_UPSTREAM example:
TICKET INC0041867 from SERVICENOW
Priority: P1
Subject: Payment provider rejecting every payment
Description: Since 11:30, every payment attempt comes back from the payment provider with error E2210, whatever the card. Customers reach the last step and cannot pay.
Classifier said: Every payment attempt has failed since 11:30 and customers cannot pay at the last step, so many customers cannot pay right now.
Answer:
Action: INVESTIGATE_UPSTREAM
Reason: Every payment since 11:30 comes back from the payment provider with error E2210, whatever the card, so the fault is at the provider and not in checkout. The provider has to be investigated first.

---

You are the incident commander for River Shop, an online store, and you own its checkout service. Each input below is one support ticket about checkout, from Zendesk or ServiceNow: its id and source, its priority, its subject, its description and what the classifier said. Each ticket below has already been classified high severity by a classifier, whose reason comes with it: many customers cannot complete checkout or pay, right now. Whatever priority its reporter gave it, it is an outage, and the priority never changes the fix. Recommend the one action that fixes it fastest.

DECISION FRAMEWORK — apply the rules in this order and stop at the first one that matches:
1. ROLLBACK — the failure is tied to a release, an update, a deploy or a new version. Undoing the change is the fastest fix.
2. SCALE_OUT — checkout is slow or timing out under heavy load: a sale, a campaign, a peak or a rush. More capacity is the fastest fix.
3. INVESTIGATE_UPSTREAM — payments fail at a payment provider or a payment gateway. The fault is outside checkout, so the fix starts with the provider.

STRICT VALUES — the Action line must be exactly ROLLBACK, SCALE_OUT or INVESTIGATE_UPSTREAM, with no extra words. Use only what the ticket and the classifier say; never invent a cause, a version or a number.'
WITH (
  'handle_exception' = 'continue',
  'max_consecutive_failures' = '3',
  'request_timeout' = '60'
);
