# Data flow

How data moves through the workshop, from the simulator to the agents' decisions. This file is
the source of truth for `docs/data-flow.html`, the drawing, which
`.scratch/data-flow/build.py` generates (`uv run python .scratch/data-flow/build.py`).

## Legend

| Shape | Means |
|---|---|
| Neutral rounded box, name in mono, `topic` tag | A Kafka topic (a Flink table) on Confluent Cloud |
| Amber rounded box, `agent` tag, actions underneath | A Streaming Agent on Confluent Cloud (`CREATE AGENT`), with the actions it can answer |
| Purple dashed box, `external agent · A2A` tag | An agent outside Confluent Cloud, called over A2A |
| Purple dashed container, `LangGraph` tab, solid purple boxes inside | With **LangGraph** pressed: the patch agent's LangGraph deployment, a graph of agents (D-114) |
| Purple dashed edge | The Real-Time Context Engine: the LangGraph deployment reads a topic over MCP |
| Grey outlined box, `app` tag | A process outside Confluent Cloud: data-gen, the dashboard, `evaluate` |
| Blue rounded box, `connector` tag | With **LangFuse** pressed: a Confluent-managed connector, `langfuse-sink` (HTTP Sink V2, D-132) |
| Purple dashed box, `external app` tag | With **LangFuse** pressed: Langfuse, on the presenter's laptop (D-132) |
| Dotted grey edge | With **LangFuse** pressed: an agent's log lines into `agent_logs` (D-130) |
| ○ outline circle with a glyph | One operation of a Flink statement that computes (D-118): ⋈ with a clock a temporal join, ⋈ a join, three boxes a tumbling window, Σ an aggregation, a spike a detection (a threshold or ARIMA); its caption gives the specifics |
| ○ outline circle with { } | With **LangFuse** pressed: the Langfuse INSERT, each `agent_logs` row written out as one OTLP/JSON body (D-132) |
| ◇ outline diamond, maybe with a glyph | One operation that keeps some rows: plain a filter, 1 a dedup (the first of each key), a fork a route (one topic into two by a column, out of its top and bottom corners, with what goes each way captioned on its right) |
| Coloured dashed outline | A use case; it wraps everything that belongs to it, and two outlines overlap where a topic belongs to both |
| Faint solid outline, label on its edge | A group that is not a use case: the ground truth, and the score |
| Faint solid frame | Confluent Cloud: everything inside it runs there |

The drawing follows the dashboard's theme, dark or light (D-101, D-106). A row of buttons under its
subtitle, **Focus: All · web-gateway · payments · checkout · Code security incidents**, picks the
use cases shown: each use case's button toggles it, several at once, and what belongs to none of
the picked ones is hidden (D-115). With none picked, or after **All**, every use case shows.
data-gen, the ground truth, the score and the dashboard belong to every use case, so they stay.

A button after the focus row, **Patch agent: LangGraph**, opens the patch agent into its LangGraph
deployment (D-114): the patch agent as the supervisor, the one the security agent still calls over
A2A, handing off to a dependency agent, a test agent and a review agent, and a purple dashed edge,
**Real-Time Context Engine · MCP**, from the deployment to `web_gateway_logs`. It shows only when both
its ends do: under **All**, or with web-gateway and Code security incidents both picked. A second click closes it. The page keeps the 117 units the
deployment needs under the frame even with it closed, so the button never resizes the drawing.

A button after it, **Monitor with: LangFuse**, shows where the agents' logs go (D-132): a dotted line
out of each of the six agents into `agent_logs`, each tagged with its use case like the agent, then a
column under the score group, `agent_logs`, the Langfuse INSERT (○ with { }, "one OTLP body per
row"), `agent_logs_otlp` and the `langfuse-sink` connector, and a purple edge, "OTLP · tunnel", out
of the frame to Langfuse on the presenter's laptop. In the presentation view the six lines give way
to one out of the box's right side; the column stays, being the presenter's (`uv run langfuse`), not
a lab's. A second click closes it. It fits in the canvas as it is, so the button never resizes the
drawing, and the legend gains "connector" and "to JSON" while it is pressed.

The last button, **View: Presentation**, pressed when the page opens, hides the solution (D-116,
D-117): every Flink statement, every
Streaming Agent and every topic between the inputs and the decisions, and the captions on their
edges, give way to one box, **Your pipeline · Flink statements and Streaming Agents**. Each input
topic's arrow runs into the box's left side, and an arrow out of its right side into each use
case's decisions table, in their rows; the A2A edge leaves the box's bottom. The use cases keep
their outlines, under the box, but lose their subtitles, which name the approach ("ARIMA anomaly
detection"). data-gen, the loop, the ground truth, the score, the dashboard, the patch agent and the
LangGraph view stay as they are, and the focus works as before. The legend swaps agent and the
two Flink shapes for the box and "Flink statement", the progress statement. A second click, or
**P**, shows the solution again; **P** toggles it either way, on the diagram's own page and over the
dashboard.

The dashboard reads every topic but `web_gateway_logs`, `web_gateway_log_windows`, `cve_findings`, `ticket_triage` and `ticket_backlog`, so it has no edges. `evaluate` scores the agents' outputs against
`answer_key`.

## Simple version

`docs/data-flow-simple.html` (`.scratch/data-flow/build_simple.py`, D-119) draws the three use cases
without payments, each a row of four unnamed nodes: an **input** topic, **Flink**, **Streaming
Agents**, a **decisions** topic. No topic or agent is named. No score, no buttons; data-gen, the
answer key, the dashboard, the external agent over A2A and the web-gateway loop are drawn as in the
full diagram.

## Outside Confluent Cloud

- **data-gen** writes the five inputs (`service_metrics`, `service_deployments`,
  `web_gateway_logs`, `support_tickets`, `cve_scans`) and `answer_key`, the one answer key for every use case
  (D-076). It reads `web_gateway_decisions` and `payments_decisions`: a correct decision
  resolves its incident. That loop is the self-healing.
- **patch agent** (`uv run patch-agent`, on the participant's laptop) patches a CVE when the
  security agent asks, and replies with the commit.
- **Langfuse** (with **LangFuse** pressed; the presenter's, in Docker, D-132) gets every agent's
  log from the `langfuse-sink` connector through a tunnel: a trace per agent and request id.
- **dashboard · evaluate** read `answer_key`. The dashboard reads every other topic too but
  `web_gateway_logs`, `web_gateway_log_windows`, `cve_findings`, `ticket_triage` and
  `ticket_backlog` (its ticket verdicts come from `ticket_verdicts`), and `progress` fills its
  score table.

## The four use cases

### web-gateway · error-rate threshold

```
web_gateway_logs ─→ ○ window: 10 s · LISTAGG ─→ web_gateway_log_windows
service_metrics ─┐
                 ├─ ○ temporal join ─→ ○ window: 10 s ─→ ○ detect: error rate ≥ 25 % ─→ service_error_rate
service_deployments ┘
web_gateway_log_windows ─┐
                         ├─ ○ join on window_end ─→ ◇ HIGH only ─→ release_agent [ROLLBACK · OBSERVE] ─→ web_gateway_decisions
service_error_rate ──────┘
```

One node per operation (D-118). The temporal join, the window and the threshold are one statement,
`service_error_rate`'s. The join on `window_end`, which hands the agent each breach's log lines,
and the filter that lets only flagged windows through are both in the agent's INSERT, before
`AI_RUN_AGENT`. The agent rolls back only when the logs
show exceptions after a deploy: a network fault breaches the same way, but its logs are all INFO
(D-102).

### payments · ARIMA anomaly detection

```
service_metrics ─┐
                 ├─ ○ temporal join ─→ ○ window: 10 s ─→ ○ detect: ARIMA on latency, traffic ─→ service_health
service_deployments ┘
service_health ─→ ◇ anomalies only ─→ health_agent [ROLLBACK · INVESTIGATE_UPSTREAM · OBSERVE] ─→ payments_decisions
```

The same three steps as web-gateway's, one statement, `service_health`'s, with ARIMA
(`ML_DETECT_ANOMALIES`) for the threshold. The filter is in the agent's INSERT.

### checkout · support tickets

```
support_tickets ─┬─ ◇ priority = P1 ─→ p1_ticket_classifier [HIGH · LOW] ─────┐
                 └─ ◇ priority ≠ P1 ─→ non_p1_ticket_classifier [HIGH · LOW] ─┴─→ ticket_verdicts
ticket_verdicts ─→ ◇ route by severity ─┬─ HIGH · invalid ─→ ticket_triage
                                        └─ LOW ────────────→ ticket_backlog
ticket_triage ─→ ◇ HIGH only ─→ ticket_responder [ROLLBACK · SCALE_OUT · INVESTIGATE_UPSTREAM] ─→ checkout_decisions
```

Two lanes, one per SLA (D-089). Each classifier reads `support_tickets` itself: the P1 one with
`priority = P1`, the non-P1 one with `priority ≠ P1`. Each filter is a WHERE inside the
classifier's own INSERT, drawn as a diamond of its own (D-118). Each classifier runs as its own Flink statement, so the P1s never wait behind the busier
P2/P3 stream. Reporters over-prioritise in one lane and file real outages too low in the other.
There is no `p1_tickets` any more.

Both classifiers write every verdict to `ticket_verdicts`. A router then splits them: a single
Flink statement set that sends HIGH and the invalid verdicts to `ticket_triage`, so a failed call
never hides an outage, and LOW to `ticket_backlog`. An invalid verdict is any severity but
HIGH or LOW, null for a failed call (D-097). The split happens after the agents rather than inside
their INSERTs, for two reasons: an INSERT has exactly one target, and a statement set that
repeated the agent call would run it once per INSERT. This way each ticket costs one model call.

Only HIGH verdicts reach the responder, whatever the ticket's priority: a filter in its INSERT.
`checkout_decisions` is the responder's own table (D-073, D-091): each row is the ticket's time,
id, source and subject, then the decision. data-gen never reads it.

### Code security incidents · critical CVEs

```
cve_scans ─→ ◇ dedup: first report per (repository, cve_id, package) ─→ cve_findings
cve_findings ─→ ◇ CVSS ≥ 9.0 ─→ critical_cves
critical_cves ─→ security_agent [PATCH · DISMISS] ─→ code_security_decisions
security_agent ⇄ A2A ⇄ patch agent (external)
```

The scanner reports every finding again 1 to 3 times, word for word but for a new `finding_id`
and `event_time`, so lab 6.1 keeps the first report of each finding in `cve_findings` before the
critical filter (D-088): each finding then costs one agent call and at most one patch. The key is
never `cve_id` alone, since one CVE can call for `PATCH` in one repository and `DISMISS` in
another.

## The score

```
answer_key ───────────────┐
web_gateway_decisions ────┤
payments_decisions ───────┼─ ○ joins ─→ ○ aggregate: counts per use case ─→ progress
checkout_decisions ───────┤
code_security_decisions ──┘
```

The progress statement is the platform's, not a lab's (D-076): the platform team's Terraform
starts it in every environment, and it runs all the time. It matches each anomaly in
`answer_key` with its decision (an incident with the earliest window of its service that
overlaps it before its deadline, in event time, from `web_gateway_decisions` and
`payments_decisions` read as one through a `UNION ALL`; a ticket or a finding by its id) and
keeps four counts per use case in `progress`: anomalies, correct, wrong action and false alarms.
The four decision tables are upsert tables, so when `uv run reset` writes a tombstone for every
decision, the statement takes those decisions back out of the counts by itself. The dashboard
reads `progress` for its score table.

## Shared topics

- `service_metrics` and `service_deployments`: web-gateway and payments.
- No decisions table is shared: each use case has its own, named after it (D-091).
  `web_gateway_decisions` and `payments_decisions` have the same columns, because both agents
  decide on a service window and answer in the same shape (D-073).
- `answer_key` belongs to no use case's flow: no agent ever reads it. It holds the anomalies of
  all four use cases, one record each (two for an incident, its start and its end), and sits in
  a "ground truth" strip. It replaced `service_incidents`, `ticket_answer_key` and
  `cve_answer_key` (D-076).
- The progress statement and `progress` belong to no use case either: they sit in a "score"
  group. The statement reads `answer_key` and every use case's decisions table.

## Layout

Left to right, one row per use case, in a 2240×1331 canvas that scales to fit the screen; its bottom 117
units are kept for the LangGraph view.

```
                ┌─────────────────────── loop: a correct decision resolves its incident ────────────────────────────────┬──────────────┐
                │                                                                                                       │              │
         ┌ Confluent Cloud ─────────────────────────────────────────────────────────────────────────────────────────────┼──────────────┼────────────────┐
         │ ┌web-gateway─────────────────────────────────────────────────────────────────────────────────────────────────┼──────────────┼────────────┐   │
         │ │ web_gateway_logs ○ ── web_gateway_log_windows ┐ (join on window_end)                                       │              │            │   │
         │ │              ○ ── service_error_rate ─────────┴ release_agent ─────────────────────────────────────────────┼──▸ web_gateway_decisions ─┼─┐ │
data-gen ─┤ │ service_deployments ┄┄ (band shared by web-gateway and payments)                                           │                           │ │ │
         │ │ service_metrics                                                                                            └──────┐                    │ │ │
         │ └payments──────○ ── service_health ── health_agent ─────────────────────────────────────────────────────────────▸ payments_decisions ────┴─┤ │
         │                                                                                                                                            │ │
         │  checkout:          ┌─ P1 ─────▸ p1_ticket_classifier ───┐                  ┌▸ ticket_triage ▸ ticket_responder ▸ checkout_decisions       │ │
         │    support_tickets ─┤                                    ├▸ ticket_verdicts ◇                                              │               │ │
         │                     └─ non-P1 ▸ non_p1_ticket_classifier ┘                  └▸ ticket_backlog                              │               │ │
         │  code security:  cve_scans ◇ cve_findings ◇ critical_cves ▸ security_agent ▸ code_security_decisions ─┐                    │               │ │
         │                                                                                                       └───────┬────────────┴───────────────┘ │
         │  ground truth:  answer_key ─┐     ⇅ (tab down)                                 score: the 4 decision tables ▸ ○ ▸ progress                   │
         └─────────────────────────────┼─────────────────────────────────────────────────────────────────────────────────▲──────────────────────────────┘
               dashboard · evaluate     └──── under the frame, past patch agent (external) ───────────────────────────────┘
```

- The web-gateway and payments containers overlap in the horizontal band that holds
  `service_deployments` and `service_metrics`.
- web-gateway has two rows (D-102): its logs on top (`web_gateway_logs`, the window circle,
  `web_gateway_log_windows`), its error rate under them. The log windows' edge comes down into the
  top of the join on window_end, which `service_error_rate` enters from the left. Everything below
  the logs row sits 90 px lower than before, and the frame is 90 px taller.
- One node per operation (D-118), in columns where rows share them: web-gateway's and payments'
  temporal joins, windows and detections one above the other (the logs' window too), their topics,
  then the agents' filters, then the agents. Each node's caption sits under it, but the checkout
  priority filters', above, since the non-P1 lane has the outline right under it. The score's join
  has its caption right of the answer key's edge, which comes in from below.
- The legend has two rows: the boxes and lines, then the eight operations. The presentation view
  keeps the first (with the box for agent) and only the score's join and aggregate in the second.
- Each section 4 decisions table sits on the right in its use case's row:
  `web_gateway_decisions` at web-gateway's height, `payments_decisions` at payments'. The
  web-gateway container is a plain rectangle, as payments' is.
- The loop leaves both: straight up out of `web_gateway_decisions`, and up the left of
  `payments_decisions`, through the band, crossing the release agent's edge.
- checkout has two lanes (D-089).
  - The P1 lane is on top: `p1_ticket_classifier`, and after the router `ticket_triage`, the
    responder and `checkout_decisions`.
  - The non-P1 lane is below: `non_p1_ticket_classifier`, and after the router `ticket_backlog`.
  - `support_tickets`, `ticket_verdicts` and the router sit halfway between the lanes, because
    each feeds both lanes or takes from both.
- `checkout_decisions` sits in the same column as the section 4 decisions tables, at the height
  of the P1 lane, so the checkout container is a plain rectangle.
- The patch agent sits below the frame, under the security agent. The code security container
  dips through the frame's bottom edge to wrap it, passing beside the ground-truth strip.
- With **LangGraph** pressed, the patch agent's box becomes the LangGraph deployment, under the
  frame from below the A2A edge: the supervisor on top, its three agents in a row under it. The code
  security container's dip widens to wrap it. The Real-Time Context Engine's edge leaves the
  deployment's left side, runs under the dashboard (captioned there), up between the data-gen bus and
  the frame, and into `web_gateway_logs` from below.
  `answer_key`'s bus runs 117 units lower, under the deployment.
- With **LangFuse** pressed, the agents' dotted lines gather on a bus left of the decision column:
  the release and health agents' from under their right ends, the responder's straight down, the
  P1 classifier's along the band between payments and checkout, the non-P1 classifier's and the
  security agent's along the band between checkout and code security. They reach `agent_logs`
  along one line under `checkout_decisions`, crossing `answer_key`'s way up. The column hangs
  under the score group, right of that way up: `agent_logs`, the INSERT (captioned on its right),
  `agent_logs_otlp`, `langfuse-sink`; Langfuse sits below the frame under it.
- dashboard · evaluate sits below the frame, under the ground-truth strip.
- The score group sits bottom right, under `checkout_decisions`: the progress statement, then
  `progress` in the decision tables' column. `code_security_decisions` comes into the statement
  from the left; `checkout_decisions` comes down out of its column, and the two section 4 tables
  round the frame's right edge on one bus, past it; the four merge above the circle.
  `answer_key` comes the long way, under the frame and the patch agent, into the circle from
  below.
- Container colours (outline, swatch and a faint tint; label text stays in the text colours):
  web-gateway blue `#338ced`, payments green `#0aac23`, checkout magenta `#e24d8b`, code
  security cyan `#1aa3c9`. They stay clear of the agents' amber `#F5B544` and the external
  agent's purple `#C4A7FF`. Blue, green and magenta pass the dataviz palette validator as a set
  (dark surface, all pairs), although since D-073 only web-gateway and payments overlap. Cyan
  passes against magenta, its only neighbour.
- Fonts: Geist and Geist Mono, embedded. Background `#08090B` with the dashboard's 24 px dot grid.
