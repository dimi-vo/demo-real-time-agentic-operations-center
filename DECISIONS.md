# Decisions

Every decision this brief didn't make, and every place I departed from it, the
reference repo, or the current Confluent docs, is recorded here. Types:

- `DECISION` — a choice the brief left open.
- `ASSUMPTION` — something I believe but couldn't confirm (confirm at the next break).
- `DEVIATION` — I did something differently from the brief.
- `WORKAROUND` — a temporary fix; the proper fix is described.

Each entry states **what**, the **options**, the **choice**, **why**, and the **impact**.
Workarounds are also marked in code with `# WORKAROUND(D-0NN): ...`.

Assumptions awaiting confirmation are listed first in each break report.

---

## Phase 0

### D-001 · DECISION · Repository layout and Python package split
**What.** How to organize the new repo's Python code.
**Options.** (a) One flat package; (b) mirror the reference's split of a generator
package (`datagen/`) plus a tooling package (`scripts/`).
**Choice.** (b). A generator package `opsgen/` (the equivalent of the reference's
`datagen/`), a tooling package `scripts/` (deploy helpers, reset, setup-rtce,
dashboard, evaluate), `deploy.py` at the root, `platform-team/` for Terraform,
`sql/` for canonical SQL, `tests/` for cross-cutting tests. See PLAN.md §3.
**Why.** The brief says to mirror the reference layout; the split keeps the
offline-testable generator independent of the Confluent tooling.
**Impact.** Import paths and `pyproject.toml` entry points follow this layout.

### D-002 · DECISION · Generator package named `opsgen`
**What.** Name of the generator package (reference: `datagen`).
**Options.** `datagen`, `opsgen`, `simgen`, `generator`.
**Choice.** `opsgen`.
**Why.** "ops" matches the AIOps story and the `ops-sim` / `ops-wall` command names;
short and unambiguous.
**Impact.** `ops-sim = opsgen.cli:main`; tests live in `opsgen/tests/`.

### D-003 · DECISION · Resource naming prefix `RIVER-OOPS-DEMO` (confirmed at Break 0; superseded by D-103)
**What.** The fixed names the platform team gives the cluster and Flink pool, which
the deploy finds by name (reference: `RIVER-RACING-DEMO-CLUSTER` / `-pool`).
**Options.** `RIVER-SHOP-DEMO`, `RIVERSHOP-DEMO`, `AIOPS-DEMO`, `RIVER-OOPS-DEMO`.
**Choice (confirmed by the user at Break 0).** `RIVER-OOPS-DEMO-CLUSTER` and
`RIVER-OOPS-DEMO-pool`; environment named `<sanitized local part>-<4 hex>_env`;
credential-card prefix `DEMO` (`runs/pre-provisioned/credentials/DEMO.env`).
**The store/narrative brand stays "River Shop"** (the services, data, dashboard and
walkthrough copy, per brief §1) — only the Confluent cluster/pool resource names use
`RIVER-OOPS-DEMO` (a nod to the self-healing-IT "oops" story).
**Why.** User's choice at Break 0; "River Oops" fits the incident-and-remediation
narrative while keeping the brief's "River Shop" store.
**Impact.** `RIVER-OOPS-DEMO` appears in the platform module, `lookup.py`, the deploy
and the card; "River Shop" appears in the generator data and all attendee-facing
prose. If you actually want the store renamed to "River Oops" too, say so and I'll
change the narrative.
**Superseded by D-103:** the brand is R-Taco, and the prefix is `R-TACO-DEMO`.

### D-004 · DECISION · CSP Hosted model default `anthropic.claude-haiku-4-5` (confirmed at Break 0)
**What.** Default model behind `llm_textgen_model`.
**Options.** Keep the reference default `anthropic.claude-haiku-4-5`, or a newer id.
**Choice.** Keep `anthropic.claude-haiku-4-5` as the Terraform default
(`csp_hosted_model`, overridable).
**Why.** It's the reference's validated default; no reason to change blind.
**Impact.** Platform-team `variables.tf` default; the model must be offered in the
chosen region (confirmed with the Confluent account team, as in the reference).

### D-005 · ASSUMPTION · Region default `us-east-1`
**What.** Default AWS region for every developer's cluster and pool.
**Options.** Any of the ~11 AWS regions where RTCE/Lightning are available.
**Choice.** `us-east-1`.
**Why.** Reference default; it is on the RTCE/Lightning supported-region list
(docs, 2026-11): us-east-1/2, us-west-2, ap-northeast-1/2, ap-southeast-1/2,
ap-south-1, eu-central-1, eu-west-1/2.
**Impact.** `region` default in the platform module; README flags the AWS-only,
~11-region constraint for RTCE/Lightning (§5–§7 of the walkthrough).

### D-006 · DEVIATION · `service_deployments` uses delete retention, not compaction
**What.** Cleanup policy on the upsert `service_deployments` topic.
**Options.** (a) Compaction (the Confluent default for an upsert/keyed table, and
what the reference's `race_standings` uses); (b) delete retention.
**Choice.** (b): `'kafka.cleanup-policy' = 'delete'`, `'kafka.retention.time' = '24 h'`.
**Why.** The brief (§4.3) requires it, and it's correct: the temporal join and the
detector replay `service_deployments` from the earliest offset and must attribute
each historical request to the version that was live *at that request's event time*.
Compaction keeps only the latest record per `service_name`, so replayed old requests
would be mis-attributed to the current version. The reference tolerates compaction
only because each race overwrites all keys at lap 0 and never replays old versions;
this continuous workshop does replay them.
**Impact.** Diverges from the reference `race_standings`. Depends on Confluent Cloud
Flink accepting an `upsert` changelog table on a `delete`-cleanup topic — see D-016.

### D-007 · DECISION · `AI_RUN_AGENT` consumed as `ROW<status, response>`; agents continue on failure
**Status.** Confirmed against the docs in Phase 4: `handle_exception` exists, takes
`CONTINUE` or `FAIL`, defaults to `FAIL`, and is set in the `WITH` clause of
`CREATE AGENT`. Not on the `CREATE AGENT` reference page; documented in the Agent
Runtime Guide. See D-033 for what else that page corrected.

**What.** How to call `AI_RUN_AGENT` and handle model failures over a day-long run.
**Options.** (a) Copy the reference, which reads only `response` and leaves the
agent at the default `handle_exception = FAIL`; (b) alias the full
`ROW<status, response>`, record `status`, and set `handle_exception = 'continue'`.
**Choice.** (b). `... LATERAL TABLE(AI_RUN_AGENT(...)) AS a(status, response)`, keep
`raw_response`, and create both agents `WITH ('handle_exception' = 'continue')`.
A row whose `status = 'FAILED'`, or whose parsed `action` is outside the agent's
allowed set, maps `action` to `INVALID`.
**Why.** The current docs show `AI_RUN_AGENT` returns `ROW<String status, String
response>`, and that the default `handle_exception = FAIL` stops the whole statement
on one bad call. The workshop's INSERT statements run all day, so one failed LLM
call must not kill them.
**Impact.** Improves robustness over the reference; `status` feeds the ≥95%-valid-action
acceptance check (§11).

### D-008 · DECISION · Lightning Query REST path `/query/v1`
**What.** The Lightning Query endpoint path.
**Options.** `/query/v1alpha1` (reference code) or `/query/v1` (current docs).
**Choice.** `/query/v1`, host `https://sql.<region>.aws.confluent.cloud`.
**Why.** Current Confluent docs (2026-11) use `/query/v1`; the reference's
`v1alpha1` predates GA. Direct-API Lightning queries are still EAP (the MCP/RTCE
path is GA), so `setup-rtce --lightning` keeps the reference's `api_not_enabled`
handling.
**Impact.** `setup-rtce --lightning` and `tests/test_lightning_queries.py` equivalent
use `/query/v1`.

### D-009 · CONFIRMED · `PARTITION BY service_name` inside `ML_DETECT_ANOMALIES` OVER works
**Status.** Confirmed by the user at Break 1: partition per service in one statement,
not separate statements per service. **Verified live in Phase 3:** the `service_health`
CTAS runs, and each service gets its own model (separate warm-up, expected values and
bounds per service).

**What.** One ARIMA model per service, via `PARTITION BY service_name` in the OVER clause.
**Options.** (a) Partition in one statement; (b) a separate statement per service.
**Choice.** (a), per the brief (§5.3).
**Why.** `PARTITION BY` in the `ML_DETECT_ANOMALIES` OVER clause is undocumented, but
the reference's live `enrichment_anomaly.sql` uses exactly `OVER (PARTITION BY
car_number ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`.
**Impact.** Verify in Phase 3. If unsupported, fall back to per-service statements
(a significant redesign) and raise it.

### D-010 · CONFIRMED · Two `ML_DETECT_ANOMALIES` calls in one statement
**Status.** Confirmed by the user at Break 1. **Verified live in Phase 3:** accepted by
Confluent Cloud; both result structs are populated in every row after warm-up.
**What.** Latency and traffic detectors in a single statement (§5.3).
**Why.** Docs confirm multiple `OVER` aggregates are allowed when their windows are
identical; both detectors share the exact same `PARTITION BY service_name ORDER BY
window_time RANGE ...` window. Two `ML_DETECT_ANOMALIES` specifically coexisting is
not documented.
**Impact.** Verify in Phase 3; if rejected, split into two statements feeding
`service_health` via a join, and raise it.

### D-011 · CONFIRMED · `LAST_VALUE` for deployment context in the window aggregation
**Status.** Confirmed by the user at Break 1: use `LAST_VALUE`. **Verified live in Phase 3:**
accepted inside the window-TVF aggregation, and correct around deploys: auth's
`2.1.9 → 2.1.10` deploy at 09:48:29.32 shows `2.1.10`, `ssd = 0` in the window ending
09:48:30, and the window holding the rollback shows `2.1.9 ROLLBACK`. `evaluate` checks
this for every `BAD_DEPLOY` against the logged bad and good versions. Edge case by
construction: the version is that of the last request in the window, so a deploy in a
window with no later request for that service would not show (vanishingly rare).
**What.** Carrying `version`, `last_change`, etc. "as of window end" (§5.2).
**Options.** `LAST_VALUE` (brief) or `MAX` (lexicographically wrong on version strings).
**Choice.** `LAST_VALUE`, verify in Phase 3; `MAX` fallback with a documented caveat.
**Why.** `LAST_VALUE` is a supported aggregate, but its use inside a window-TVF
aggregation and its ordering semantics there are undocumented. The risk only bites in
a window that contains a mid-window deploy (rare; deploys are infrequent).
**Impact.** Verify in Phase 3 against a known deploy window.

### D-012 · DECISION · Drop `driver_race_history` entirely
**What.** The static historical table.
**Choice.** No static table in this workshop (per the F1→AIOps mapping). Removes the
seed file, the Postgres/CDC path, `scripts/selfservice/seed.py`, and the deploy's
198-row check.
**Why.** The brief's mapping marks it "Dropped."
**Impact.** The deploy's readiness check becomes "both source tables and
`llm_textgen_model` exist" (§7.2). `test_platform_team_sync` loses the seed check and
gains the two source-table DDL drift checks.

### D-013 · DECISION · Docs site is hand-authored HTML, matching the reference (confirmed at Break 0)
**What.** The GitHub Pages site tooling (delegated to me: "match the reference repo").
**Options.** (a) Hand-author a single interactive HTML like the reference's
`pre-provisioned.html`; (b) add a markdown→HTML generator so the `.md` is the single
source.
**Choice.** (a), matching the reference's approach (self-contained HTML + `pages.yml`
copying it to `index.html`).
**Why.** The brief delegates docs-site tooling with "match the reference repo," and
the reference hand-wrote the HTML (no generator exists). A generator would be a
cleaner single-source design but is an explicit deviation; raising it as a Phase 6
option in PLAN.md rather than deciding silently.
**Impact.** Phase 6 effort; the `.md` and `.html` can drift (as in the reference).
Flagged for the user in PLAN.md §5.

### D-014 · DECISION · Initial ARIMA config per the brief
**What.** `ML_DETECT_ANOMALIES` config.
**Choice.** `minTrainingSize` 6, `maxTrainingSize` 360, `confidencePercentage` 99.9,
`enableStl` false, for both detectors; auto-ARIMA (no fixed p/d/q) initially.
**Why.** Brief §5.3. All values pass the documented validation (minTrainingSize > 1
and < maxTrainingSize; maxTrainingSize < 10000; 0 < confidence ≤ 100).
**Impact.** Tuned in Phase 3 with `uv run evaluate`. **Superseded by D-029:** final config
is AR(1) (p=1, d=0, q=0), minTrainingSize 12, maxTrainingSize 360, confidence 99.9.

### D-015 · DECISION · Single partition for both source tables
**What.** `DISTRIBUTED ... INTO 1 BUCKETS` on `service_requests` and `service_deployments`.
**Why.** Brief §4.4. Total volume is ~90 msg/s. Docs confirm a single partition avoids
any idle-partition watermark stall, and progressive idleness would protect a
multi-partition topic only while at least one partition keeps receiving data.
**Impact.** No throughput concern at this volume.

### D-016 · CONFIRMED · CC Flink accepts an `upsert` table on a `delete`-cleanup topic
**Status.** Confirmed by the user at Break 1 ("of course possible"). I'll still see it
succeed when the platform module's `CREATE TABLE` runs in Phase 2.
**What.** `'changelog.mode' = 'upsert'` + `'kafka.cleanup-policy' = 'delete'` together
(needed by D-006).
**Note for accuracy.** The reference `race_standings` (the only upsert table in the F1
repo, in `terraform/modules/topics/main.tf` and `platform-team/.../statements.tf`) sets
*no* `cleanup-policy`, so it defaults to `compact` — i.e. the reference is not itself an
example of upsert+delete, which is why this was raised. The combination is supported;
proceeding with delete retention per D-006.

---

## Phase 1

### D-017 · DECISION · `requires-python = ">=3.10,<3.13"`
**What.** The Python version range for the project.
**Options.** Match the reference's `>=3.10` (uncapped), or cap below a version.
**Choice.** `>=3.10,<3.13`.
**Why.** `uv` picks the newest allowed interpreter; capping below 3.13 guarantees
`confluent-kafka[avro]` and `fastavro` resolve to published binary wheels on every
platform (3.13/3.14 wheels lag). The generator itself is pure stdlib. uv selected
CPython 3.12.15 locally and the suite passes.
**Impact.** CI and developers run on 3.10–3.12. Lift the cap once the Kafka wheels
for newer Pythons are universally available.

### D-018 · DECISION · Separate RNG streams for the scheduler and for traffic
**What.** How `--seed` maps to randomness in the generator.
**Options.** (a) One rng shared by the incident/deploy scheduler and request
generation; (b) two independent streams derived from the seed.
**Choice.** (b): `sched_rng = Random(seed)`, `traffic_rng = Random(seed + 1)`.
**Why.** With a shared stream the schedule depended on how many requests were drawn,
so it shifted whenever traffic volume changed — fragile, and with seed 42 it starved
`UPSTREAM_DROP` to zero over 60 minutes, which would fail the brief's acceptance
command (`--simulate 60 --seed 42` must show all three signatures). Independent
streams make the schedule a pure function of seed + config; seed 42 now yields
5 BAD_DEPLOY / 2 TRAFFIC_SURGE / 3 UPSTREAM_DROP.
**Impact.** "The whole schedule is reproducible with `--seed`" (brief §4.5) holds
independent of traffic. The schedule stream equals `Random(seed)`, so the engine's
own unit tests (which seed `Engine` directly) match production scheduling.

### D-019 · DECISION · `--dry-run` writes nothing; persistence is a live-mode concern
**What.** Whether `--dry-run` reads/writes the persisted state and `incidents.jsonl`
under `runs/`.
**Choice.** `--dry-run` starts from a fresh in-memory state and writes nothing, so a
seeded dry run is byte-for-byte reproducible and never pollutes `runs/`. Persisted
state and the ground-truth log are written by live mode (Phase 2); `state.py` and
`groundtruth.py` are unit-tested directly now.
**Why.** Reproducibility of `--dry-run --seed N`, and not surprising a developer by
writing files during an offline run.
**Impact.** The brief's "persist state / append incidents.jsonl" responsibilities are
exercised by live mode in Phase 2 and by unit tests now.

## Phase 2b

### D-020 · DECISION · Deploy readiness check uses Flink `SHOW TABLES` + `SHOW MODELS`
**Status (post-Phase-5 cleanup).** Live-reported false negative fixed; three source
tables (including `service_incidents` added in Phase 5) and the model are checked
through one Flink session.
**What.** How `uv run deploy` checks "all source tables and `llm_textgen_model` exist"
(brief §7.2, replacing the reference's `driver_race_history` row count).
**Options.** (a) List Kafka topics via the cluster's Kafka REST endpoint; (b) check
the registered Schema Registry subjects; (c) one Flink `SHOW TABLES` + `SHOW MODELS`
through the same `FlinkSession` the model check already used.
**Choice.** (c). One `SHOW TABLES` returns the set of table names in the developer's
catalog.database; `SHOW MODELS` returns the model name.
**Why.** The first attempt (b, SR subjects) was live-reported as broken at Break 2b:
`/subjects` returned an empty list and the whole call was caught, so the check printed
"both tables missing" for an environment that was fine
(`.scratch/deploy-readiness-check/issues/01-source-tables-reported-missing.md`). The
underlying cause was unclear (SR subject contexts, RBAC propagation, or a filter) but
Flink `SHOW TABLES` sidesteps all of it: one mechanism for tables and model, the same
auth path, and real errors surface as `?` with the HTTP status instead of being
silently reshaped into a false "missing".
**Impact.** The deploy's SR key is still used for Avro I/O; the readiness check no
longer touches it. One extra Flink statement per `deploy` run (negligible, same
pool/catalog as the existing model check). Six new tests
(`tests/test_preprovisioned_readiness.py`) cover the four shapes: all present, one
missing, table-check error (`?` not `✗`), model-check error.

## Phase 3
**Amended by D-050.** The two lab output tables (`service_health`, `remediation_decisions`)
are the platform team's now, so the check lists five tables: a missing output table says
"ask your platform team to re-run their apply" like a missing source table
(`provision.PLATFORM_TABLES`).

### D-021 · DECISION · How `uv run evaluate` reads and scores `service_health`
**What.** The data path and the scoring definitions for the detection half (brief §7.2).
**Options.** (a) Read `service_health` with a Flink `SELECT` over the statement API;
(b) consume the topic directly over Kafka with the card's Kafka key and the registered
Avro schema.
**Choice.** (b). The reader is `scripts/common/topic_reader.py`: manual assignment from
the beginning, no committed offsets, `read_committed`, stop at end of every partition. It
reads the whole topic (about 2,200 rows an hour), which also gives the topic's head for
the fresh-start measurement. `--dump`/`--rows` save and re-score a run offline;
`--topic` scores a tuning variant. Scoring definitions (in
`scripts/evaluation/detection.py`):
- *signal*: `LATENCY_HIGH` / `TRAFFIC_HIGH` / `TRAFFIC_LOW` from the status columns
  (the incidents' `expected_trigger` names); `WARMING_UP` rows carry none;
- *incident span*: the service's windows overlapping `[started_at, ended_at)`; the window
  containing `started_at` is window 1; *detected in time* = expected trigger in window
  1–3, *late* after that, else *missed*; an opposite traffic signal is flagged as wrong
  direction; for `BAD_DEPLOY`, rows are also checked to carry `bad_version` (and the
  rollback window `good_version`) — check removed by D-045;
- *false positive*: any signal outside every incident span of its service, tagged *echo*
  (within 60 s after an incident ended) or *after deploy* (deploy < 60 s earlier);
- *fresh start*: signals in the first 5 minutes after each service's first window, outside
  incident spans, counted separately from the FP rate;
- false positives are counted per *signal* (a row with two anomalous statuses counts
  twice); rows with two signals outside incidents were rare in practice;
- the default range ends 100 s before the newest row, because `ops-sim` logs an incident
  only when it ends, so the newest rows may belong to one not yet in `incidents.jsonl`.
- *restart artifacts* (added during tuning): signals in the last window before a gap in the
  data and in the minute after it are counted as `restart`, not as false positives. A
  stopped `ops-sim` really does drop every service's traffic in those windows;
- incident timing uses the *effective end*, `started_at + ceil(ended_at − started_at)`
  (D-028).
**Why.** Reading Kafka is read-only, starts no statement and costs nothing; the dashboard
(Phase 5) reuses the reader. Explicit definitions make the acceptance numbers reproducible.
**Impact.** `evaluate` needs the Kafka + SR keys from the card (it has them). Rows lag
by up to one Flink checkpoint because of `read_committed`; the 100 s tail covers that.

**Amended by D-057.** The *after deploy* tag is gone, and so is its column in `evaluate`'s
false-positive table. With no benign deploys, every deploy is a bad deploy (inside its
incident's span) or its rollback (at the incident's end, where the *echo* minute starts), so
the tag could no longer fire.

### D-022 · DECISION (raise at Break 3) · 2.1 adds per-version count queries; the anti-pattern reads new requests only
**What.** How the walkthrough makes the regular join's re-attribution visible (brief §5.1).
**Options.** (a) Only the plain per-request regular join, as in F1; (b) additionally a
`COUNT(*) … GROUP BY service_name, version` over each join
(`sql/2.1_regular_join_by_version.sql`, `sql/2.1_temporal_join_by_version.sql`).
**Choice.** (b). With the regular join, a deploy makes the service's old-version row
vanish and the new version take over every request counted so far (its
`first_request` predates the deploy). With the temporal join, the old row freezes with
`last_request` just before the deploy and a new row starts at the deploy time. Both
anti-pattern queries read `service_requests` from the **latest** offset.
**Why.** In a per-request result panel the re-attribution is hard to spot; one row per
version shows it at a glance and compares directly with the `ops-sim` console. The
latest offset matters because a regular join keeps every request in state, and every
5-second re-emit of `service_deployments` is an update that makes it retract and re-emit
all of that service's joined rows. From the earliest offset, with hours of history,
that's millions of rows per re-emit on the attendee's pool.
**Impact.** Two more short queries in 2.1 (user-visible flow; confirm at Break 3).

**Amended by D-058.** A record is now one second of one service, so the per-version
queries add up `SUM(traffic_count)` instead of counting rows; their columns are
`traffic_count`, `first_sample` and `last_sample`. Both anti-pattern queries read
`service_metrics` from the latest offset. The lesson is unchanged.

### D-023 · DECISION · Step structure and shared CTEs for 2.2–2.4
**What.** How the 2.x solution files are cut.
**Choice.** As in F1, each step has two parts: 2.2 = metrics only, then with deployment
context (`2.2_window_metrics.sql`, `2.2_window_aggregation.sql`); 2.3 = the two raw
detector results, then the status columns (`2.3_anomaly_detection.sql`,
`2.3_anomaly_status.sql`); 2.4 = the 2.3 status query wrapped in the CTAS. The `enriched`
CTE (the temporal join) is the same text in every file and hints **both** sources to the
earliest offset, including the 2.1 solution (F1 hinted only the versioned side; the brief
asks for explicit hints on both from 2.3 on, and one identical CTE is easier to copy).
`tests/test_sql_pipeline.py` enforces that the CTEs, the detector config and window, and
the CTAS body stay identical across files.
**Why.** F1 pedagogy; attendees grow one statement step by step.
**Impact.** `reset --with-labs` submits only `2.4_service_health.sql` (from Phase 2) (removed by D-051).
**Amended by D-050.** 2.4 is now `INSERT INTO service_health` in front of the unchanged 2.3
status query, not a CTAS: the table already exists, created by the platform team. The
test is `test_insert_body_is_the_23_status_query`. `reset --with-labs` is gone (D-051).
**Amended by D-054.** The 2.3 status query ends with `detected_at` (`CURRENT_TIMESTAMP` cast to
`TIMESTAMP(3)`), so attendees see the real-time delay before they write the INSERT and 2.4
stays the 2.3 query behind one line.

### D-024 · DECISION · Metric expressions and types in the window aggregation
**What.** Expressions the brief left open.
**Choice.** `error_count = SUM(CASE WHEN status_code >= 500 THEN 1 ELSE 0 END)` (INT);
`error_rate = CAST(error_count AS DOUBLE) / COUNT(*)`; `avg_response_bytes =
AVG(CAST(response_bytes AS DOUBLE))` (DOUBLE; `AVG` of an INT would truncate to INT);
`request_count = COUNT(*)` (BIGINT), cast to DOUBLE only inside the traffic detector.
`window_time` is kept in the `windowed` CTE (the detectors' `ORDER BY`) but not written
to `service_health`. `owner_team` is not carried (not in the brief's column list).
**Why.** Plain SQL attendees can read; no integer-division surprises.
**Impact.** Column types of `service_health` follow from these.
**Amended by D-050.** The types of `service_health` are no longer left to the query: they
are declared in `sql/sink_service_health.sql`. The ones above are still what the DDL was
derived from, and the first `terraform apply` is the live check (only the two status
columns were ever observed).

**Amended by D-058.** No error expressions (`error_count`, `error_rate`) and no
`MAX(latency_ms)`. `traffic_count = SUM(traffic_count)` is an INT (nullable, like its source
column), cast to DOUBLE only inside the traffic detector; `avg_latency_ms = AVG(latency_ms)`
is the unweighted mean of the window's ten per-second samples.

### D-025 · CONFIRMED · Warm-up is detected as `is_anomaly IS NULL`; status columns come out as STRING
**Status (Phase 3, live).** `DESCRIBE service_health` shows `latency_status` as
`VARCHAR(10)` (variable length, no blank padding). `WARMING_UP` appears in each service's
first **7** windows (the first is a partial window at the generator's start), never later.
**What.** Two details of the status `CASE` expressions.
**Choice.** `WARMING_UP` when `<result>.is_anomaly IS NULL` (the docs and the F1 notes say
the result fields are NULL before `minTrainingSize` rows; a NULL ROW also yields NULL
fields). The `CASE` returns string literals of different lengths; I expect Flink to type
it as `STRING`, not a blank-padded `CHAR(10)`.
**Why.** Docs/F1 for the first; Flink's type system converts ragged CHAR unions to
VARCHAR for the second, but I haven't seen it in Confluent Cloud.
**Impact.** Verify with `sql/checks/service_health_describe.sql` and by `WARMING_UP`
appearing exactly in each service's first 6 windows. `evaluate` trims statuses anyway.
If they come out as `CHAR(10)`, wrap each `CASE` in `CAST(... AS STRING)`.
**Amended by D-050.** The status columns are declared `STRING` in the table's DDL, so the
"wrap each `CASE` in `CAST(... AS STRING)`" fallback is moot: the INSERT converts the
query's `VARCHAR(10)` implicitly, and a declared `VARCHAR(n)` is avoided on purpose
because Confluent Cloud truncates to it.

### D-026 · DECISION · Developer check queries live in `sql/checks/`
**What.** Where verification-only SQL lives.
**Choice.** `sql/checks/` with a README: an exact temporal-join attribution check (the
version hash in `instance_id` vs `SHA1` of the joined version; `SHA1` and `LEFT` temporal
joins are both in the current Confluent docs), deploy windows (`LAST_VALUE`), anomalous
rows, and `DESCRIBE service_health`.
**Why.** They prove acceptance criteria but aren't walkthrough steps; the drift test (Phase
6) and `reset --with-labs` (removed by D-051) read only top-level `sql/*.sql`.
**Impact.** None for attendees.
**Amended by D-050 and D-051.** `service_health_describe.sql` now shows the types declared
in the DDL, not derived ones. `reset --with-labs` no longer exists.

**Amended by D-058.** The attribution check (`temporal_join_attribution.sql`) is deleted:
a metrics sample has no `instance_id` to prove the version with.

### D-027 · DECISION · `.avsc` copies aligned with the schemas Confluent registered
**What.** Two Phase 1 assumptions about the registered schemas were wrong; checked
read-only against the live Schema Registry at Break 3.
**Found.** (1) `TIMESTAMP(3)` is registered as `local-timestamp-millis`, not
`timestamp-millis`. (2) `service_deployments-value` does **not** contain `service_name`;
the primary key is only in `service_deployments-key` (record
`org.apache.flink.avro.generated.record.service_deployments_key`).
**Choice.** `schemas/*.avsc` now match: `local-timestamp-millis`, `service_name` removed
from the deployments value, new `schemas/service_deployments_key.avsc`. The drift test
splits the DDL into PRIMARY KEY columns (key `.avsc`) and the rest (value `.avsc`).
**Why.** The copies exist to mirror what's registered.
**Impact.** None at runtime: live serialization always used the registered schemas
(fastavro ignores the extra `service_name` in the value dict, and epoch-millis ints
encode the same for both logical types). `evaluate` treats naive timestamps as UTC,
which is what `local-timestamp-millis` decodes to.

### D-028 · DECISION · Generator timestamps on an integer-millisecond tick grid; whole-second incident durations
**What.** Two timing defects in `ops-sim`, found in the live Phase 3 run.
**Found.** (1) The attribution check (`sql/checks/temporal_join_attribution.sql`) found 1
mismatch in ~530,000 requests. A read-only replay over Kafka pinpointed it: a checkout
request served by the *old* instance (`checkout-8aa51a-…`, 4.2.2) carried exactly the
millisecond of the 4.2.3 deploy record (delta 0 ms). Request times were `to_millis(now +
uniform(0, 1))`, a truncation of float seconds, so a request in the last ~0.6 ms of a tick
could land on the next tick's millisecond, where a deploy record may sit. Flink was right;
the data was wrong. (2) Incident durations were fractional seconds, but the generator acts
on whole-second ticks, so an incident actually ended (and a `BAD_DEPLOY`'s `ROLLBACK`
fired) at the first tick after the logged `ended_at`, up to 1 s later.
**Choice.** Ticks are `start_ms + 1000·k` (integer arithmetic). Each request gets
`tick_ms + offset` with `offset` in 0–999 ms, and deploy records carry `tick_ms`, so a tick's
requests can never share the next tick's millisecond. Durations are rounded up to whole
seconds, so `ended_at` is the tick where the incident really ends. Same RNG draws, so `--seed`
schedules are unchanged apart from durations rounding up. `evaluate` computes the effective
end (`started_at + ceil(ended_at − started_at)`) so logs written before this fix score correctly.
(3) After a restart, incident ids started again at `INC0001`, so `incidents.jsonl` had
duplicate ids. Live mode now continues numbering after the highest id in the file
(`groundtruth.last_incident_number`). The duplicates already in the 2026-11-11 run's file
stay; `evaluate` doesn't key on ids.
**Why.** The attribution check should be exactly zero, and the ground truth should be exact
for "closing the loop".
**Impact.** Takes effect when `ops-sim` restarts (state persists, no reset needed). Tests:
`test_tick_timestamps_never_collide_with_the_next_tick`,
`test_deploy_record_and_its_requests_share_the_new_version`,
`test_incident_ends_on_a_tick_at_the_logged_ended_at`.

**Amended by D-058.** A `service_metrics` record carries exactly `tick_ms + 999`, the end of
the second it covers, instead of a random offset in 0–999 ms: still after the tick's deploy
record and before the next tick's. The attribution check that found defect (1) is deleted.
The tests are now `test_records_sit_at_the_end_of_their_tick` and
`test_a_record_follows_the_deploy_record_of_its_tick`.

### D-029 · DECISION · ARIMA tuning history and final config (AR(1), minTrainingSize 12)
**What.** Tuning `ML_DETECT_ANOMALIES` against the acceptance criteria (brief §5.3, §11),
measured with `uv run evaluate` on the live run that started from a clean reset at
2026-11-11 09:08:33 UTC.

**Round 1 — baseline (D-014): auto-ARIMA, minTrainingSize 6, maxTrainingSize 360,
confidence 99.9.** CTAS created at 10:39 UTC over ~90 minutes of history; caught up to
live within 7 minutes. Last hour (09:44–10:44, 9 incidents):
- Detection: **9/9 within 3 windows** (BAD_DEPLOY 5/5, TRAFFIC_SURGE 2/2, UPSTREAM_DROP
  2/2), all on the right service and in the right direction. Bad deploys flag in window 1,
  drops in window 2, surges in window 1–2.
- Fresh start: **at most 1 per service** in the first 5 minutes (cart, checkout and
  web-gateway 1 each) → **meets target; minTrainingSize stays 6.**
- False positives: **8 in 6 service-hours, worst service 2/hour → misses the target (≤ 1).**
  Two sources:
  1. *Echoes* (3 of 8, plus the end windows of both surges): auto-ARIMA follows a level
     change within 2–3 windows (on auth's surge the forecast went 153 → 319 → 376 → 461
     while traffic sat at ~460). When the surge ends, the return to baseline is flagged
     `TRAFFIC_LOW` (138 vs lower bound 347), then the forecast overshoots downward (78) and
     baseline is flagged `TRAFFIC_HIGH`. After a rollback, the latency forecast
     extrapolated the drop to 1 ms and flagged normal latency as `HIGH`. In Phase 4 these
     would send `INVESTIGATE_UPSTREAM`/`ROLLBACK` recommendations for incidents that
     already ended.
  2. *Marginal latency exceedances* (5 of 8): normal windows just over the upper bound
     (for example payments 271 ms vs upper 270). The window mean is right-skewed (0.5% of
     requests are 4× outliers, and payments has only ~60 requests per window), so the
     upper tail is heavier than the bound assumes.
- Diagnosis matches the brief's hint: auto-ARIMA "follows level changes too quickly".

**Round 2 — wider bounds and a mean model (side by side on the same history).**
- `service_health_c9999` (auto-ARIMA, 99.99): barely helps. Echoes sit far outside any
  reasonable bound (auth: 138 requests vs lower bound 347), and one drop became late. Live
  comparison showed the bounds are symmetric, forecast ± z·σ: the 99.99/99.9 half-widths
  differ by about z(99.99)/z(99.9) = 1.18, so other confidence levels can be re-derived
  offline (`evaluate --rescale FROM:TO`).
- `service_health_mean`, `service_health_mean9999` (fixed **p=0, d=0, q=0**): **don't work
  in Confluent Cloud.** Both stalled at the first model fit (each service's 7th window):
  committed output stopped after the first window, and a `read_uncommitted` read showed the
  warm-up rows replayed again and again (246 rows for 42 windows). The statements kept
  reporting `RUNNING` with no exceptions. The docs allow p, d, q ≥ 0, so this is a
  **docs-vs-behavior gap**.
- Unrelated noise found while scoring: an `ops-sim` restart (10:58) makes every service's
  traffic drop in the windows around the gap, which the detectors rightly flag. `evaluate`
  now labels signals next to a data gap as `restart` and leaves them out of the rate.

**Round 3 — AR(1) (p=1, d=0, q=0, 99.9).** Works (caught up within ~5 minutes). Over
the full 2.1 hours since the clean start (19 incidents; restart artifacts excluded):

| config | detected ≤ 3 windows | false positives | per service-hour, avg / worst | echoes | fresh start, worst |
|---|---|---|---|---|---|
| auto-ARIMA, 99.9 (baseline) | 19/19 | 22 | 1.7 / 2.8 | 12 | 1 |
| AR(1), 99.9 (live) | 19/19 | 13 | 1.0 / 1.4 | 3 | 2 |
| AR(1), 99.95 (offline) | 19/19 | 8 | 0.6 / 1.4 | 2 | 2 |
| AR(1), 99.97 (offline) | 19/19 | 6 | 0.5 / 1.4 | 2 | 1 |
| AR(1), 99.99 (offline) | 18/19 | 4 | 0.3 / 1.4 | 1 | 1 |

Without differencing, the forecast stays at the service's normal level instead of chasing
the incident, so the return to normal is no longer an anomaly. Checkout stays at 1.4/h in
every config: its remaining false positives are mostly latency windows pushed up by the
generator's 4× outliers (0.5% of requests) at only ~80 requests per window, which suggests
a distribution question for the generator rather than a detector question.

**Final (chosen by the user at Break 3): AR(1), confidencePercentage 99.9,
minTrainingSize 12, maxTrainingSize 360, enableStl false**, in `sql/2.3_*.sql` and
`sql/2.4_service_health.sql`. Only brief-sanctioned changes: fixed p/d/q because
auto-ARIMA "follows level changes too quickly" (§5.3), and `minTrainingSize` 12 because
AR(1)'s fresh start gave checkout 2 spurious anomalies (> ~1; §5.3 says raise to 12). With
12 the detector's output starts after about 2 minutes, still before the first incident at
~3:10. ARMA(1,1) was skipped to save cost (user's call).
**Impact.** Incidents stay flagged for most of their duration instead of only at onset.
That means more agent calls per incident in Phase 4 (still proportional to incidents). Final
acceptance numbers come from re-creating `service_health` with this config (it replays
the history from the earliest offset).

**Round 4: final config on fresh data at the D-030 rates (~29 msg/s).** Clean `reset`, then
`ops-sim` from 16:07:46 UTC, `service_health` created right away. Scored at 16:47 (39
minutes, 6 incidents), from the real start (a few seconds of stray 14:04 data at the
topic head excluded):
- Pipeline: 236 rows per service, no duplicates, no gaps; `WARMING_UP` only in the first
  windows (until 16:09:20), never later.
- Fresh start: **0** spurious anomalies in every service's first 5 minutes (meets ≤ 1).
- Detection: BAD_DEPLOY 2/2 and TRAFFIC_SURGE 1/1 in window 1; **UPSTREAM_DROP 1/3**: cart
  caught in window 1, **checkout missed twice** (see D-030).
- False positives: 3 in 3.2 service-hours (payments 2, cart 1), **no echoes**. Too short a
  run to judge the per-hour rate (payments' 2 in 0.54 h read as 3.7/h).
- Surges now flag `LATENCY_HIGH` in every window too (latency ×1.5 is sustained and AR(1)
  doesn't absorb it). Routing (Phase 4) sends those rows to the capacity agent anyway.

**Amended by D-059.** `confidencePercentage` is 99.95 (tuned offline for the simplified
demo's 20 s spikes and ~60 incidents/h). AR(1), 12 and 360 stay. Surges no longer touch
latency, so the `LATENCY_HIGH` flags on surges above are gone.

### D-030 · DEVIATION · Request rates divided by ~3; slow outliers softened (chosen by the user at Break 3)
**What.** `ops-sim` request rates and the latency outlier rule (brief §4.1, §4.2).
**Why it came up.** The user saw the `service_health` statement hold the pool at 10 CFU
"for quite some time". The pool's CFU history (Metrics API, read-only) showed steady state
at about **1 CFU** (11:12–11:16, `service_health` alone). Every 10-CFU period was a newly
created statement **replaying history** from the earliest offset (~500–730k requests after
1.5–2.2 hours at ~86 msg/s), followed by several minutes of autoscaler scale-down. Replay
work scales with message rate × time since `ops-sim` started, so a later drop-and-recreate
costs more.
**Options (simulated offline with the generator's distributions and a mean ± z·σ detector
approximation that reproduces the live false-positive rates).**
- ÷10 (as first asked, ~9 msg/s): drops on cart/checkout/payments become undetectable (0–9%
  of windows), up to 29% of drop windows are empty (no row at all: "absence of data is
  invisible"), and latency false positives roughly triple (2.7–3.9 per service-hour).
- ÷10 with rebalanced services: drop services would need more traffic than web-gateway,
  which breaks the story's ranking.
- ÷4: payments drops caught within 3 windows only ~67% of the time.
- ÷3 + softer outliers: drops 95–100% within 3 windows; worst latency false positives
  ~0.9 per service-hour (better than the brief's rates with 0.5% × 4 outliers, ~1.5).
- ÷2 + softer outliers: more margin, only 2× cheaper replays.
**Choice (user).** ÷3, rounded: web-gateway 8, auth 5, catalog 7, cart 4, checkout 3,
payments 2 requests/s (~29 msg/s; the ranking is unchanged). Slow outliers 0.2% of requests
at 3× (was 0.5% at 4×).
**Impact.** About 3× less replay work on every CTAS creation and drop-and-recreate. Topic
volume and storage drop by about 3×. Incident signatures are unchanged in relative terms
(seeded `--simulate 60`: drops 19–20 → 3–4 per window, surges ~50 → ~150, bad deploys
~46 → ~180 ms with 8–15% errors). The schedule logic is untouched. The brief's "roughly 90
messages per second" becomes ~29 in the walkthrough. Phase 3 validation is re-run on fresh
data at the new rates (the old history at the old rates would distort the detector's
first hour).
**Superseded for the rates by D-031** (the softened outliers stay).

**Status after the live run (Break 3): drop detection on checkout is not good enough.**
Checkout's two drops were both missed. Its traffic bounds are ±22 around ~30 requests (the
model's spread is ~25% wider than pure Poisson noise, the same factor as at the old rates),
and AR(1)'s forecast moves ~20% toward a drop after its first window, so a drop to ~6
requests sits right at the lower bound (INC0005: 9, 4, 7, 6 against lower bounds 8, 4, 2, 2).
My offline simulation assumed ideal Poisson bounds and was too optimistic. Calibrated with
the live factors, a drop is caught reliably only with about 60 requests per window
(≈ 6 requests/s) on the drop candidates (cart, checkout, payments), which is what the brief's
original rates gave payments. **Proposed fix (needs the user's decision):** cart, checkout and
payments at 6 requests/s, web-gateway 10, catalog 8, auth 5 (~41 msg/s, about half the
brief's volume, web-gateway still the busiest). Alternatives: the brief's original rates, or
accept missed drops on low-volume services.

**Amended by D-056.** `auth`, `catalog` and `cart` are gone. The rates of the three kept
services are unchanged (web-gateway 10, checkout 6, payments 6 since D-031).

**Amended by D-058.** The rates are now the means of a per-second `traffic_count`. The
topic carries three messages per second (one per service) whatever the rates, so the
replay cost that motivated this decision no longer grows with them. The softened outliers
apply to the per-request draws a sample's `latency_ms` averages.

### D-031 · DEVIATION · Drop services at 6 requests/s, aligned generator start, chosen with an offline tuning harness
**Status.** **Confirmed live on 2026-11-12.** After a fresh `reset` at 09:31, the
`UPSTREAM_DROP` on `checkout` was detected in window 2 (13 requests against an expected
59, lower bound 30). That is the same service and incident type that was missed 0/2 at
the D-030 rates.
**What.** How we fixed drop detection after the live Break 3 run (checkout's drops 0/2 at the
D-030 rates), and the tool used to choose.
**The tool (`scripts/tuning/`, developer-only).** Instead of a 60-minute live replay per idea:
- `arima.py`: a dependency-free replica of the AR(1) detector. It is OLS on a sliding
  window of up to 360 points, re-fitted on every row (Confluent's spread and forecast change
  on every row), with the first output after `minTrainingSize + 1` points, bounds at
  forecast ± z·σ, and forecast and bounds rounded to whole numbers for whole-number series
  (Confluent does this for `request_count`).
- `calibrate.py`: feeds the recorded per-window inputs from a `service_health` dump through
  the replica and compares it with what Confluent stored. On the final run: forecasts
  within 0.2% (latency) and 0–1.5% (traffic); statuses agree on 97–100% of windows per
  service and metric; **on the drop services' traffic (cart, checkout, payments) the bands
  are within 0–12% and statuses agree 99.7–100%.** Documented limitation: after a huge jump
  on a series (a bad deploy's ×4 latency, a surge's ×3 traffic), Confluent's spread recovers
  faster than a residual standard deviation does (its estimator isn't documented), so there
  the replica's bands stay 10–50% wider for a while and it slightly under-predicts
  post-incident false positives.
- `sweep.py`: runs the real generator (`opsgen.Simulation`, rates and multipliers overridden)
  for hours of simulated time per seed, aggregates the requests into Flink's 10-second
  windows, runs the replica, and scores with `scripts/evaluation/detection.score`, the same
  code as `evaluate`. 24 simulated hours (8 seeds × 3 h, 61 drops) take ~10 s on 8 cores.
**Findings (24 simulated hours per row).**

| variant | msg/s | drops detected ≤ 3 windows | false positives per service-hour, avg / worst |
|---|---|---|---|
| brief rates | 87 | 61/61 | 0.70 / 0.95 |
| D-030 rates, live-like start | 29 | 47/61 (payments 10/21) | 0.74 / 0.87 |
| drop services 5/s, aligned start | 36 | 59/61 | 0.71 / 1.00 |
| **drop services 6/s, live-like start** | **41** | **60/61** | **0.63 / 0.91** |
| **drop services 6/s, aligned start** | **41** | **61/61** | **0.58 / 1.04** |
| D-030 data, confidence 99 | 29 | 49/49* | 3.50 / 4.73 |
| D-030 data, confidence 99.5 | 29 | 47/49* | 2.13 / 2.60 |
| D-030 data, maxTrainingSize 180 | 29 | 39/49* | 0.99 / 1.27 |
| D-030 data, AR(2) | 29 | 41/49* | 1.26 / 1.50 (69 echoes) |

\* first sweep, 18 simulated hours. Detector-side changes either don't help or multiply false
positives, so the fix is on the data side. A drop is reliably visible only with ~60 requests
per window on the drop services.
**Also found.** `ops-sim` started at an arbitrary moment, so its first 10-second window was only
partly filled (live: 3.5 s of traffic) and looked like a drop. It sits inside warm-up (no
status) but stays in training for up to an hour and widens the bounds. A few seconds of stray
data at the head of the live topic made it worse.
**Choice (user, Break 3).** Rates: web-gateway 10, catalog 8, auth 5, **cart 6, checkout 6,
payments 6** requests/s (~41 msg/s; web-gateway stays the busiest). `ops-sim` (live and
`--dry-run`) now starts on the next 10-second boundary (`opsgen.driver.aligned_start`, waits
at most 10 s), as the F1 race aligned its laps to 20-second boundaries. Outliers stay at
0.2% × 3 (D-030). The detector config is unchanged (D-029).
**Impact.** Volume and replay work ~1.4× the D-030 rates, still about half the brief's. To be
confirmed in one live run (fresh `reset` → `ops-sim` → `service_health`, then `evaluate`).

**Amended by D-056.** Three services: the drop services are now two (`checkout` and
`payments`, both still at 6 requests/s) and the total is ~22 requests/s instead of ~41. The
tables above were measured on six services and are not re-run. `sweep.py`'s rate profiles
keep only the kept services (brief ~39, D-030 ~13, 5/s ~19) and its drop columns are
`chkout` and `paymt`.

**Amended by D-058.** `sweep.py` builds each window from the per-second samples
(`SUM(traffic_count)`, unweighted `AVG(latency_ms)`), and its `msg/s` column is `req/s`
(messages are always three per second). The windows have the same statistics as the
per-request ones (`.scratch/simplify-demo/research/ps_compare.out`), so the findings above
carry over.

**Amended by D-059.** The traffic means are 50/30/30 (the drop services well above the
~6 requests/s floor found here). `sweep.py`'s current profile is ~110 requests/s and its
`CURRENT` detector uses confidence 99.95.

---

### D-032 · DECISION · What `uv run evaluate` counts as a good decision
**What.** How the decision half of `evaluate` scores `remediation_decisions` (brief §7.2
and §11). The detection half is D-021.
**Options.** (a) Count matching actions per decision row; (b) score each incident by the
decision on its first anomalous window, and report the rest as context.
**Choice.** (b), plus four checks the brief asks for by name:
- **Valid action**: the parsed `action` is one the agent is allowed to take. The SQL maps
  a failed call or an out-of-set answer to `INVALID` (D-007), so everything else is valid.
  Target ≥ 95%.
- **Routing**: `LATENCY_HIGH` belongs to the release agent, `TRAFFIC_HIGH`/`TRAFFIC_LOW`
  to the capacity agent; and no (service, window) may appear under both agents.
- **Coverage**: every anomalous `service_health` row in range should have exactly one
  decision and no other row any, which is the brief's "agent calls track anomalies, not
  windows" check. Rows in the last minute of the range are counted as in flight, not
  missing, because the model call takes a few seconds.
- **Per incident**: the **headline** decision is the one on the earliest window of the
  span — the first recommendation the on-call team would see — and it matches when its
  action equals the incident's `expected_action`. A `ROLLBACK` must name the incident's
  `good_version` (since D-045: the health row's `previous_version`); a `SCALE_OUT` must
  carry the replica count the SQL computed (recomputed in Python from the row's stored
  context). Later windows are reported as an action mix,
  and a late match is marked, not counted.
**Why.** An incident spans several windows and AR(1) keeps it flagged for most of them
(D-029), so counting rows would weight long incidents more heavily and hide what matters:
what the team is told first. Scoring the headline keeps one number per incident.
**Impact.** `scripts/evaluation/decisions.py`, rendered by `evaluate`; new flags
`--decision-rows`, `--dump-decisions`, `--decisions-topic`, `--no-decisions`. The decision
half is skipped silently when `remediation_decisions` doesn't exist yet.
**Amended by D-050.** The table always exists (Terraform creates it), so the decision half is
skipped, with a message, when `remediation_decisions` exists but is empty, not only when it
is missing.
**Amended by D-068.** Only a `ROLLBACK` carries a target. The capacity agent has no
`SCALE_OUT` and its Target line is always N/A, so the replica-count check and
`suggested_replicas` are gone; a target on any other action is still flagged.

### D-033 · DEVIATION · Agent SQL follows the docs, not the reference, on three points
**Status.** **Confirmed live on 2026-11-12**: both agents and both INSERT statements were
accepted and ran, so the quoted agent name and the three `WITH` options are right.
Points 1-3 stand. The prompt-level choices below were partly undone by
D-034: no `request_id`, no `TRY_CAST`, and targets are stored as the agent wrote them.

**What.** Three places where the live F1 reference and the current Confluent docs
(checked 2026-11-11) disagree about `CREATE AGENT` / `AI_RUN_AGENT`.
**Findings and choices.**
1. **Agent name in `AI_RUN_AGENT`**: the reference passes a backticked identifier
   (`` AI_RUN_AGENT(`pit_strategy_agent`, …) ``); the docs type the first argument as
   `STRING` and quote it in all 16 examples. → **Quoted string**, `'release_agent'`. The
   name stays an identifier in `CREATE AGENT`, as the docs show.
2. **Failure handling**: the reference sets only `max_iterations` and takes the default
   `handle_exception = FAIL`, which ends the statement on one bad model call. → Both
   agents set `'handle_exception' = 'continue'` (D-007). `max_consecutive_failures` is
   set explicitly to 3 because the two doc pages contradict each other on its default
   (1 in the Agent Runtime Guide, 3 in the `CREATE AGENT` reference), and
   `'request_timeout' = '60'` so a hung call fails fast rather than after the default
   600 s.
3. **`max_iterations` is not set**: it bounds tool-calling iterations, and these agents
   have no tools, so it has no effect (documented for reflection sub-agents, and it
   follows from its definition).
**Also decided here** (the brief delegates the prompt wording):
- The prompts contain **no apostrophe**. No escaping rule for a literal `'` inside
  `USING PROMPT '…'` is documented, and not one of the ~37 example prompts in the docs
  contains one. A test enforces this.
- Nullable context (`previous_version`, `last_change`) is wrapped in `COALESCE(…, 'N/A')`
  before `CONCAT`, so one null cannot blank the whole agent input.
- `TRY_CAST` parses `Target Replicas`: a non-numeric answer yields null instead of
  failing the statement.
- `target_version` is kept only for `ROLLBACK` and `target_replicas` only for
  `SCALE_OUT`, so the enum and its targets stay consistent for "closing the loop"
  (brief §9). The unparsed answer is always in `raw_response`.
- Each call passes a **request_id** (`service@window_end`), which the docs use to
  correlate a call with its row in the agent logs.
**Why.** The brief (§10) says to follow the current docs where they disagree and to say
so. The reference is live-proven on point 1, so the identifier form probably also works;
the string form is what is documented.
**Impact.** `sql/4.2_*.sql`, `sql/4.3_*.sql`, guarded by `tests/test_agent_sql.py`. To be
confirmed in your environment when the statements run.

### D-034 · DEVIATION · `remediation_decisions` cut to 8 columns and the agent answer to 3 lines
**What.** The brief (§5.5) fixes a 20-column `remediation_decisions` and a six-line agent
answer. Both are cut down.
**Options.** (a) Build the brief's shape; (b) keep only what a decision *is* — what
happened, who answered, what to do — and read everything else from `service_health`.
**Choice.** (b), decided with the user in a design review at Break 4. Specifically:
- **Table: 8 columns.** `window_end`, `service_name`, `agent_name`, `trigger`, `action`,
  `target`, `reason`, `raw_response`. The nine context columns (`version`,
  `avg_latency_ms`, `request_count`, replicas, …) are gone: `evaluate` and the dashboard
  both already read `service_health` and join on `(service_name, window_end)`.
- **Answer: 3 lines.** `Action`, `Target`, `Reason`. `Target Version` and
  `Target Replicas` collapse into one free-text `target`; `Summary` and `Reasoning`
  collapse into one or two sentences; `Confidence` is dropped.
- **One shared action vocabulary**: `ROLLBACK`, `SCALE_OUT`, `INVESTIGATE_UPSTREAM`,
  `ESCALATE`, `OBSERVE` (`OBSERVE` replaces the brief's `WATCH`), plus `INVALID` (`ESCALATE`
  later removed by D-043). Each
  prompt still offers only its own agent's subset, and each INSERT validates against that
  subset, so the two statements differ only in the agent, the filter and the list.
- **The target is stored as the agent wrote it** (with `N/A` mapped to null). The SQL no
  longer blanks a target that doesn't match the action; `evaluate` flags the
  contradiction instead, so a misbehaving model is visible rather than tidied away.
- **Dropped from the INSERTs**: the `request_id` argument, `TRY_CAST` (the target is a
  string now), the two-level parse, the nulling `CASE`s, and the explicit column list in
  the capacity leg. **Kept**: the filter below the `LATERAL` join, the latest-offset
  hint, `handle_exception = continue` with the `INVALID` mapping, `COALESCE` on nullable
  prompt context, and `suggested_replicas` computed in SQL and handed to the agent.
- **Prompt inputs trimmed** to the fields the frameworks actually read.
**Why.** This is workshop code, and the brief's table stored the same numbers twice. Each
INSERT drops from about 100 lines to about 50, which matters because attendees read them.
The §11 acceptance checks survive: the action enum is still validated (so "≥95% valid" is
measurable), and §9's "closing the loop" still has a stable schema, a validated enum and
an explicit target — untyped rather than typed.
**Impact.** `sql/4.2_*.sql`, `sql/4.3_*.sql`, `scripts/evaluation/decisions.py`,
`scripts/evaluate.py`, the Lightning example in `scripts/setup_rtce.py`, and the tests.
`HealthRow` gained `ready_replicas` and `max_replicas`, which the decision half needs to
recompute the replica suggestion. The walkthrough (Phase 6) must describe the three-line
format, not the brief's six.
**Amended by D-050.** The 8-column table is created by the platform team's Terraform
(`sql/sink_remediation_decisions.sql`, with `IF NOT EXISTS`, delete cleanup and 24 h
retention); lab 4.3 keeps only the two INSERTs. Its columns are unchanged.
**Amended by D-068.** `remediation_decisions` gets a ninth column, `ticket_id` (nullable, the
last), for the ticket responder's decisions; the metric INSERTs write `CAST(NULL AS STRING)`
there. Suggested Replicas is no longer computed in SQL: the capacity agent has no
`SCALE_OUT`.
**Amended by D-073.** Back to 8 columns: `ticket_id` is gone, since the ticket responder
writes `ticket_decisions`, and the metric INSERTs write eight values again.

### D-035 · DEVIATION · Ops wall is dark-only (superseded by D-101)
**What.** Brief §7.3 asks for "readable in light and dark mode"; the dashboard ships
dark-only.
**Options.** (a) Dual-theme: re-step every surface (truth purple, detect cyan, crit/warn/
serious/good, hatch, chart bed, pulse) against the light surface and validate each pair
against the light-mode gates; (b) dark-only now, light later if an attendee asks.
**Choice.** (b), explicit at Break 5 planning (Q35).
**Why.** The design the user picked (`.scratch/mockups/variant-e-ops-wall-dark.html`) is
a dark-first wall — cool `#0A1120` surface, pulsing crit stripe, hatched purple/cyan on
near-black — that trades its coherence for the dual-theme flex. Dual-theme is ~half a
day of design-system work; the method supports it, so reinstating it later is a pure
colour swap.
**Impact.** `scripts/opswall/static/opswall.css` carries no light-mode block. Record kept
so future me / the next contributor doesn't quietly add a `prefers-color-scheme: light`
and think they've finished the job.
**Superseded by D-101:** the wall and the team pages have a light theme too.

### D-036 · DECISION · Ops wall chart is a per-metric truth-vs-detection mirror
**What.** Each service row has two inline charts, Latency and Traffic. In each chart:
up = the simulator-injected incident (purple, from `service_incidents`); down = the
pipeline detection span (cyan, from `service_health`); zero line = agent decisions as
shape-coded pins; detection-lag bracket in the down lane.
**Options.** (a) Brief §7.3's six tiles with a latency sparkline each, plus two separate
anomaly / AI panels; (b) one chart per service with the mirror by metric (my initial
Variant A–C sketches); (c) per-metric mirror by source (Variant D → E), one row per
service with two charts.
**Choice.** (c), locked at the end of grilling (Q31 + Variant E file supplied by the user).
**Why.** The brief's sparkline encodes the same thing the detection bar does, so the
tile keeps text only. The mirror by metric collapses "did we catch this" into a single
chart per service, losing the per-metric comparison the user asked for in Q27. The mirror
by source (truth up, detection down) makes the detection lag a *visible horizontal
offset* in a single chart per metric, which is the thing the dashboard exists to show.
**Impact.** `scripts/opswall/static/{opswall.css,opswall.js}` implement this shape;
`scripts/opswall/state.py` emits axis-relative seconds for every span so the renderer
doesn't do arithmetic with absolute timestamps.
**Amended by D-054.** The lower half is no longer the flagged windows in data time: it is one
block per anomaly run, from the `detected_at` of its first window to the write time of the
agent's first decision for it. The decision pins are gone from the chart (the block's tooltip
names the action), so is the warm-up band, and the state computes the verdicts and the summary
the page used to count.

**Amended by D-066.** The mirror is gone: one chart per metric, the incident a translucent box
behind the raw line, the detection and the answer marks under the plot.

### D-037 · DECISION · New `service_incidents` topic, two records per incident (superseded by D-076)
**What.** Simulator ground truth is published to a Kafka topic (`service_incidents`),
not just the `incidents.jsonl` file. One record at `degradation_start` (`ended_at` null)
and one at `degradation_end` (both timestamps set), tied by `incident_id`. Append-only,
keyed by `service_name`, 9 columns: `event_time`, `incident_id`, `service_name`,
`incident_type`, `started_at`, `ended_at`, `expected_trigger`, `expected_action`,
`good_version` (8 columns since D-045 removed `good_version`).
**Options.** (a) Platform-team Terraform resource, same shape as `service_requests` /
`service_deployments`; (b) attendee creates the topic in the workshop; (c) generator
creates the topic over the admin API.
**Choice.** (a), decided at Break 5 planning (Q2, Q14). Two records (not one) per
incident, decided at Q3 so the dashboard can draw an "in progress" bar as soon as the
incident starts, not only after it ends.
**Why.** (a) keeps the schema story identical to the other two source tables. Two records
unlock live rendering; one record would make the dashboard an archaeologist, not a wall.
**Impact.** `sql/source_service_incidents.sql` (source of truth), `schemas/
service_incidents.avsc`, `platform-team/modules/developer/statements.tf` (third
CREATE TABLE heredoc, model statement's `depends_on` moves to it so the chain stays
linear). Generator emits via `opsgen/kafka_io.py::emit_incident`. `reset.py` purges it on
every reset. **Pending: `terraform apply` on your environment to register the subject.**

**Superseded by D-076.** One topic, `answer_key`, holds the ground truth of every use case and
replaced `service_incidents`. An incident still gets two records tied by its id, now
`trace_id`, with its type in `anomaly_type` and a fixed `deadline`. `uv run reset` leaves it
alone, and only `uv run reset-all` empties it (D-071).

### D-038 · DECISION · `evaluate` keeps reading `incidents.jsonl` (superseded by D-046)
**What.** The decision scorer in `scripts/evaluate.py` stays on the file, not the topic.
**Why.** The generator writes both from the same `Incident` object so they can't disagree;
`evaluate` was live-validated on 2026-11-12 against the file; rewriting a working loader
buys nothing this phase. If and when the dashboard becomes the canonical source, flipping
`evaluate` to the topic is a one-function loader swap.
**Impact.** None to the evaluator. The ground-truth file keeps being deleted on
`uv run reset` step 5.

### D-039 · DECISION · Dashboard reads 10 min on start, not 15
**What.** Brief §7.3 says "15 minutes ago by timestamp". The dashboard reads 10 min.
**Why.** The chart is 10 min wide; a 15-min startup read fills five minutes of history
that will never be shown, for a quarter more Kafka reads per launch. One constant
(`STARTUP_BACKREAD_SECONDS` in `consumer.py`) used by every topic consumer.
**Impact.** `scripts/opswall/consumer.py`. The Phase 6 walkthrough must say "last 10 min".

### D-040 · DECISION · IBM Plex Sans vendored, no CDN
**What.** Three WOFF2 files (latin subset, weights 400/500/600, ~60 KB total) sit under
`scripts/opswall/static/fonts/` and are declared via local `@font-face` rules.
**Options.** (a) Load from Google Fonts at render time; (b) fall back to `system-ui`
everywhere; (c) vendor the files locally and serve them from the dashboard itself.
**Choice.** (c), decided at Q36.
**Why.** Conference wifi blocks CDNs regularly; `system-ui` is a different metric than
Plex (proportions shift, numeral tables land differently). Vendoring means every
attendee's screen matches the mockups and the dashboard has no third-party dependency at
render time.
**Impact.** `scripts/opswall/static/fonts/` carries the WOFF2s and a `LICENSE.md` (OFL).
`opswall.css` starts with three `@font-face` blocks pointing at `/static/fonts/*.woff2`.
**Amended by D-068.** Geist and Geist Mono, copied from the target design
(`inspiration/Ops wall redesign.html`) with their OFL licence, replace IBM Plex Sans. Still
vendored, no CDN.

### D-041 · DECISION · No separate "progressive unlock" panels
**What.** Brief §7.3 describes an anomaly panel that unlocks when `service_health` has
rows and an AI panel that unlocks when `remediation_decisions` has rows.
**Choice.** The chart is drawn from the first render; empty topics just leave empty
lanes. No separate panels, no reveal pattern.
**Why.** Decided during grilling (Q29). In a design where every chart is a per-metric
mirror, the "unlock" happens inside the chart (the detection lane fills in) rather than
by revealing whole panels. One fewer piece of state and one fewer thing the walkthrough
has to explain.
**Impact.** `scripts/opswall/static/` has no unlock logic. The Phase 6 walkthrough must
describe the chart's lane-by-lane fill-in, not the brief's progressive-reveal pattern.

### D-042 · DEVIATION · Incidents start at once, last 40 s, sit on window boundaries; 7-min cooldown
**What.** The brief (§4.5) has a BAD_DEPLOY degrade 10 s after its deploy, incidents last
40–70 s (uniform) and start at any second, and a service waits 15 min between incidents.
All four change.
**Options.** (a) Keep the brief's timing; (b) make the cause and the anomaly coincide and
make every incident the same, whole-window shape.
**Choice.** (b), decided with the user in the simplify-simulator grilling session
(`.scratch/simplify-simulator/spec.md`):
- **No onset delay.** A BAD_DEPLOY's DEPLOY record and its degradation start on the same
  tick. The "onset" requests (new version, baseline metrics) no longer exist.
- **A fixed 40 s duration.** `Config.duration` replaces `duration_min`/`duration_max`;
  `--duration` replaces `--duration-min`/`--duration-max`.
- **Window-aligned starts.** The end of the quiet period and every spacing are rounded up
  to the next 10-second boundary (epoch seconds, like Flink's tumbling windows), so an
  incident covers exactly 4 whole windows and ends — and a BAD_DEPLOY rolls back — on a
  boundary. Benign deploys stay unaligned: they don't move the metrics.
- **Cooldown 900 → 420 s.**
**Why.** This is a workshop, and the point it makes is "anomaly → agent reacts → anomaly
gone". With the delay, attendees saw a deploy, then 10 s of nothing, then the anomaly.
With unaligned starts the first and last windows were half degraded and flagged or not
by chance — the fuzzy edges on the charts. Now an anomaly starts on the same window as
its cause, and every incident has the same 4-window shape. The shorter cooldown keeps
repeats possible on the 3-service surge/drop lists now that incidents are short.
**Impact.** `opsgen/engine.py` (`WINDOW_SECONDS`, `next_window_boundary`, `Config`; the
BAD_DEPLOY deploy and the start events fire in `_maybe_start_incident`; `Incident.t0` and
the `_deploy_fired`/`_start_fired` flags are gone), `opsgen/cli.py`, `opsgen/driver.py`
(`aligned_start` reuses `next_window_boundary`), and the tests. Dropping the duration
draw changes the RNG sequence, so `--seed` schedules differ from earlier runs. The
detector, request rates (D-030/D-031) and spacing are unchanged.

**Amended by D-056.** The surge and drop lists are now one service (`web-gateway`) and two
(`checkout`, `payments`). Under this schedule surges fall from about 26% to 17% of
incidents, because `web-gateway`'s cooldown often blocks one.

**Amended by D-057.** There are no benign deploys any more, so "Benign deploys stay
unaligned" no longer applies: every deploy and rollback sits on a window boundary.

**Amended by D-059.** The fixed duration is 20 s: an incident covers 2 whole windows. The
detector flags a spike in its first window; more windows only add after-spike false alarms.

**Amended by D-060.** The single slot is gone: every service runs its own schedule, so
incidents on different services overlap (at most one per service). The spacing and the
420 s cooldown are replaced by a 20 s gap per service and per-type rests (`BAD_DEPLOY` 390 s,
`TRAFFIC_SURGE` 300 s, `UPSTREAM_DROP` 300 s); the first three incidents are one of each
type; the quiet period is 150 s, tied to the detector's warm-up. Starts still sit on window
boundaries. `--duration` and the other timing flags are removed: timing lives in `Config`.

### D-043 · DEVIATION · One answer per incident type: `ESCALATE` and `max_replicas` removed
**What.** The brief puts `auth` at its replica ceiling (ready = max = 4) so a surge on
`auth` expects `ESCALATE`, and gives the release agent `ESCALATE` for "latency is high but
no recent deploy explains it". Both go, along with `max_replicas`.
**Options.** (a) Keep `ESCALATE` and the ceiling; (b) raise `auth`'s ceiling so it never
binds but keep the field and the rule; (c) remove the ceiling and `ESCALATE` everywhere.
**Choice.** (c), decided with the user in the simplify-simulator grilling session
(`.scratch/simplify-simulator/spec.md`). Every incident type now has exactly one correct
answer, whatever the service:
- `BAD_DEPLOY` → `ROLLBACK` (Target = the previous version) on any of the six services;
- `TRAFFIC_SURGE` → `SCALE_OUT` (Target = Suggested Replicas) on `web-gateway`, `catalog`
  and `auth`;
- `UPSTREAM_DROP` → `INVESTIGATE_UPSTREAM` on `cart`, `checkout` and `payments`.
The vocabulary is `ROLLBACK`, `SCALE_OUT`, `INVESTIGATE_UPSTREAM`, `OBSERVE`, plus
`INVALID`. The release agent's framework is rule 1 `ROLLBACK` (unchanged conditions),
rule 2 `OBSERVE` for everything else; its "never OBSERVE when Error Rate Breach is true"
rule goes, since nothing else is left to pick. The capacity agent loses its `ESCALATE`
rule and the "Ready Replicas is less than Max Replicas" condition on `SCALE_OUT`; its other
rules keep their order and wording. Suggested Replicas is
`GREATEST(ready + 1, CEIL(ready × count / expected))`, with no `LEAST(max_replicas, …)`.
`OBSERVE` stays as the answer to a false alarm (detection on normal traffic).
**Why.** The workshop's point is "anomaly → agent reacts → anomaly gone", and it is easier
to follow when each incident has one concrete action. After D-042 a bad deploy degrades on
its own tick, so the release agent's `ESCALATE` could only ever answer a false alarm; and
the capacity agent's `ESCALATE` existed only for `auth`'s artificial ceiling. With no
environment running, removing the field costs nothing to roll out.
**Impact.** `max_replicas` is gone from `opsgen/` (`Service`, `DeploymentState`, the
deployment record), `schemas/service_deployments.avsc`, `sql/source_service_deployments.sql`
and its copy in `platform-team/modules/developer/statements.tf`, the 2.2–2.4 statements and
`service_health`, `evaluate` (`HealthRow`, `suggested_replicas`) and the ops wall (state,
Replicas tile). `ESCALATE` is gone from both prompts, both INSERTs, the
`remediation_decisions` comment, `evaluate`, the ops wall (closer set, pin, legend, status
label) and the mock (the `auth` scene; issue 06 rebuilds the rest). Environments must be
recreated: `service_deployments` changes shape.

**Amended by D-056.** Three services: `BAD_DEPLOY` → `ROLLBACK` on all three,
`TRAFFIC_SURGE` → `SCALE_OUT` on `web-gateway` only, `UPSTREAM_DROP` →
`INVESTIGATE_UPSTREAM` on `checkout` and `payments`.

**Amended by D-068.** `TRAFFIC_SURGE` is retired, so `SCALE_OUT` leaves the capacity agent:
it answers `INVESTIGATE_UPSTREAM` for `TRAFFIC_LOW` and `OBSERVE` for `TRAFFIC_HIGH`, and
Suggested Replicas is gone. Each remaining type keeps its one answer, on payments:
`BAD_DEPLOY` → `ROLLBACK`, `UPSTREAM_DROP` → `INVESTIGATE_UPSTREAM`. `SCALE_OUT` stays in the
vocabulary for the ticket responder.

### D-044 · DECISION · `avg_response_bytes` and `desired_replicas` no longer carried through the pipeline
**What.** The 2.2–2.4 statements computed `avg_response_bytes` and carried
`desired_replicas` from the deployment record into `service_health`. Nothing downstream
reads either: not the agents, not `evaluate`, not the ops wall.
**Options.** (a) Keep them for completeness; (b) drop them from the SQL and keep the raw
message fields; (c) drop the raw fields too.
**Choice.** (b), decided with the user in the simplify-simulator grilling session
(`.scratch/simplify-simulator/spec.md`). `response_bytes` stays in `service_requests` and
`desired_replicas` in `service_deployments` — in the simulator, the `.avsc` files and the
source DDL — because they make the messages look real and cost no SQL.
**Why.** Attendees read the 2.x statements line by line; every column there should matter
to something they will see later.
**Impact.** `sql/2.2_window_metrics.sql`, `sql/2.2_window_aggregation.sql`,
`sql/2.3_anomaly_detection.sql`, `sql/2.3_anomaly_status.sql`,
`sql/2.4_service_health.sql` (and so the `service_health` schema), and
`tests/test_sql_pipeline.py`, which now guards against either column coming back.

**Amended by D-058.** `response_bytes` is gone with the per-request records. The guard
test now keeps `error_count` (display only) and `desired_replicas` out of labs 2.2–2.4,
and checks that both stay in their source tables.

### D-045 · DECISION · No versions in the ground truth; `ROLLBACK` targets scored against `service_health`
**What.** The ground truth carried `good_version` (topic and file) and `bad_version`
(file only). Three things used them: `evaluate` checked a `ROLLBACK` target against
`good_version`; `evaluate`'s version-mismatch check compared each incident window's
`version` with `bad_version`/`good_version`; the ops wall stored `good_version` and never
showed it. The agent never sees either — it reads `Previous Version` from `service_health`.
**Options.** (a) Add `bad_version` to the topic so `evaluate` can switch to it (D-046);
(b) drop the version-mismatch check and judge `ROLLBACK` targets against the health row
the agent answered; (c) derive `bad_version` from `good_version` + 1 patch in `evaluate`.
**Choice.** (b), decided with the user in the simplify-simulator grilling session
(`.scratch/simplify-simulator/spec.md`). A `ROLLBACK` is right when its target equals the
`previous_version` of the `service_health` row with the decision's `(service_name,
window_end)` — the same row `SCALE_OUT` targets are already checked against — and
unscorable when there is no such row or no previous version (a missing target is still
wrong). The ground truth keeps only: incident id, type, service, start, end, expected
trigger, expected action.
**Why.** Less to carry and nothing lost: the target check now asks "did the agent use the
Previous Version it was given", and `sql/checks/temporal_join_attribution.sql` already
checks version attribution per request, more strictly than the per-window check did.
**Impact.** `good_version` is gone from `schemas/service_incidents.avsc`,
`sql/source_service_incidents.sql` and its copy in `platform-team/…/statements.tf`
(environments must be recreated), `opsgen/groundtruth.py`, `opsgen/engine.Incident` (the
console log already uses `Event.old_version`/`new_version`), the ops-wall state and the
mock. `bad_version` is gone from `incidents.jsonl`. `evaluate`: `HealthRow` gains
`previous_version`; `check_target` loses its incident argument; `Incident` loses both
versions; `IncidentResult.version_mismatches` and its report column are gone.
`scripts/tuning/sweep.py` builds `Incident` without them. Amends D-021, D-032 and D-037.

**Amended by D-058.** `temporal_join_attribution.sql` is deleted (a metrics sample has no
`instance_id`). Version attribution is now checked per window only
(`sql/checks/service_health_deploy_windows.sql`).

### D-046 · DECISION · `service_incidents` is the only answer key; `incidents.jsonl` removed (partly superseded by D-076)
**What.** The generator wrote the ground truth twice: the `service_incidents` topic
(ops wall) and `runs/pre-provisioned/incidents.jsonl` (`evaluate`, and the generator's
own incident numbering across restarts). D-038 kept the file only because `evaluate`
already worked against it.
**Options.** (a) Keep both; (b) make the topic the only answer key, and give the file's
two side jobs a new home.
**Choice.** (b), decided with the user in the simplify-simulator grilling session
(`.scratch/simplify-simulator/spec.md`):
- **`evaluate` reads `service_incidents`** through the same `read_topic` path as
  `service_health` and `remediation_decisions`. `incidents_from_records` keeps each
  incident's end record (keyed by `incident_id` and `started_at`), in whatever order the
  two records arrive, and ignores incidents that haven't ended — the file only ever held
  finished incidents, so scoring is unchanged.
- **Offline**: `--dump-incidents FILE` saves the records read, and `--incidents FILE`
  scores against such a dump, like `--dump`/`--rows` and
  `--dump-decisions`/`--decision-rows`. `--rows` without `--incidents` exits with a
  message: offline there is no other ground truth. **Superseded by D-076:** the dump is of
  `answer_key`, with `--dump-answer-key` and `--answer-key-rows`, which `--rows` and
  `--ticket-rows` both need offline.
- **Incident numbering** moves into the generator state file, which `ops-sim` already
  saves every 5 s and `reset` already deletes: `{"services": {...}, "incident_counter": n}`.
  Ids must not repeat because the ops wall pairs start and end records by `incident_id`.
  State files in the old shape aren't migrated: `reset` deletes them and environments are
  recreated.
**Why.** One answer key instead of two, and the same read path for all three tables.
`reset` already clears the topic (step 4), so a fresh run starts with a clean answer key
either way.
**Impact.** `opsgen/groundtruth.py` keeps only `start_record`/`end_record`;
`opsgen/driver.run_realtime` loses `write_groundtruth`; `opsgen/simulation.py`
(`state_snapshot`, `initial_state`), `opsgen/state.py` and `opsgen/cli.py` carry the
counter; `scripts/reset.py` step 5 deletes only the state file; `scripts/evaluate.py`
and `scripts/evaluation/detection.py` (`incidents_from_records` replaces
`load_incidents`; `Incident.from_record` reads the topic's `incident_type`). Supersedes
D-038.
**Amended by D-068.** A second answer key, `ticket_answer_key`: one record per support ticket
with its true severity and expected action, read only by the wall and `evaluate`.
`service_incidents` stays the only answer key for metric incidents. The generator state file
also keeps the two ticket-id counters.

**Superseded in part by D-076.** One answer key again, but for every use case: `answer_key`
replaced `service_incidents`, `ticket_answer_key` and `cve_answer_key`, and `evaluate` reads it
once for both halves. The incident numbering in the generator state file stays.

### D-047 · DECISION · The ops-wall mock follows the simplified rules
**What.** `uv run ops-wall --mock` scripted 8 scenes in a 12-minute loop, with 60 s
incidents at arbitrary offsets, `OBSERVE` as a lead-in to real actions, an `ESCALATE`
scene, a "resolved without action" scene, surges on `cart` (which can't surge in ops-sim)
and starting versions shuffled between services (its `checkout` ran `payments`' 2.9.4).
**Options.** (a) Leave the mock as a free-standing showcase; (b) make it obey the same
rules as ops-sim.
**Choice.** (b), decided with the user in the simplify-simulator grilling session
(`.scratch/simplify-simulator/spec.md`). Six scenes, 80 s apart after the 120 s warm-up,
in a 10-minute loop: `checkout` bad deploy → `ROLLBACK` to 4.2.1; `catalog` surge →
`SCALE_OUT` to 9; `payments` drop → `INVESTIGATE_UPSTREAM`; `web-gateway` false alarm →
`OBSERVE`; `cart` drop → `INVALID`; `payments` bad deploy, missed. Every incident starts
on a 10-second boundary (the driver's start is aligned) and lasts 40 s; each detected
incident flags its 4 windows (the false alarm 2); the first decision lands 18 s after the
start, i.e. after the first window closes. Services start on their catalogue versions,
and a bad-deploy scene deploys the next patch at its start and rolls it back at its end.
The incident mapping comes from `opsgen.engine` (`TRIGGER`, `EXPECTED_ACTION`), not a copy.
**Why.** The mock is what most people will see first; if it shows things the simulator
never does (an `OBSERVE` before every fix, an anomaly that fades on its own), it teaches
the wrong story. Note that the mock now shows the open loop honestly: the wall closes a
detection at the agent's decision while the injected incident runs its full 40 s. That
gap is what closing the loop (later) removes.
**Impact.** `scripts/opswall/mock.py` (scenes, timing, versions, `aligned_start`; the
unused `POST_WINDOWS_AFTER_CLOSE` and `PRESEED_VERSIONS` are gone), `scripts/opswall/app.py`
(aligned start) and `tests/test_opswall_mock.py`, which now checks the mapping, the
timing, `OBSERVE`-only-on-false-alarms and the deploy/rollback on the tile.
**Replaced by D-055.** The mock is removed; the wall needs a live feed.

### D-048 · DECISION · The live ops wall decodes records the way Kafka delivers them
**What.** Read in the simplify-simulator session and reproduced offline: the live ops
wall would drop most of what it reads. (1) The Avro decoder turns Flink's `TIMESTAMP(3)`
columns (registered as `local-timestamp-millis`, D-027) into naive `datetime`s, and
`OpsWallState._to_seconds` returned `None` for them — so every `service_health` row was
discarded (no sparklines, statuses or detection spans) and incident start times fell back
to 0.0. (2) `service_deployments` values carry no `service_name` (it is only in the key,
D-027), the consumer decoded only the value, and `apply_deployment` returned at once — so
tiles never showed the live version or a rollback. The mock and the tests fed the state
plain dicts with epoch milliseconds and a `service_name`, so neither path was exercised.
A third suspicion — decisions overwriting each other — was ruled out by running it.
**Evidence.** The Phase 4 dumps read from Confluent Cloud hold the timestamps as the ISO
text `jsonable` writes only for `datetime`s; D-027 checked the deployments schemas against
the live Schema Registry; an Avro round trip through the real serializer/deserializer
pair reproduced both drops.
**Options.** For (2): (a) decode the key in the consumer and merge it into the record;
(b) change the source DDL so the key is also written into the value.
**Choice.** (a), decided with the user: local to the ops wall, no schema or attendee-facing
change, testable offline. For (1), `_to_seconds` reads a naive `datetime` as UTC
wall-clock (the same rule as `topic_reader.epoch_seconds`).
**Impact.** `scripts/opswall/state.py` (`_to_seconds`), `scripts/opswall/consumer.py`
(`make_deserializer`, `decode_record`; only `service_deployments` decodes its key), and
`tests/test_opswall_ingest.py` with `tests/fixtures/opswall/` — real `service_health` and
`remediation_decisions` rows from the Phase 4 run (the payments bad deploy, minus the
columns D-043/D-044 dropped), plus deployments and incidents through the real Avro pair in
an in-memory Schema Registry. `.gitignore` now admits `tests/fixtures/` (credential
patterns still excluded). Still to confirm in a live run against a recreated environment.

### D-049 · FIX · `service_incidents` has no key columns (`DISTRIBUTED INTO 1 BUCKETS`)
**What.** D-037's DDL said `DISTRIBUTED BY HASH(service_name) INTO 1 BUCKETS` with
`service_name` as the third column. Phase 5 never applied it; the first live
`terraform apply` (2026-11-13) failed with "Key columns must appear at the beginning of
the table schema": `DISTRIBUTED BY` makes `service_name` a Flink key column, which
Confluent Cloud requires first and registers as an Avro key. That also contradicted the
generator, which writes a raw-string key and expects no key subject
(`opsgen/kafka_io.emit_incident`, "same shape as service_requests").
**Choice.** `DISTRIBUTED INTO 1 BUCKETS`, exactly like `service_requests` (proven live
since Phase 2): no key columns, `service_name` stays in the value where ops-wall and
`evaluate` read it. One bucket keeps per-service order anyway.
**Impact.** `sql/source_service_incidents.sql` and its copy in
`platform-team/modules/developer/statements.tf`. An environment where the old statement
already created the table must drop it before re-applying (`CREATE TABLE IF NOT EXISTS`
won't change an existing table).

### D-050 · DECISION · Terraform creates `service_health` and `remediation_decisions`; lab 2.4 is an INSERT
**What.** Attendees created the two lab output tables themselves: `service_health` with a
CTAS in lab 2.4, `remediation_decisions` with a `CREATE TABLE` in lab 4.3. That cost lab
time on table plumbing, left the ops wall with no topics to read until the labs were done,
and made improving the detection a drop-and-replay (a plain re-run of the INSERT appends a
second copy of the history).
**Options.** (a) The platform team's Terraform runs `CREATE TABLE IF NOT EXISTS` for both,
the same pattern as the source tables; (b) a `confluent_kafka_topic` plus a registered
schema, with Flink inferring the table.
**Choice.** (a), decided with the user in `.scratch/terraform-lab-tables/`. (b) needs new
per-developer Kafka and Schema Registry keys (Global keys do not cover Standard clusters),
gives an inferred table with an extra leading `key` column that breaks a positional INSERT,
and defaults to `read-committed`. Both tables: append-only, read-uncommitted, `delete`
cleanup (it is what lets the reset tools empty a topic), 24 h retention, earliest offset,
`avro-registry` values, `DISTRIBUTED INTO 1 BUCKETS`, no custom watermark. `service_health`
has the 22 columns of the 2.3 status query, with both status columns declared `STRING`;
`remediation_decisions` keeps its 8. Lab 2.4 is `INSERT INTO service_health` followed by
the 2.3 status query verbatim; lab 4.3 keeps only the two agent INSERTs. The two DDL files
are `sql/sink_service_health.sql` and `sql/sink_remediation_decisions.sql` (renamed from
`4.3_remediation_decisions.sql`), each the single source of truth for its copy in
`statements.tf`; the sync test now covers all five tables.
**Why.** The labs are about the queries. Pre-created tables also let the ops wall open at
the start of a session.
**Impact.** `platform-team/modules/developer/statements.tf` (two statements chained after
`service_incidents`, the model depends on the last), `outputs.tf`, the module tests, and
the README (it now lists 12 resources per person; its old count of 9 was already stale
since `service_incidents`). `tests/test_sql_pipeline.py` checks the DDL's column list
against `SERVICE_HEALTH_COLUMNS`. `evaluate` says "run the INSERT" instead of "create it".
The readiness check lists five tables. The sync test's helper now finds the statement by a
line that starts with `CREATE TABLE`, because a header comment that mentioned it had made a
copied heredoc start in the comment.
**Pending (live check).** The `service_health` types other than the status columns are
derived, not observed, and so is `INSERT INTO ... WITH ... SELECT` being accepted. The
first `terraform apply` is the check: run lab 2.4's INSERT (it must start RUNNING with
rows appearing), `DESCRIBE EXTENDED service_health`, and if a type must change `DROP TABLE
service_health`, fix `sql/` and `statements.tf` together, and apply again (`IF NOT EXISTS`
never changes an existing table). If the CC grammar rejects `INSERT ... WITH`, move the
shared CTEs into nested subqueries in 2.4.
**Amended by D-054.** `service_health` has 23 columns: `detected_at TIMESTAMP_LTZ(3) NOT NULL` is the
last. `remediation_decisions` keeps its 8.
**Amended by D-068.** Terraform creates four more tables: `support_tickets` and
`ticket_answer_key` (sources), `p1_tickets` and `ticket_triage` (the outputs of labs 5.1 and
5.2), chained after the existing ones in lab order; 17 resources per person.
`remediation_decisions` is recreated with `ticket_id`.
**Amended by D-073.** Terraform also creates `ticket_decisions`, lab 5.3's table, between
`ticket_triage` and `critical_cves`; `remediation_decisions` is recreated without `ticket_id`.

### D-051 · DECISION · `reset` empties the output topics instead of dropping their tables; `--with-labs` is removed
**What.** `reset` dropped `service_health` and `remediation_decisions`, which Terraform now
owns: a dropped table would not come back (Terraform's statement stays COMPLETED), and
deleting their Schema Registry subjects would break them too.
**Choice.** `reset` keeps its guard against a running `ops-sim`, stops all running
statements (and now waits until they are gone), drops the two agents (`CREATE AGENT` has no
`IF NOT EXISTS`), and deletes the generator's state file. It empties five topics with
delete-records: the three source topics and the two output topics. `--keep-source` keeps
only the three source topics; the output topics are always emptied, because they would hold
duplicates once their INSERTs run again. A missing topic is reported as a problem. The
`--with-labs` option, `create_lab_objects`, `LAB_SQL`, `LAB_TABLES`, the subject deletion
and every comment that promised a rebuild are removed, at the user's request. Nothing
rebuilds the labs now: run the INSERTs and create the agents again. Whether a replacement
is needed is decided at the end of this work, not here.
**Why.** One tool must leave the platform team's tables in place, and fewer lines of code
mean less to maintain.
**Impact.** `scripts/reset.py`, `scripts/common/flink.py` (the wait helper replaces the
rebuild code), `scripts/common/topics.py` (the emptying code and the topic lists, shared
with `reset-health`), `tests/test_reset.py` against a fake Flink session and a fake Kafka
admin (the `install_fakes` fixture in `tests/conftest.py`). Wording that said the SQL files exist so
`--with-labs` can submit them is reworded.
**Addition not in the spec.** `reset` now waits (up to 60 s) for the statements it deleted to
be gone before it empties anything, like `reset-health`: it used to rely on the table drops
and the agent drops taking long enough, and a still-running INSERT would leave stray rows in
the topics it has just emptied. A statement that stays up is reported as a problem.
**Resolved by D-069.** The replacement is the platform team's `deploy_labs`, for a demo
environment only; attendees still start the labs themselves.

### D-052 · DECISION · `uv run reset-health`: a clean slate for the detection and the agents (superseded by D-071)
**What.** An attendee who improves their `service_health` query and re-runs the INSERT
appends a second copy of the replayed history; there was no easy way back to a clean slate.
**Choice.** A new command, for attendees. It deletes every running statement whose SQL is
`INSERT INTO service_health ...` or `INSERT INTO remediation_decisions ...` (the second form
catches both agents however they are named), matched on the SQL text (leading `--` and
`/* */` comments, backticks, catalog and database prefixes, and letter case are ignored;
SELECTs and INSERTs into other tables are not targets). Statements are deleted, not paused,
with the same call as `reset`: attendees work in the Confluent Cloud workspace, where the SQL
stays and Run starts it again. It prints each statement's name and SQL (before deleting it),
waits until the targets are gone (a missing entry or a terminal phase counts; 60 s), and
only then empties the two topics. If a statement stays up it exits nonzero and empties
nothing; a missing topic exits nonzero too. With nothing running it just empties the topics.
It leaves the source topics, other statements, the agents' definitions and local files alone,
asks no confirmation and re-runs nothing. It ends with the restart order: the
`service_health` INSERT first, the agent INSERTs only once the wall's charts reach the
right-hand edge again, because a fresh `service_health` INSERT replays up to 24 h of history
and agents started meanwhile would call the model for every replayed anomaly; and a hint to
press "Refresh data" on the ops wall (D-053).
**Why.** One command, safe by construction: no INSERT can write into a topic while it is
being emptied, and the other statements an attendee has open keep running.
**Impact.** `scripts/reset_health.py` and its entry in `pyproject.toml`;
`tests/test_reset_health.py` (the matcher in both directions, the order of deletes and
empties, a stuck statement, nothing running, the printed guidance).
**Pending (live check).** Statement delete, delete-records and the matching against real
statement listings were only tested against fakes. Check in your environment: with the labs'
INSERTs running, `reset-health` deletes exactly those, empties both topics, leaves other
statements running, and Run on the INSERTs fills the tables again with no duplicates.

### D-053 · DECISION · "Refresh data" on the ops wall restarts the feed behind it (superseded by D-066)
**What.** After `reset-health` empties the output topics (D-052), a running ops wall still
held up to 10 minutes of old charts and pins in memory, and a consumer stayed attached to a
topic that had been deleted and recreated. The only cure was restarting the wall.
**Choice.** A "Refresh data" button in the page header, no confirmation. It calls
`POST /refresh` (a POST: it changes state), which asks the `Feed` — the new owner of the
feed threads — to restart: stop and join the running threads, `OpsWallState.clear()`
(six pre-seeded services, no history, pins or connection errors, `generation` + 1), then
start a new set. Live: every consumer is attached afresh from its usual start
(`service_deployments` from the beginning, the other three from about 10 minutes back).
Mock: a new `MockDriver` on a fresh aligned start, so the loop plays again from its first
scene. One lock serialises restarts, so overlapping clicks cannot start two sets of
consumers. Every snapshot carries `generation`; the button shows "Refreshing…" from the
click until a snapshot of the new generation arrives, never for less than 1 s, and ignores
clicks meanwhile.
**Options.** (a) Clear the state only: leaves the stale consumers attached to a recreated
topic. (b) Seek the existing consumers: more code, same result. (c) Restart the whole feed
(chosen): the same code path as startup, so a refresh is by construction what a fresh wall
would show.
**Impact.** `scripts/opswall/` (`feed.py` new; `state.py` `clear()`/`generation`;
`server.py` `POST /refresh`; `app.py`; `mock.py` `start_threads` replaces the unused
`run_until_interrupt`; `consumer.py` stops promptly on the stop event; the header button in
`static/`). Tests: `tests/test_opswall_{state,server,feed}.py`. No JS test setup exists, so
the button is a manual check. Refreshing loses nothing: all data comes back from Kafka.

**Superseded by D-066.** The button, `POST /refresh`, `Feed.restart()`, `clear()` and
`generation` are removed; a clean view means restarting the wall.

### D-054 · DECISION · The ops wall draws each anomaly from detection to the agent's answer
**What.** The lower half of each chart drew the windows `service_health` flagged, in the
time of the data, until the anomaly faded or a fix landed. It hid the real-time delay (the
window has to close, the watermark has to pass), looked the same whether or not an agent ever
answered, said "missed" for every incident until a detection overlapped it, and did all its
counting in the browser, untested. Decided with the user in a grilling session on 2026-11-13;
spec in `.scratch/opswall-detected-answered/spec.md`.
**Choice.**
- `service_health` gains a 23rd and last column, `detected_at TIMESTAMP_LTZ(3) NOT NULL`:
  `CURRENT_TIMESTAMP` in the final SELECT, evaluated per row in a streaming query and filled
  on every row. It is the table's one `TIMESTAMP_LTZ`, an instant, on purpose. The first
  version cast it to `TIMESTAMP(3)` on the assumption that the session time zone is UTC (the
  documented default), but the Cloud Console workspace submits every statement with
  `sql.local-time-zone` set to the browser's zone: the first live run (2026-11-14, statement
  properties read over REST) had `GMT+01:00`, so the column held local wall-clock time, the
  wall read it as UTC, and every detection sat an hour in the future (a "+60m 15s" time to
  detect that kept growing, "answered 0s later", blocks never removed). The workspace shows
  `detected_at` in the attendee's zone while the window columns are UTC; the 2.3 comment says
  so, and `sql/checks/service_health_anomalies.sql` runs in UTC with a `SET`. `PROCTIME()` is
  not supported on Confluent Cloud. It is in the 2.3 status query too, so lab 2.4 stays the
  2.3 query behind one line. `remediation_decisions` keeps its 8 columns; the agent INSERTs
  read `service_health` by name and `evaluate` reads by name, so neither changes.
- The times the wall uses: a flagged window's `detected_at`; an answer's Kafka record
  timestamp (Confluent Cloud's sink sets it to the write time, measured live on
  `service_health` even during a replay); an incident's `started_at`/`ended_at`. A
  `CURRENT_TIMESTAMP` column in the agent INSERTs was rejected: whether it is evaluated before
  or after `AI_RUN_AGENT` returns is not documented.
- A **run** is consecutive flagged windows for one service and one trigger (latency high,
  traffic high, traffic low); one window without that flag ends it. Only windows whose
  `window_end` is on the chart count, which keeps a restarted INSERT's replay (every replayed
  row has `detected_at` = now) off the wall.
- Its **block** opens at the `detected_at` of the run's first window (no `detected_at`, no
  block), grows toward now, and closes at the write time of the first decision for any window
  of the run (matched on service, `window_end` and trigger), whatever the action: `OBSERVE`
  and `INVALID` close it too. The chart draws only the block, no icons: the spec's pin at the
  closing edge was dropped after the first live run, at the user's request ("we should just
  show the window"). The block's tooltip names the answer (action and target, the agent's
  reason) and counts all the run's decisions by action. Unanswered 30 s after the run's last
  `detected_at`, the block is removed.
- A block **belongs** to an incident on the same service and metric (bad deploy: latency;
  surge or drop: traffic) when the run's first window overlaps the incident, counting up to
  30 s after it ended; an incident can own several blocks; a block owned by none is a false
  alarm. An incident is **answered** once one of its blocks closed, **missed** when it ended
  more than 30 s ago and none closed, **pending** (plain purple) until then. Time to detect and
  time to answer are measured on its first block.
- The tile: "Anomaly detected: …, waiting for the agent" while a block is open; the fix
  ("Rolled back to vX", "Scaled out to N replicas", "Traced to upstream") for 120 s after a
  fix decision; "Healthy" otherwise. "Detector warming up" and the band texts are gone; Rate
  and Errors still come from the newest row.
- `OpsWallState.snapshot()` computes all of it (blocks, ownership, verdicts, the summary
  counts and medians, the tile); the page only draws. The detection spans, the warm-up band
  and the decision list are gone from the snapshot; `generation` stays.
**Why.** One chart then tells the whole real-time story: the gap from the purple box to the
block is the time to detect, the block's width is the agent's time to answer, and with the
agents not running yet, blocks appear and disappear, which says exactly that.
**Deferred.** Showing anomalies nobody answered for longer than the 30 s before their block is
removed. The mock (`ops-wall --mock`, D-047) is out of date: it writes no `detected_at`, so it
shows incident boxes but no blocks, and its scenes were tuned for the old rules. Its outdated
tests are skipped ("mock not updated for D-054") until
`.scratch/opswall-detected-answered/issues/01-mock-draws-blocks.md` is done.
**Impact.** `sql/2.3_anomaly_status.sql`, `sql/2.4_service_health.sql`,
`sql/sink_service_health.sql` and its copy in `platform-team/modules/developer/statements.tf`;
`sql/checks/service_health_anomalies.sql` shows `detected_at` and the delay (in UTC, with a
`SET`); the checks README. `scripts/opswall/state.py` (rewritten snapshot), `static/opswall.js`
(draws the snapshot, no counting, no pins; the legend loses the pin shapes),
`static/index.html` and `static/opswall.css` (warm-up hatch and styles gone). Tests: `tests/test_opswall_state.py` (rewritten around the scenarios above),
`tests/test_opswall_ingest.py` (a synthetic `detected_at` on the real Phase 4 rows, which
predate the column, and a `timestamp-millis` round trip through the real Avro pair), `tests/test_opswall_server.py`, `tests/test_opswall_mock.py` (six
skipped), `tests/test_sql_pipeline.py`, `tests/test_evaluate_detection.py` (a 23-column row
scores as before). Rolling out needs `DROP TABLE service_health`, a `terraform apply` (the
statement is `CREATE TABLE IF NOT EXISTS`), then the INSERT restarted. **Pending (live
check):** the real detection delay and answer time (the 6 s and 8 s in the spec are
estimates; the first live run read 15 s to detect once the zone offset is taken out), and
that `CURRENT_TIMESTAMP` is evaluated in the final projection (`EXPLAIN` on the live
statement shows it). The `TIMESTAMP_LTZ` column needs the table dropped and applied again.

**Amended by D-061.** Above each lane sits a line chart of the raw `service_metrics` value,
one point per second, with a tick at each injected incident's start.

**Amended by D-062.** The page no longer rebuilds its DOM on every snapshot: rows, bars and
charts are kept and updated in place, keyed (block bars by the snapshot's new `key`).

**Amended by D-064.** The 15 s to detect was the 10 s window plus 5 s of watermark: the
deployments watermark only passed a window's end at the next 5-s heartbeat. With the
shorter watermarks a window closes on the tick at its end, ~10 s after an incident starts.

**Amended by D-066.** A block is no longer a bar: a cyan dot at its start, a line to its end
and an amber diamond at the answer, under the plot of its metric's chart. The summary is a
table.

### D-055 · DECISION · The ops-wall mock is removed
**What.** `uv run ops-wall --mock` drove the wall from a scripted scene loop with no Kafka
(D-047). It had drifted from the live wall: it writes no `detected_at`, so since D-054 it
drew incident boxes and no blocks, and six of its tests were skipped. Every wall change
had to read around it, and D-054 left a follow-up issue to bring it back in step.
**Options.** (a) Update the mock to the D-054 rules
(`.scratch/opswall-detected-answered/issues/01-mock-draws-blocks.md`) and keep it in step
with every later wall change; (b) remove it.
**Choice.** (b), decided with the user in the simplify-demo grilling session
(`.scratch/simplify-demo/spec.md`). The wall needs a live feed: `ops-sim` and the
attendee's environment. `OpsWallState._to_seconds` now reads only `datetime`s. Every time
the wall reads arrives that way through the Avro decoder, and the epoch-millisecond and
float paths existed only for the mock and for tests that fed the state in its shape.
**Why.** The mock showed a story the live wall no longer told, and keeping it in step costs
work on every wall change. The design drafts in `.scratch/mockups/` stay: they are HTML
mockups, not a feed.
**Impact.** `scripts/opswall/mock.py` and `tests/test_opswall_mock.py` are deleted.
`scripts/opswall/app.py` loses `--mock`, its starter and the `[MOCK FEED]` log suffix; the
consumer import is no longer lazy. "Refresh data" (D-053) re-attaches the Kafka consumers
and nothing else. Docstrings in `scripts/opswall/` (`__init__`, `feed`, `state`) and
`tests/test_opswall_ingest.py` no longer mention the mock. `tests/test_opswall_feed.py`
loses the mock refresh test. `tests/test_opswall_state.py` and `tests/test_opswall_server.py`
feed `datetime`s where they passed epoch milliseconds. The D-054 follow-up issue is
`wontfix`. Replaces D-047.

### D-056 · DECISION · Three services: `web-gateway`, `checkout`, `payments`
**What.** `ops-sim` ran six services, each with its own quirks: `auth`'s 401s, three
services that could only get a surge (`web-gateway`, `catalog`, `auth`) and three that could
only get a drop (`cart`, `checkout`, `payments`).
**Options.** (a) Keep the six; (b) keep three and remove `cart`, `catalog` and `auth`
completely (code, wall, tests, docs).
**Choice.** (b), decided with the user in the simplify-demo grilling session
(`.scratch/simplify-demo/spec.md`). The kept services keep every value they had: tier,
owner team, initial version, latency median, replicas, routes and rates (10/6/6 requests/s;
D-058 and D-059 change the data model and the means). Candidates:
- `BAD_DEPLOY` → all three;
- `TRAFFIC_SURGE` → `web-gateway` only;
- `UPSTREAM_DROP` → `checkout` and `payments`.
Client errors are all 404: `auth`'s 401s go with it.
**Why.** The workshop showcases streaming and streaming agents, not a realistic shop. Three
services are easier to follow on the wall and in the labs, and each removed service only
added a quirk to explain.
**What it changes in earlier decisions.**
- D-030/D-031: the drop services are now two, both still at 6 requests/s; the total is ~22
  requests/s instead of ~41.
- D-043: a surge (`SCALE_OUT`) happens on `web-gateway` only.
- D-042: its "3-service surge/drop lists" are now one and two services. Under its schedule
  (one incident at a time, 7-min cooldown per service) the rate stays ~10.5 incidents/h, but
  `web-gateway`'s cooldown often blocks a surge and the engine re-picks the type. Measured
  with the generator over 96 simulated hours (16 seeds × 6 h): `BAD_DEPLOY` 51 → 54%,
  `TRAFFIC_SURGE` 26 → 17%, `UPSTREAM_DROP` 24 → 29%. D-060 replaces this schedule with one
  per service.
**Impact.** `opsgen/services.py` (three entries, docstring), `opsgen/engine.py`
(`CANDIDATES`), `opsgen/distributions.py` and `opsgen/simulation.py` (no `is_auth`:
`status_code(success_code, rng, server_error_rate)`), the `opsgen/state.py` docstring. Fewer
services draw from the RNGs, so `--seed` runs differ from earlier ones. Agent prompts
(`sql/4.2_release_agent.sql`, `sql/4.2_capacity_agent.sql`): "three microservices", and the
examples use kept services (the `SCALE_OUT` example is `web-gateway` on 4 replicas, Target
12). `scripts/tuning/sweep.py` (rate profiles, drop columns). Comments in
`sql/source_service_requests.sql` (outside the `CREATE TABLE`, so the Terraform copy is
unchanged), `sql/checks/remediation_call_rate.sql` (180 `service_health` rows per 10 quiet
minutes), `scripts/opswall/state.py`, `static/opswall.js` and the README. The wall's rows
and `/healthz` `serviceCount` follow `SERVICES`; `evaluate` reads service names from the
data. No change to Terraform, the schemas or the DDL. Tests: `CANDIDATES` is pinned in
`opsgen/tests/test_engine.py`; the opsgen, tuning, wall, evaluate, agent-SQL and
`reset-health` tests use the kept services and count three. The remaining `401`s in
`scripts/preprovisioned/` and its tests are Confluent Cloud API answers, not `auth`.

**Amended by D-067.** `web-gateway` is no longer a candidate of any shared incident type:
`BAD_DEPLOY` goes to `checkout` and `payments`, `TRAFFIC_SURGE` to `checkout`, and
`UPSTREAM_DROP` to `payments` only (a traffic series with both surges and drops misses the
drops). web-gateway deploys on its own clock; its bad deploys are `BAD_DEPLOY_ERRORS`,
flagged by an error-rate threshold in lab 2.2.

**Amended by D-068.** checkout is no longer a metric service: it produces support tickets and
is never an incident candidate. `TRAFFIC_SURGE` is retired; payments keeps `BAD_DEPLOY` and
`UPSTREAM_DROP`.

### D-057 · DECISION · No benign deploys
**What.** `ops-sim` deployed a random healthy service every 3-5 minutes (first at 60 s): a
patch-version bump that changed no metric, so the temporal join had versions to follow
outside incidents. With frequent incidents, bad deploys and their rollbacks already change
versions all the time. The only effect benign deploys had left was wrong rollbacks: the
release agent answers `ROLLBACK` to `LATENCY_HIGH` when the last change is a `DEPLOY` less
than 600 s old, so a latency false alarm within ten minutes of a benign deploy rolled back
a healthy version.
**Options.** (a) Keep them; (b) remove them.
**Choice.** (b), decided with the user in the simplify-demo grilling session
(`.scratch/simplify-demo/spec.md`). The deployments stream keeps the bootstrap record, the
5-s heartbeat (it advances the temporal join's watermark), and each bad deploy's deploy and
rollback. A rollback sets the last change to `ROLLBACK`, so after an incident ends the
release agent answers `OBSERVE` to a latency false alarm, as it should.
**Why.** They were one more kind of version change to explain, and their only remaining
effect on the demo was a wrong answer.
**Impact.** `opsgen/engine.py`: `Config` loses `benign_first`, `benign_min`, `benign_max`
and `benign_min_gap`; `Engine` loses `next_benign_at`, `last_deploy_at` (only the benign
picker read it), `_maybe_benign_deploy` and `_choose_benign_service`; the `benign_deploy`
event kind and its console line (`opsgen/sinks.py`) are gone. `opsgen/cli.py` loses
`--benign-first`, `--benign-min` and `--benign-max`; `--no-incidents` now means baseline
traffic with no version change at all. Docstrings in `opsgen/__init__.py` and
`opsgen/deployments.py`. Benign deploys drew from the scheduler's RNG, so `--seed`
schedules differ from earlier runs; incident timing and the type mix are otherwise
unchanged (the incident chooser never looked at deploys). `evaluate` drops the *after
deploy* tag (D-021). `scripts/opswall/consumer.py` renames `BENIGN_ERROR_CODES` (Kafka
errors it skips, unrelated) to `IGNORED_ERROR_CODES`. The release agent's prompt, the SQL,
Terraform and the schemas are unchanged. Tests: an hour of `--no-incidents` sees only the
heartbeat after the bootstrap (`opsgen/tests/test_engine.py`); version changes come only
from bad deploys and their rollbacks; `--simulate` shows every deploy as a `BAD DEPLOY`;
the tests that relied on a benign deploy force a bad one. Amends D-021 and D-042.

**Amended by D-067.** Good deploys come back on web-gateway only, on its own deploy clock:
an error-rate threshold has no false alarm that could turn one into a wrong rollback.
checkout and payments still have none. A deploy now bumps past the highest version the
service has run, so a rolled-back version's number is never reused.

### D-058 · DECISION · `service_metrics`: one record per service per second
**What.** `ops-sim` wrote one `service_requests` record per HTTP request: instance, route,
method, status code, latency, bytes and trace id. A traffic anomaly changed the number of
records, and the detector's input (`COUNT(*)` per window) was an aggregate attendees never
saw in the topic.
**Options.** (a) Keep per-request records; (b) one metrics sample per service per second
that sums up that second.
**Choice.** (b), decided with the user in the simplify-demo grilling session
(`.scratch/simplify-demo/spec.md`). The topic is `service_metrics`, and a record is:
- `event_time`: tick + 999 ms, the end of the second it covers. Deploy records stay at the
  tick (D-028), so on a deploy's tick the temporal join gives the record the new version;
- `service_name`;
- `traffic_count` (INT): Poisson(mean × the incident's traffic multiplier);
- `latency_ms` (DOUBLE): the mean of `traffic_count` log-normal draws (median × the
  incident's latency multiplier, sigma 0.3, the D-030 slow outliers); one draw when
  `traffic_count` is 0, so it is always set;
- `error_count` (INT): failed requests among `traffic_count` (0.5% normally, 12% in a bad
  deploy). Display only: nothing detects or decides on it.

Three records per second whatever the traffic: an incident changes the values, never the
number of records. `instance_id`, `route`, `http_method`, `status_code`, `response_bytes`
and `trace_id` are gone. The means (10/6/6) and spike sizes (surge ×3 traffic and ×1.5
latency, drop ×0.2, bad deploy ×4 latency) are unchanged here; D-059 tunes them.

Detection stays on 10-second windows: `SUM(traffic_count) AS traffic_count` and
`AVG(latency_ms)`, the unweighted mean of the window's ten samples. `service_health`
loses `error_count`, `error_rate`, `max_latency_ms` and `error_rate_breach`;
`request_count` and `expected_request_count` become `traffic_count` and
`expected_traffic_count` (19 columns, was 23). Lab 2.1 keeps its regular-vs-temporal join
lesson, with counts as `SUM(traffic_count)`. Its proof check
(`sql/checks/temporal_join_attribution.sql`) goes, because a sample has no `instance_id`
to carry the version.
**Why.** The workshop showcases streaming: attendees should see in the topic the values
the detector works on, one step before the window. Offline, 10-second windows built from
samples match the old per-request windows: the same means, the same count spread, and a
latency spread ×1.05–1.11 (`.scratch/simplify-demo/research/ps_compare.out`). Detection
behaves the same and earlier tuning numbers carry over. No detector or agent rule needed
the error columns. The capacity prompt used Error Rate Breach only in its rule 3 (never
`OBSERVE` on a breach), which rules 1 and 2 always pre-empt.
**What it changes in earlier decisions.**
- D-022: the per-version queries sum `traffic_count` (`first_sample`, `last_sample`).
- D-024: no error expressions, no `MAX(latency_ms)`; `traffic_count` is an INT.
- D-026, D-045: the attribution check is deleted.
- D-028: records sit at tick + 999 ms, not at a random offset within the tick.
- D-030, D-031: the rates are means of `traffic_count`; the topic carries three messages
  per second whatever the rates. `sweep.py` builds windows from samples.
- D-044: `response_bytes` is gone; the guard test keeps `error_count` out of labs 2.2–2.4.
**Impact.**
- `opsgen/`:
  - `simulation.py`: `_gen_metrics` replaces `_gen_requests`.
  - `distributions.py`: new `mean_latency_ms`, `binomial` and `ERROR_RATE`. Gone:
    `status_code`, `response_bytes`, `trace_id` and the status-code mixes.
  - `services.py` loses `Route`, `routes` and `pick_route`; `instances.py` is deleted.
  - `engine.py`: `Effect.error_rate`, `BAD_DEPLOY_ERROR_RATE`.
  - `driver.py`: the `--simulate` line reads `traffic= err= lat= ver=`, with no `inst=` hash.
  - `sinks.py`, `kafka_io.py`: `emit_metrics` and the `service_metrics` topic; `cli.py`.
- Schema and Terraform:
  - `schemas/service_metrics.avsc`; `sql/source_service_metrics.sql` (same connector
    options); `sql/sink_service_health.sql`.
  - Both copies in `platform-team/modules/developer/statements.tf`. The resource is
    renamed `create_service_metrics_table`, and its module output, `platform-team/outputs.tf`
    and the `.tftest.hcl` files follow.
  - `scripts/common/topics.py`, `scripts/preprovisioned/provision.py`.
  - Environments must be recreated: `service_requests` becomes `service_metrics` and
    `service_health` changes shape.
- Labs: 2.1–2.4 (the metrics side's alias is `m`); the three `service_health` checks and
  `sql/checks/README.md`.
- Agents:
  - The capacity INSERT sends `Traffic Count` and `Expected Traffic Count`, and computes
    Suggested Replicas from `traffic_count`. Neither INSERT sends Error Rate Breach.
  - The capacity prompt's rule 3 keeps `OBSERVE` for weak evidence, without the Error Rate
    Breach conditions, and its `OBSERVE` example loses "with no error rate breach".
  - The release prompt's `ROLLBACK` example loses "11 percent of requests failing".
- `evaluate`: `HealthRow` loses the error fields; the count fields become `traffic_count`
  and `expected_traffic_count`.
- `scripts/tuning/`: `sweep.py` windows from samples, a `req/s` column; `calibrate.py`
  column names.
- The ops wall: Rate is `traffic_count / 10` from `service_health`. Errors shows "—" until
  issue 07 reads `error_count` from `service_metrics`. The ingest fixture is the Phase 4
  live dump with the dropped columns removed and the count columns renamed.
- README and `platform-team/README.md` no longer call the topic a request log.
- The traffic RNG draws differently, so `--seed` runs differ from earlier ones.
- Tests:
  - One record per service per second through a surge, a drop and a bad deploy, with the
    values moving by `opsgen.engine`'s multipliers (so the test follows D-059's sizes).
  - A record at tick + 999 ms, after the deploy record of its tick.
  - Windows of samples against the old per-request windows (mean and spread).
  - The new `.avsc`, DDL and `statements.tf` stay in step; the 19-column order;
    `test_instances.py` is deleted.

Amends D-022, D-024, D-026, D-028, D-030, D-031, D-044 and D-045.

**Amended by D-059.** The means are 50/30/30 and the spike sizes surge ×5 traffic (no
latency effect), drop ×0.1 and bad deploy ×4 latency.

**Amended by D-061.** The wall's Rate and Errors come from the last 10 s of
`service_metrics` samples, not from `service_health`.

**Amended by D-067.** `error_count` is read again, by lab 2.2 only: web-gateway's error
rate over a 10-second window against a fixed 25 % threshold, written to
`service_error_rate`. `service_health` still has no error columns, and the ARIMA labs
(renumbered 2.3–2.5) still don't read it.

**Amended by D-068.** Two services write `service_metrics`, web-gateway and payments, so two
records per second: checkout produces support tickets instead. The surge's size is gone with
the surges.

### D-059 · DECISION · Tuned data and reference detector: 20 s spikes, 50/30/30, confidence 99.95
**What.** Workshop preparation: the data settings and **our** reference detector settings
for the simplified demo (`.scratch/simplify-demo/spec.md`, issue 05), chosen offline with the
replica for the issue-06 schedule (one schedule per service, incidents may overlap across
services, 20 s between incidents on a service, per-type rests, first three one of each type,
50/25/25; D-060). Attendees tune their own detectors later; that competition is out of scope.
**Options.** Varied with `scripts/tuning/research/tune.py` (the per-second data
model, the issue-06 schedule, an AR(p) replica with any refit interval, scored with
`evaluate`'s code): spike length 20/30 s (10 and 40 s from the earlier search), traffic means,
spike sizes, `confidencePercentage`, `minTrainingSize`, `maxTrainingSize`, `p`, the refit
interval. A setup qualifies at **one grid step of margin** above its minimum rests (rest grid
0/60/120/180/240/300/420/600/900/1200 s; the minimum is the smallest rest per type with
≥ 99.5% recall) if that margin still allows **about 60 incidents/h**. Then the rests are raised
to land on ~60/h, and the qualifying setup with the fewest false alarms wins.
**Choice.**
- **Spikes 20 s** (2 windows; was 40 s, D-042).
- **Traffic means 50/30/30** requests/s (was 10/6/6).
- **Sizes:** surge ×5 traffic and **no latency effect** (was ×3 and ×1.5 latency); drop ×0.1
  (was ×0.2); bad deploy ×4 latency (unchanged). Each type now moves exactly one metric.
- **Detector:** AR(1) (`p` 1, `d` 0, `q` 0), `minTrainingSize` 12, `maxTrainingSize` 360,
  **`confidencePercentage` 99.95** (was 99.9), `enableStl` false.
- **Rests for D-060** (per service and type, the same on every service): `BAD_DEPLOY` 390 s,
  `TRAFFIC_SURGE` 300 s, `UPSTREAM_DROP` 300 s → **59 incidents/h**, mix about 44/19/37%.
  The quiet period stays tied to `minTrainingSize` 12 (150 s, D-060).

Candidates (replica; 200 seeds × 2 h each; 20 s spikes, 50/30/30, ×5/×0.1/×4, AR(1)
12/360/99.9 unless stated; recall was 100% at the ~60/h rests in every row; "fresh start" is
false alarms per service in the first 5 minutes of a run; "quiet data" is noise per
service-hour with no incidents at all):

| Setup | Min rests (BD/SURGE/DROP) | Margin rests | /h at margin | Rests at ~60/h | Echoes /svc-h | Fresh start /svc | Quiet data /svc-h |
|---|---|---|---|---|---|---|---|
| confidence 99.5 | 180/180/180 | 240/240/240 | 83 | 540/240/240 | 0.155 | 1.09 | 3.40 |
| confidence 99.9 (the start) | 180/180/240 | 240/240/300 | 77 | 420/240/300 | 0.013 | 0.94 | 0.81 |
| **confidence 99.95** | 240/240/240 | 300/300/300 | **67** | **390/300/300** | **0.005** | **0.85** | **0.48** |
| confidence 99.97 | 240/240/300 | 300/300/420 | 61 | (58/h at 330/300/420) | 0.014 | 0.75 | 0.28 |
| confidence 99.99 | 240/300/300 | 300/420/420 | 58 | — | 0.001 | 0.60 | 0.11 |
| 30 s spikes | 240/240/240 | 300/300/300 | 65 | 330/300/300 | 1.49 | 1.01 | — |
| means 25/15/15 | 240/240/240 | 300/300/300 | 67 | 390/300/300 | 0.021 | 0.77 | 0.94 |
| means 100/60/60 | 180/180/180 | 240/240/240 | 83 | 540/240/240 | 0.006 | 1.05 | 0.79 |
| sizes ×3/×0.2/×3 | 180/240/240 | 240/300/300 | 75 | 390/300/300 | 0.013 | 0.89 | — |
| sizes ×8/×0.05/×6 | 180/180/240 | 240/240/300 | 77 | 420/240/300 | 0.015 | 0.98 | — |
| `maxTrainingSize` 180 / 720 | 180/180/240 | 240/240/300 | 77 | 420/240/300 | 0.014 / 0.013 | 0.94 | — |
| `minTrainingSize` 6 (quiet 80 s) | 180/180/240 | 240/240/300 | 77 | 420/240/300 | 0.006 | 0.68 | 0.81 |
| `minTrainingSize` 6, 99.95 | 240/240/240 | 300/300/300 | 69 | 390/300/300 | 0.001 | 0.50 | 0.48 |
| `minTrainingSize` 24 | 180/180/240 | 240/240/300 | 78 | 420/240/300 | 0.28 | 0.59* | — |
| AR(2) | 180/180/240 | 240/240/300 | 77 | 420/240/300 | 0.000 | 2.77 | 0.85 |
| refit every 5 rows | 180/180/240 | 240/240/300 | 77 | 420/240/300 | 0.008 | 1.30 | 0.84 |

\* not comparable: the later warm-up moves the first incidents' echoes past the 5 minutes.
Noise outside echoes was 0.000 per service-hour in every demo run: frequent incidents keep
the bands wide.

**Why.**
- **The band comes from the spike windows in the model's history**, not from the data's
  noise. Too few spike windows and the forecast after a spike is still pulled toward it (an
  echo); too many and the band outgrows the next spike (a miss). Both limits scale with the
  spike itself, so spike sizes and `maxTrainingSize` change almost nothing (table), and the
  rests are what sets recall and frequency.
- **20 s, not 10 or 30 s.** Detection is in the first window of every spike (100% of
  detections here). Each extra window adds a spike→spike pair to the AR(1) fit, which pulls
  the forecast after the spike toward the spike: 30 s spikes have ~100× the echoes of 20 s.
  A 10 s spike has no echoes but is flagged only after it has ended (detection lands ~15 s
  after the start), so 20 s is the shortest spike that is still on when it is flagged.
- **Raise the bad-deploy rest, not the traffic rests, to get down to 60/h.** A bad deploy
  can't echo (latency below the forecast is never flagged), while rarer traffic incidents
  mean narrower traffic bands and more echoes. Balancing the mix to 50/25/25 instead
  (300/300/450 at 99.95) gave 13× the echoes (0.066 per service-hour). The weights still decide
  whenever two types are allowed at once; at these rests the rests set the mix.
- **99.95 over 99.9:** it still qualifies with slack (67/h at margin against the 60/h target)
  and has fewer false alarms of every kind (echoes 0.005 vs 0.013, fresh start 0.85 vs 0.94,
  quiet-data noise 0.48 vs 0.81). The replica under-predicts post-incident false alarms
  (D-031: Confluent's spread recovers faster after a jump), so live echoes are likely higher
  than offline and live recall at least as good; a stricter band pays off live. 99.97 and 99.99
  have no slack left (61 and 58/h at margin).
- **Means 50/30/30:** calmer data (100/60/60) shortens the rests but raises fresh-start false
  alarms; rougher data (25/15/15) does the opposite and needs longer rests. 50/30/30 keeps
  visible noise (web-gateway's per-second traffic 50 ± 7) so the band can't collapse.
- **`minTrainingSize` stays 12.** At 6, the first-incident echoes halve only if the
  simulator's quiet period shrinks to 80 s, and the very first output window then flags noise
  in 12% of service starts (offline, at 99.9), the failure D-029 saw live at 6. With our 150 s quiet
  period, 6 gives 1.18 fresh-start false alarms per service against 0.84.

**Validation of the choice** (400 seeds × 3 h, fresh seeds): 59.0 incidents/h, **0 misses in
70,795** (31,200 bad deploys, 13,200 surges, 26,395 drops), all flagged in window 1, echoes
0.003 per service-hour, no other noise, 0.85 fresh-start false alarms per service.
**Margin:** the minimum rests are 240/240/240 (2 missed drops in 10,800); one grid step below
(180/180/180) recall falls to 91.8% / 88.7% / 58.7%. The chosen rests sit one step above the
minimum for the traffic types and 150 s above it for bad deploys.
**Generator check:** windows from `opsgen.Simulation` at 50/30/30 match the harness's (means
within 0.1%, spreads within 3%; `research/t_gen_vs_harness.out`).

**Fresh-start echoes (found here; accepted).** The first surge and the first drop on each
service echo almost every time: the model has seen a spike→spike pair but no spike→normal pair
yet, so its AR slope is near 1 and the forecast for the window after the spike stays at the
spike's level (`TRAFFIC_LOW` after a surge, `TRAFFIC_HIGH` after a drop). That is about 2.5
false alarms per `ops-sim` start, all in its first 5 minutes; `evaluate` counts them as
fresh-start noise, outside the false-positive rate. Nothing the replica varies removes them
except 10 s spikes; stricter confidence and rougher data reduce them. The spec's steady-state
"echoes near zero" holds (0.003 per service-hour).

**Competition sanity check** (our data and rests, our 150 s quiet period, different detectors;
200 seeds × 2 h):

| Detector | Recall per type | Echoes /svc-h | Fresh start /svc | Quiet data /svc-h |
|---|---|---|---|---|
| ours: AR(1) 12/360/99.95 | 100 / 100 / 100% | 0.004 | 0.84 | 0.47 |
| confidence 99 | 100% | 1.58 | 1.17 | 6.47 |
| confidence 99.5 | 100% | 0.40 | 1.13 | 3.34 |
| confidence 99.9 (D-029) | 100% | 0.014 | 0.94 | 0.85 |
| confidence 99.99 | 100 / 100 / 99.94% | 0.000 | 0.61 | 0.13 |
| Confluent's defaults as AR(1) (min 128, max 512, 99, refit 5) | 82 / 82 / 82% | 0.68 | — | 6.11 |
| `minTrainingSize` 6 | 100% | 0.004 | 1.18 | 0.47 |
| `maxTrainingSize` 60 | 100% | 0.31 | 0.84 | 0.91 |
| AR(2) / AR(3) | 100% | 0.000 | 2.61 / 2.83 | 0.48 / 0.50 |

Settings score visibly differently: false alarms span ×400, Confluent's default warm-up
(128 windows, 21 minutes) misses every incident in it, and higher AR orders are noisy at a
fresh start. Recall alone separates little, because the spikes are big: if the competition
should also rank on recall, smaller spikes are the knob (×3/×0.2/×3 cost only one more grid
step of surge rest). Confluent's real default is auto-ARIMA, which the replica can't model
(D-029: it chases level changes, so more echoes).

**Live shortlist (issue 08).**
1. The choice: AR(1), 12/360, **99.95**.
2. **99.99**, otherwise the same: the fewest false alarms offline (fresh start 0.61, quiet
   data 0.13), with 5 missed drops in 8,793 at the chosen rests. It shows how much recall
   margin the live model really has.
3. **ARMA(1,1)** (`p` 1, `d` 0, `q` 1) at 99.95: the replica can't model `q`. The MA term
   reacts to a spike's first residual, which might cancel the first-incident echo, the main
   false alarm left. Untested live (D-029 skipped it for cost). Never `p` = `d` = `q` = 0: it
   stalls live (D-029).
Fallback: 99.9 (D-029, live-proven; 77/h at margin, rests 420/240/300 for 60/h). Not
shortlisted: `d` 1 (follows level changes, D-029), STL (the data has no seasonality),
`minTrainingSize` 6 and AR(2) (above).
**What it changes in earlier decisions.**
- D-029: `confidencePercentage` 99.9 → 99.95; the rest of the config is unchanged.
- D-031: the traffic means are 50/30/30; `sweep.py`'s current profile and detector follow.
- D-042: the fixed duration is 20 s (2 windows). Spacing and cooldown stay until D-060.
- D-058: the spike sizes above; a surge no longer touches latency.
**Impact.**
- `opsgen/services.py` (means), `opsgen/engine.py` (`SURGE_LAMBDA_MULT` 5,
  `DROP_LAMBDA_MULT` 0.1, `SURGE_LATENCY_MULT` removed, `Config.duration` 20).
- `sql/2.3_anomaly_detection.sql`, `sql/2.3_anomaly_status.sql`,
  `sql/2.4_service_health.sql`: `confidencePercentage` 99.95. Running statements must be
  re-created to pick it up.
- `scripts/tuning/`: the replica's default confidence, `calibrate.py`'s default, `sweep.py`'s
  `CURRENT` and rate profiles.
- Tests: the detector config, the incident duration, the CLI defaults, the surge's
  untouched latency, the sweep's traffic level.
- Until D-060 lands, the old single-slot schedule (spacing 240–360 s, cooldown 420 s) runs
  with 20 s incidents; the rests above take effect with D-060.
- Evidence: `scripts/tuning/research/tune.py`; its `t_*.out` outputs are in
  `.scratch/simplify-demo/research/`.

Amends D-029, D-031, D-042 and D-058.

**Amended by D-064.** Detection now lands ~10 s after the start, not ~15 s: a 10 s spike is
still flagged only as it ends, so 20 s stays the shortest spike that is on when flagged.

**Amended by D-065.** Spikes are no longer a fixed 20 s: an incident lasts until an agent
resolves it, or a 35 s cap (`Config.max_duration`) that ends mid-window on purpose. Offline,
35 s has no echoes, where 30 s and 40 s (both on a boundary) have 80× and 670× those of 20 s.
The rests stay 390/300/300 s, counted from the scheduled end; the rate is ~56 an hour.

**Amended by D-068.** Surges are retired, and with them the ×5 surge size and the 300 s surge
rest. The rests are 390 s for bad deploys and 300 s for drops, on payments alone: about 19
incidents an hour, every one caught offline.

### D-060 · DECISION · Per-service schedules: overlap, per-type rests, first three one of each type
**What.** `ops-sim` had one global incident slot: one incident at a time, the next one
240–360 s after the last ended, and a 420 s cooldown per service. About 10 incidents an
hour, and the first surge could take up to an hour to appear. Its timings were CLI flags.
**Options.** (a) Keep the single slot with a shorter spacing: the slot caps the rate, and
the cooldown blocks the same services over and over; (b) one schedule per service, with
rests per service and type.
**Choice.** (b), decided with the user in the simplify-demo grilling session
(`.scratch/simplify-demo/spec.md`, issue 06):
- **One schedule per service.** Incidents on different services may overlap; a service has
  at most one at a time.
- **Gap and rests.** A service's next incident starts at the next 10-second boundary once
  **20 s** have passed since its last incident ended and at least one of its types is out of
  its **rest**. Rests are per service and type, measured from the end of that type's last
  incident on that service, the same on every service (D-059): `BAD_DEPLOY` **390 s**,
  `TRAFFIC_SURGE` **300 s**, `UPSTREAM_DROP` **300 s**. At a boundary, every service that can
  start one does.
- **First three one of each type.** Until all three types have happened, only types not
  seen yet are picked (order random). After that the type is drawn by `INCIDENT_WEIGHTS`
  (50/25/25) among the types allowed now, then a random service allowed for it.
- **Quiet period tied to the warm-up.** No incident before
  `(minTrainingSize + 1) × WINDOW_SECONDS + WINDOW_SECONDS` after start (the detector scores
  nothing for `minTrainingSize + 1` windows, plus one window of margin). That floor is 140 s
  with lab 2.3's `minTrainingSize` 12; the quiet period is **150 s**, as decided in the
  session, one more window of margin. A test reads `minTrainingSize` from
  `sql/2.3_anomaly_status.sql` and fails if the quiet period drops below the floor.
- **Spikes** are 20 s (D-059), start and end on window boundaries; a bad deploy deploys on
  its first tick and rolls back at its end (D-042), unchanged.
- **Timing lives in `Config` only.** `--quiet-period`, `--spacing-min`, `--spacing-max`,
  `--duration` and `--cooldown` are removed; `--seed`, `--no-incidents`, `--simulate`,
  `--dry-run` (and `--creds`) stay.
**Why.** Each service has its own detector model (`PARTITION BY service_name`, D-009), so
incidents on other services change nothing for it (`research/cross_service.py`); overlap
costs no accuracy. What limits the rate is same-service, same-metric repeats: the model
trains on its spike windows, and too many of them on one metric widen the band past the next
spike. Per-type rests control exactly that, and D-059 tuned them to about 60 incidents an
hour with every type caught. The first-three rule shows every incident type within the
first minute of a run, where it used to take up to an hour for a surge. Tying the quiet
period to the warm-up means every incident lands in windows the detector scores.
**Measured** (`Engine` alone, seeded): **60 incidents in the first hour for each of 500
seeds**, **58.5 an hour at steady state** (hours 2–3 of 200 three-hour runs), mix
44/19/37% (bad deploy, surge, drop), the same as the issue-05 harness
(`scripts/tuning/research/tune.py`'s `schedule`, D-059's 59/h). The harness loops over the
free services in random order and draws
a type for each; the engine draws a type, then a service. The two give the same rate, mix and
per-service rates, and with the harness's 140 s quiet period the engine reproduces a
type-first copy of it incident for incident (300 seeds × 3 h). The harness's quiet period
was 140 s; at 150 s the numbers above are unchanged, so D-059's results carry over.
**Impact.**
- `opsgen/engine.py`: `RESTS`; `Config` loses `spacing_min`, `spacing_max` and `cooldown`,
  gains `gap` (20) and `rests`, and `quiet_period` is 150 (was 180). `Engine.active` is a dict
  by service; `effect_for` reads the service's own incident; `next_incident_at` and
  `_uniform` are gone; `last_type_end` (by service and type) and `seen` are new; `_eligible`
  excludes a service mid-incident and checks the gap and the type's rest; `_choose_incident`
  applies the first-three rule and is called until no service can start one. All
  scheduling randomness is still on the one scheduler rng, so `--seed` reproduces the
  schedule, but schedules differ from earlier runs.
- `opsgen/cli.py`: no timing flags. `opsgen/driver.py`: the `--simulate` banner prints
  `quiet`, `duration`, `gap` and the rests (or "no incidents").
- Ground truth and sinks are unchanged: records are per incident, and nothing assumed one
  open incident. `evaluate` and the wall already work per service.
- On a restart, incidents in flight lose their end record, now up to one per service.
  Accepted (spec): the wall keeps them open for 11 minutes; `evaluate` skips them.
- Tests (`opsgen/tests/`): overlap across services; at most one incident per service; ≥ 20 s
  between incidents on a service; no same-type repeat within its rest; the first three one
  of each type; starts on window boundaries; the warm-up floor; about 60 an hour; the chooser
  (rests, gap, weights, first three); the banner; `ops-sim --help` has no timing flags.

Amends D-042.

**Amended by D-065.** Incidents last up to 35 s (an agent's correct answer ends one early)
and so end mid-window. The gap and the rests count from each incident's scheduled end
(start + 35 s), not its actual end, so the schedule doesn't depend on what the agents do and
still follows `--seed`. About 56 incidents an hour; a service's shortest gap between
incidents is 25 s (T+35 to the boundary at T+60). The banner prints `max` for `duration`.

**Amended by D-067.** The shared scheduler serves `checkout` (bad deploys and surges) and
`payments` (bad deploys and drops) only: about 37 incidents an hour, 19 per service as
before. web-gateway has its own deploy clock with its own RNG (`seed + 2`): a deploy every 60–90 s,
bad with probability ½, outside the quiet period, the gap, the rests and the "one of each"
rule.

**Amended by D-068.** The shared scheduler serves payments alone, with two types, so the first
two incidents are one of each. About 19 incidents an hour (18.7 over 3-hour runs offline,
19.0 at steady state). Every seeded schedule shifts, because the scheduler draws differently.

### D-061 · DECISION · The wall charts raw `service_metrics` latency and traffic
**What.** The wall drew each metric as a lane: the injected incidents up, the detections
down. A viewer saw *that* an anomaly happened, never the data that made it one. The rail's
Rate was the newest `service_health` window's `traffic_count / 10`, and Errors had no source
since D-058 dropped the error columns.
**Options.** What to chart: (a) the `service_health` windows (the detector's 10-s input,
with its band and forecast), which need the attendee's labs and change with their detector
settings; (b) the raw `service_metrics` records, one point per second. The y scale:
(i) linear from 0, as issue 07 was written; (ii) logarithmic.
**Choice.** (b) with (ii). The scale was the user's call when reviewing the mockup
(`.scratch/mockups/wall-charts.html`, which keeps a Linear / Log toggle for comparison;
`.scratch/simplify-demo/issues/07-wall-charts.md`).
- **Consumer.** `service_metrics` is a fifth topic, read from 660 s back (the 10-minute axis
  plus the state's 60 s margin) with the existing seek by timestamp. `start_threads`
  attaches it with the others, so "Refresh data" (D-053) re-attaches it.
- **State.** `apply_metric` keeps each service's samples (`event_time`, `traffic_count`,
  `latency_ms`, `error_count`) in `event_time` order: a late one goes in its place, the same
  second twice keeps the newer. `trim()` drops them with the rest.
- **Trimming.** `OpsWallState.trim()` existed but nothing called it, so the state only grew,
  and an incident whose end record never came (a simulator restart, D-060) stayed on the
  wall for as long as it ran: a pending bar across the whole lane. The `Feed` now runs one
  more thread next to the consumers that calls `trim(time.time())` every 10 s; it stops and
  restarts with them ("Refresh data", D-053). The state keeps 11 minutes (the axis plus
  60 s) whatever the length of the workshop, and such an incident leaves the wall after
  11 minutes, as D-060 assumed.
- **Snapshot.** The `metrics` per service: the samples with `event_time` on the axis
  and not after `now`, as `{t, traffic, latency, errors}`, with `t` axis-relative and latency
  rounded to 0.1 ms. A sample stamped in the second still running (tick + 999 ms, D-058)
  waits for the next snapshot.
- **Rail.** Rate is the mean `traffic_count` of the samples of the last 10 s (one sample is
  one second, so requests per second); Errors is their `error_count` over their
  `traffic_count`, in %. No sample in the last 10 s → "—" for both; no requests → "—" for
  Errors. `HealthRow` loses `traffic_count`.
- **Page.** Above each Latency and Traffic lane, a 56 px hand-drawn SVG chart on the lane's
  `X()` axis: one point per sample, a plain line, no smoothing, broken over a gap of more
  than 1.5 s instead of bridging it. The y scale is log, from a round number just below the
  smallest visible value above 0 to one just above the largest (multiples of a fifth of the
  power of ten), at least ×10 apart; a second with 0 requests sits on the bottom edge. A band
  above the plot names the range (`28–280 rps · log`), so the label never covers data. A
  thin purple tick marks each injected incident's start, only on its metric's chart
  (`INCIDENT_METRIC`). No band, no forecast. Hover snaps a crosshair to the nearest second;
  the tooltip gives the value, how long ago, and the incident the second falls in. The
  hover is kept across the 4 Hz rebuilds of the DOM. The line is a new neutral token,
  `--metric` `#7F8CA8`: OKLab ΔE 15.5 from `--truth` (`#A3AEC6` was 11.1, under the 15
  floor). The legend gains "Value per second" and "Incident starts"; the subtitle and the
  footer mention the raw lines. Only latency and traffic get charts.
**Why.** Raw records show before any lab is done and the same whatever the attendee's
detector settings, which matters once attendees tune their own detectors. The incidents are
ratios (surge ×5, drop ×0.1, bad deploy ×4); on a log scale a ratio has the same height
wherever the service's normal level sits, so a drop on a 30 rps service reads as clearly as
a surge on a 50 rps one, and Poisson noise shrinks to a thin band. The ×10 minimum keeps a
chart with no incident on it from blowing plain noise up. Rate and Errors read the stream
the charts draw: only `service_metrics` has `error_count` (D-058), and the figures now move
with the line next to them.
**Measured.** Offline: the real `Simulation` (seed 7) fed into `OpsWallState` with
Avro-shaped timestamps, served by the real app, rendered in headless Chrome. At every
incident marker the first sample after it is changed and the last before it is not;
medians in the 20 s before against during: surges ×5.27–5.30, drops ×0.06–0.13, bad
deploys ×3.92–4.14. The snapshot carries about 1,800 samples (~95 KB, four times a second,
local). Through Kafka and a running `ops-sim`: issue 08.
**Impact.** `scripts/opswall/consumer.py` (`METRICS_TOPIC`, `METRICS_BACKREAD_SECONDS`, five
topics), `scripts/opswall/feed.py` (the trim thread, `TRIM_INTERVAL_SECONDS`),
`scripts/opswall/state.py` (`MetricSample`, `apply_metric`, `RATE_WINDOW_SECONDS`,
`HEALTH_RETAIN_MARGIN` renamed `RETAIN_MARGIN_SECONDS`, the snapshot's `metrics`, Rate and
Errors), `scripts/opswall/app.py` (docstring), `static/opswall.js` (line chart, log scale,
hover, legend), `static/opswall.css` (`--metric`, the chart's styles, the metric gap; the
dimmed label of a quiet metric is gone, since its line always has data),
`static/index.html` (subtitle, footer). `platform-team/README.md`: the wall reads five
topics. Each service row grows from about 200 px to about 310 px. Tests:
`tests/test_opswall_state.py` (samples on the axis, oldest first, late and repeated ones;
a future sample waits; `trim()` drops old samples and an incident that never ended; Rate
and Errors over 10 s, through a
bad deploy and a drop, and empty without samples or requests; health rows alone give no
rate; `clear()` drops samples), `tests/test_opswall_ingest.py` (real `ops-sim` records
through the Avro pair reach the charts and the rail; the consumer tails `service_metrics`
from 660 s back; the Phase 4 health rows give no rate), `tests/test_opswall_feed.py` (the
feed trims on the wall clock until stopped, and again after a restart).

Amends D-053, D-054 and D-058.

**Amended by D-062.** The page no longer rebuilds its DOM on every snapshot: rows, bars and
charts are kept and updated in place, keyed (block bars by the snapshot's new `key`).

**Amended by D-066.** The line and its lane are one chart; the incidents are boxes behind the
line instead of onset ticks. The rail's Rate and Errors are gone, and with them `rateRps`,
`errorRatePct` and the per-sample `errors`.

**Amended by D-068.** checkout has no charts: its row shows its tickets and agent runs.
web-gateway's and payments' charts keep their behaviour inside the target design's rows.

### D-062 · FIX · The ops wall updates its DOM in place instead of rebuilding it
**What.** On every snapshot (4 Hz, `PUSH_INTERVAL_SEC`) the page emptied `#rows` and built
every row again with empty chart hosts, which a ResizeObserver drew after the next layout.
For that one layout every host was 0 px tall, the page about 800 px shorter, and the browser
clamped the scroll position to it: the wall couldn't be scrolled, it flickered and jumped
back to the top. The rebuild also threw away the bar holding the keyboard focus or under the
pointer four times a second, so tabbing through bars and their tooltips didn't work.
**Options.** (a) Keep the rebuild and give each host its height up front (fixes the scroll
only); (b) update the DOM in place, keyed; (c) move the page to React or Preact, whose keyed
reconciliation does (b), at the price of a build step or a vendored runtime (D-040: no CDN).
**Choice.** (b), with (a)'s heights kept for a row's first draw. React was weighed and
declined: the page is ~550 lines, and stable keys for the bars are needed either way.
- **Keyed update.** `sync()` reuses a node by key, creates one for a new key and removes one
  whose key is gone. Rows are keyed by service name, incident bars by `incidentId`, block
  bars by a new snapshot field `key`, `"<trigger>@<first window_end in ms>"`: every other
  block time is axis-relative and clamped, so the page couldn't tell a block apart from one
  snapshot to the next.
- **Charts.** Each chart's `<svg>` and its layers are made once. A redraw empties the layers
  that only show things (grid, line, labels, time-to-detect marks) and updates the bars and
  the line chart's hit area in place.
- **Rail and summary.** Made once; a write is skipped when the text is unchanged.
- **Tooltip.** It follows the bar node: each snapshot refreshes its text (an answer arrived)
  or hides it when the bar has left the axis.
**Measured.** Headless Chrome, a 1400×700 window, real `OpsWallState` snapshots at 4 Hz:
before, scrolling stopped at 250 px (the shrunken page's maximum); after, it stayed at 400 px.
A focused open block stays the same node and keeps the focus as it is answered; its tooltip
turns from "Waiting for the agent" to "Answered…"; it hides when the block is gone; a line
hover follows the data. The same snapshot renders pixel-identical to before.
**Impact.** `static/opswall.js` (`sync`, `setText`/`setClass`/`setHTML`, `chartSvg`,
`createRow`/`updateRow` replace `serviceRow`, one module-level ResizeObserver, `refreshTip`),
`scripts/opswall/state.py` (the block's `key`). Tests: `tests/test_opswall_state.py` (a block
keeps its key as the wall moves; two blocks never share one).

Amends D-054 and D-061.

### D-063 · FIX · The ops wall reads uncommitted records
**What.** Health rows and agent decisions showed up on the wall up to about a minute after
the Confluent Cloud UI showed them in the topic. The wall's consumers read
`read_committed`. Flink's sinks are transactional and commit "approximately every minute"
([delivery guarantees](https://docs.confluent.io/cloud/current/flink/concepts/delivery-guarantees.html)),
so a committed reader waits up to one commit interval for each statement's rows. The UI
shows uncommitted records. `remediation_decisions` also has two writers on its one
partition: a committed reader can't get past the first record of either agent's open
transaction, so one agent's committed decision can wait behind the other agent's
transaction too.
**Options.** (a) Keep `read_committed` and live with the lag; (b) `read_uncommitted` on the
wall's consumers.
**Choice.** (b). The cost is that the wall can read records from a transaction Flink later
aborts and replays. Every applier already keeps one record per natural key (a health row
per window, a decision per window and agent, a sample per second, an incident per id), and
keeps the first detection and first write time, so a replayed row counts once. A replayed
agent call may answer differently; the newer answer wins, as for a re-run INSERT.
`uv run evaluate` (`scripts/common/topic_reader.py`) stays `read_committed`: it scores
after the fact and its 100 s tail covers the lag (D-021).
**Impact.** `scripts/opswall/consumer.py` (`_build_consumer`). Tests:
`tests/test_opswall_ingest.py` (the consumer reads uncommitted records).

**Amended by D-076.** The wall keeps a decision per window and service, the key of
`remediation_decisions` now that it is an upsert table, no longer per window and agent. A
tombstone from `uv run reset` makes it forget that decision, so the replayed one is taken like
a first.

### D-064 · DECISION · Shorter source watermarks: a window closes on the tick at its end
**What.** Every incident was detected 15 s after it started. Incidents start on a window
boundary and are flagged in their first window (D-059), so 10 s of that is the window. The
other 5 s were the watermarks: both sources trailed `event_time` by 5 s, and the temporal
join's watermark is the lower of the two. `service_metrics` (stamped tick + 999 ms, every
second) reached the window's last millisecond on the tick at 14 s; `service_deployments`
(stamped on the tick, written only on the 5-s heartbeat) not until the heartbeat at 15 s.
**Options.** (a) Keep 5 s; (b) 5-s windows and a 1-s watermark; (c) shorter watermarks,
10-s windows kept.
**Choice.** (c): `service_metrics` trails by 1 s, `service_deployments` by 1 ms. Both reach
a window's last millisecond on the tick at its end, so the window closes then: ~10 s from
an incident's start to its detection, plus processing.
**Why.**
- **(b) was measured offline and set aside.** Its detection would land at 10 s, not 6 s: a
  1-s deployments watermark still misses the window's end at the heartbeat on it (T+4 at
  T+5) and waits for the next one. And the detector gets worse. `sweep.py`'s generator and
  AR(1) replica (`scripts/tuning/research/window_*.py`; 6 seeds x 3 h, 1,062 incidents)
  caught every incident in its first window at both sizes, but a 20 s spike becomes 4
  windows, the fitted AR(1) coefficient rises from
  ~0.47 to ~0.73, and the first normal window after every traffic spike is flagged the
  other way: 0 -> 7.9 false alarms per service-hour, all echoes. `maxTrainingSize` 720 left
  7.5; 10 s spikes left 2.2. 5-s windows would need D-059's tuning again.
- **1 s and 1 ms are safe here.** Each topic has one partition and one producer writing in
  `event_time` order, so no row arrives late. 1 ms, not 0: the heartbeat stamps every service
  with the same tick, and Flink's strictly ascending strategy (`AS event_time`) would make
  all but the first of them late. A deploy is always read before the samples it applies
  to: the join emits a sample only once the deployments watermark has passed it, which
  takes a later record on the same partition.
- **The detector is untouched.** A watermark changes when a window is scored, not what is
  in it, so D-059's results stand.
**Impact.** `sql/source_service_metrics.sql`, `sql/source_service_deployments.sql` and their
copies in `platform-team/modules/developer/statements.tf`. `service_incidents` keeps 5 s: no
statement windows or joins it. Tests: `tests/test_sql_pipeline.py`
(`test_a_window_closes_on_the_tick_at_its_end` works out the closing tick from the two DDLs
and ops-sim's stamps and heartbeat), `tests/test_opswall_ingest.py` (the synthetic detection
delay is 1 s, was 6 s). Rolling out: the tables are `CREATE TABLE IF NOT EXISTS`, so drop
`service_metrics` and `service_deployments` and apply again, then `uv run reset-health` and
run the 2.4 INSERT and the agents again. **Pending (live check):** the wall's time to detect
drops from 15 s to ~10 s.

Amends D-054 and D-059.

### D-065 · DECISION · Close the loop: a correct agent answer resolves its incident
**What.** The demo's story is: an incident starts, the pipeline detects it, an agent decides
what to do. The ops wall showed all three, but the agent's decision changed nothing: the
generator kept degrading the service until the incident's fixed 20 s (D-059) ran out,
whatever the agent said. A `ROLLBACK` that rolled nothing back, or a `SCALE_OUT` after which
the surge carried on, made the last step of the story fake.
**Options.**
- Whether a decision acts at all: (a) keep agent decisions display-only; (b) ops-sim reads
  `remediation_decisions` and a correct answer ends its incident early.
- The length of an incident nobody fixes: a cap of 20 s (today), 30 s, 35 s or 40 s.
- Where an early end leaves the schedule: gap and rests dated from (i) the actual end;
  (ii) the scheduled end (start + cap).
- When a fix takes effect: on the next tick, mid-window; or snapped to a window boundary.
- How ops-sim reads the decisions: `read_committed` or `read_uncommitted`.
**Choice.** (b), decided with the user in a grilling session on 2026-11-15/16
(`.scratch/close-the-loop/spec.md`). An incident an agent ends is **resolved**; one that
reaches the cap **expires**. ("Anomaly" stays what the detector flags; the generator ends
*incidents*.)
- **Which decision resolves which incident.** A decision resolves the active incident on its
  `service_name` when its `action` is the incident's `expected_action` (`ROLLBACK`,
  `SCALE_OUT` or `INVESTIGATE_UPSTREAM`), its `trigger` is the incident's
  `expected_trigger`, its `window_end` is after the incident's `started_at` (so a stale
  decision for an earlier incident can't end a new one), and the incident is still active
  when the decision is read. The first match resolves it; later decisions for the same
  incident, decisions arriving after it ended, and decisions matching no active incident are
  ignored. `OBSERVE`, `INVALID` and a wrong action resolve nothing: the incident runs on, and
  a correct answer for a later window of it can still resolve it.
- **What resolving does.** The rule lives in the engine, `Engine.resolve(decision, now)`,
  pure, no Kafka; `Simulation.tick(now, decisions=())` applies the decisions before ticking
  the engine. A decision read before the tick at `now` makes that tick's metrics sample
  normal, and the incident ends on that tick (`ended_at` = `now`), mid-window, not snapped to
  a boundary. The end is an expiry, only sooner: a bad deploy fires its `ROLLBACK`
  deployment record on that tick, and the end record goes to `service_incidents` with the
  real `ended_at`. `ROLLBACK` always restores `previous_version`; the decision's `target` is
  ignored (`evaluate` scores targets, D-045). `SCALE_OUT` only ends the surge:
  `ready_replicas` and `desired_replicas` stay as they are (no ceiling exists, D-043, and
  `SCALE` is reserved for a later project). The console line for an end says how it ended:
  `resolved by release_agent ROLLBACK after 17 s` or `expired after 35 s`.
- **The cap: 35 s** (`Config.max_duration`, was `Config.duration` 20 s). It ends mid-window
  on purpose; a test pins it to a value that is not a multiple of 10.
- **The schedule is dated from the scheduled end** (`Incident.scheduled_end`, start + 35 s):
  the gap and the per-type rests count from there, not from the actual end. The rests stay
  390/300/300 s (D-059). Incidents still start on a 10 s window boundary.
- **Reading the decisions.** Live mode only. A consumer thread in `opsgen/decisions.py`
  reads `remediation_decisions` with the card's Kafka key, Avro through Schema Registry (the
  registered schema, as the wall does), a fresh group per launch, no offset commits,
  `read_uncommitted`, from the topic's latest offset when it is assigned, so old decisions
  are never replayed. It decodes each record onto a queue; the driver drains the queue
  before every tick. If the topic is missing or can't be read, ops-sim warns once, keeps
  retrying in the background, and keeps producing; meanwhile every incident expires at
  35 s. `--dry-run` and `--simulate` never connect to Kafka, so every incident runs its 35 s.
  There is no flag to turn the loop off: before lab 4.3 runs, there are no decisions to read.
**Why.**
- **35 s, not 30 or 40.** An incident that ends on a window boundary goes from a fully
  spiked window to a fully normal one in one step, and that first normal window gets the
  opposite traffic flag (an echo: the forecast is still pulled toward the spike, D-059). At
  35 s the return to baseline splits over two windows, in two steps small enough to stay
  inside the band. Measured
  offline (table below): 35 s has no echoes, where 30 s and 40 s, which end on a boundary,
  have 80× and 670× today's. It also removes almost all of D-059's fresh-start echoes (0.06
  false alarms per service against 0.91). 40 s also starts to miss drops (57 in 122,000).
- **Scheduled end, not actual end.** The schedule (which service, which type, when) is then
  the same whatever the agents do, and the live schedule still follows `--seed`. Dated from
  start + 35 s, the rate falls from ~59 to **~56 incidents an hour**; the mix stays
  44/19/37%. `Engine` alone, seeded: 54 in the first hour for each of 20 seeds, 57 an hour
  at steady state.
- **Starts stay on a boundary** so the first window is all spike and detection stays in the
  first window (100% in every scenario below).
- **The fix lands on the next tick, mid-window.** Snapped to a boundary, every fix would
  end on one and lose the mid-window benefit (row H below: a fix exactly at T+20).
- **`read_uncommitted`** because Flink commits about once a minute (D-063): a committed
  reader would see every decision after its incident had already expired. Accepted cost: a
  decision from a transaction Flink later aborts can already have resolved an incident; its
  replay finds the incident ended and is ignored.
- **The loop never stops the generator.** A missing or unreadable topic only means
  incidents expire, as they did before.
**Evidence.** `scripts/tuning/research/close_loop.py`, output in
`.scratch/close-the-loop/research/close_loop.out`: the real generator through the AR(1)
replica at the labs' settings (12/360/99.95), scored with `evaluate`'s code, 2000 seeds × 3 h
per scenario, the same seeds everywhere. A fix is modelled by ending the incident at the fix
tick while the gap and rests are dated from start + cap.

| Scenario | Incidents/h | Recall | Echoes /svc-h | Fresh-start false alarms /svc | Agent calls /incident |
|---|---|---|---|---|---|
| 20 s (today) | 59.0 | 100 % | 0.003 | 0.91 | 1.02 |
| 30 s | 57.9 | 100 % | 0.239 | 1.00 | 1.02 |
| **35 s, no fix** | **55.9** | **100 %** | **0.000** | **0.06** | **1.02** |
| 40 s | 55.9 | 99.98 % | 1.997 | 0.99 | 1.02 |
| 35 s cap, fixed at T+15 | 56.0 | 100 % | 0.000 | 0.07 | 1.02 |
| 35 s cap, fixed at T+18 | 56.0 | 100 % | 0.000 | 0.11 | 1.02 |
| 35 s cap, 80 % fixed at T+18 | 56.0 | 100 % | 0.002 | 0.10 | 1.02 |
| H: 35 s cap, fixed at T+20 | 56.0 | 100 % | 0.006 | 0.94 | 1.02 |

The harness reproduces D-059 (20 s at 99.9: 0.012 vs 0.013 echoes; 30 s: 1.71 vs 1.49).
**Caveats:** after a big jump the replica's band is up to 1.5× wider than Confluent's, so
live echo suppression may be weaker; a fix exactly on a boundary loses the benefit (row H,
still no worse than today); fixes at T+21 to T+29 were not tested.
**What does not change.**
- No schema, DDL or Terraform change; no Flink statement changes. `service_incidents` gets
  no new column.
- The ops wall: the incident box already ends at `ended_at`, and the raw per-second chart
  (D-061) shows the spike ending right after the block closes. D-054's 30 s ownership and
  missed limits work unchanged with 35 s incidents.
- `uv run evaluate`: only the comment on `UNLOGGED_TAIL_SECONDS` changes; 35 s fits its
  100 s tail. No "resolved vs expired" count: without a column it could only be guessed
  from durations. **Accepted scoring gap:** in the part-spike last window of a traffic
  incident, an opposite flag counts as neither a false alarm nor a wrong direction
  (`Incident.at_end`), though it is still an agent call that
  `scripts/evaluation/decisions.py` attributes to the incident. Measured on 0.2–0.4% of
  incidents (the fixed scenarios above).
- A restart still drops the incidents in flight (D-060).
**Impact.**
- `opsgen/engine.py`: `Config.duration` (20) becomes `Config.max_duration` (35);
  `Incident.scheduled_end` (start + `max_duration`, whole seconds); `degradation_end` starts
  equal to it; `_end_incidents` dates `last_incident_end` and `last_type_end` from
  `scheduled_end`; the module docstring and the `RESTS` comment (about 56 an hour).
- `opsgen/driver.py`: the `--simulate` banner prints `max=35s` (was `duration=20s`).
- `scripts/evaluation/detection.py`: the `UNLOGGED_TAIL_SECONDS` comment.
- `scripts/tuning/research/close_loop.py` and `window_echoes.py` set `max_duration`;
  `close_loop.py`'s self-check compares the stock engine with scenario C (35 s, no fix),
  since the stock engine is no longer 20 s. Research scripts that run the stock `Config`
  (`sweep.py`, `window_compare.py`, `window_phi.py`) now run 35 s incidents, so their
  earlier outputs no longer reproduce exactly.
- Tests (`opsgen/tests/test_engine.py`): every incident starts on a boundary and lasts
  35 s; the cap is not a multiple of 10; about 56 an hour (54 in the first hour, 57 at
  steady state); the shortest gap between incidents on a service is 25 s (T+35 to the
  boundary at T+60); the gap and the rest count from `scheduled_end`.
  `opsgen/tests/test_output.py`: the banner. Test helpers that build an `Incident` pass
  `scheduled_end`.
- `opsgen/engine.py`: `Decision` (`service_name`, `window_end` in epoch seconds,
  `agent_name`, `trigger`, `action`; no Kafka types, no `target`); `Incident.resolved_by`
  (`"<agent_name> <action>"`); `Engine.resolve(decision, now) -> bool` sets
  `degradation_end` to `now`, so `_end_incidents` ends the incident (and rolls a bad deploy
  back) on that tick. `tick` is unchanged. The module docstring states the resolve rule.
- `opsgen/simulation.py`: `Simulation.tick(now, decisions=())` applies the decisions, in
  order, before the engine ticks.
- `opsgen/sinks.py`: `format_event`'s `INCIDENT END` line appends how it ended, after the
  rollback for a bad deploy: `rollback 4.2.2 -> 4.2.1, resolved by release_agent ROLLBACK
  after 17 s`, or `expired after 35 s`.
- `opsgen/groundtruth.py`: unchanged; `end_record` already writes `ended_at` from
  `degradation_end`, and a test pins it.
- Tests: `opsgen/tests/test_engine.py` (a correct decision ends each type on the tick that
  reads it, a bad deploy rolled back to its previous version; `OBSERVE`, `INVALID` and the
  wrong capacity action leave it running to 35 s; a correct answer after an `OBSERVE`
  still resolves; a wrong trigger, a `window_end` at or before the start, another service:
  ignored; only the first correct decision counts, and none after the incident expired; the
  schedule is identical whether every incident is resolved at T+15 or none is),
  `opsgen/tests/test_simulation.py` (the end record's `ended_at` and a bad deploy's
  `ROLLBACK` deployment record land on the resolving tick; that tick samples normal metrics
  and the one before is still degraded), `opsgen/tests/test_output.py` (the resolved line;
  without decisions, every `--simulate` incident expires after 35 s).
- `opsgen/decisions.py` (new): `DecisionFeed(card)` tails `remediation_decisions` on one
  daemon thread. Its consumer (`_build_consumer`) uses the card's Kafka key over SASL_SSL, a
  fresh `ops-sim-decisions-<hex>` group per launch, `enable.auto.commit` off and
  `read_uncommitted`; once the topic is found, every partition is assigned at `OFFSET_END`.
  Values are decoded against the registered schema (`make_deserializer`, as the wall does)
  by `decode_decision`, with `window_end` through `epoch_seconds` (a naive datetime is UTC,
  D-048). `drain()` returns what was queued since the last call, in order, without
  blocking. A missing topic, a failed lookup, assign or poll, a broker error on a message,
  a Schema Registry failure and a record that doesn't decode (or lacks a field) are each
  warned once on stderr; the feed retries every 3 s and skips bad records. `stop()` waits
  about one poll (1.5 s) and no longer: a thread stuck in a metadata lookup to an
  unreachable broker is a daemon and ends with the process, so Ctrl-C stays quick.
- `opsgen/driver.py`: `tick_once(sim, sink, now, decisions, st_path)` is one second of live
  output (drain the feed, tick, emit records, events and ground truth, save the state);
  `run_realtime(..., decisions=None)` calls it every second and stops the feed on the way
  out.
- `opsgen/cli.py`: live mode builds `DecisionFeed(card)` after the `KafkaSink`, prints
  "Reading remediation_decisions: a correct agent answer resolves its incident.", and
  passes the feed to `run_realtime`. `--dry-run` and `--simulate` build none; no flag.
  Module docstring updated.
- Tests: `opsgen/tests/test_decisions.py` (a real Phase 4 decision round-trips through the
  Avro pair against the table's registered schema shape, whose columns are checked against
  `sql/sink_remediation_decisions.sql`; with a fake consumer, the feed queues every decision
  and `drain` hands them over once, in order; a missing topic and an unreachable broker are
  each warned once and retried; a record that doesn't decode is skipped with one warning; a
  poll error is warned once per kind, and the end of a partition is no error; the consumer
  built from the card reads uncommitted, never commits, gets a fresh group and is assigned
  at `OFFSET_END`; the driver's tick step hands the drained decisions to `sim.tick`, so a
  resolving tick emits the normal sample, the `ROLLBACK` deployment record and the end
  record; `--dry-run` and `--simulate` build no feed, and live mode builds one and says so).
  `opsgen/tests/test_incident_records.py`: its `sim.tick` wrapper passes the decisions on.
**Pending (live check).**
- The real time from an incident's start to its resolution. Detection lands when the first
  window closes (~T+10, D-064); the answer time was estimated at ~8 s and never measured.
- The live echo rate and fresh-start false alarms with 35 s incidents.

Amends D-059 and D-060.

**Amended by D-068.** A ticket decision (`ticket_id` set) resolves nothing: it is about
checkout, which never has an incident. There are no surges, so no `SCALE_OUT` ends one.

**Amended by D-073.** ops-sim never sees a ticket decision: the responder writes
`ticket_decisions`, which ops-sim doesn't read.

### D-066 · DECISION · The ops wall redesign: one chart per metric, floating cards, Confluent dark
**What.** The user asked for a calmer wall that says what to expect: the summary sentence
changed shape with the numbers, the legend was a run of inline items, and each service row
carried text nobody read (subtitle, footer, the tier pill, Rate, Errors, the "Detected 10s
after onset" note). Each metric had a line chart above a separate lane of bars. Agreed in a
grilling round (Q1–Q25); the spec is `.scratch/opswall-redesign/spec.md`. Design source: the
dark stage of `dimi-vo/demo-confluent-intelligence-f1/docs/site/pre-provisioned.html`.
**Options.** For the chart: (a) keep the line above the lane; (b) merge them: the incident
as a box behind the line, the detection and the answer as marks under the plot. For the
answer marker: (a) one shape for every action, the action in the tooltip; (b) a hollow shape
for observe / invalid. For Refresh: (a) hide the button only; (b) remove it end to end.
**Choice.** Chart (b), marker (a), Refresh (b).
- **Page.** Dark only (D-035), midnight `#040531` with a 20-px dot grid, text `#E8EEF5` and
  its mixes into midnight, Confluent cyan `#38CCED` for detection, purple `#B69CFF` for
  incidents, amber `#F2B33D` for answers, red for anomalies, green only for status and the
  LIVE lamp. IBM Plex Sans stays (D-040; Plex is IBM's face, and the logo reads "an IBM
  Company"). The header has the Confluent lockup (`static/confluent-logo.svg`) and "Ops
  wall"; the favicon is the mark (`static/confluent-mark.svg`), both vendored from the
  design source. The LIVE pill has a real lamp: green with a steady glow, red while
  reconnecting, grey before the first connection.
- **Tables.** A summary table, one row per field, Metric | Value (Injected · Answered ·
  Open · Missed · False alarms · median time to detect and to answer in seconds; whole
  numbers; an empty field reads 0; caption "Last 10 minutes"), beside a seven-row legend
  table, each symbol drawn like its mark.
- **Layout.** Inside side margins of 8% of the window (20–160 px), three columns: the
  summary (25%), the cards (50%) and the legend (25%), the cards starting right under the
  header and the two side panels staying in view while the cards scroll. The content is
  capped at 1680 px so an ultra-wide screen doesn't stretch it. Below 1200 px the two
  tables sit side by side above the cards; below 760 px everything stacks.
- **Cards.** One floating card per service: name and status in its header; the
  Latency and Traffic charts at full width; one time axis per card instead of the page's
  sticky axis. An open anomaly gives the card a red glow.
- **Chart.** Back to front: a purple box per incident on that metric at 30% opacity, the
  full plot height (dashed when missed); the raw line, unchanged (D-061); under the plot, per
  detection block (D-054), a cyan dot at detection (hollow for a false alarm), a cyan line to
  the agent's first decision (to now while it waits) and an amber diamond there. The diamond
  sits one row below the dot: an answer lands about a second after detection, 2 px away,
  and on one row the diamond hid the dot. No grid lines, "now" line, onset tick or
  time-to-detect bracket. Hovering the plot inside a box adds the incident to the value's
  tooltip; a box and a mark group (dot, line, diamond) are each a tab stop with their own.
- **Refresh removed.** The button and its JS, `POST /refresh`, `Feed.restart()`,
  `OpsWallState.clear()` and `generation`. `Feed` keeps starting the consumers and the
  trimmer. `uv run reset-health` now says to restart the wall for a clean view. The user
  will design a new way later.
- **Snapshot pruned.** `rateRps`, `errorRatePct` (`_rate_and_errors`,
  `RATE_WINDOW_SECONDS`), the per-sample `errors` (`MetricSample.error_count`), `tier`,
  `replicas` and `version` (also off `ServiceState`) had no reader left. The pipeline's
  columns stay. `previousVersion`, `lastChange` and `secondsSinceDeploy` were unread before
  this change and stay; they are now all the wall takes from `service_deployments`. The
  user keeps that consumer for now; whether the wall shows deployments again or stops
  reading the topic is to be reviewed by 2026-11-23, ahead of the 2026-12-08 hackathon
  (`.scratch/opswall-redesign/issues/01-review-service-deployments-feed.md`).
**Why.** One chart per metric puts the injected incident, the detection and the answer on
the same time line as the raw value, which is the question the wall exists to answer
(D-036). Tables with fixed columns show what the wall can say before it has said it.
**Measured.** `uv run ops-wall` against the live cluster, headless Chrome at 1440 and 820 px
wide: the cards, the tables and the stacked narrow layout render; a box hover, a mark hover
(action, target, reason) and a keyboard-focused box each show their tooltip.
**Impact.** `scripts/opswall/static/{index.html,opswall.css,opswall.js,confluent-logo.svg,
confluent-mark.svg}`, `scripts/opswall/{state,server,feed,app,consumer}.py`,
`scripts/reset_health.py`. Tests: `tests/test_opswall_{state,server,feed,ingest}.py` (the
refresh, clear, rate, errors and tier tests removed; the feed's start and stop and a
failed start tested on their own), `tests/test_reset_health.py`. No JS test setup exists;
the page is a manual check.

Supersedes D-053. Amends D-036, D-054 and D-061.

**Amended by D-067.** web-gateway's card shows one chart, errors per second in % (linear,
0–100 %, a line at 25 %), with a mark at every deploy and rollback; checkout and payments
keep latency and traffic. The per-sample `errors` comes back for that chart, and the wall
reads `service_error_rate`. The deploy marks settle part of the `service_deployments`
review: the consumer stays.

**Amended by D-068.** The wall takes the frame of `inspiration/Ops wall redesign.html`: one
full-width row per service with an Issues panel, the dotted background, Geist and the
design's palette. The summary table, the legend and the Confluent logo go. checkout's row
shows its ticket sources, its ticket list and the two agents' lanes. The charts keep their
token names on the nearest new colours: detection is blue `#8FB8FF`, answers amber
`#F5B544`, and the incident boxes take the red `--crit`, since purple's nearest is that blue.

### D-067 · DECISION · web-gateway is detected by an error-rate threshold
**What.** Every service was detected the same way: `ML_DETECT_ANOMALIES` (ARIMA) on
10-second windows of latency and traffic. That is the hardest detector in the workshop, and
it is the first one attendees meet. The labs should build up: begin with something simpler
of the same shape (the simulator produces metrics, a Flink statement inspects them and flags
the agent, the agent's answer closes the loop, D-065), then move to ARIMA.
**Options.**
- The signal: (a) `error_count`, display only until now (D-058); (b) latency or traffic
  against a fixed bound.
- The window: (a) 10 s tumbling; (b) 10 s sliding, moving 1 s at a time.
- Where the flag goes: (a) its own narrow table; (b) error columns on `service_health`,
  written by a second INSERT.
- web-gateway's bad deploy: (a) a new incident type; (b) `BAD_DEPLOY` with a per-service
  effect and trigger.
- web-gateway's schedule: (a) its own deploy clock; (b) the shared scheduler with a shorter
  rest.
- Surges, whose only candidate was web-gateway: (a) surges on checkout, drops on payments;
  (b) both on both services, the first proposal; (c) drop them.
**Choice.** (a) each time, decided with the user in a grilling session on 2026-11-16
(`.scratch/web-gateway-threshold/spec.md`). The story for web-gateway: a deploy happens, a
lot of requests start failing, so it must have been a bad deploy; the release agent answers
ROLLBACK and the errors stop.
- **web-gateway** leaves the shared scheduler and gets its own deploy clock, with its own
  RNG (`Random(seed + 2)`). The first deploy is on the first window boundary at or after
  start + 60 s and is good; the second is bad. After that, each deploy is on a boundary 60,
  70, 80 or 90 s (uniform) after the previous one started, bad with probability ½, never
  three good in a row (so 4/7 of the deploys are bad in the long run). The clock is dated from the starts, so it is the same however
  incidents end. The quiet period doesn't apply. A good deploy is a deployment record
  (`last_change = DEPLOY`) and nothing else. A bad deploy is the same record plus a
  `BAD_DEPLOY_ERRORS` incident: 40 % of requests fail, traffic and latency stay normal,
  expected trigger `ERROR_RATE_HIGH`, expected action `ROLLBACK`, capped at 35 s and
  resolved like any incident (D-065). `--no-incidents`: web-gateway doesn't deploy.
- **checkout and payments** keep the shared scheduler and its three types: bad deploys on
  both, surges on checkout, drops on payments (`BAD_DEPLOY` loses web-gateway,
  `TRAFFIC_SURGE` moves from web-gateway to checkout). Their bad deploys keep latency ×4 and
  12 % errors. The quiet period, the "first three are one of each" rule, the gap and the
  rests stay. Each service still gets about 19 incidents an hour, 37 in all (was 56 on three).
  The grilling first agreed on all three types on both services; the offline re-check below
  found it lost the drops, and the user chose the split on 2026-11-17.
- **Versions never repeat.** A deploy bumps the patch past the highest version the service
  has run, on every service. Before, it bumped the current version, so the first deploy
  after a rollback reused the bad version's number. The generator state file (D-046) keeps
  the highest version; a file without it uses the higher of the saved `version` and
  `previous_version`.
- **Lab 2.2** (new): the 2.1 temporal join plus `error_count`, web-gateway only, a 10 s
  `TUMBLE`, `error_rate = SUM(error_count) / SUM(traffic_count)`, and `error_status` `HIGH`
  when `SUM(error_count) >= 0.25 * SUM(traffic_count)` (never with no requests), else
  `NORMAL`. Every window goes to a new table, `service_error_rate` (12 columns: service,
  window, `traffic_count`, `error_count`, `error_rate`, `error_status`, the deployment
  context, `detected_at`), created by the platform team's Terraform like the others (D-050).
- **ARIMA** moves to labs 2.3–2.5 (the files are renamed) and reads
  `WHERE m.service_name IN ('checkout', 'payments')`.
- **The agent.** The release agent takes `ERROR_RATE_HIGH` too: a second INSERT,
  `4.3_insert_release_agent_errors.sql`, reads `service_error_rate` where
  `error_status = 'HIGH'` and runs before the latency INSERT. The prompt names both
  triggers; its decision rules don't change. The capacity agent's `SCALE_OUT` example moves
  off web-gateway.
- **The wall.** web-gateway's card shows one chart, errors per second in % (linear, 0–100 %,
  a line at 25 %), with a mark at every deploy and rollback. The wall reads
  `service_error_rate`.
- `uv run evaluate` scores `ERROR_RATE_HIGH`; `uv run reset-health` covers
  `service_error_rate`.
**Why.**
- A fixed threshold on one metric is the simplest detector with ARIMA's shape, and errors
  are what a bad deploy is known by.
- Tumbling: incidents start on a window boundary, so the first window after a bad deploy is
  bad for all 10 s: one detection, one answer. A sliding window fires about 5 s sooner, but
  then every second until the rollback and for a few seconds after it, calling the agent
  each time; and it would be a new kind of window in the simplest lab.
- A narrow table keeps the first INSERT small. On `service_health` it would fill most of 22
  columns with typed NULLs.
- The engine and the wall key everything by incident type (candidates, effect, trigger,
  action, rest, `INCIDENT_METRIC`). A new type fits that; one `BAD_DEPLOY` with per-service
  effects would add per-service exceptions in the engine, the wall and `evaluate`.
- In the shared scheduler, web-gateway would share the RNG (its draws would shift checkout's
  and payments' schedule for a seed), the "one of each" rule (a type only one side can take
  can hold the other side back) and the quiet period (ARIMA's warm-up, which a threshold
  doesn't need). On its own clock its bad deploys can come often, about 27 an hour (4/7 of
  about 48 deploys) against about 8 per service before, without touching the other two.
- Good deploys, back on web-gateway only, show that the rule reacts to the errors, not to
  the deploy. D-057 removed them because an ARIMA latency false alarm soon after one rolled
  back a healthy version; a 0.5 % baseline against a 25 % threshold has no such false alarm.
  The reason still holds for checkout and payments.
- With good deploys, "3.4.4 is bad, rolled back, then 3.4.4 deployed again and fine" would
  contradict itself.
- Surges move rather than go, so the capacity agent keeps both of its answers and ARIMA's
  traffic detector keeps seeing changes in both directions. They go to one service and drops
  to the other because a traffic series with both loses the drops: ×5 surges widen its band,
  which is symmetric, until the lower bound is below zero (about −500 requests per window on
  checkout), and a ×0.1 drop to about 30 never falls under it. Before, the split by service
  came from the story (the edge gets surges, the backends get drops) and kept each series
  spiking one way without anyone writing down why.
**Measured.** Offline, the share of web-gateway windows (50 rps, about 500 requests) at or
above 25 % when *k* of their 10 seconds fail at the bad-deploy rate and the rest at 0.5 %;
`opsgen.distributions`, 20,000 windows per cell, seed 1
(`.scratch/web-gateway-threshold/research/threshold_check.py`):

| bad rate | k = 10 | k = 5 | k = 3 | k ≤ 2 |
|---|---|---|---|---|
| 0.30 | 99.38 % | 0 % | 0 % | 0 % |
| 0.35 | 100 % | 0.01 % | 0 % | 0 % |
| **0.40** | **100 %** | **0.54 %** | 0 % | 0 % |
| 0.45 | 100 % | 11.6 % | 0 % | 0 % |
| 0.50 | 100 % | 55.3 % | 0 % | 0 % |

k = 10 is the first window after a bad deploy. k = 1–3 is the window the rollback lands in
when an agent answers (about 1 s after detection, D-066). k = 5 is the window an expired
incident ends in: at 0.40, 0.5 % of those are flagged again, with `last_change = ROLLBACK`,
so the release agent answers OBSERVE.

ARIMA on checkout and payments, offline (`scripts/tuning/research/shared_scheduler.py`, output
in `.scratch/web-gateway-threshold/research/shared_scheduler.out`): the real generator through
the AR(1) replica at the labs' settings (12/360/99.95), scored with `evaluate`'s code, 300 seeds
× 3 h per run, same seeds, no fix:

| Candidates | Inc/h | Mix BD/SURGE/DROP % | Bad deploys | Surges | Drops | Echoes, other FPs | Fresh /svc |
|---|---|---|---|---|---|---|---|
| Before, all three services scored (D-065 row C) | 55.9 | 44/19/37 | 100 % | 100 % | 100 % | 0, 0 | 0.05 |
| Before, checkout and payments scored | 37.3 | 44/0/56 | 100 % | – | 100 % | 0, 0 | 0.04 |
| All three types on both (rejected) | 57.9 | 28/36/36 | 100 % | 100 % | **1.6 %** | 0, 0 | 0.04 |
| **Surges on checkout, drops on payments** | 37.3 | 44/28/28 | 100 % | 100 % | 100 % | 0, 0 | 0.04 |

Every incident fixed at T+11 (an answer about 1 s after detection) gives the same recall and
no echoes. The harness reproduces D-065's row C (55.9 an hour, 100 %, no echoes; fresh-start
0.05 against 0.06).
**Pending (live).** The time from a web-gateway bad deploy to its rollback; the release
agent's answers to `ERROR_RATE_HIGH` (ROLLBACK, right target); ARIMA's recall, false alarms
and echoes on checkout and payments with surges.
**Open.** Lab 2.2 now teaches `TUMBLE` first, so the windowing-only step of the old 2.2
(`2.3_window_metrics.sql` after the rename) may be redundant. Kept for now.
**Impact.** Issue 01 (versions): `opsgen/deployments.py` (`DeploymentState.highest_version`,
`highest()`), `opsgen/simulation.py` (restores it, `state_snapshot` saves it),
`opsgen/state.py` (docstring). Tests: `opsgen/tests/test_deployments.py` (no version
reused after a rollback, numeric order), `opsgen/tests/test_engine.py` (a restart keeps the
highest version; a state file from before D-067).
Issue 02 (the shared scheduler): `opsgen/engine.py` (`SHARED_SERVICES`, `CANDIDATES`, the
docstring's rules and rate). `scripts/tuning/sweep.py` and `scripts/tuning/research/tune.py`
score checkout and payments only (`ARIMA_SERVICES`; `tune.py`'s `TYPES_OF` follows the new
candidates); `scripts/tuning/research/close_loop.py`'s scoring is split out as `score_run`
(same output, checked on three scenarios) for the new `shared_scheduler.py`; the research
README. Tests: `opsgen/tests/test_engine.py` (the candidates; web-gateway gets no shared
incident; about 37 an hour; the gap/rest, chooser and resolve tests on checkout and payments),
`opsgen/tests/test_simulation.py` and `opsgen/tests/test_output.py` (surges on checkout,
drops on payments, two services open at once), `tests/test_tuning.py` (a quarter-hour's
traffic bound).
Issue 03 (web-gateway's deploy clock): `opsgen/engine.py` (`BAD_DEPLOY_ERRORS`,
`BAD_DEPLOY_TYPES`, its trigger, action and effect; `DeployClock`; `Config.deploy_clock_first`
and `deploy_clock_gaps`; `Engine.deploy_rng` and `_deploy_on_the_clock`; the deploy and
rollback branches take both bad-deploy types; the docstring), `opsgen/simulation.py` (the
clock's rng, `Random(seed + 2)`), `opsgen/sinks.py` (the `deploy` event's `DEPLOY` line; a
`BAD_DEPLOY_ERRORS` end shows its rollback), `opsgen/driver.py` (the banner names the clock),
docstrings in `opsgen/{deployments,services,distributions,cli}.py`. `scripts/tuning/sweep.py`
returns only the shared scheduler's incident types, the ones ARIMA is meant to catch;
`shared_scheduler.py` turns the clock off for its pre-D-067 runs, and its 300-seed output is
unchanged. Tests: the new `opsgen/tests/test_deploy_clock.py` (the opening; boundaries 60-90 s
apart; never three good in a row, 4/7 bad; no deploy inside an incident; the clock ignores how
incidents end and never moves the shared schedule; an `ERROR_RATE_HIGH` answer resolves a bad
deploy and a `LATENCY_HIGH` one doesn't; the start record; good and bad deploy records look
alike; 40 % errors with traffic and latency unchanged; `--no-incidents`); `test_engine.py`
(its `_run` is the shared scheduler alone; the cap and the resolve-or-not schedule include
the clock), `test_simulation.py` (a resolved `BAD_DEPLOY_ERRORS` and its records),
`test_output.py` (the banner, deploy lines per service, the quiet period with the clock's
opening, about 40 % errors only in a bad deploy's windows, the `deploy` JSON). Until issues 07
and 08, the wall and `evaluate` count each `BAD_DEPLOY_ERRORS` as missed.
Issue 04 (the table): `sql/sink_service_error_rate.sql` (new, 12 columns); its copy in
`platform-team/modules/developer/statements.tf`, chained after `service_incidents` and before
`service_health` (lab order), and in the module's `flink_statements` output; two column
comments that D-067 made stale, in `sql/` and `statements.tf` alike
(`service_metrics.error_count` is no longer display only; `remediation_decisions.trigger`
and `window_end` name `ERROR_RATE_HIGH` and `service_error_rate`). `OUTPUT_TOPICS`
(`scripts/common/topics.py`), so `uv run reset-health` stops `INSERT INTO service_error_rate`
statements and empties the topic, and `uv run reset` empties it; the readiness check's
`OUTPUT_TABLES` (`scripts/preprovisioned/provision.py`); the table counts in docstrings,
`platform-team/{main.tf,variables.tf,README.md}` (13 resources per person). Tests:
`tests/test_platform_team_sync.py` (six tables), `tests/test_reset_health.py`,
`tests/test_reset.py`, `platform-team/tests/developer_module.tftest.hcl` (the statement key;
the run block is now `the_three_output_tables_are_created`). Offline only: `terraform fmt`,
`validate` and `test` pass; the user runs the apply, which creates the table. The two
comment changes reach an existing table only after a DROP TABLE, which nothing needs.
Issue 05 (the labs): `sql/2.2_error_rate.sql` (new: the 2.1 temporal join plus
`error_count`, web-gateway only; a `windowed` CTE sums the window's requests and errors and
takes the deployment context with `LAST_VALUE`; the outer SELECT derives `error_rate`,
`error_status` and `detected_at`, the same shape as the ARIMA status query) and
`sql/2.2_service_error_rate.sql` (its INSERT). The ARIMA files are renamed (`git mv`):
`2.2_window_metrics` and `2.2_window_aggregation` → 2.3, `2.3_anomaly_detection` and
`2.3_anomaly_status` → 2.4, `2.4_service_health` → 2.5; each reads
`service_name IN ('checkout', 'payments')` and its header names its new number. References
to the old names and numbers: `opsgen/{engine,driver}.py`, `scripts/{evaluate,reset}.py`,
`sql/sink_service_health.sql`, the tuning research README, the README. Tests:
`tests/test_sql_pipeline.py` (the renamed files; ARIMA covers checkout and payments only and
no lab runs `ML_DETECT_ANOMALIES` on web-gateway; for 2.2: web-gateway only, the ratio of
sums at 0.25 with the zero-traffic guard, the INSERT body is the query, the column order in
the query and the DDL, the DDL types, `detected_at`, earliest offsets and the 10-second
window; D-058's guard now keeps `error_count` out of 2.3-2.5), `opsgen/tests/test_engine.py`
(the quiet-period test reads `2.4_anomaly_status.sql`).
Issue 06 (the agent): `sql/4.3_insert_release_agent_errors.sql` (new, fan-out leg 1: the
release agent on `service_error_rate` rows with `error_status = 'HIGH'`, trigger
`ERROR_RATE_HIGH`, its input the error rate against the 25 % threshold, errors of requests,
last change, seconds since deploy and previous version; the same answer parsing as the
latency leg, which becomes leg 2, and capacity leg 3). `sql/4.2_release_agent.sql`: the role
paragraph names both triggers, rule 1 covers a burst of failing requests, and the examples are
a checkout latency ROLLBACK, a web-gateway error-rate ROLLBACK and a payments latency OBSERVE
(both triggers get a ROLLBACK example, so the model learns the rule and not the trigger).
`sql/4.2_capacity_agent.sql`: SCALE_OUT on checkout (15 replicas, the scorer's formula), and
all three examples' numbers follow D-059's 30 requests a second (they were from the old
rates). `sql/checks/remediation_call_rate.sql` counts `service_error_rate` too;
`remediation_routing.sql` and the checks README; `uv run reset-health`'s next steps start the
error-rate agent INSERT first; `evaluate`'s hint no longer says "two" agent INSERTs. Tests:
`tests/test_agent_sql.py` (keyed by INSERT file, three of them; an example for every allowed
action and no other, instead of exactly one per action; both release legs write and tell their
own trigger and parse the answer identically; the error-rate leg's input lines; no example
pairs web-gateway with latency or traffic, SCALE_OUT on checkout, INVESTIGATE_UPSTREAM on
payments), `tests/test_reset_health.py`, `tests/test_evaluate_decisions.py`.
Issue 07 (the wall): `scripts/opswall/state.py` (`ErrorRateRow` and `apply_error_rate`, kept
like a health row; `Trigger.source` names the rows a trigger reads, and `ERROR_RATE_HIGH`
reads `service_error_rate` onto the `errors` metric; `INCIDENT_METRIC` maps
`BAD_DEPLOY_ERRORS` there; `MetricSample.error_count` is back and a card with the errors
chart gets each second's `errorPct`, null for a second without requests; `DeployMark`, one per
DEPLOY or ROLLBACK keyed by `deployed_at`, for a card with the errors chart; `charts` per card,
`ERRORS_CHART_SERVICES = ("web-gateway",)`; `errorThresholdPct` in the snapshot, tied by a test
to lab 2.2's `0.25`), `consumer.py` (a sixth topic, `service_error_rate`, from 10 minutes
back), `app.py` (docstring), `static/opswall.js` (cards build their charts from
`svc.charts`; the errors chart is linear 0-100 % with a dashed `--crit` threshold line and a
gap for a second without requests; a deploy-mark layer, solid for a deploy and dashed for a
rollback, each a keyboard stop, and the crosshair's tooltip names a deploy within 1.5 s;
labels for the new type, trigger and metric), `opswall.css` (`--text` deploy marks and the
`--crit` threshold: OKLab ΔE 20.1 and 18.3 from their nearest tokens, above the 15 floor),
`index.html` (three legend rows). Tests: `tests/test_opswall_state.py` (charts per card; an
error-rate breach is a block on the errors chart owned by its `BAD_DEPLOY_ERRORS`; the tile
waits on "error rate high"; a latency decision doesn't close it; the two row sources don't
overwrite each other; a window written twice; the error share per second; deploy and rollback
marks, not heartbeats, and only where the chart shows them; trim; the threshold matches the
SQL), `tests/test_opswall_ingest.py` (the consumer tails six topics). Rendered offline in
headless Chrome at 1440 and 820 px: the real `Simulation` (seed 7), lab 2.2's verdict per
window and a stand-in release agent answering ROLLBACK 1 s after each HIGH window; three bad
deploys, all answered (detection 10.4 s, answer 0.6 s), five good deploys
(`.scratch/web-gateway-threshold/research/wall_render.py`). Hover and keyboard focus were not
exercised (screenshots only).
Issue 08 (evaluate): `scripts/evaluation/detection.py` (`ERROR_RATE_HIGH`; `HealthRow` reads a
`service_error_rate` record too, its `error_status`, `error_count` and `error_rate`, and a HIGH
status is a signal; `merge_rows` makes a window found in both tables one row with both
verdicts), `scripts/evaluation/decisions.py` (`ERROR_RATE_HIGH` routes to the release agent; a
HIGH error-rate row expects one release-agent call; the context names the error rate),
`scripts/evaluate.py` (reads `service_error_rate` next to `service_health`, with
`--error-rate-topic`, `--error-rate-rows` and `--dump-error-rate`; either table may be missing,
with a hint naming its INSERT). Tests: `tests/test_evaluate_detection.py`,
`tests/test_evaluate_decisions.py`. Offline on dumps from the real `Simulation` (seed 7, 2 h:
the ARIMA replica's `service_health` for checkout and payments, lab 2.2's rule for web-gateway,
a stand-in release agent; `.scratch/web-gateway-threshold/research/evaluate_dumps.py`), 100
scored minutes: `BAD_DEPLOY_ERRORS` 50/50 in window 1; `BAD_DEPLOY` 26/26, `TRAFFIC_SURGE`
17/17 and `UPSTREAM_DROP` 17/17; no false positives or fresh-start noise on any service; 50
release-agent decisions, all valid, no routing errors, no wrong targets.

Amends D-056, D-057, D-058, D-060 and D-066.

**Amended by D-068.** Surges are retired rather than left on checkout, which becomes a ticket
pipeline. The shared scheduler serves payments alone (about 19 incidents an hour) and labs
2.3–2.5 read payments only. The capacity agent has no `SCALE_OUT` and no checkout example: its
examples are an `INVESTIGATE_UPSTREAM` and an `OBSERVE` on payments. The release agent's
latency ROLLBACK example is on payments too.

**Amended by D-082.** Outside a bad deploy, web-gateway's errors are no longer always 0.5 %:
error blips rise below lab 2.2's threshold between deploys.

**Amended by D-102.** Each deploy is bad with probability ½, good and followed by a network fault
with probability ¼ (`Config.network_fault_share`), plain good otherwise; the first three are good,
bad, good + network fault, and "never three good in a row" is gone. A network fault fails 40 % of
web-gateway's requests for 35 s from a good deploy's start, a bad deploy in the metrics, with no
incident and no answer-key record. The release agent no longer goes by the deploy's age: it rolls
back only when the window's log lines (`web_gateway_logs`) show exceptions, the last change is
`DEPLOY` and there is a previous version.

### D-068 · DECISION · checkout becomes a ticket pipeline; payments alone keeps ARIMA (partly superseded by D-072, D-073, D-076, D-081 and D-089)
**What.** checkout and payments were detected the same way: the simulator produced per-second
metrics, labs 2.3–2.5 windowed them, and `ML_DETECT_ANOMALIES` (ARIMA) flagged latency and
traffic spikes and lows for the release and capacity agents. Two services told one story. The
workshop should also show a second architecture: events that are not metrics, routed by
Flink, and handled by a chain of agents.
**Options.**
- checkout: (a) keep it a second ARIMA service; (b) turn it into a support-ticket pipeline.
- Traffic surges, whose only candidate was checkout (D-067): (a) move them to payments;
  (b) retire them, and the capacity agent's `SCALE_OUT` with them.
- The tickets: (a) more records in an existing stream (`service_metrics` or
  `service_incidents`); (b) a stream of their own.
- What the Flink filter routes on: (a) the real severity; (b) the priority the reporter set,
  with an agent recovering the real severity.
- The tickets' answer key: (a) columns of the ticket; (b) a topic of its own. **Superseded in
  part by D-076:** a topic of its own still, but one for every use case, `answer_key`.
- Where the second agent writes: (a) a new table; (b) `remediation_decisions`, with a
  `ticket_id`. **Superseded in part by D-073:** (a) after all, `ticket_decisions`.
- The wall: (a) add checkout's row to today's cards; (b) take the frame of the target design
  (`inspiration/Ops wall redesign.html`) now.
**Choice.** (b) each time, decided with the user in a grilling session on 2026-11-23/24 (four
rounds; `.scratch/checkout-tickets/spec.md`, which numbers the 39 decisions summed up here).
The story the wall tells for checkout: tickets keep arriving; a P1 lights up and the
classifier picks it up; if it is real, the responder recommends what to do; if it is a
customer shouting about a discount code, it stops there. Terms: a **ticket** is one support
request about checkout, from Zendesk or ServiceNow, never called an incident
(`service_incidents` keeps that meaning); its **priority** (`P1`–`P3`) is the reporter's, its
**severity** (`HIGH` | `LOW`) the real impact; the **true severity** is in the answer key and
the **verdict** is the classifier's (`INVALID` when its answer can't be parsed).
- **payments alone on ARIMA.** Labs 2.3–2.5 read `WHERE m.service_name = 'payments'` and keep
  `PARTITION BY service_name`, so the lab still shows the general pattern. Detector settings,
  columns and `service_health` don't change. `TRAFFIC_SURGE` leaves the simulator
  (`INCIDENT_TYPES`, `INCIDENT_WEIGHTS`, `CANDIDATES`, `TRIGGER`, `EXPECTED_ACTION`, `RESTS`
  and its ×5 effect), `SHARED_SERVICES = ("payments",)`, and the "first N are one of each"
  rule covers two types. The weights stay 0.50/0.25 (two bad deploys for every drop); the
  effects, the rests (390 s and 300 s), the 20 s gap, the 150 s quiet period and the 35 s cap
  don't change. Every seeded schedule shifts, because the scheduler draws differently;
  web-gateway's deploy clock doesn't (its own rng).
- **The metric agents.** The capacity agent answers `INVESTIGATE_UPSTREAM` (rule 1, the
  trigger is `TRAFFIC_LOW`) or `OBSERVE` (rule 2, `TRAFFIC_HIGH`, which now only false alarms
  such as the echo after a drop raise). Its examples are one of each on payments, its INSERT
  loses Suggested Replicas and Ready Replicas, and it keeps the three-line answer with Target
  always N/A. The release agent's checkout latency ROLLBACK becomes a payments one (2.9.x);
  nothing else in its prompt or rules changes.
- **checkout produces only tickets**: no `service_metrics`, no `service_deployments`, never an
  incident candidate. `opsgen/services.py` says which services produce metrics (web-gateway,
  payments) and which tickets (checkout).
- **The ticket clock** has its own rng, `Random(seed + 3)` (the scheduler is `seed`, traffic
  `seed + 1`, web-gateway's deploys `seed + 2`): Poisson(1/15) tickets per 1-second tick,
  about 4 a minute, each independent, from the start. `--no-incidents` stops it. Priority P1
  30 %, P2 30 %, P3 40 %; a P1 is really HIGH with probability ½, P2 and P3 are always LOW; a
  really-HIGH P1 expects `ROLLBACK`, `SCALE_OUT` or `INVESTIGATE_UPSTREAM` with equal odds;
  the source is `ZENDESK` or `SERVICENOW` with equal odds. About 1.2 P1s a minute: about 72
  classifier and 36 responder calls an hour per attendee. Ids look native (`ZD-48215`,
  `INC0041872`), with one counter per source in the generator state file (D-046), so a
  restart never reuses one. About 40 English templates in a checked-in module: 12 P1s that
  are really HIGH (4 per action, each with one clear cue), 12 P1s that are really LOW (4 of
  them shouting) and 16 P2–P3; the user reviews them. **Superseded in part by D-089:** a P2 or
  P3 is really HIGH with probability 1/10, from six new templates, one per action at each of
  P2 and P3, and the non-P1 classifier adds about 2.8 calls a minute.
- **Tables.** Sources `support_tickets` (`event_time`, `ticket_id`, `source`, `service_name`,
  `priority`, `subject`, `description`) and `ticket_answer_key` (`event_time`, `ticket_id`,
  `true_severity`, `expected_action`), with `service_incidents`' options; outputs
  `p1_tickets` (the same seven columns) and `ticket_triage` (the seven, then `severity`,
  `reason`, `raw_response`), read-uncommitted. `remediation_decisions` gains a nullable
  `ticket_id` as its last column, so the table is dropped and recreated. Terraform creates
  all four new tables, sources first, then the outputs in lab order: 17 resources per
  person. `flink_max_cfu` stays 10. **Superseded in part by D-073:** the column is gone
  again, and the ticket decisions are in their own `ticket_decisions`. **Superseded in part
  by D-076:** `ticket_answer_key` is gone. A truly HIGH ticket has a record in `answer_key`,
  with its expected action, and a LOW one has none. **Superseded in part by D-089:**
  `p1_tickets` is gone. The classifiers write `ticket_verdicts`, which a router splits into
  `ticket_triage` and `ticket_backlog`, all three with `ticket_triage`'s ten columns.
  `flink_max_cfu` defaults to 50.
- **Section 5, "A second architecture: support tickets".** 5.1 routes the P1s into
  `p1_tickets`. 5.2 is the `ticket_classifier` agent and its INSERT into `ticket_triage`
  (latest offset; `Severity:` and `Reason:`). 5.3 is the `ticket_responder` agent and its
  INSERT into `remediation_decisions` for HIGH verdicts (latest offset; its input carries the
  classifier's reason; `Action:` and `Reason:`, no Target; agent `ticket_responder`, trigger
  `HIGH_SEVERITY_TICKET`, null target). Both prompts have the existing shape and no
  apostrophes, and use `llm_textgen_model`. **Superseded in part by D-073:** 5.3's INSERT
  writes `ticket_decisions`, which has no agent, trigger or target column. **Superseded in
  part by D-089:** the classifier no longer writes every verdict to `ticket_triage`. 5.1
  builds both lanes: the agent, renamed `p1_ticket_classifier`, `non_p1_ticket_classifier` for
  the P2 and P3 tickets, and an INSERT for each, which reads its tickets from `support_tickets`
  and writes every verdict to `ticket_verdicts`; 5.2 is a router that sends HIGH and INVALID to
  `ticket_triage` and LOW to `ticket_backlog`; 5.3's responder answers the HIGH tickets from
  both lanes.
- **Housekeeping.** The topic and table lists, `LAB_AGENTS`, `uv run reset` and `uv run
  reset-health` cover the new tables and agents. ops-sim's `DecisionFeed` decodes a ticket
  decision and resolves nothing with it. `sql/checks` name the ticket legs. `sweep.py` is
  fixed; the research scripts keep a note that they predate this decision.
  **Superseded in part by D-073:** ops-sim never sees a ticket decision, and
  `remediation_routing.sql` has no ticket leg.
- **The wall** takes the frame of the target design: its header; one full-width row per
  service with a main panel and an "Issues · Last 10 min" panel (Injected; Detected "x of y"
  with the missed line; median time to detect; median time to remediate); the dotted
  background; Geist and Geist Mono, vendored with their OFL licence (Plex goes); the design's
  palette. The summary table and the legend go. web-gateway and payments keep their charts
  inside their rows. checkout's row has its two sources (a dot runs to the list for each new
  ticket), the newest tickets of each priority, and a 2-minute timeline with a Classifier and
  a Responder lane, its bars drawn between Kafka timestamps.
- **`evaluate`** gets a ticket section: true severity × verdict, answered and expected
  actions, filter leaks, median times. Ticket decisions stay out of the metric coverage.
  Acceptance: the classifier right on ≥ 95 % of P1s, the responder on ≥ 95 % of the HIGH
  tickets it answers, no leaks.
**Why.**
- **Surges are retired, not moved.** payments already has the drops, and a traffic series
  with both loses the drops: ×5 surges widen its band, which is symmetric, until the lower
  bound is below zero, and a ×0.1 drop never falls under it. Offline, with both types on both
  services, 1.6 % of drops were caught (D-067). There is no other ARIMA service to move them
  to. Without surges, `SCALE_OUT` answers no metric incident, so the capacity agent loses it;
  `TRAFFIC_HIGH` is then always a false alarm, and `OBSERVE` answers it.
- **Removed, not left without a candidate.** With the type still in `INCIDENT_TYPES` and no
  service to take it, the "first N are one of each" rule would wait for it forever and stop
  payments' incidents after the first two.
- **Tickets are a separate stream.** A ticket is an event with text, not a metric, and it is
  not an incident the simulator injected: in `service_metrics` or `service_incidents` it would
  blur both. Its own table makes routing on a field the lesson of 5.1, and its own rng keeps
  every other stream's schedule where it was for a seed. **Superseded in part by D-089:**
  `p1_tickets` is gone, and the routing lesson moves to the 5.2 router, which routes on the
  agent's verdict into two topics.
- **Priority and severity differ** because reporters over-prioritise. The filter routes on
  what the reporter set, cheaply and deterministically; the classifier recovers the real
  impact, which is why an agent comes after the filter. P2 and P3 are always LOW, so the
  filter never drops a real outage. **Superseded in part by D-089:** some P2 and P3 tickets
  are real outages, so a second classifier screens them. The priority now picks a ticket's
  lane, not whether an agent reads it.
- **The answer key is its own topic** so that nothing an agent reads carries the answer:
  `p1_tickets` and `ticket_triage` copy the ticket's columns, and they are the agents' input.
  Only the wall and `evaluate` read it, as with `service_incidents` for metric incidents
  (D-046). **Superseded in part by D-076:** still true of `answer_key`, the one answer key,
  which the progress statement reads too.
- **The responder writes to `remediation_decisions`**, so there is one decisions table for
  ops-sim, the wall and `evaluate`. **Superseded in part by D-073:** it didn't hold. Each use
  case has its own decisions table, and the responder writes `ticket_decisions`.
- **The wall takes the design's frame now** because checkout's row is the design's: its
  sources, ticket list and agent lanes don't fit today's cards of charts, and building the
  row in today's frame would mean building it twice.
**Measured.** ARIMA on payments alone, offline (`.scratch/checkout-tickets/research/
payments_only.py`, outputs in `payments_only.out` and, re-run on the fully merged tree,
`payments_only.after-all-issues.out` next to it): the real generator through the
AR(1) replica at the labs' settings (12/360/99.95), scored with `evaluate`'s code
(`close_loop.score_run`), 300 seeds × 3 h per run, web-gateway's deploy clock on, payments'
rows and incidents scored:

| Run | Inc/h (steady) | Mix | Bad deploys | Drops | Window 1 | Echoes, other FPs | Fresh /svc |
|---|---|---|---|---|---|---|---|
| D-067: surges on checkout, drops on payments, both scored | 37.3 | BD/SURGE/DROP 44/28/28 | 100 % | 100 % | 100 % | 0, 0 | 0.04 |
| **D-068: payments alone** | 18.7 (19.0) | BD/DROP 45/55 | 100 % (7406/7406) | 100 % (9094/9094) | 100 % | 0, 0 | 0.06 |

Steady is hours 2 and 3 of each run. The mix by count is 45/55 although the weights are 2:1,
because the bad-deploy rest is the longer one. An incident costs 1.02 agent calls. Every
incident fixed at T+11 (an answer about 1 s after detection) gives the same recall and no
echoes; 47 opposite traffic flags then land in the window that holds the return to normal,
which `evaluate` counts as neither, and the fresh-start noise is 0.08 per service. The row is
the re-run on the fully merged tree (issue 01's last comment). The first run, before issue 02,
gave 0.05 per service with or without the fix (D-065's row C) and 42 opposite flags;
everything else is the same. They moved because issue 02 took checkout out of the metric
services, so for a given seed payments' traffic draws change (from the same distribution).
**Open.**
- From D-067: the windowing-only step (`2.3_window_metrics.sql`) may be redundant. Kept.
**Pending (live check, `.scratch/checkout-tickets/issues/12-live-check.md`).**
- The pool's CFU use with eight long-running statements (2.2, 2.5, the three 4.3 legs, 5.1,
  5.2 and 5.3), against the ceiling of 10.
- The time each agent takes, on both hops.
- Whether `ticket_triage` records get their Kafka timestamp when written, as decisions do
  (D-066). Otherwise the Classifier bars have no length; the fallback is a `classified_at`
  column set by `CURRENT_TIMESTAMP`, like `detected_at`.
- Whether ticket decisions get their Kafka timestamp when written too (found in the code
  review). Lab 5.3 reads `ticket_triage`, which has a watermark on `event_time`. If Flink
  stamps each decision with its input's rowtime, a ticket decision carries the ticket's
  `event_time` as its Kafka timestamp. Then the Responder bars have no length, and neither
  have the wall's time to remediate and `evaluate`'s verdict → action median. The
  `classified_at` fallback doesn't cover this hop.
- Both agents against the answer key on Confluent Cloud (≥ 95 %).
- ARIMA on payments alone, live, against the offline re-check above. The capacity agent
  answers `OBSERVE` to every `TRAFFIC_HIGH`.
- The checks of `.scratch/web-gateway-threshold/issues/10-recheck-after-next-changes.md` that
  still apply.
**Impact.** Issue 01 (this entry; surges retired, ARIMA on payments only, the metric agents,
tuning, the re-check): `opsgen/engine.py` (`TRAFFIC_SURGE`, `SURGE_LAMBDA_MULT` and the surge
effect gone; `SHARED_SERVICES = ("payments",)`; `CANDIDATES`; `RESTS`; the "first two are one
of each" rule; the module docstring and the rate), docstrings in
`opsgen/{services,cli,deployments}.py` (the banner in `driver.py` lists `INCIDENT_TYPES`, so it
now reads `rests: BAD_DEPLOY=390s UPSTREAM_DROP=300s`). The labs:
`sql/2.3_window_metrics.sql`, `2.3_window_aggregation.sql`, `2.4_anomaly_detection.sql`,
`2.4_anomaly_status.sql` and `2.5_service_health.sql` read payments alone, with their headers;
`sql/sink_service_health.sql` names no service, so it and `statements.tf` are unchanged;
`sql/checks/remediation_call_rate.sql`'s comment (60 `service_health` rows per 10 quiet
minutes). The agents: `sql/4.2_capacity_agent.sql` (two actions, rules 1 and 2, an
`INVESTIGATE_UPSTREAM` example kept from before and an `OBSERVE` one, both on payments; the
role paragraph gives payments' numbers, about 300 requests per window on 2 replicas, and says
no surge is expected), `sql/4.3_insert_capacity_agent.sql` (no replica arithmetic; the action
parsed in `INVESTIGATE_UPSTREAM` or `OBSERVE`), `sql/4.2_release_agent.sql` (the latency
ROLLBACK is payments at 893 ms against 226 ms, back to 2.9.4). `evaluate`:
`scripts/evaluation/decisions.py` (the capacity agent's actions; `suggested_replicas` and the
`SCALE_OUT` target check gone, so only a `ROLLBACK` carries a target; `SCALE_OUT` stays in
`ACTIONS` for the responder), `detection.py` (docstring: no incident expects `TRAFFIC_HIGH`),
`scripts/evaluate.py` (the target legend). The wall: `scripts/opswall/state.py`
(`INCIDENT_METRIC` without `TRAFFIC_SURGE`; `FIX_ACTIONS` keeps `SCALE_OUT` for the responder),
`static/opswall.js` (no surge label). Tuning: `scripts/tuning/sweep.py` (no surge multiplier,
no surge or per-service drop column, rate presets without checkout); a header note on each
`scripts/tuning/research/*.py` and in its README. Tests: `opsgen/tests/test_engine.py`
(payments alone gets bad deploys and drops; surges retired from every table; the first two
are one of each; the rests; about 19 an hour; the chooser, gap, rest and resolve tests on
payments; overlap now against web-gateway's clock), `test_simulation.py`,
`test_output.py` (no surge anywhere; payments' bad deploys and drops; 18 in the first hour;
the banner), `test_incident_records.py`, `test_deploy_clock.py`,
`tests/test_sql_pipeline.py` (`ARIMA_FILTER` is payments; no ARIMA lab names checkout),
`tests/test_agent_sql.py` (exactly an `INVESTIGATE_UPSTREAM` and an `OBSERVE` example on
payments, no `SCALE_OUT`; no replica arithmetic in the INSERT; no checkout example; the
payments ROLLBACK), `tests/test_evaluate_decisions.py` (the capacity agent's actions; only a
`ROLLBACK` carries a target), `tests/test_opswall_state.py` (the incident types the wall
knows), `tests/test_tuning.py` (the sweep scores payments alone; no surge or checkout column;
no checkout rate). `uv run ops-sim --dry-run --simulate 30 --seed 42`: no surge; payments has 4
bad deploys and 5 drops, checkout none; web-gateway's 49 deploy and incident lines are the
same as before the change. **Superseded in part by D-073:** `SCALE_OUT` left `ACTIONS` and
`FIX_ACTIONS` too, since no `remediation_decisions` row can carry it any more.

Issue 02 (checkout writes no metrics and no deploys): `opsgen/services.py` (two tuples:
`METRIC_SERVICES`, web-gateway and payments at 50/30 requests a second, and `TICKET_SERVICES`,
checkout by name alone, with no latency, rate, replicas or version; `SERVICES` lists the three
names in the wall's order; `METRIC_SERVICES_BY_NAME` and `metric_service_names()` replace
`SERVICES_BY_NAME` and `service_names()`; the module docstring), `opsgen/simulation.py`
(metrics, the bootstrap, the 5 s re-emit, deploys and rollbacks for the metric services only,
so two metric records a second; the state file saves those two, and a pre-D-068 file loads
with checkout's entry ignored), `opsgen/driver.py` (the `--simulate` summary lists the two;
the banner names no service, so it is unchanged), `opsgen/cli.py` (`--show-records` takes
web-gateway or payments, with a payments example), docstrings in
`opsgen/{__init__,deployments,state}.py`. The wall: `scripts/opswall/state.py` (seeds its
cards from the names; a ticket service gets `charts: []`, and checkout's card keeps its header
and status and stays healthy), `static/opswall.js` (a card with no charts hides its time axis
too; checked in headless Chrome at 1440 and 820 px), `scripts/opswall/feed.py` (two samples a
second). `scripts/tuning/sweep.py` patches `METRIC_SERVICES`. Stale comments:
`scripts/common/topic_reader.py` (`service_health` is one row per 10 s), the headers of
`sql/source_service_metrics.sql` (two rows a second) and `source_service_deployments.sql`,
which `statements.tf` doesn't copy; and the column comments of `sql/source_service_incidents.sql`
and its byte-identical copy in `platform-team/modules/developer/statements.tf`, which named
`TRAFFIC_SURGE`, `TRAFFIC_HIGH` and `SCALE_OUT` and missed D-067's types: `incident_type` is
`BAD_DEPLOY` or `UPSTREAM_DROP` on payments and `BAD_DEPLOY_ERRORS` on web-gateway,
`expected_trigger` `LATENCY_HIGH` or `TRAFFIC_LOW` in `service_health` and `ERROR_RATE_HIGH` in
`service_error_rate`, `expected_action` `ROLLBACK` or `INVESTIGATE_UPSTREAM`. IF NOT EXISTS
leaves an existing table as it is, so the new comments reach a live table only when it is
recreated. Lab 2.1's four files name no service, so they are unchanged. Tests:
`opsgen/tests/test_simulation.py` (the split; metrics and deployment records for web-gateway
and payments only, two a tick, over an hour of deploys and rollbacks), `test_engine.py` (the
state file round trip and a pre-D-068 file with checkout; two heartbeats every 5 s),
`test_output.py` (the summary; the `--show-records` choices and help), `test_deployments.py`
(its fixtures on payments), `test_deploy_clock.py`, `test_decisions.py`, `tests/test_tuning.py`
(two services, about 80 requests a second, 2 × 13 warm-up rows), `tests/test_opswall_state.py`
(checkout has no charts and stays healthy; the cards in the wall's order; the tests that used
checkout as a latency service alone now use payments), `tests/test_opswall_ingest.py` (on
payments). `uv run ops-sim --dry-run --simulate 15 --seed 1`: no checkout line; the incident
and deploy lines are the same as issue 01's run for that seed, and only the traffic values
differ.

Issue 03 (the ticket generator: templates, the ticket clock, the answer key, the two source
tables): `opsgen/ticket_templates.py` (new; 40 templates as data, each with a priority, a true
severity, an expected action for HIGH and a `shouting` flag: 12 really-HIGH P1s, 4 per action,
12 really-LOW P1s, 4 of them shouting, and 8 each of P2 and P3; the placeholder pools and
`fill`), `opsgen/tickets.py` (new; `TicketClock`: Poisson(1/15) a tick, the mix drawn in a
fixed order, one id counter per source from `ZD-48215` and `INC0041872`, a `support_tickets`
record and a `ticket_answer_key` record per ticket, both stamped with the tick; off with
`--no-incidents`), `opsgen/simulation.py` (the clock on `Random(seed + 3)`; `tick` returns a
fourth list, the tickets; `state_snapshot` saves `next_ticket_numbers`, and a state file
without it starts at the defaults; the class docstring lists the four generators),
`opsgen/driver.py` (tickets go to the sink; a tick with a ticket saves the state, so a
generator killed between two 5 s saves never reuses an id; `--show-records checkout` prints
each ticket and its answer-key record as produced; `--simulate` prints a line per ticket and
ends with the tickets by priority × true severity and the HIGH ones by expected action; the
banner names the ticket clock, and reads `no incidents, no tickets` with `--no-incidents`),
`opsgen/sinks.py` (`DryRunSink.emit_tickets`: the `support_tickets` and `ticket_answer_key`
stream tags and the console line `TICKET  P1  ZD-48215  Zendesk  "…"  [truth: HIGH,
SCALE_OUT]`; `format_record` takes the answer key's `ticket_id` key), `opsgen/kafka_io.py`
(`TICKETS_TOPIC` and `ANSWER_KEY_TOPIC`, their serializer contexts, `emit_ticket`,
`emit_answer_key` and `emit_tickets`; raw-string keys, `service_name` and `ticket_id`; schemas
looked up, never registered), `opsgen/cli.py` (`--show-records` takes all three services; the
live start line names the two topics; the docstring), docstrings in
`opsgen/{__init__,state}.py`. The tables: `sql/source_support_tickets.sql` and
`sql/source_ticket_answer_key.sql` (new; the columns of spec decisions 13 and 14 and
`service_incidents`' options; the answer key's header says it is for the wall and `evaluate`
only), `schemas/support_tickets.avsc` and `schemas/ticket_answer_key.avsc` (new),
`platform-team/modules/developer/statements.tf` (two statements byte-identical to the SQL,
chained after `service_incidents` and before `service_error_rate`; the header's count),
`outputs.tf` (both in `flink_statements`), `main.tf` (the header's count). The lists:
`SOURCE_TOPICS` in `scripts/common/topics.py`, so `uv run reset` empties both topics, and
`SOURCE_TABLES` in `scripts/preprovisioned/provision.py` (eight tables), with the counts in
their docstrings and `scripts/reset.py`'s. `scripts/tuning/sweep.py` takes the fourth list.
Tests: `opsgen/tests/test_tickets.py` (new: every placeholder has a pool; 12/12/8/8 and 4 per
action; at least 4 shouting LOW P1s; each template's labels, by keyword: a HIGH one has a
start time, many customers and exactly its action's cue, and a LOW one never says many
customers; one to three sentences; the rate and mix over 20 hours; an answer key on the same
tick, null action exactly when LOW; the ids, through a restart and from a state file without
counters; a save on every tick with a ticket; tickets on, off or 30 times as many leave every
other record the same; same seed, same tickets; no quiet period; none with `--no-incidents`),
`test_output.py` (the dry-run line, `--show-records checkout`, the summary, the banner),
`test_simulation.py`, `test_engine.py`, `test_deploy_clock.py`, `test_determinism.py` and
`test_incident_records.py` (the fourth list), `tests/test_kafka_io_and_rtce.py` (the Kafka
sink against fake clients: topics, raw keys, timestamps, no registration),
`tests/test_schema_vs_ddl.py` (both pairs; the spec's columns in order; `service_incidents`'
options), `tests/test_platform_team_sync.py` (eight tables), `tests/test_reset.py`,
`tests/test_preprovisioned_readiness.py`, `tests/test_tuning.py`, and
`platform-team/tests/developer_module.tftest.hcl` (both keys; a plan run on both tables'
options). `uv run ops-sim --dry-run --simulate 15 --seed 1`: 63 tickets, the first at 00:54
(P1 7 HIGH and 8 LOW, P2 24, P3 24; ROLLBACK 2, SCALE_OUT 2, INVESTIGATE_UPSTREAM 3). Leaving
out the ticket lines, the banner (which now names the ticket clock) and the closing summary,
the output is the same as issue 02's for that seed line for line, metric values included.

Issue 04 (the ticket output tables, `remediation_decisions.ticket_id`, the lists, reset and
readiness): `sql/sink_p1_tickets.sql` (new; `support_tickets`' seven columns and options, the
5 s watermark included; the header says lab 5.1 writes it, lab 5.2 reads it, and that
read-uncommitted spares the classifier a wait of about a minute for each Flink commit, D-063),
`sql/sink_ticket_triage.sql` (new; the seven ticket columns, then `severity` STRING NOT NULL,
`HIGH`, `LOW` or `INVALID`, `reason` and `raw_response`, with the same options; lab 5.2 writes
it and lab 5.3 reads its HIGH rows), `sql/sink_remediation_decisions.sql` (`ticket_id` STRING,
nullable, as the last column; the comments of `window_end`, or the ticket's `event_time` for a
ticket decision, `agent_name` (`release_agent`, `capacity_agent` or `ticket_responder`),
`trigger` (`HIGH_SEVERITY_TICKET` added), `action` (`SCALE_OUT` from the responder only) and
`target` (a `ROLLBACK`'s version from the release agent, otherwise null); the header: three
agents in four INSERTs, three in 4.3 and one in 5.3, and what a ticket decision holds), the
three `sql/4.3_insert_*.sql` (`CAST(NULL AS STRING)` as the last value, and a header line
saying so). Terraform: `platform-team/modules/developer/statements.tf` (both statements,
byte-identical to the SQL, chained after `remediation_decisions`, `p1_tickets` then
`ticket_triage`, with the model's `depends_on` moved to `ticket_triage`; the
`remediation_decisions` copy; the header's counts and order), its `outputs.tf` (both keys) and
`main.tf` (ten tables), `platform-team/main.tf` (ten tables), `variables.tf` (`flink_max_cfu`
stays 10, and its description names the eight long-running statements: 2.2, 2.5, the three
4.3 legs, 5.1, 5.2 and 5.3), `outputs.tf` (the validation heading said "the two source
tables"), `README.md` (the pool's eight statements, the ten tables, 17 resources per person
and their list, eleven statements `COMPLETED`, 17 to add per new person, the readiness row and
the files table; a new "Updating stacks you built earlier": stop the 4.3 INSERTs, `DROP TABLE
remediation_decisions`, apply again). The lists: `OUTPUT_TOPICS` in `scripts/common/topics.py`
gains `p1_tickets` and `ticket_triage`, so `uv run reset` empties both and `uv run
reset-health` deletes whatever writes them (lab 5.1 and 5.2's INSERTs; the responder's goes
with the other `remediation_decisions` writers) and empties both; `OUTPUT_TABLES` in
`scripts/preprovisioned/provision.py` (ten tables); `scripts/reset.py` (`LAB_AGENTS` gains
`ticket_classifier` and `ticket_responder`; the docstring and next steps name 5.1–5.3),
`scripts/reset_health.py` (the docstring, the help, and a third next step: 5.1, then 5.2's
INSERT once 5.1 has caught up, since it reads from the latest offset, then 5.3's). The checks:
`sql/checks/remediation_routing.sql` (one query, two kinds of row: a window that reached two
metric agents, and a decision that breaks the ticket leg's rules, so `HIGH_SEVERITY_TICKET`
only from `ticket_responder`, with a `ticket_id` and no target, and no `ticket_id` from a
metric agent), `remediation_call_rate.sql` (metric decisions apart from ticket decisions;
`p1_tickets` rows, `ticket_triage` rows and their HIGH verdicts), and their README. ops-sim:
`opsgen/decisions.py` (docstrings only: a ticket decision has every field the engine needs,
so it decodes and matches nothing). Tests: `tests/test_agent_sql.py` (nine columns; each 4.3
INSERT's arity and its null `ticket_id`; the new column and the comments),
`tests/test_schema_vs_ddl.py` (the two tables' columns in order, `support_tickets`' options and
watermark, `severity` NOT NULL with its three values), `tests/test_platform_team_sync.py` (ten
tables; the `depends_on` chain: the five sources, the five outputs in lab order, the model
last), `tests/test_reset.py` (ten topics, four agents, the next steps),
`tests/test_reset_health.py` (five topics; the matcher and the three section 5 INSERTs; the
next steps in lab order), `tests/test_preprovisioned_readiness.py` (ten tables; a missing
`ticket_triage` names the platform team), `opsgen/tests/test_decisions.py` (the registered
schema gains `ticket_id`; a responder row, through the feed, decodes to a checkout
`HIGH_SEVERITY_TICKET` decision and leaves a payments drop expecting the same action
unresolved; a capacity decision with a null `ticket_id` resolves it as before),
`platform-team/tests/developer_module.tftest.hcl` (both keys and 11 statements; a plan run on
both tables' options and on `remediation_decisions`' `ticket_id`). `IF NOT EXISTS` never
changes a table, so `remediation_decisions` is dropped before the apply that recreates it; the
user does both. **Superseded in part by D-073:** `ticket_id` is gone from
`remediation_decisions`, the 4.3 INSERTs and ops-sim's schema, and the routing check's ticket
rows with it; lab 5.3 writes `ticket_decisions`.

Issue 05 (lab 5.1, route the P1 tickets): `sql/5.1_p1_tickets.sql` (new; one INSERT from
`support_tickets` into `p1_tickets`, the seven columns named in `p1_tickets`' order, rather
than `SELECT *`, and `WHERE priority = 'P1'` its only filter; no hint, so it reads from the
table's default, the earliest offset, and replays up to 24 hours of tickets; the header opens
section 5, "A second architecture: support tickets": checkout produces tickets rather than
metrics, the reporter sets the priority and Flink routes on it, so only the P1s reach the
agents and their model calls, and P2 and P3 tickets stay in `support_tickets` with nothing
further done to them; it says to start 5.2's INSERT once 5.1 has caught up, as `reset-health`
does). Tests: `tests/test_sql_pipeline.py` (one statement, from `support_tickets` into
`p1_tickets`; the priority its only filter, with no join; `p1_tickets`' DDL columns, named
bare and in order; no hint, against `support_tickets`' earliest-offset default; the module
docstring names section 5). Nothing else needed the lab: `reset`, `reset-health` and the
call-rate check name 5.1 since issue 04, and Terraform runs no INSERT.

Issue 06 (lab 5.2, the ticket classifier): `sql/5.2_ticket_classifier.sql` (new; `CREATE
AGENT ticket_classifier` on `llm_textgen_model`, with no tools and the existing `WITH`
options; the prompt in the existing order: two labelled lines, `Severity: [HIGH | LOW]` and
`Reason:`; three examples, each an approved template filled in and shown the way the INSERT
shows a ticket, then its answer: a HIGH from "Checkout crawling since the campaign email went
out" (template 6), a plain LOW from "Saved cards not loading for me" (17) and a shouting LOW
from "URGENT!!! DISCOUNT CODE NOT WORKING" (13), each Reason naming how many customers and
whether they can still buy or pay, the shouting one saying it is one customer and checkout
works, whatever the capitals; the role, checkout's service desk triage engineer, told that
every ticket is a P1 and reporters over-prioritise; rule 1, HIGH when many customers cannot
complete checkout or pay right now, then rule 2, LOW for everything else, where capitals,
exclamation marks, "urgent" and the P1 never make a ticket HIGH; strict values; no
apostrophe), `sql/5.2_insert_ticket_classifier.sql` (new; `p1_tickets` from the latest offset,
so a restart never re-classifies old tickets with fresh model calls, and no filter, into
`ticket_triage`: the seven ticket columns, the severity, parsed with 4.3's regex and
`agent_status` handling, `HIGH` or `LOW` and otherwise `INVALID`, the reason with 4.3's regex,
and the raw answer; every P1 is written, LOW ones included, so the wall and `evaluate` see each
verdict, and 5.3 reads the HIGH rows; the input names the id, source, priority, subject and
description, the last two in `COALESCE(…, 'N/A')` because `CONCAT` returns null when any
argument is null). `sql/checks/remediation_call_rate.sql` has counted one classifier call per
P1 ticket since issue 04, so the checks are unchanged. Tests: `tests/test_agent_sql.py` (the
output lines and the allowed answers are per agent: the classifier's Severity and Reason, with
no Action or Target line; an example for each allowed answer; the classifier's examples are P1
templates from `opsgen/ticket_templates.py` filled from their pools, one HIGH, one plain LOW
and one shouting LOW; each Reason names the customers and whether they can buy or pay; the
shouting one is one customer while checkout works; the two rules in order; the INSERT joins
the rules keyed by INSERT file, so the latest offset, the agent called by name, `INVALID` for a
failed or out-of-set answer and the arity against the DDL of the table it writes, while the
filter, the identity columns and the null `ticket_id` stay rules of the three 4.3 legs; it
writes `ticket_triage`'s columns in order, parses the severity as the capacity leg parses an
action and the reason as every leg does, and its input carries the five ticket columns; no
`ESCALATE` in any agent file; the module docstring names section 5).

Issue 07 (lab 5.3, the ticket responder): `sql/5.3_ticket_responder.sql` (new; `CREATE AGENT
ticket_responder` on `llm_textgen_model`, with no tools and the existing `WITH` options; the
prompt in the existing order: two labelled lines, `Action: [ROLLBACK | SCALE_OUT |
INVESTIGATE_UPSTREAM]` and `Reason:`, and the sentence that there is no Target line because
there is never a version or a replica count to give; three examples, each a really-HIGH P1
template filled in and shown the way the INSERT shows a ticket, with a Triage Reason line as
the classifier would write it, then its answer: a ROLLBACK from "Blank checkout page after the
release" (template 2), a SCALE_OUT from "Checkout times out during the flash sale" (5) and an
INVESTIGATE_UPSTREAM from "Payment provider rejecting every payment" (10), each Reason naming
its cue, the release, the load or the provider; none of the classifier's templates (6, 13,
17) is reused; the role, checkout's incident commander, told that every ticket was already
classified high severity by the triage agent, whose reason comes with it, and asked for the
one action that fixes it fastest; rules 1 to 3, ROLLBACK for a release, an update, a deploy or
a new version, SCALE_OUT for slowness or timeouts under heavy load (a sale, a campaign, a peak
or a rush), INVESTIGATE_UPSTREAM for payments failing at a payment provider or gateway;
strict values, from the ticket and the triage reason only; no apostrophe),
`sql/5.3_insert_ticket_responder.sql` (new; `ticket_triage` from the latest offset, `WHERE
severity = 'HIGH'` in a derived table below the LATERAL join, as the error-rate leg reads
`error_status = 'HIGH'`, since 5.2 writes every verdict and there is no high-severity topic;
into `remediation_decisions` with spec decision 17's columns: the ticket's `event_time` as
`window_end`, its `service_name`, `ticket_responder`, `HIGH_SEVERITY_TICKET`, the action
parsed with 4.3's regex and `agent_status` handling, `ROLLBACK`, `SCALE_OUT` or
`INVESTIGATE_UPSTREAM` and otherwise `INVALID`, a null target, the reason with 4.3's regex,
the raw answer and the `ticket_id` last; the input is the classifier's five ticket lines, then
`Triage Reason:`, with the reason, the subject and the description in `COALESCE(…, 'N/A')`;
the header says the decisions table is the 4.3 legs' fan-in table and that the simulator
takes no action on a ticket decision, since D-065 resolves incidents and checkout has none).
`sql/checks/` name 5.3 since issue 04 (`remediation_routing.sql` and the responder's line in
`remediation_call_rate.sql`), and `reset`, `reset-health` and `evaluate` name its agent and
file, so nothing else changed. Tests: `tests/test_agent_sql.py` (the responder joins the
per-agent rules: its Action and Reason lines with no Target or Severity line, an example for
each of its three actions, its allowed answers and no apostrophe; its examples are really-HIGH
P1 templates from `opsgen/ticket_templates.py` filled from their pools, each expecting its
example's action, each with a Triage Reason naming many customers who cannot buy or pay, and
each Reason naming its cue; the three rules in order on their cues; the INSERT joins the rules
keyed by INSERT file, so the latest offset, the agent called by name and written as
`agent_name`, `INVALID` for a failed or out-of-set answer, and the arity, and the filter below
the join now covers the 4.3 legs and 5.3; it is one statement from `ticket_triage` into
`remediation_decisions` whose only filter is the HIGH verdict, its values are spec decision
17's, its action is parsed as the capacity leg's with its three actions, and its input carries
the ticket and the triage reason; only this INSERT writes `HIGH_SEVERITY_TICKET`, and it
writes no other trigger; the module docstring names 5.3). **Superseded in part by D-073:** the
INSERT writes the seven columns of `ticket_decisions`, with no trigger, and only the 4.3
INSERTs write `remediation_decisions`.

Issue 08 (the design's frame and the Issues panels): `scripts/opswall/state.py` (each service
in the snapshot gets `issues`, over the incidents that *started* in the last 10 minutes, so an
incident cut by the chart's left edge is drawn but not counted: `injected`; `detected`, an
owned block and not missed, so a missed incident whose run is still drawn counts as missed
only; `missed`; `medianTimeToDetect`; `medianTimeToRemediate`, start → the first answer of
its blocks, both medians over answered incidents; a ticket service's come from
`_ticket_issues`, zeros until issue 09; the global `summary` and `_summary` gone, nothing else
read them; the docstring), `static/index.html` (the design's header: "Ops wall", "Releases,
incidents and live signals", "Updated hh:mm:ss" and the lamp, Live, Connecting… or
Reconnecting…; one `#rows` container; the summary table, the legend and the Confluent logo
gone), `static/opswall.css` (rewritten: the design's palette, the dotted page, the panels and
their "+" corner marks, a row of a main panel and a 200-px Issues panel that moves below the
row under 1000 px with its four numbers side by side; the chart tokens keep their names on the
nearest new colour, `--metric` `#8B919B`, `--cyan` `#8FB8FF`, `--amber` `#F5B544`, and the
incident boxes take `--crit`, because D-066's purple is nearest the blue detection already
holds; every chart mark is OKLab ΔE ≥ 15 from the others, 15.7 between the line and detection
at the closest; an anomaly turns the main panel's border red), `static/opswall.js` (a row per
service with its Issues panel, durations "6s" and "1m 05s" as the design writes them, "—"
with none; checkout's row hides its chart body; the clock on the 24-hour clock; the summary
code gone; the charts, tooltips, keyboard stops and in-place updates unchanged),
`static/fonts/` (`geist.woff2` and `geist-mono.woff2`, variable 400–700, copied from the
design file's bundle; `LICENSE.md` carries its OFL comment; the three Plex files gone),
`static/confluent-logo.svg` gone (the favicon stays). Tests: `tests/test_opswall_state.py`
(each service's `issues`; remediation is start → answer; a missed incident is missed and not
detected; an open one is injected only; only incidents started in the last 10 minutes; no
global summary; checkout's panel reads zeros; a false alarm counts nowhere; the summary tests
gone), `tests/test_opswall_server.py` (the snapshot's shape). Offline render in headless
Chrome at 1440 and 820 px (`.scratch/checkout-tickets/research/issue08_wall_render.py`): the
frame lands on the design's coordinates, with web-gateway 4 of 4, payments 3 of 4 with "1
missed" (its stand-in agents sat out one incident on purpose) and checkout at zeros; a box's
hover tooltip and a mark's keyboard focus work, and the focused node and the boxes survive the
next snapshots.

Issue 09 (checkout's row: its tickets and agent runs): `scripts/opswall/state.py` (a `Ticket`
per `ticket_id`, filled in from five topics in any order by `apply_ticket`, `apply_p1_ticket`,
`apply_triage`, `apply_answer_key` and `apply_decision`; a record written twice keeps its first
Kafka timestamp, and one without falls back to the ticket's `event_time`; a decision with a
`ticket_id` goes to its ticket and nowhere else, so it never closes a metric block, counts as a
false alarm or sets a metric row's status; each service gets `row`, `"tickets"` for
`TICKET_SERVICES` and `"metrics"` for the others, so the page still holds no service names; a
ticket row gets `tickets` (the newest 5, and `received` over the last 10 minutes), `marks` (the
tickets of the last 2 minutes, `timelineSeconds` 120), `runs` (the classifier's, from the
`p1_tickets` record to the verdict, "High in 4s", and for a HIGH verdict the responder's, from
the verdict to the decision, "Scale out in 6s"; open and "Working 3s" until 30 s after its
start, then ending there as "No answer"; each keyed by lane and ticket, with the subject, the
verdict or action in words and the agent's reason), `openP1` (the open runs' tickets),
`agentsWorking` (their lanes), the status "Agent resolving P1" (`working`) or "Healthy", and
its `issues` from `_ticket_issues`: the really-HIGH P1s created in the last 10 minutes,
detected on a HIGH verdict, missed on LOW, INVALID or no verdict 30 s after the ticket, the
median ticket → HIGH verdict and ticket → the responder's action, whatever it is; `trim()`
drops a ticket 11 minutes after the last thing that happened to it; the docstring),
`scripts/opswall/consumer.py` (ten topics: `support_tickets`, `p1_tickets`, `ticket_triage` and
`ticket_answer_key` from 10 minutes back, the two the labs write with their Kafka timestamps),
`scripts/opswall/app.py` (docstring), `static/opswall.js` (a ticket row from `svc.row`: the
sources, Zendesk and ServiceNow with the design's icons, paths, node, line and ambient dots; the
list, "Tickets" and "N received", the newest 5 styled by priority, each with "ZD-48214 from
Zendesk at 24.11.2026 09:26" in local time; the timeline, with the marks, the Classifier and
Responder lanes and their chips, the bars by key with their labels just left of their start,
each a hover and keyboard stop whose tooltip gives the subject, the verdict or action and the
reason, and "Both agents idle" or "N of 2 agents working"; "Open P1 N" in the header; a ticket
id the previous snapshot didn't have, created in the last 10 s, colours its source by priority,
sends a dot down the path and the line, and fades its row in as the rows slide down, and none
on the first snapshot; the remediate block's title names the ticket), `static/opswall.css` (the
ticket row's layout, colours and animations, the design's; the timeline moves below the sources
and the list under the design's 1320 px; an amber dot for `working`; no animation under
`prefers-reduced-motion`). Tests: `tests/test_opswall_state.py` (the row kind; the list and
`received`; the marks; the classifier and responder runs and their labels, LOW and INVALID
stopping after the classifier; Working, then No answer after 30 s; two runs overlapping in a
lane; a run that ended before the timeline left out; `openP1`, `agentsWorking` and the status;
the Issues numbers; a ticket filling in from its five records in all 120 orders; P2 and P3
listed and marked with no runs; a ticket decision kept out of the metric rows; trimming),
`tests/test_opswall_ingest.py` (ten topics, the lab tables with Kafka timestamps; a record from
each ticket topic through the real Avro path reaches checkout's row), `tests/test_opswall_server.py`
(the ticket row's shape). Offline render in headless Chrome at 1440 and 820 px
(`.scratch/checkout-tickets/research/issue09_wall_render.py`, extending issue 08's, with the
real `Simulation`'s tickets and answer keys, a stand-in classifier wrong on one P1 in twenty
2–6 s after `p1_tickets`, and a stand-in responder answering the expected action 3–8 s after a
HIGH verdict): at a moment with an open run, checkout's columns land on the design's
coordinates, a LOW P1 shows one bar and a HIGH P1 two, the labels, chips, "1 of 2 agents
working" and "Open P1 1" read right, and web-gateway's and payments' rows keep issue 08's boxes;
a bar's hover tooltip and keyboard focus work, and the focused bar survives the next
snapshots. With `--dump` the harness also writes the four ticket tables and the ticket
decisions as JSONL. **Superseded in part by D-073:** a ticket decision comes from
`ticket_decisions`, a fifteenth topic, through `apply_ticket_decision`, and `apply_decision`
is metric only.

Issue 10 (`evaluate` scores the ticket pipeline): `scripts/evaluation/tickets.py` (new; the P1
tickets created in the scored range and found in the answer key; the verdict is the first
`ticket_triage` record's severity, and a ticket with none written by the end of the range plus
30 s is never classified; true severity by verdict, with INVALID and never classified counted
wrong; for really-HIGH tickets classified HIGH, answered or not, the expected action or not, and
INVALID actions; an answer to a really-LOW ticket called HIGH is unexpected, one to a ticket with
no HIGH verdict a routing error, and a target, another agent or another trigger on a ticket
decision is listed; P2 or P3 tickets in `p1_tickets` or `ticket_triage` are leaks; the median
ticket → verdict and verdict → action times, from the Kafka timestamps; acceptance at 95 %, 95 %
and no leaks, `NO_DATA` with no P1 ticket in range, and for the responder until it has
answered), `scripts/evaluation/decisions.py` (`HIGH_SEVERITY_TICKET` → `ticket_responder`, whose
actions are the three; `DecisionRow` reads `ticket_id` and the Kafka timestamp; `score_decisions`
leaves out the rows with a `ticket_id`, so they are never unexpected metric decisions and never
move `counted_from`; the docstring), `detection.py` (docstring), `scripts/common/topic_reader.py`
(`read_topic(..., timestamps=True)` adds each record's Kafka timestamp as `kafka_timestamp`;
`evaluate` reads every table with it, and a dump keeps it), `scripts/evaluate.py`
(`--tickets-topic`, `--ticket-rows` and `--dump-tickets`, and the same for the answer key,
`p1_tickets` and `ticket_triage`; `--rows` or `--ticket-rows` means offline; a missing or empty
ticket table names ops-sim, `sql/5.1_p1_tickets.sql` or `sql/5.2_insert_ticket_classifier.sql`,
and no ticket decisions name `sql/5.3_insert_ticket_responder.sql`; either half runs without the
other's tables, and with no metric rows the tickets set the range by the same rule; the metric
decision half gets the metric decisions alone, so its "read in total" leaves the ticket ones
out; a "Tickets" section after the metric sections, with `--details` listing every wrong verdict
and wrong action with its `raw_response`; the docstring). Tests: `tests/test_evaluate_tickets.py`
(new: the 2×2, INVALID and never classified, the grace, response accuracy, a target, an
unexpected answer, a routing error, a misrouted decision, leaks, the medians, `NO_DATA`, the 95 %
boundaries; through `evaluate.main` with fake reads, the ticket half alone, each missing table's
hint, empty tables, the metric half the same with and without the ticket tables, the dump round
trip with its timestamps and `--details`; `read_topic`'s timestamps over a fake consumer),
`tests/test_evaluate_decisions.py` (a ticket decision is never an unexpected metric decision and
never moves `counted_from`; `from_record` reads `ticket_id` and the timestamp). Offline on dumps
(`.scratch/checkout-tickets/research/issue10_evaluate_dumps.py`, its outputs next to it): the real
`Simulation` (seed 7, 2 h), payments through the AR(1) replica and web-gateway through lab 2.2
with stand-in metric agents fed back, and stand-in ticket agents with one wrong verdict in twenty.
113 P1 tickets in range: the classifier 108/113 (96 %), the responder 51/51, 3 unexpected
answers, no leaks, medians 5.3 s and 5.8 s. The metric half reads the same with and without the
ticket tables: 93/93 incidents detected in time, 96/96 anomalous rows answered, 93/93 actions.
**Superseded in part by D-073:** the ticket half reads `ticket_decisions` into `TicketDecision`
rows, the misrouted and bad-target checks are gone, and `DecisionRow` has no `ticket_id`.

Issue 11 (the docs): `README.md` (the opening paragraph tells three stories with four Streaming
Agents, at about the length it had: web-gateway's bad deploys trip the fixed error-rate
threshold and the release agent rolls them back; payments is watched by ARIMA on latency and
traffic, with the release and capacity agents; checkout sends support tickets from Zendesk and
ServiceNow, Flink routes the P1s, the classifier recovers their real severity into
`ticket_triage` and the responder recommends an action; the release, capacity and responder
agents write `remediation_decisions`, in four INSERTs; the README doesn't describe the wall, so
its new look isn't mentioned), `platform-team/README.md` (`service_metrics` carries a sample a
second for web-gateway and payments only; the Real-Time Context Engine and Lightning sections
are 6–8, since section 5 is now the tickets; the cost paragraph: the metric agents' calls track
incidents, about 45 an hour per developer, and the ticket agents' calls track tickets, about 72
and 36, or 108 an hour; issue 04 had already written the resource list, the 17 resources and
their list, the eleven statements, the pool's eight long-running statements against 10 CFUs, the
readiness row, the files table, and the one "Updating stacks you built earlier" subsection that
drops `remediation_decisions` before the apply). Tests: `tests/test_evaluate_detection.py` (the
echo-tag and end-window tests used a `TRAFFIC_SURGE` on web-gateway; they now use an
`UPSTREAM_DROP` on payments, with the traffic signals flipped). A grep of the tracked tree,
apart from `DECISIONS.md`, `PLAN.md`, `checkpoints/`, `.agents/` and `inspiration/`, finds no
stale "three records per second", "checkout and payments" as the ARIMA pair, `TRAFFIC_SURGE`,
"two agents", "six tables" or "six topics". What it still finds is accurate: the scripts under
`scripts/tuning/research/`, kept as records with their pre-D-068 note; tests and a comment
saying surges are gone; and "two agents" for the two ticket agents on the wall or the two metric
agents in `remediation_routing.sql`. The repo has no markdown link check. A check of the
relative links and anchors in its tracked markdown finds only `PLAN.md` (gitignored) and the
`docs/tracks/PRE-PROVISIONED.md` links, which stay until the walkthrough is written.

Code review (of the merged `checkout-tickets` branch, 2026-11-24): `scripts/evaluation/tickets.py`
(a ticket never classified has no verdict, `TicketResult.verdict` None, so a verdict is only HIGH,
LOW or INVALID and `NEVER` is gone; the counts are unchanged, and `--details` lists such a ticket
as "never classified" rather than "got NEVER"; `TicketTables` moved here from
`scripts/evaluate.py`, and `score_tickets` takes it, the ticket decisions and the range; `INVALID`
comes from `decisions.py`, and `HIGH` and `LOW` stay `evaluate`'s own, since nothing in
`scripts/evaluation/` imports `opsgen`), `scripts/evaluation/decisions.py` (`score_decisions` is
the one place that leaves the ticket decisions out, and its report counts the metric decisions
read, `read`, which `evaluate` prints and checks instead of filtering a second time),
`scripts/evaluate.py` (the acceptance lines' colouring helper is `status_text`, not `verdict`).
ops-sim: `opsgen/simulation.py` (`tick` returns a `Tick` NamedTuple, `metrics`, `deployments`,
`events` and `tickets`, and the tests that took one field by index or unpacked one name it),
`opsgen/tickets.py` (each source is one row of `SOURCES`, a `Source` with its code, name, first
number and id format, in place of the constants, `SOURCE_NAMES`, `FIRST_NUMBERS` and `ticket_id`'s
if/else; the draws and ids are unchanged, `ops-sim --dry-run --simulate 15 --seed 1` prints issue
03's 63 tickets), `opsgen/sinks.py`. `scripts/reset.py`: `--keep-source` keeps the generator state
file, the whole of it. Everything in the file numbers past what the kept source topics hold, the
incident counter (D-046), each service's highest version (D-067) and the two ticket counters, so
deleting it, or any part of it, would let the next ops-sim reuse incident ids, versions and ticket
ids next to the old ones; a plain `reset` empties those topics and still deletes the file
(docstring, help, and the line it prints). `scripts/preprovisioned/provision.py` takes
`SOURCE_TABLES` and `OUTPUT_TABLES` from `scripts/common/topics.py` (it runs under `uv run deploy`
and already imports `scripts.common`). The wall: `scripts/opswall/state.py` builds a ticket row
with its own function, `_ticket_row`, and a metric row with `_metric_row`, each with only what the
page draws for it, so checkout's row no longer carries `charts`, `groundTruth`, `blocks`,
`metrics`, `deploys` or the version fields (issue 02's `charts: []` with them). The snapshot
carries what the page worked out or declared again: each lane's name and state, Working or Idle,
and `agentsText`, "Both agents idle" or "1 of 2 agents working" (the page counted the open runs'
lanes and wrote "of 2"); `sources` and each listed ticket's `sourceName`, from opsgen's table; the
Issues medians in words, `medianTimeToDetectText` and `medianTimeToRemediateText`, by `_dur_words`,
which now rounds a half up, as the page's `issueDur` did; and `actionWords`, one table for the
responder's bars and the metric rows' tooltips, which now say "roll back" as the bars do (the
page's own table said "Rollback"). The wall takes `HIGH` and `LOW` from `opsgen.tickets`, as it
takes the services from `opsgen.services`, and has one `INVALID`. Time to remediate is spec
decision 29's, the first block's time to detect plus its time to answer: it took the earliest
answer of any block, so a later block answered sooner shortened it. While the first block waits
unanswered (until it is answered, or removed 30 s after its last detection), that sum is undefined,
so it runs to the first answer, as before. `static/opswall.js` draws all that, and its `issueDur`,
`ACTION` table, source and lane names and lane-state logic are gone; `static/opswall.css` colours
checkout's status text with its dot, amber for "Agent resolving P1" and green for "Healthy" (spec
decision 35), and a metric row's "Healthy" stays grey (a `ticket-row` class on the row). The labs:
`sql/5.3_insert_ticket_responder.sql` labels the classifier's reason `Classifier said:` instead of
issue 07's `Triage Reason:`, which holds `Reason:`, so an answer that echoed its input would have
had the classifier's reason stored as its own; the prompt's examples and role say the same
(`sql/5.3_ticket_responder.sql`), and the INSERT's header says why. `sql/5.1_p1_tickets.sql`,
`2.2_service_error_rate.sql` and `2.5_service_health.sql` say "then run" where they said "then
Run"; `statements.tf` copies none of them, so Terraform is unchanged. This entry: the Measured
fresh-start figure from the re-run on the merged tree, and the ticket decisions' Kafka timestamp
under Pending (also in the spec's Pending and issue 12's checks). Tests:
`tests/test_evaluate_tickets.py` (never classified is a None verdict, and `--details` names it in
the report's words), `tests/test_reset.py` (`--keep-source` keeps the state file byte for byte),
`tests/test_opswall_state.py` (remediation is the first block's detect plus answer when a later
block is answered sooner, and start → the first answer while the first block waits; a ticket row's
fields and nothing of a metric row's; the lanes and `agentsText`; the sources and `sourceName`; the
medians in words, "1m 05s" and a half rounding up; `actionWords`; the orphan-incident trim test on
web-gateway), `tests/test_opswall_server.py` and `tests/test_opswall_ingest.py` (the new fields),
`tests/test_agent_sql.py` (no INSERT's input label holds a label its answer is parsed by; the
responder's examples and input use `Classifier said:`), and the opsgen tests on `Tick`'s field
names. Offline render with issue 09's harness at 1440 and 820 px (`review-fix-wall-*.png` next to
`issue09-wall-*.png`): at issue 09's moment (seed 4, found after 186 s), the same rows, lists,
bars, labels and Issues numbers as `issue09-wall-*.png`, checkout's "Agent resolving P1" now amber,
web-gateway's "Rolled back" green and payments' "Healthy" grey as before; the chips, "1 of 2 agents
working", the sources' names and a bar's tooltip come from the snapshot, and hover and keyboard
focus work. `uv run evaluate` on `research/issue09-dumps/`: classifier 62/65, responder 29/29, 2
unexpected answers, no leaks, as before. **Superseded in part by D-073:**
`score_tickets(tables, range_from, range_to)` finds the decisions in `TicketTables`, and
`score_decisions` has no ticket rows to leave out.

`opswall-redesign` issue 02 (web-gateway's row: the design's deploy row), decided with the user in
a grilling session on 2026-11-24 (Q1–Q16, which also settled issue 03), resolving issue 01:
`scripts/opswall/state.py` (every row's chart, checkout's timeline included, shows the last
2 minutes, `CHART_SECONDS`, which the snapshot carries once as `chartSeconds` in place of
`axisSeconds` and checkout's `timelineSeconds`; `AXIS_SECONDS` is now `HISTORY_SECONDS`, the
10 minutes the state keeps, the Issues panel counts and the consumer reads back, and the blocks,
incidents and status are still worked out over it, so what has left the chart still counts; a
metric row's kind is `"releases"` for the row with the errors chart; `ServiceState.version` is
kept again from every `service_deployments` record, heartbeat included, and a releases row
carries it and `releases`, the newest 5 DEPLOYs of the last 10 minutes with their `deployedAt` and,
once a ROLLBACK left their version, `rolledBackAfter` and its words, and their `count`;
`previousVersion`, `lastChange`, `secondsSinceDeploy` and the three `ServiceState` fields behind
them are gone, since nothing read them), `scripts/opswall/consumer.py` (the renamed constant),
`static/opswall.js` (web-gateway's row: the laptop, the line with its ambient flow and the Releases
list on the left, "Running v 3.4.2" in the header, the errors chart on the right; a new release
lights the laptop, sends a packet down the line and pushes its row in with the design's fade, and
a rollback replays the fade on its row, which turns accent with "rolled back after 12s" on a second
line; every chart takes the design's chrome: a title with the latest second's value, plots of
200, 112 and 64 px, the dashed grid, `#ECEDEE` lines over a 5 % area, traffic in blue, "Latency,
mean" for the design's "p95"; the errors chart labels 100 %, 50 % and lab 2.2's 25 % on the plot,
a log chart its range in its title line; a deploy line is the design's deploy marker, accent and
dashed with its version, a rollback grey with "rollback" on its other side, versions placed first
and a label that fits nowhere hidden; one axis, "−2m … now", for every row), `static/opswall.css`
(the design's shared pieces, `flow-body`, `src-box`, `flow-line`, `list`, under checkout's row
too, and the releases row's styles; a hidden chart body stays hidden). Tests:
`tests/test_opswall_state.py` (the running version, heartbeat included; no leftovers; the 2-minute
chart against the 10-minute Issues panel; an open block from before the chart; the Releases list,
its count, a rollback's match and one whose deploy is older than the list; the incident scenarios
moved onto the 2-minute chart), `tests/test_opswall_ingest.py` (a live deployment record reaches
the version and the releases) and `tests/test_opswall_server.py`. Offline render at 1440 and
820 px with checkout's feeder (`.scratch/opswall-redesign/research/issue02-wall-*.png`):
web-gateway's row lands on the design's columns, two rolled-back releases read in accent, the
chart shows the bad deploy's box, its version and the answer, checkout's row is as before, and
hover and keyboard focus work.

`opswall-redesign` issue 03 (payments' row: the design's aggregate row). The design's row shows
5 s windows, p95 latency and five sub-services, none of which exist in our data, so the grilling
of 2026-11-24 made it one node, Flink's 10 s windows and the mean: `scripts/opswall/state.py` (a
`HealthRow` keeps its whole record, times in epoch seconds, the newer record for a window winning
and the first detection kept; payments' row kind is `"windows"`, carrying `windowSeconds`, 10, and
`windows`, the newest 7 `service_health` windows with their record and `flags`, each status
column that flags the window after the column it judges, `JUDGED`, and the count flagged in the
last 10 minutes; every metric row now carries its deploy marks, so payments' bad deploys and
rollbacks reach its charts, which settles issue 01's last question), `static/opswall.js`
(payments' row: one "payments" source box with the design's chip icon, its ambient flow into the
Σ box of the window, a line on to "Aggregated records" with "N flagged in 10 min"; each line is the
record's JSON with its own names, `avg_latency_ms`, `traffic_count`, `version`, `window_end`,
`latency_status`, `traffic_status`, cut at the panel's width, its tooltip the whole record; a
flagged status and the value it judges are accent and bold, the value first so it shows on a
line cut short, and the line is tinted; a window the page hasn't seen flushes the box and starts
its 10 s fill again, sends a packet out and pushes its line in, the arrival being the trigger,
and on the first snapshot the fill starts where the newest window's detection left it; "Window
10s" in the header; only a row's top chart labels its deploy lines, as the design labels its
latency markers; the design rows share one body builder), `static/opswall.css` (the row's styles
and the design's fill, flush, out and push animations). Tests: `tests/test_opswall_state.py` (the
newest 7, a whole record in its order, a window written twice, the flags and the flagged count,
only the windows row carries windows, payments' deploy marks, the row kind) and
`tests/test_opswall_ingest.py` (the dumped `service_health` rows reach the records whole). Offline
render at 1440 and 820 px with issue 02's harness, `--row windows`, its feeder writing all 19
columns of `2.5_service_health.sql` from the ARIMA replica
(`.scratch/opswall-redesign/research/issue03-wall-*.png`): payments' row lands on the design's
columns, a bad deploy's window reads `"avg_latency_ms":895.3` in accent on a tinted line, its
tooltip lists the 19 columns, the latency chart labels the deploy and the rollback and the
traffic chart draws their lines, and the other rows are as in issue 02's render.

Amends D-032, D-034, D-040, D-043, D-046, D-050, D-056, D-058, D-059, D-060, D-061, D-065, D-066
and D-067.

**Partly superseded by D-072.** One agent per use case. The capacity agent is renamed
`health_agent` and answers every payments anomaly, latency included, with `ROLLBACK`,
`INVESTIGATE_UPSTREAM` or `OBSERVE`; the payments latency `ROLLBACK` example moves to it from
the release agent, which answers web-gateway's error-rate breaches alone. Lab 4.3 is two
INSERTs, one per use case, rather than three legs.

**Partly superseded by D-073.** One decisions table per use case: the ticket responder writes
`ticket_decisions`, and `remediation_decisions` is back to its eight columns, without
`ticket_id`.

**Amended by D-074.** checkout's "Tickets and agent runs" (spec decision 34) is redrawn on the
security row's timeline, one SVG renderer for both rows: the lane names and their chips in a
gutter, a diamond and a two-line pill per P1 ticket, a tick per P2 or P3, both lanes accent, one
arrow down for the handoff, and no labels in the bars or words above the chart.

**Partly superseded by D-076.** `ticket_answer_key` is gone: `answer_key` holds a record for
each truly HIGH ticket, always a P1, with its expected action, and a ticket with no record is
LOW. The wall reads that one topic, and `evaluate` scores every P1 ticket in range, LOW without
a record. `ticket_decisions` is an upsert table keyed by `(event_time, ticket_id)`.

**Partly superseded by D-089.** Two SLA lanes, both built in 5.1. `p1_ticket_classifier` (the
old `ticket_classifier`) takes the P1s and `non_p1_ticket_classifier` the P2 and P3 tickets.
Each reads `support_tickets` itself and writes every verdict to `ticket_verdicts`, and a 5.2
router sends HIGH and INVALID to `ticket_triage` and LOW to `ticket_backlog`. `p1_tickets` and
the old 5.1 are gone. A tenth of the P2 and P3 tickets are really HIGH, so `answer_key` holds P2
and P3 outages too. `evaluate` scores each lane, the non-P1 lane's outages caught and the
routing, where it checked the filter's leaks. The wall reads `ticket_verdicts` where it read
`p1_tickets` and `ticket_triage`, and draws three lanes: "P1 classifier", "Non-P1 classifier"
and "Responder". It says "Open tickets" and "Agents on tickets" (`openTickets`) where it said
"Open P1" and "Agent resolving P1" (`openP1`).

### D-069 · DECISION · A demo environment: the platform team's Terraform starts the labs' statements behind `deploy_labs`
**What.** Showing the finished pipeline meant starting the labs' twelve statements by hand,
as in the live checks (`.scratch/checkout-tickets/issues/12-live-check.md`, "Start the
statements"). D-051 removed `reset --with-labs` and left open whether anything replaces it.
**Options.** (a) A `uv` command that submits the `sql/` files with the presenter's card.
(b) The platform team's Terraform, behind a switch that is off by default.
**Choice.** (b), decided with the user in a grilling session on 2026-11-25.
- `deploy_labs`, a root variable that defaults to `false`, adds the labs' 12 statements to
  every developer stack in the apply: the INSERTs of 2.2 and 2.5, the two agents of 4.2, the
  three 4.3 legs, 5.1, then 5.2 and 5.3 (each its agent, then its INSERT). They continue
  D-037's chain after the model, in lab order. A demo stack has 29 resources.
- It is for a demo environment only, in its own state: a `demo` workspace with its own
  `demo.tfvars` and one email. The workshop's apply never sets it, because attendees write
  these statements (D-050), and the switch covers every environment in the apply.
- The statements are copied into heredocs from `sql/`, from each statement's first line, and
  `tests/test_platform_team_sync.py` checks them character for character, because the agents'
  prompts are multi-line strings. The tables are still compared with whitespace normalized.
- The agents keep a plain `CREATE AGENT`, as in `sql/`. Confluent's docs now list `CREATE AGENT
  IF NOT EXISTS`, against D-051's "no `IF NOT EXISTS`". That is untested live, and it would
  make the copies differ from what attendees type.
- Everything runs as `principal_id`, like the tables. The developer's own key only exists
  after `uv run deploy`.
- Only on empty topics: in the apply that creates the environment, or right after `uv run
  reset`. The agent INSERTs read from the latest offset, 2.2, 2.5 and 5.1 replay their
  sources, and `depends_on` waits only until the statement before is RUNNING, not until it
  has caught up. Over existing data, the agents would call the model for every replayed
  anomaly and P1.
- Starting over: stop ops-sim, `uv run reset`, then an apply with `-replace` on the four
  `create_*_agent` statements, then start ops-sim. Their completed statements stay in state,
  so only `-replace` runs them again. The INSERTs that `reset` deleted drop out of state and
  come back on their own. `reset-health` and an apply would not do: the sources would replay
  through the agents.
**Why.** The other eleven Flink statements are already the platform team's Terraform, and
the presenter runs `uv run deploy` and starts ops-sim either way, so a `uv` command saves no
step. Terraform's costs were accepted for a short-lived demo environment: 12 more copies of
the SQL, a separate state for the demo, eight long-running INSERTs owned by a person, a
replaced statement for every SQL change, and the `-replace` on a restart.
**Not checked live.** A demo apply, the restart's `-replace`, and whether deleting a completed
`CREATE AGENT` statement leaves the agent (assumed, as for the tables).
**Impact.** `platform-team/variables.tf` and `main.tf` (the switch, passed to the module);
`platform-team/modules/developer/statements.tf` (12 resources with `count = var.deploy_labs ?
1 : 0`), `variables.tf`, `outputs.tf` (`flink_statements` lists the labs' statements when they
exist) and `main.tf`; `terraform.tfvars.example`; `platform-team/README.md` ("A demo
environment"); `tests/test_platform_team_sync.py` (the exact copies, the switch, the chain);
`platform-team/tests/developer_module.tftest.hcl` and `environments.tftest.hcl` (none without
the switch, all twelve with it, in every environment).

Amends D-051 (its open question) and D-068 ("Terraform runs no INSERT", now true only
without `deploy_labs`).

**Amended by D-070.** `deploy_labs` starts 17 statements: section 6's five follow 5.3's
`INSERT`, in lab order (6.1, lab 6.2's connection and then its tool, 6.3's agent, 6.4). The
connection's endpoint is a new root variable, `patch_agent_url`, in place of 6.2's placeholder,
the one place a copy differs from its file; a plan with `deploy_labs` and no URL fails. A demo
stack has 39 resources, and starting over replaces seven statements: the five agents, the
connection and the tool.

**Amended by D-076.** Terraform runs one INSERT in every environment, `deploy_labs` or not: the
platform's progress INSERT, which keeps the running score in `progress`. Starting over still
replaces the same seven statements; the progress INSERT, which `reset-all` deletes, comes back
with the apply like the labs' INSERTs, so the plan adds 17 (not checked live).

**Amended by D-084.** The demo is no longer a `demo` workspace of the per-developer root: it is
its own root, `platform-team/demo/`, and the per-developer root has no `deploy_labs`.

### D-070 · DECISION · Code security incidents: a Streaming Agent that calls an external agent over A2A
**What.** The workshop shows Streaming Agents that only reason over their input. It should
also show one that calls an agent running somewhere else and waits for its answer: the
hierarchical pattern of the user's `dimi-vo/multi-agent-architectures` repo
(`hierarchical-workflow`), where a Flink agent calls LangGraph agents over A2A. Spec:
`.scratch/code-security-incidents/spec.md`.
**Options.** Decided with the user in a grilling session on 2026-11-26 (four rounds). The
branches that mattered:
- The external agent on each participant's laptop behind a tunnel they open, or one shared
  agent. → On each laptop; the presenter's machine and URL are the fallback on the day.
- What the Streaming Agent checks: whether the vulnerable package ships and is used (free
  text), a fixed version existing, known exploitation (KEV/EPSS), or production exposure. →
  The free text. The other three are field checks a `WHERE` can do, so they need no model.
- One agent that calls the tool and waits, or a decision stage and a separate call stage. →
  One agent.
- The external agent with a small local model, or none. → None for now: a LangGraph graph
  whose one node is a function. A model can come later without changing the Flink side.
- How the wall learns the external call's start and finish: in the reply, copied by our
  agent into its answer (a); a Kafka record the external agent writes (b); a local file the
  wall reads (c). → (a). It works the same in the fallback, where (b) and (c) would lose the
  external bar on the participants' walls.
- The decisions in `remediation_decisions`, or a table of their own. → Their own: every
  reader of `remediation_decisions` would misread them (the wall routes any `ticket_id` to
  checkout and drops unknown services; `FIX_ACTIONS` keys a label dict; `evaluate` counts
  unknown agents as misrouted). **Amended by D-073:** the ticket decisions got their own table
  too, so no `remediation_decisions` row has a `ticket_id` any more.
**Choice.**
- **Story.** `ops-sim` streams CVE scan findings for River Shop's repositories into
  `cve_scans`, about 4 a minute on their own clock, with a `cve_answer_key`. Lab 6.1 keeps
  CVSS ≥ 9.0 in `critical_cves`. Lab 6.3's `security_agent` reads the scanner's sentence and
  answers `PATCH` or `DISMISS`. On `PATCH` it calls `patch_agent_tool` (lab 6.2) with one
  fixed line, `PATCH <repository> <cve_id> <package> <installed_version> -> <fixed_version>`,
  waits, and copies the reply into a `Patch:` line. Lab 6.4 writes `patch_decisions`, with
  the commit and the patch's start and finish parsed out of that line. **Superseded in part by
  D-076:** `cve_answer_key` is gone; each critical finding has a record in `answer_key`, with
  `service_name` `code-security`, and `patch_decisions` is an upsert table keyed by
  `(event_time, finding_id)`.
- **`patch_agent`** is started with `uv run patch-agent --public-url <tunnel URL>`: a
  LangGraph graph with no model, served over A2A by `a2a-sdk` (the latest release), in the
  main dependencies. It waits 4–10 s, then answers "Patched … in commit <7 hex digits of the
  request's SHA-1>, started …Z, finished …Z", or echoes a request it can't parse. It accepts
  any credentials, prints each call, and prints lab 6.2's SQL with its URL filled in, since
  `ALTER CONNECTION` can't change an endpoint.
- **Section 6**, "A third architecture: code security incidents". RTCE and Lightning move to
  sections 7–9, as they moved to 6–8 when the tickets became section 5.
- **`patch_status`** is derived by the INSERT: `PATCHED` with a commit, `FAILED` for a
  `PATCH` without one, `N/A` otherwise. The agent is never asked to invent a commit.
- **Agent settings.** Its own `WITH` block: `max_iterations` 3, `request_timeout` 60. The
  tool: `request_timeout` 30 and `max_retries` 0, since a retry would patch twice. That keeps
  one decision under the wall's 60 s give-up.
- **The model** is `llm_textgen_model`. Confluent's docs don't say that a Confluent-hosted
  model can call tools, so a live smoke test comes first; if it fails, a Bedrock connection
  model, as in the multi-agent repo, is brought back to the user before anything builds on it.
- **The wall** gets a fourth row, "Code security incidents", at the bottom: a laptop with
  "git" under it, a stream with a dot per finding, a "Scan findings" list (repository and
  score), and a timeline with a "Security agent" lane and an external lane, dashed, in its
  own colour, chipped "External · LangGraph · A2A". Our bar is hatched while it waits on the
  patch agent. It reads "Patch agent unreachable", in red, for a `FAILED` patch and for an
  `INVALID` whose answer starts "Exception while initializing A2A client", which is what a
  stopped patch agent gives: Flink fails at its agent card before the model answers, so lab 6.4
  can't write `FAILED` for it. Any other `INVALID` reads "Invalid answer". Its Issues panel
  scores against `cve_answer_key`, in spec decision 26's words: critical findings, right
  decisions, missed ones (wrong, `INVALID`, the unreachable ones among them, or none within 60 s
  of lab 6.1's record, so a right one that comes later too), and the median times to decide and
  to patch. **Superseded in part by D-076:** it scores against the code-security records of
  `answer_key`.
- **Terraform** creates the four tables and turns RTCE on for `patch_decisions`
  (`confluent_rtce_topic`). `remediation_decisions` stays a Console step for attendees, as in
  the reference workshop. Section 6 joins `deploy_labs`, with a `patch_agent_url` variable.
- **`reset`** drops `security_agent`, then the tool, then the connection (all three take
  `IF EXISTS`), and empties the four topics.
- **Deferred.** `evaluate` scoring for the findings, and which tunnel the lab recommends.
**Why.** It shows the A2A pattern on a story that needs a model (free text decides, not a
score), keeps the four tuned agents and their readers untouched, and keeps the external side
trivial, since the showcase is the call, not what the external agent can do.
**Not checked live.** Issue 02's smoke test (2026-11-26: a throwaway agent on
`llm_textgen_model` with `patch_agent_tool` and a one-line prompt, `patch-agent` behind a
cloudflared quick tunnel) answered the first questions. A Confluent-hosted model calls an A2A
tool, and that agent copied the reply exactly, `→` included. Flink fetches the card at the
connection's endpoint plus `agent_card_path` on every call, then posts `message/send` (A2A 0.3)
to `/`, with Basic auth from the connection's username and password on both, and never used the
card's `http://localhost:8001/` interface. A stopped patch agent fails at the card fetch, before
the model answers, so the whole agent call's answer is Flink's error alone ("Exception while
initializing A2A client for agent: … ERROR: Failed to obtain agent card: 502"), which lab 6.4
writes as `INVALID` and `N/A`, not `FAILED`. Still unchecked: whether `security_agent`, with its
own prompt and three lines, copies the reply exactly; whether `message/send` goes to the card's
URL or the connection's endpoint (the same host there); whether a stopped patch agent fails
`DISMISS` findings too, as the error's place suggests, with which `agent_status` and after how
long; whether `patch_decisions` records get their Kafka timestamp when written (D-068's
Pending, again).
**Impact.** Filled in by the issues under `.scratch/code-security-incidents/issues/`.

Issue 01 (`uv run patch-agent` and lab 6.2's SQL): `pyproject.toml` (`a2a-sdk[http-server]>=1.3.1`
and `langgraph>=1.2.24` in the main dependencies, the latest releases on 2026-11-26, and the
`patch-agent` script; `uv.lock` is refreshed but stays untracked). `scripts/patchagent/` (new):
`reply.py` (the contract, with no I/O: `REQUEST`, the request line's five fields, matched whole,
with surrounding whitespace and a trailing full stop tolerated and the CVE id in its `CVE-` form;
`commit_for`, the first 7 hex digits of the request's SHA-1; `format_reply`, "Patched
CVE-2026-41234 in checkout: bumped urllib3 1.26.4 → 1.26.18 in commit …, started …Z, finished
…Z" in UTC with milliseconds, or "Patched (<request>) in commit …" with the text echoed on one
line; `REPLY_COMMIT`, `REPLY_STARTED` and `REPLY_FINISHED`, one numbered group each and nothing
Java's regex lacks, for issue 07 to test lab 6.4 against), `graph.py` (a `StateGraph` with one
async node, `patch`, which draws a delay between `--min-delay` and `--max-delay`, 4 and 10 s by
default, streams it on LangGraph's custom stream, sleeps, and writes the reply; a comment says a
model node can replace it without changing the A2A side), `executor.py` (an a2a-sdk 1.3.1
`AgentExecutor`: the task goes submitted, working with "patching… N s", then completed with the
reply as its `result` artifact, as the multi-agent repo's executor does; an empty request is
refused as invalid params), `app.py` (the agent card, "Patch Agent" with one skill, "Patch a
vulnerable dependency", text in and out, its description giving the request line, and the
`--public-url` interface before `http://<host>:<port>/`, both JSON-RPC and A2A 0.3 as in the
multi-agent repo, so the 0.3 card's `url` is the tunnel; the JSON-RPC route at `/`, with 0.3's
method names kept on beside 1.0's; no authentication; at start-up, lab 6.2 with the endpoint
filled in, or a warning, the file as written and a line saying a tunnel is needed; a block per
call: the time, the request, "patching… N s", the reply; `--verbose` adds a line per HTTP request
with its method, path, JSON-RPC method and the Authorization header's scheme, never its value;
`--port` 8001 and `--host` localhost; a public URL without a scheme, a negative delay and delays
out of order are refused). `sql/6.2_patch_agent_tool.sql` (new; `CREATE CONNECTION
patch_agent_connection` of type `a2a` with the endpoint `<your patch-agent URL>` and `workshop`
as username and password, then `CREATE TOOL patch_agent_tool` with the card's path, a 30 s
timeout and no retries; the header opens no section and says what the two make, to run them one
at a time, to start `patch-agent` first, a marked `TODO (tunnel)`, that nothing checks the
credentials, why there are no retries, and that a new tunnel URL means dropping the tool and the
connection and creating both again, since `ALTER CONNECTION` changes only credentials). Tests:
`tests/test_patch_agent.py` (new, offline: the request line and its fields, free text rejected;
the commit; the reply both ways, its times in UTC, and the three regexes reading it back with the
finish not before the start; the graph with the delays at 0, and its delay within its bounds;
the server in-process, delays at 0: the card lists the public URL first, a send-message call
completes with the reply as its `result` artifact on A2A 1.0's `SendMessage` and on 0.3's
`message/send`, any basic-auth header or none is accepted, an empty request is refused, each call
prints its block, `--verbose` prints the scheme alone; the printed SQL is the file with only the
placeholder replaced; lab 6.2's two statements and their options, no stray apostrophe, the
placeholder once, no section opened and the tunnel TODO; the CLI's defaults and refusals). A
local `uv run patch-agent --min-delay 0 --max-delay 0` answered `curl` on both routes, and with
the default delays one call took 9.5 s. `platform-team/` is unchanged: section 6 joins
`deploy_labs` in issue 08.

Issue 03 (the finding generator: templates, the scan clock, the answer key, the two source
tables): `opsgen/finding_templates.py` (new; 20 templates as data, each a `FindingTemplate` with
an expected action, a `DISMISS` reason, the repositories it may name and the scanner's sentence:
6 `PATCH`, naming only web-gateway, checkout or payments, where the package is a runtime
dependency of the deployed service and the vulnerable code is called; 6 `DISMISS`, 2 each for
`dev_only` (test or build tooling only), `archived` (storefront-legacy only) and `not_called`
(shipped, no call to the vulnerable function); 8 ordinary findings in any of the five
repositories; no sentence says "patch" or "dismiss" or holds an apostrophe; the `Advisory` pools,
6 critical and 6 ordinary, each a fictional `CVE-2026-4xxxx` on a real package with its installed
and fixed versions, its vulnerable function and what the flaw does, the two pools sharing no CVE
so a CVE is critical everywhere or nowhere, and `CVE-2026-41234` being the patch agent's urllib3
example; the `{calls}` pool; `fill`, which draws the advisory, the other placeholders and the
repository in sorted name order and returns the finding's columns), `opsgen/findings.py` (new;
`ScanClock`: Poisson(1/15) a tick, 30 % critical, half of those `PATCH` and the rest `DISMISS`
with the three reasons equally, CVSS 9.0–10.0 for a critical finding and 4.0–8.9 otherwise, one
decimal, drawn in a fixed order; one id counter, `SCAN-000001` on, a `cve_scans` record and a
`cve_answer_key` record per finding, both stamped with the tick; off with `--no-incidents`),
`opsgen/simulation.py` (the clock on `Random(seed + 4)`, which nothing else used; `Tick` gains a
fifth list, `findings`; `state_snapshot` saves `next_finding_number`, and a state file without it
starts at 1; the class docstring lists the five generators), `opsgen/driver.py` (findings go to
the sink; a tick with a finding saves the state; `--simulate` prints a line per finding and ends
with `# findings: N in M min, X a minute` and the critical ones by expected action, or `#
findings: off (--no-incidents)`; the banner adds `findings: 1/15s critical=30% PATCH=50%`, and
reads `no incidents, no tickets, no findings`), `opsgen/sinks.py` (`DryRunSink.emit_findings`:
the `cve_scans` and `cve_answer_key` stream tags and the console line `FINDING  SCAN-000001
9.4  checkout  CVE-2026-41234  urllib3 1.26.4 -> 1.26.18  [truth: PATCH]`, or `[truth: not
critical]`), `opsgen/kafka_io.py` (`FINDINGS_TOPIC` and `CVE_ANSWER_KEY_TOPIC`, their serializer
contexts, `emit_finding`, `emit_cve_answer_key` and `emit_findings`; raw-string keys, `repository`
and `finding_id`; schemas looked up, never registered), `opsgen/cli.py` (the live start line
names the two topics; the docstring; no new flags, so `--show-records` shows no findings),
docstrings in `opsgen/{__init__,state}.py`. Every caller that unpacked `Tick`'s four lists takes
the fifth: `scripts/tuning/sweep.py` and the opsgen tests, with `emit_findings` on their recording
sinks. The tables: `sql/source_cve_scans.sql` and `sql/source_cve_answer_key.sql` (new; the
columns of spec decisions 8 and 9, `cvss_score` a `DOUBLE`, every column commented, and
`support_tickets`' options, bucket and 5 s watermark; the answer key's header says it is for the
wall and `evaluate` only), `schemas/cve_scans.avsc` and `schemas/cve_answer_key.avsc` (new),
`platform-team/modules/developer/statements.tf` (two statements byte-identical to the SQL,
chained after `ticket_answer_key` and before `service_error_rate`; the header's counts, 13
statements and 19 resources, 25 and 31 with `deploy_labs`), `outputs.tf` (both in
`flink_statements`), `modules/developer/main.tf`, the root `main.tf` and the root `outputs.tf`'s
validation text (twelve tables). The topic lists, `reset` and the readiness check are issue 04's;
the platform-team README's counts are issue 11's. Tests: `opsgen/tests/test_findings.py` (new:
6/2/2/2/8 by category; the five repositories; `PATCH` and `not_called` naming only the three
services, `archived` only storefront-legacy, ordinary ones any; every placeholder has a pool and
every template fills with none left over, its columns the advisory it names; the same seed fills
the same; fictional unique CVE ids, each fixed version above its installed one, the spec's
urllib3 example; no "patch", "dismiss" or apostrophe; one or two sentences; each critical
template's cues by keyword, shipped and called for `PATCH`, shipped and not called for
`not_called`, dev or build tooling for `dev_only`, archived for `archived`, and no advisory or pool
value adding one; the rate, the critical share and the `PATCH` share over 20 hours, and the three
reasons about a third each; the scores' ranges and both ends; one answer key per finding on the
same tick, null exactly when not critical; ids from `SCAN-000001`, increasing through a restart
from the state file, saved on every tick with a finding, and from 1 with a pre-D-070 state file;
findings on, off or 30 times as many leave metrics, deploys, incidents and tickets as they were;
the clock on `seed + 4`; the same seed gives the same findings; `--no-incidents` gives none),
`opsgen/tests/test_output.py` (the dry-run records and console lines, a live tick sending both
streams with the DDL's columns, `--show-records` changing nothing for findings, the `--simulate`
lines from the first minute, their summary, the banner, and both clocks off with
`--no-incidents`), `opsgen/tests/test_tickets.py` (tickets on, off or many leave the findings
too), `tests/test_kafka_io_and_rtce.py` (a finding to `cve_scans` keyed by its repository and its
answer key to `cve_answer_key` keyed by its id, never registering), `tests/test_schema_vs_ddl.py`
(both pairs, the columns in order, `support_tickets`' tail, every column commented and the answer
key's header), `tests/test_platform_team_sync.py` (`COPIED_TABLES`, twelve tables, the chain), and
in `platform-team/tests/` the counts (13, 25) and a plan run on the two tables' options.
`uv run ops-sim --dry-run --simulate 15 --seed 1` gives 63 findings, 20 critical (13 `PATCH`, 7
`DISMISS`), and leaving out the finding lines, the banner and the closing summary, the same output
line for line as the branch's base. The templates wait on the user's approval (issue 03's
Comments) before issue 06 takes its examples from them.

Issue 04 (`critical_cves`, `patch_decisions`, RTCE, the topic lists, reset, reset-health and
readiness): `sql/sink_critical_cves.sql` (new; `cve_scans`' nine columns and the WITH block,
bucket and 5 s watermark of `p1_tickets`, which are `support_tickets`'; the header says lab 6.1
writes it, lab 6.4 reads it, that a score under 9.0 in it is a filter leak, and that
read-uncommitted spares the security agent a wait of about a minute per finding, D-063),
`sql/sink_patch_decisions.sql` (new; the finding's `event_time`, `finding_id`, `repository`,
`cve_id` and `cvss_score` `DOUBLE`; `action` STRING NOT NULL, `PATCH`, `DISMISS` or `INVALID`,
and `reason`; `patch_status` STRING NOT NULL, `PATCHED`, `FAILED` or `N/A`, worked out by lab
6.4 and not the agent, `commit_sha`, and `patch_started_at` and `patch_finished_at`
`TIMESTAMP(3)`, null unless parsed; `raw_response`; the same options; the header says lab 6.4
writes it, that Terraform turns RTCE on for it, and that nothing in it says what the finding
really called for). Terraform: `platform-team/modules/developer/statements.tf` (both statements,
byte-identical to the SQL, chained after `ticket_triage`, the model's `depends_on` moved to
`patch_decisions`; a `confluent_rtce_topic.patch_decisions` with the cluster's cloud and region,
the environment, the cluster, `topic_name` and the description the provider requires, waiting
for the table's statement and off the chain, since nothing waits for it; the header's counts,
15 statements and 22 resources per developer, 27 and 34 with `deploy_labs`), its `outputs.tf`
(both keys in `flink_statements`, and a new `rtce_topics` output, by topic with its environment
and cluster, since the root's tests can't reach a module's resources), its `main.tf`, the root
`main.tf` and the root `outputs.tf`'s validation text (fourteen tables), `platform-team/README.md`
(step 5: `confluent rtce region list` must list the region now, since the apply turns RTCE on;
the rest of the README's counts are issue 11's). The lists: `SOURCE_TOPICS` in
`scripts/common/topics.py` gains `cve_scans` and `cve_answer_key`, `OUTPUT_TOPICS`
`critical_cves` and `patch_decisions`, so `uv run reset` empties all fourteen, `uv run
reset-health` deletes whatever writes the two new tables (lab 6.1's and 6.4's INSERTs) and
empties them, and the readiness check of `uv run deploy` checks all fourteen tables;
`scripts/reset.py` (`LAB_AGENTS` gains `security_agent`; after the five agents, `DROP TOOL IF
EXISTS patch_agent_tool` and then `DROP CONNECTION IF EXISTS patch_agent_connection`, each
reported like an agent, a failed one a problem without stopping the rest; the docstring, the
`--keep-source` help, and the closing lines name the INSERTs of 6.1 and 6.4 and lab 6.2's
connection and tool beside the agents of 6.3), `scripts/reset_health.py` (the docstring, the
help and its seven tables, and a fourth next step: 6.1, then 6.4's INSERT once 6.1 has caught
up, with `uv run patch-agent` and its tunnel started first),
`scripts/preprovisioned/provision.py` (docstring and comment counts), `scripts/setup_rtce.py`
(a `patch_decisions` Lightning example, the latest five `PATCHED` decisions with their commits,
so `--lightning patch_decisions` works). The checks: `sql/checks/remediation_call_rate.sql`
(section 6's rows: `critical_cves` rows, `patch_decisions` rows, the `PATCH` decisions, one
patch agent call each, and the `PATCHED` ones) and its README. Tests:
`tests/test_schema_vs_ddl.py` (both tables' columns in order, `action` and `patch_status` the
only NOT NULL columns, each naming its three values, the two patch times `TIMESTAMP(3)`,
`p1_tickets`' tail, and a comment without an apostrophe on every column),
`tests/test_platform_team_sync.py` (fourteen tables; the chain with the two after
`ticket_triage`; the RTCE topic on `patch_decisions`, waiting for its table; a resource body
now ends at the next resource of any type), `tests/test_reset.py` (fourteen topics, the source
topics being every `*_TOPIC` in `opsgen/kafka_io.py`; the five agents, then the tool, then the
connection, each with `IF EXISTS`, and how each is reported; a failed agent or tool drop exits
nonzero after the rest are dropped; the next steps), `tests/test_reset_health.py` (seven
topics; the matcher on both INSERTs and not on the two CVE sources; both deleted and emptied;
the seven tables named; the next steps in lab order, with "once 6.1 has caught up"),
`tests/test_preprovisioned_readiness.py` (fourteen tables; each missing CVE table names the
platform team), `tests/test_kafka_io_and_rtce.py` (the `patch_decisions` example and its curl),
and in `platform-team/tests/` the counts (15, 27), a plan run on the two tables' options and NOT
NULL columns, an apply run on the RTCE topic's environment, cluster, cloud, region and
description and on `rtce_topics`, and a root run checking every environment has one, on
`patch_decisions`, in its own environment and cluster.

Issue 05 (lab 6.1, route the critical findings): `sql/6.1_critical_cves.sql` (new; one INSERT
from `cve_scans` into `critical_cves`, the nine columns named in `critical_cves`' order, rather
than `SELECT *`, and `WHERE cvss_score >= 9.0` its only filter; no hint, so it reads from the
table's default, the earliest offset, and replays up to 24 hours of findings; the header opens
section 6, "A third architecture: code security incidents": a scanner reports CVEs in River
Shop's repositories, each with a CVSS score, Flink keeps the critical ones, 9.0 and above,
CVSS's own "Critical" band, so only they reach the security agent and its model calls, and the
rest stay in `cve_scans`; a critical score is not always a real risk (a dev dependency only, an
archived repository, vulnerable code never called), so the agent of 6.3 reads where the package
sits and only then calls the external patch agent of 6.2; `critical_cves` already exists
(Terraform), so this one statement is all you write; start 6.4's INSERT once 6.1 has caught up,
as `reset-health` says; running it twice copies every finding twice, and `uv run reset-health`
starts clean). Tests: `tests/test_sql_pipeline.py` (one statement, from `cve_scans` into
`critical_cves`; the score its only filter, with no join; `critical_cves`' DDL columns, read from
`sql/sink_critical_cves.sql`, named bare and in order; no hint and no `scan.startup.mode`,
against `cve_scans`' earliest-offset default; the header's first line opens section 6, the
counterpart of 6.2's test that it doesn't; the module docstring names section 6). Nothing else
needed the lab: `reset`, `reset-health`, the call-rate check and its README name 6.1 since issue
04, and `deploy_labs` starts none of section 6's statements until issue 08.

Issue 06 (lab 6.3, the security agent): `sql/6.3_security_agent.sql` (new; `CREATE AGENT
security_agent USING MODEL llm_textgen_model`, the prompt, then `USING TOOLS patch_agent_tool`,
the only `USING TOOLS` in the workshop, and a `WITH` block of its own: `handle_exception`
continue, `max_consecutive_failures` 3, `max_iterations` 3, which no other agent sets, and
`request_timeout` 60. The prompt in 5.2's and 5.3's order: the three lines, `Action: [PATCH |
DISMISS]`, `Reason: [one or two sentences]` and `Patch: [the answer from patch_agent_tool, copied
exactly | N/A]`, reworded from "the patch agent's answer" for the apostrophe rule; four examples,
each a finding shown as lab 6.4 will show it (`FINDING <id> in <repository>`, `CVE: <cve_id>
(CVSS <score>)`, `Package: <package> <installed_version>, fixed in <fixed_version>`, `Scanner
said:`) and filled in from an approved template and a critical advisory: `PATCH` from template 3,
jsonwebtoken in payments, with the request it sends (`PATCH payments CVE-2026-46471 jsonwebtoken
8.5.1 -> 9.0.0`) and the reply patch-agent gives that request (commit `e73f47b`, a 6.4 s patch),
copied into its Patch line; `dev_only` from template 7, jackson-databind in checkout; `archived`
from template 10, lodash in storefront-legacy; and `not_called` from template 12, the same
jsonwebtoken CVE in web-gateway, so one critical flaw shows up on both sides and only where the
package sits tells them apart; the role, River Shop's application security engineer; rule 1,
`PATCH` when both hold (a runtime dependency of a deployed service, and the vulnerable code used),
rule 2, `DISMISS` when any of the three reasons holds, then "The CVSS score is always critical
here. It never decides on its own."; the tool, only for `PATCH`: one call with exactly the
request line and nothing else, its answer copied exactly into the Patch line, `Patch: FAILED` and
a few words if the call fails, never a commit the tool did not return, and on `DISMISS` no call
and `Patch: N/A`; strict values. The header: the input and the output, why a critical score is
not enough, the tool and why only this agent has `max_iterations`, the 60 s against the wall's
give-up and the tool's 30 s, that the tool and `patch-agent` must exist, and that `uv run reset`
drops the agent). Tests: `tests/test_agent_sql.py` (the security agent joins `AGENT_FILES`,
`OUTPUT_LINES` with `Action:`, `Reason:` and `Patch:`, and `ALLOWED_ANSWERS` with `PATCH` and
`DISMISS` from `opsgen/finding_templates.py`, where lab 6.4's tests will find them, so the
per-agent tests hold it to its lines in order and no other agent's, an example per action and no
other, the actions stated in STRICT VALUES, no apostrophe and the failure handling; the prompt is
read up to `USING TOOLS` or `WITH`; its own tests: the three lines; the rules in order with their
cues; `USING TOOLS` naming the tool lab 6.2 creates, the prompt naming it too, no other file in
`sql/` with `USING TOOLS` and no other agent with `max_iterations`; the tool rules; the stated
request line holds `REQUEST`'s fields in its order and, filled in with any critical advisory,
parses back into them; one `PATCH` example and one `DISMISS` per reason, each an approved
critical template expecting its action, filled with the advisory its CVE line names, a
repository the template may name and a value of each pool, with no placeholder left, a critical
score and an id of its own; the `PATCH` example's request is the stated line filled in from its
finding, its reply is `format_reply`'s for that request with a delay within patch-agent's
bounds, and its Patch line is that reply; the `DISMISS` examples call nothing and write `N/A`;
each Reason names its cue; the four `WITH` options, and a `request_timeout` longer than the
tool's). `platform-team/` is unchanged: section 6 joins `deploy_labs` in issue 08.

Issue 07 (lab 6.4, the security agent's INSERT): `sql/6.4_insert_security_agent.sql` (new; one
INSERT from `critical_cves`, read from the latest offset in a derived table with no WHERE, into
`patch_decisions`, its values in the DDL's order: the finding's `event_time`, `finding_id`,
`repository`, `cve_id` and `cvss_score` as they came; `action`, the capacity leg's `CASE` with `IN
('PATCH', 'DISMISS')`; `reason`, the Reason line read to the end of its line (`[^\n]+`), since the
Patch line follows it; `patch_status`, `PATCHED` when the call succeeded, the Action line says
`PATCH` and the Patch line holds a commit, `FAILED` for such a `PATCH` without one, and `N/A`
otherwise, all three in one flat `CASE` that repeats the Action test, keeping 5.2's shape;
`commit_sha`, `patch_started_at` and `patch_finished_at`, each the first match on the Patch line of
`\*{0,2}Patch:\*{0,2}[^\n]*?` followed by `REPLY_COMMIT`'s, `REPLY_STARTED`'s or `REPLY_FINISHED`'s
pattern, whatever the action, the times through `TO_TIMESTAMP` with `yyyy-MM-dd'T'HH:mm:ss.SSS'Z'`
(its quotes doubled in the SQL string), null when they do not parse; `raw_response`. The input is
one `CONCAT` in the format of 6.3's examples, `FINDING <id> in <repository>`, `CVE: <cve_id> (CVSS
<score>)`, `Package: <package> <installed_version>, fixed in <fixed_version>` and `Scanner said:
<finding>`, with each text column in `COALESCE(…, 'N/A')` and the score cast bare, since 6.1 copies
no null score. The header: what it reads and writes; the latest offset, since every row is a model
call and, on `PATCH`, a call to the laptop; start it after 6.1's replay, with `patch-agent` and its
tunnel running; the parsing; `patch_status` worked out here, not by the agent; a stopped
patch-agent's answer, Flink's agent card error (issue 02), is `INVALID` and `N/A`; the time zones,
checked: `event_time` holds UTC (ops-sim's epoch milliseconds in a `TIMESTAMP(3)`, which the wall
reads as UTC), and `TO_TIMESTAMP` reads a string "under the 'UTC+0' time zone" (Confluent's
reference, read on 2026-11-26) into a `TIMESTAMP(3)`, whatever the workspace's session zone, so the
patch's times are UTC as well, where `TO_TIMESTAMP_LTZ` and a cast would have brought the session
zone in (D-054); the `COALESCE`s; running it twice writes every decision twice). Tests:
`tests/test_agent_sql.py` (6.4 joins `INSERTS`, so the latest-offset, `INVALID`, call-by-name,
arity, select-star, `ESCALATE` and input-label rules hold for it; the Reason test takes two endings,
to the end of the answer when Reason is the agent's last line, to the end of its line when another
follows; a small evaluator of the SQL the INSERT uses, with Flink's null rules, Java's find for
`REGEXP_EXTRACT` and `TO_TIMESTAMP`'s pattern turned into `strptime`'s, runs the select list and
the input on findings and answers: one statement with no filter; the columns in the DDL's order,
the finding's five copied; the action `CASE` the capacity leg's with the two actions; the labels
6.3 declares, the three patch patterns being the reply patterns after the Patch label; the reply
contract, `format_reply` for a parsed and an unparsed request with times given in CET, giving back
the commit and both times in UTC, 1.62 s after the finding's `event_time`; `patch_status` for
eleven answers: a patch, the same in markdown bold or after the example's tool lines, `Patch:
FAILED`, a reply copied without its commit, no Patch line, a `DISMISS`, an action out of the set
(its commit still read), issue 02's A2A error with `SUCCESS` or another status, and a failed
call whose answer says `PATCH`; the input built from each of 6.3's examples is that example's four lines, word for word; a
null in any text column still gives an input; each of 6.3's example answers parses back to its
action and reason, the `PATCH` one to `PATCHED` with its request's commit and its reply's times;
the header). `platform-team/` is unchanged: section 6 joins `deploy_labs` in issue 08.

Issue 08 (section 6 behind `deploy_labs`): `platform-team/modules/developer/statements.tf` (five
statements with `count = var.deploy_labs ? 1 : 0`, on the chain after 5.3's `INSERT` in lab
order: `insert_critical_cves`, `create_patch_agent_connection`, `create_patch_agent_tool`,
`create_security_agent` and `insert_security_agent`, each heredoc generated from its file,
lab 6.2's being two, the connection and then the tool; the connection's endpoint is
`${var.patch_agent_url}` in place of `<your patch-agent URL>`, the one difference, and a comment
says the password is in the SQL text as in the file, so in the state and the Console, since
Flink requires one and patch-agent checks neither, and that a new URL replaces the statement,
which fails while the connection exists; a `precondition` on the connection fails the plan when
the URL is empty, rather than a validation on the variable, which could read `deploy_labs` only
from Terraform 1.9, against the root's `>= 1.3.0`; the header's counts, 32 statements and 39
resources with `deploy_labs`; the labs' comment: seventeen, 6.1 among the replays, 6.4 among
the latest-offset reads, and `-replace` on the five agents, the connection and the tool), its
`variables.tf` (`patch_agent_url`, no default, like the module's other inputs), `outputs.tf`
(the five in `lab_statements`), the root `variables.tf` (`patch_agent_url`, a string defaulting
to `""`, with a validation: empty, or a URL with an `http` or `https` scheme, no space or
apostrophe, since it goes into a SQL string, and no trailing slash, since Flink adds the card's
path to it, where patch-agent strips one; `deploy_labs`' description, 17 statements and the
URL; `flink_max_cfu`'s description names 6.1 and 6.4 as two more long-running statements, not
yet checked against 10), the root `main.tf` (passes it), `terraform.tfvars.example` (beside
`deploy_labs`), `platform-team/README.md` ("A demo environment": the 17 statements; the URL, the
plan failing without it and the password in the SQL text; a first step, starting `uv run
patch-agent` and its tunnel and keeping both running while `ops-sim` runs, since Flink fetches
the card on every call, issue 02; `patch_agent_url` in `demo.tfvars`; 39 to add; ten `INSERT`s
running and 22 statements completed; 6.1 among the replays; starting over: `reset` drops five
agents, the tool and the connection and empties fourteen topics, the URL checked, `-replace` on
seven statements, `17 to add, 0 to change, 7 to destroy`; a new tunnel URL takes the same
steps; and the Files table). Tests: `tests/test_platform_team_sync.py` (the five in
`COPIED_LAB_STATEMENTS`, 6.2 twice; the extractor splits a file at `INSERT INTO`, `CREATE
AGENT`, `CREATE CONNECTION` and `CREATE TOOL` and copies a file's statements in its order; each
copy character for character, with `PLACEHOLDER`, imported from `scripts/patchagent/app.py`,
replaced by `${var.patch_agent_url}` for the connection alone; every statement of a copied file
copied; the placeholder once in 6.2, as its endpoint, and in no heredoc;
no copied file holding `${` or `%{`, which a heredoc would read as a template; the five behind
the switch; the chain), `platform-team/tests/developer_module.tftest.hcl` (none of the
seventeen without the switch; with it and a URL, 32 statements, the ten `INSERT`s' targets, the
five agents on `llm_textgen_model`, the security agent's `USING TOOLS`, the connection's
endpoint the URL with no placeholder left, the tool on the connection; with it and no URL, the
plan fails on the connection), `environments.tftest.hcl` (32 statements in every environment
with the switch and a URL; a URL without its scheme or with a trailing slash fails the plan on
the variable). Amends D-069 (its "Amended by D-070" paragraph).

Issue 09 (the wall's consumer, state and snapshot for the "Code security incidents" row):
`scripts/opswall/consumer.py` (four more threads, fourteen, each from about 600 s back:
`cve_scans`, `critical_cves` with its Kafka timestamp, `cve_answer_key`, `patch_decisions` with
its Kafka timestamp; no key decoded), `scripts/opswall/state.py` (a `Finding` per `finding_id`,
filled in from the four topics in any order as a ticket is: the scan's fields from the first
record that carries them, `critical_at` the `critical_cves` record's Kafka timestamp, the
decision's action, reason, patch status, commit, patch start and finish and its answer's Patch
line, `decided_at` its Kafka timestamp, a record written twice keeping its first timestamp and the
newer content, and `expected_action` from the answer key; `apply_finding`,
`apply_critical_cve`, `apply_cve_answer_key` and `apply_patch_decision`, which never goes near
`apply_decision`; trimmed like tickets; `CRITICAL_CVSS` 9.0, lab 6.1's rule; the row, `row:
"security"`, "Code security incidents", appended after the three services by its own function:
the security agent's run from the `critical_cves` record, or from the finding's `event_time`
when only the decision has come, to the decision, reading "Patched in 12s", "Dismissed in 8s",
"Patch agent unreachable" (`FAILED`, flagged `unreachable` for the page's red) or "Invalid
answer" (`INVALID`), open ("Working 3s") for 60 s and then "No answer"; the external run from the
patch's start to its finish once the decision has brought both, labelled with the commit and the
duration and carrying the reply, its times and its duration; the hatch, `waitFrom`/`waitTo` on
our run, the part of our bar the patch covers, since the laptop's clock and Kafka's can disagree;
marks for every finding of the last 2 minutes with its CVE id and whether it is critical; the
newest 5 findings with their repository, CVE, score, critical flag and `eventTime`, and "N
scanned" over 600 s; the two lanes, "Security agent" with its state and "External · LangGraph ·
A2A" with none, since the wall hears of the external call only when our agent answers;
`openCriticals` and "Agent on critical CVE"; the Issues panel in the services' keys, over the
critical findings of the last 10 minutes with an answer key: detected the right ones, missed the
wrong, `INVALID` or undecided 60 s after lab 6.1's record, finding -> decision and finding -> the
patch's finish for `PATCHED` ones), `scripts/opswall/server.py` (`/healthz`'s `serviceCount`
stays 3: it counts services, and the new row is none), docstrings in
`scripts/opswall/{app,consumer,state}.py`. A stopped patch agent's decision, `INVALID` and `N/A`
(issues 02 and 07), reads "Invalid answer", draws no external bar and counts as missed; spec
decision 24's red words show only for `FAILED`. Tests: `tests/test_opswall_state.py` (the row
last, with its keys and its empty shape; a `PATCH` gives our closed bar hatched over the
external one inside it; a `DISMISS` one bar; `FAILED` and `INVALID` their words; a stopped patch
agent; no decision, open for 60 s and then "No answer", closed late by a decision; the external
bar only once the decision has come, and only with both times; the hatch clipped to our bar; a
decision without its `critical_cves` record; a critical finding nobody routed gets no bar; the
marks; the list's order and the 10 s rule's fields; the header count and the lanes; the Issues
numbers, a `DISMISS` that called the tool anyway left out of the time to patch; the four records
in any order; written twice; trim; a run off the timeline and one clipped at its edge; the
critical line against lab 6.1; the three service rows unchanged, and the snapshot-shape tests
taking the fourth row), `tests/test_opswall_ingest.py` (a record from each finding topic through
the real Avro path, with the Flink schemas of `critical_cves` and `patch_decisions`, reaching
the row; fourteen threads, the four new ones from 600 s back, the two lab tables with their Kafka
timestamps), `tests/test_opswall_server.py` (`serviceCount` 3; the websocket's four rows and the
security row's empty shape). Until issue 10, the page draws the row as an empty chart row.

Issue 10 (the "Code security incidents" row on the page): `scripts/opswall/static/opswall.js`
(`updateRow` gains the `"security"` branch: the `security-row` class, no charts, and the remediate
block's title, "Measured from the finding's scan to the patch agent's finish, patched findings
only". The ticket row's timeline becomes `timelineHTML`, `timelineParts` and `updateChips`, each
given its title and its lanes, and `placeLabels` reads the timeline's own lanes, so checkout keeps
its look. `createSecurityBody` and `updateSecurityRow` draw: web-gateway's laptop with "git" under
it; a line with the ambient dots; "Scan findings", "N scanned" and the newest 5, each its
repository, its CVE and finding ids and "CVSS 9.8", a critical row in the accent; a new id among
them, not on the first snapshot and at most 10 s old, sends a packet along the line (in the
accent when one of them is critical, bright otherwise), rings the laptop and fades its row in, as
checkout's tickets do; "Open criticals N" in the header, N in the accent above 0; the timeline,
"Findings and agent runs", with its "Security agent" and "External · LangGraph · A2A" lanes at
checkout's lane tops and nothing on the right of its title, since the row has one agent of ours
and its chip says whether it works; a critical finding's mark, a full-height accent line with
its CVE id, the others short dashed ticks; our bars in the accent, hatched between `waitFrom`
and `waitTo` as a share of the bar, with "Patch agent unreachable" in red when `unreachable`; the
external bars dashed all round in a colour of their own; the tooltips: ours the CVE and its
repository, the finding id, score, lane and label, the action ("No PATCH or DISMISS came back."
for `INVALID`, "Waiting for the security agent." while open, "The security agent gave no
answer." after 60 s), the commit or, for `FAILED`, "No commit came back.", "Waiting on patch
agent for 6s, the hatched part." and the reason; the external one the patch's start and finish
in local time, its duration and the patch agent's reply), `scripts/opswall/static/opswall.css`
(`--external`, `#C4A7FF`, which no ticket lane uses; the laptop, "git", packet and list; the two
marks; the hatch, a repeating gradient in the lane's colour; the external bar and chip square
dashed; the row's healthy status green and "Open criticals" styled as checkout's "Open P1"; the
new row's fade stopped under `prefers-reduced-motion`). `state.py` is unchanged: the page draws
issue 09's snapshot as it is, so a stopped patch agent's `INVALID` reads "Invalid answer" in
grey. The page has no tests. A throwaway harness, issue 10's
`.scratch/code-security-incidents/research/issue10_wall_render.py`, serves the real app from the
real Simulation and stand-ins behind a clock it holds and checks 154 things in headless Chrome: five frames (a `PATCH` with its hatch
and external bar beside an open run, a `DISMISS`, a `FAILED`, an `INVALID`, a "No answer"), the
two tooltips on hover, the dots live (none on the first snapshot, accent, bright, none for a
25 s-old backread), and the three service rows byte for byte as HEAD's page draws them, at
1440 and 820 px, at three moments, two of them with checkout bars.

Issue 11 (the docs): `README.md` (the opening paragraph tells four stories with five Streaming
Agents, three lines longer: a scanner reports CVEs in River Shop's repositories, Flink keeps the
critical ones, and a security agent decides whether each matters; when one does, it calls an
external LangGraph agent on your laptop over A2A and records the commit it returns in
`patch_decisions`; coding agents reach that table and `remediation_decisions` through the
Real-Time Context Engine, and Lightning Queries read them over REST; `ticket_triage` is no longer
named, to keep the length), `platform-team/README.md` (the Real-Time Context Engine and Lightning
are sections 7–9, in steps 5 and 8; "What this does": the pool sized for ten long-running
statements, 6.1 and 6.4 among them and not yet checked against 10, seven source and seven output
tables, and RTCE on `patch_decisions`, with `remediation_decisions` still a Console step; step 6:
developers run `uv run patch-agent` and a tunnel in front of it in section 6, so their laptops
need outbound access for the tunnel, which tunnel is still a TODO, what the smoke test saw (a
cloudflared quick tunnel registered only with `--protocol http2`, on a network that blocks
outbound UDP on port 7844, which QUIC, its default transport, uses), and the presenter's patch
agent as the fallback; step 7: 22 resources per person and their list, the four tables and the
RTCE topic among them, and all fifteen statements `COMPLETED`; step 9: 22 per new person;
"Updating stacks you built earlier": a stack applied before D-070 needs nothing dropped; the
readiness row: fourteen tables; the cost paragraph: about 72 security-agent decisions an hour per
developer, about 36 of them, the ones it patches, making a second model call after the patch
agent answers, and the patch agent calls no model; the demo's 39 point at step 7's list alone; the
files table; issue 08 had already written `patch_agent_url` and the demo restart's seven
`-replace`s), `platform-team/modules/developer/statements.tf` (a comment: the agent SQL that names
`llm_textgen_model` is sections 4 to 6). No test: the issue is docs. A grep of the tracked tree,
apart from `DECISIONS.md`, `PLAN.md`, `checkpoints/` and `inspiration/`, finds no "three
stories", "four Streaming Agents", "four agents", "sections 6–8", "ten tables" or "ten topics",
nor "17 per person", "eleven statements", "five source tables", "five output tables" or "sections
4 and 5"; "eight long-running statements" stays in `flink_max_cfu`'s description, which adds
section 6's two. The repo still has no markdown link check. A one-off check of the 32 relative
links and anchors in its tracked markdown finds the same five as D-068's: `PLAN.md` (gitignored)
and the four `docs/tracks/PRE-PROVISIONED.md` links, which stay until the walkthrough is written.

Code review fixes (the review of issues 01–11 on 2026-11-26,
`.scratch/code-security-incidents/review-2026-11-26.md`, fixed in three passes). Pass 1, the
spec's findings: `scripts/opswall/state.py` (S-c1, the user's decision: our bar reads "Patch
agent unreachable", flagged `unreachable` for the page's red, for `FAILED` and now also for an
`INVALID` whose answer starts "Exception while initializing A2A client", `CARD_FAILED_ANSWER`,
read from `raw_response` into the finding's `card_failed`, since that is what a stopped patch
agent gives; it is still a miss, as every `INVALID` is; S-c3: a right decision is the expected
action within 60 s of lab 6.1's record, of the finding without one, when our bar gives up, and
one that comes later is missed however right it is, where checkout's rule counted it as
detected; the time to decide still counts it; the module docstring), `static/opswall.js` (S-a1:
the security row's Issues panel takes spec decision 26's words, "Critical findings", "Right
decisions", "Median time to decide" and "Median time to patch", set once when its body is made,
so the services' labels and `updateRow` are as they were; the comments),
`sql/checks/remediation_call_rate.sql` (S-c2: the header puts `PATCHED decisions` short of
`PATCH decisions` down to `FAILED` patches alone, a call that failed or timed out or a reply not
copied exactly, and says a stopped patch agent shows up as `INVALID` instead, with `PATCH
decisions` falling behind half of `patch_decisions rows`). This entry: "Not checked live" says
what issue 02 found and keeps what it left open (S-a2), and the Choice's wall bullet says what
is built (S-c1), as spec decisions 24 and 26 now do. Tests: `tests/test_opswall_state.py` (a
stopped patch agent's `INVALID`, on a `PATCH` and on a `DISMISS` finding, reads "Patch agent
unreachable" with `unreachable`, no commit and no hatch, and is a miss; an `INVALID` that quotes
the error after an answer of its own stays "Invalid answer"; a right decision 60 s after lab
6.1's record is right, and 60.5 s after it, 89 s after it, wrong and late, or late with no lab
6.1 record, missed, each once, with the time to decide and to patch counting the late ones),
`tests/test_agent_sql.py` (lab 6.4 writes issue 02's error as `INVALID` and `N/A`, with `SUCCESS`
or another status, and the call-rate check's header says a stopped patch agent gives `INVALID`
and blames `PATCHED` short of `PATCH` on `FAILED` alone). Offline render with issue 10's
harness, given an "unreachable" frame (issue 02's error as the whole answer) and the Issues
panel's words (`research/review-fix-1/`): 8 of 182 checks failed before the change (the labels
in all six frames, and that frame's label and tooltip) and 182 of 182 pass after it; the
stopped patch agent's bar reads "Patch agent unreachable" in red, with no external bar and "1
missed"; the labels fit at 1440 and 820 px; and the three service rows are the same PNG, byte
for byte, as HEAD's page draws them, at 1440 and 820 px, at T and at the two moments with
checkout bars. Pass 1's two loose ends, in a commit of their own: the stopped patch agent's
tooltip says "The patch agent could not be reached, so no decision came back." in place of "No
PATCH or DISMISS came back. No commit came back." (`static/opswall.js`; the harness checks the
sentence, 1 of 182 checks failing before and 182 of 182 after, `research/review-fix-1b/`, the
service rows byte for byte as before), and the spec's Pending list gives what issue 02 answered
as answered and keeps the rest. Pass 2, the Python smells, a refactor: `scripts/opswall/state.py` (M1:
a ticket's runs and a finding's share one `_Run` and one `_run`, the answered, open and "No
answer" logic, given the row's wait, `TICKET_WAIT_SECONDS` (30 s, was `RUN_WAIT_SECONDS`) or
`SECURITY_WAIT_SECONDS` (60 s), and what an answer reads; one `_run_json` for a bar's key, lane,
place and label, each row adding its ticket's or finding's fields and the lane's tooltip; one
`_lanes_json`; one `_latest` for what `trim()` drops them by; one `_fill`, with one rule: a field
a record leaves empty, None or "", waits for a record that carries it, as a ticket's did, where a
finding's kept an empty string, and a CVSS of 0.0 is still a score; M6: a `Lane`, its key, name
and whether the page says Working or Idle, for each of the four lanes, so the security row no
longer reads `SECURITY_LANES[0][1]` or writes its lanes by hand, and `PATCH` and `DISMISS` come
from `opsgen.finding_templates`; M4 and M5: our agent's lane is `SECURITY_AGENT_LANE`, apart from
the row kind `SECURITY_ROW` though the snapshot still says "security" for both, `_wait` is
`_hatch`, our bar's words come from `DECIDED_WORDS`, and `Finding` no longer keeps the scanner's
sentence, which the wall never read), `opsgen/findings.py`, `sinks.py` and `kafka_io.py` (M4:
`NewFinding.finding` is `NewFinding.scan`, the `cve_scans` record; M3: one `KafkaSink._produce`
for every record keyed by a raw string, so `emit_ticket`, `emit_answer_key`, `emit_finding` and
`emit_cve_answer_key` are gone, and `FINDINGS_TOPIC` is `CVE_SCANS_TOPIC`),
`opsgen/finding_templates.py` (M4: `FindingTemplate.finding` is `.sentence`), `scripts/reset.py`
(M4: `_drop_agents` is `_drop_lab_objects`; M7: "Dropping the 5 agents..." and `--keep-source`'s
"7 source topics" count with `len`). Declined, with the reasons in the review file: sharing
`_by_category` and `placeholders` or `public_url.rstrip("/")` (M3), one lane test left in
`_finding_run_json` and the snapshot's "security" lane key (M5, pass 3's with the JS), and the
topic plumbing and the prose counts (M7). Tests: `tests/test_opswall_state.py` (a field a ticket's
or a finding's record leaves empty is filled by a later one, which failed for the finding before;
`trim()` keeps a ticket or a finding by each of its moments), `tests/test_kafka_io_and_rtce.py`
(metrics, deployments and incidents with their keys, subjects and timestamps, and each batch's
poll). Issue 10's harness gives the same snapshot JSON, byte for byte, before and after, 153
snapshots of every row, checkout's runs and the six security frames at 16 moments and after
`trim()` (`research/review-fix-2/`), `ops-sim --dry-run --simulate 30 --seed 7` prints the same,
and 18 mutations of `state.py` are each caught. Pass 3, the page's smells, a refactor:
`static/opswall.js` (M5: one `ROW_KINDS` table says what differs between the kinds of row, its
class, its charts, its body's update and its Issues panel's words with the remediate tooltip, in
place of `updateRow`'s tests on `svc.row` and the labels set apart in `createSecurityBody`; M2: one
`updateTimeline` draws the ticket row's and the security row's timelines, marks and bars kept by key
as before (D-062), each row giving its lanes, a mark's class and label and a bar's tooltip, and the
security row the hatch and the red `unreachable` (`TICKET_TIMELINE`, `SECURITY_TIMELINE`); one
`pct`; every list row takes its arrivals through one `freshItems`, `fadeIn` and `ring`, the releases
and windows rows included, which held the same copies) and `state.py` (M4 and M6: our agent's lane
key is "security-agent", so the snapshot says "security" only for the row kind). Declined, with the
reasons in the review file: JS constants for the lane and action strings, and a tooltip function per
lane in the page. Left open there, as a question to the user, since this pass kept the snapshot to
the lane key: ending the second test of the lane and the action in `findingRunTip` needs the
snapshot to carry our bar's tooltip sentence. Tests: `tests/test_opswall_state.py` takes the new
key. Issue 10's 153 snapshots change in that key alone, each the same bytes once it is put back
(`research/review-fix-3/`), and issue 10's harness, which now compares each row with HEAD's page
drawn from HEAD's state, passes 308 of 308 checks: all four rows are the same PNG, byte for byte,
and the same DOM but for the lane's class, at 1440 and 820 px, in ten scenes (the base state at T
and at the two moments with checkout bars, the six frames, a PATCH with its hatch and external bar,
a DISMISS, FAILED, INVALID, the unreachable INVALID and "No answer", and the PATCH frame 55 s on); a
hovered bar shows its own tooltip; Shift+Tab reaches the security row's last bar and Tab a checkout
bar, each showing its tooltip and keeping the focus as the snapshots come; and new tickets and
windows arrive on our page as on HEAD's. Pass 3's question, answered by the coordinator (the "one
place" rule wins, D-068's review fixes, where a bar's tooltip words come from the snapshot, the
precedent), in a commit of its own: `state.py`'s `_outcome_text` words what our agent's run came to,
"Action: Patch. Commit 16e8af2.", "Action: Patch. No commit came back." for `FAILED`, "The patch
agent could not be reached, so no decision came back." for a stopped patch agent, "No PATCH or
DISMISS came back.", "Waiting for the security agent." or "The security agent gave no answer.", and
our bar carries it as `outcomeText`, so `findingRunTip` writes the parts a bar carries in one order
and no longer tests the lane or the action, which `state.py` alone now tests; the snapshot gains
that field on our bars and nothing else (`action`, `outcome`, `commit` and `patchStatus` stay,
though the page no longer reads them on our bar), 153 of 153 of issue 10's snapshots the same bytes
once it is dropped and the lane key put back. Tests: `tests/test_opswall_state.py` checks the
sentence in each case, 8 tests failing before; issue 10's harness, against the pass 3 commit's page
and state, passes 308 of 308 checks, the four rows the same PNG and the rows' DOM the same string in
all ten scenes.

Issue 13 (the security row's timeline, redrawn from `inspiration/Findings timeline redesign.html`):
the chart crowded. At 1440 px its plot was about 466 px wide, the lane chips sat inside it and
covered about 40 s of it, the labels fought each other and the chips, and the full-height critical
lines ran through both lanes (issue 10's "To judge"). The design gives the lane names a gutter, the
findings a track of their own with a callout per critical finding, and the two lanes a gap for the
call down and the reply up. The issue ports its look, not its made-up data, and the user settled
every point in a grilling session on 2026-11-27. `scripts/opswall/state.py` (the external lane is
named "External agent", with a new `detail`, "LangGraph · A2A", which `_lanes_json` writes only for
a lane that has one, so checkout's lanes and our agent's are as they were; our agent's runs and the
patch agent's get `track`, 0 or 1, and `split` from `_tracks`: in start order a run takes track 0
unless a run it overlaps has it, else track 1, and with both taken the track whose run ends first;
it is split if it overlaps any other run of our agent's, an open run ending now; the tracks are
assigned over every run the state holds, not just the window's, so none changes as an earlier run
scrolls out, and a patch agent's run takes its caller's; our agent's runs also get `tone`, from
`_security_tone` beside `_security_label`: "good" for "Patched in", "muted" for "Dismissed in", "bad"
for "Patch agent unreachable", "Invalid answer" and "No answer", and null while open, so the page
colours the label without reading `action`), `scripts/opswall/static/opswall.js` (the
security row draws its own timeline, one SVG, in `drawSecurityTimeline`, on every snapshot, its
positions in pixels from the width the page's `ResizeObserver` measures, and its elements updated
in place and kept by finding id, so the focus survives the snapshots and the pills can glide. A
118 px gutter holds "Findings", "Security agent" with its Idle or Working chip under the name, "↓
call · ↑ reply", "External agent" with "LangGraph · A2A" under it and no chip, and "Other
findings". The title line has a two-item legend, "Working" and "Waiting on patch agent". Each
critical finding gets a pill of two lines, its CVE id over our run's label word for word, in the
colour the state's `tone` names (green, grey or red, the text colour while open). A pill is about
120 px wide, so two fit side by side in the 340 px plot at 1440 px, and the chart is 260 px tall. The
pills are placed by the design's callout rule, so the oldest drops first when they don't fit. Each
finding also gets a diamond with a dotted link to its run. Our bar is solid accent, hatched between `waitFrom` and `waitTo`, with the wall's blinking
cap while open, and half height on its track when split. The external bar is lavender on its
caller's track, with the accent arrow down at the call, the lavender one up at the reply, and a
soft band between them. Each other finding gets a tick, and the axis has dashed gridlines, with
"−90s" and "−30s" hidden at 640 px and below. Every part of a finding shows its one tooltip,
`findingTip`: the old words plus the patch agent's "answered in 6s" and its reply. While one
finding is hovered, or its diamond focused, every other one dims to 28 %. Each critical finding in
the window has one tab stop, its diamond, so it can be reached whether or not its pill fits, with a
focus ring round the diamond and an aria-label that says what the tooltip says. The hover and focus
listeners sit on the chart's host `<div>`, since Chrome makes an SVG element with focus listeners
a tab stop. `axisLabel` comes out of `axisHTML`, which writes the same as before. `SECURITY_TIMELINE`,
`drawHatch` and `findingRunTip` are gone, and the comments on the shared timeline's functions now
name the ticket row alone, with their code unchanged), `scripts/opswall/static/opswall.css` (the new
timeline in the wall's fonts and tokens: the accent where the design has amber, `--external` where it
has violet; the pills' 250 ms glide and the blinking parts stopped under `prefers-reduced-motion`;
the old security-only rules gone: the critical and finding marks, the hatch gradient, the external
bar and its chip square, and the red label). Tests: `tests/test_opswall_state.py` (written first, 8
failing before the change: the lanes JSON with `detail`; `track` and `split` on lone runs, on two
that overlap, on three and four that overlap, on a live run split the moment a second starts during
it, on a run whose track holds as an earlier run leaves the window, and on a patch agent's run that
takes its caller's; checkout's lanes and runs without the new fields; then, for the user's
follow-up, `tone` in each case of our bar's words, 9 tests failing before), `tests/test_opswall_server.py`
(the lane's new name and its detail). The page has no tests. Issue 13's throwaway harness,
`.scratch/code-security-incidents/research/issue13_wall_render.py`, a copy of issue 10's with the
same held clock and seeded records, passes 867 of 867 checks in headless Chrome. They cover eight frames
at 1440 and 820 px (a `PATCH` with its hatch, external bar, both arrows and band beside a live
"Working" run; a `DISMISS`; "Patch agent unreachable" for `FAILED` and for a stopped patch agent;
"Invalid answer"; "No answer"; two overlapping runs on split tracks, their pills side by side; three
critical findings, the oldest pill dropped at 1440 px and all three shown at 820 px), every tone,
hover and focus with the tooltip and the dimming, focus on a diamond whose pill has dropped, the axis
at 600 px, and the three service rows. Those rows, checkout's ticket timeline included, are the same PNG byte for byte
and the same DOM as HEAD's page draws them from HEAD's state, at 1440 and 820 px in twelve scenes.
Since D-074 this timeline's renderer is shared with checkout's row: `drawSecurityTimeline` and its
helpers became `drawTimeline`, which each row configures, and the `sc-` classes of the timeline
became `tl-`, with the security row drawn as before.

**Superseded in part by D-076.** `cve_answer_key` is gone: `answer_key` holds a record for each
critical finding, PATCH and DISMISS alike, with its expected action and `service_name`
`code-security`, and a finding with no record is not critical. The wall's `apply_cve_answer_key`
became part of `apply_answer_key`, which dispatches on `service_name`. `patch_decisions` is an
upsert table keyed by `(event_time, finding_id)`: a second run of 6.4 overwrites its decisions,
and `uv run reset` deletes them with a tombstone per key instead of emptying the topic.
`evaluate` still has no CVE half, but the progress statement scores the findings.

**Amended by D-079.** "On each laptop, the presenter's as the fallback" now holds for
per-developer environments only. In a shared environment the presenter's patch agent, behind a
tunnel started before the apply, is the only one, and the shared root's Terraform creates lab
6.2's connection to it (`patch_agent_url`, `create_patch_agent_connection`): the code-security
team runs only 6.2's `CREATE TOOL`, and no reset drops that connection there.

**Amended by D-092.** The patch agent speaks JSON. The security agent sends
`{"repository":…,"cve_id":…,"package":…,"installed_version":…,"fixed_version":…}`, not the
`PATCH … -> …` line, and the reply is one JSON object (`summary`, `commit`, `started_at`,
`finished_at`, `error`), the commit still 7 hex digits of the request's SHA-1. The `Patch:` line is
gone: the security agent answers one JSON object and puts the reply, unchanged, under `patch`, and
lab 6.4 reads the commit and both times with `JSON_VALUE` on `$.patch.*`, not with regexes.

### D-071 · DECISION · `uv run reset` empties the output topics for another try; every INSERT reads from the earliest offset
**What.** Participants should be able to reset again and again while they improve their
algorithms: the output topics emptied, the topics ops-sim writes left alone, and every
statement rebuilt over the whole history. Before this, `uv run reset` was a full wipe that
emptied the source topics too and refused to run beside ops-sim. `uv run reset-health`
(D-052) came close but kept the agents. The six agent INSERTs read from the latest offset,
so after a reset they only saw new rows.
**Options.** Decided with the user in a grilling session on 2026-11-27 (two rounds). The
branches that mattered:
- Two commands or one. → One: the new `reset` replaces `reset-health`, which is removed.
- Archive the full wipe as a runnable entry point, as an unwired file, or in git history only.
  → Runnable, as `uv run reset-all`, with its tests. It shares the topic lists, so it stays
  correct at no cost.
- Which topics are emptied. → Only the seven output topics. The seven ops-sim topics
  (`service_metrics`, `service_deployments`, `service_incidents`, `support_tickets`,
  `ticket_answer_key`, `cve_scans`, `cve_answer_key`) are never touched. Tables a
  participant creates are not touched either: reset would also have to delete the statements
  writing them, and a `CREATE TABLE AS` cannot run again while its table exists.
- Which statements are deleted. → Every statement, in any phase, that inserts into an output
  table or names one of the five agents, `patch_agent_tool` or `patch_agent_connection`.
  Statements already finished are deleted too, so the list ends up clean. A participant's
  other statements keep running. (The old reset deleted every running statement in the
  environment, ad-hoc SELECTs included.)
- Keep or drop the agents, the tool and the connection. → Drop them: participants may change
  them locally and create them again.
- A statement that won't go away. → Nothing is dropped or emptied, and reset exits nonzero,
  as `reset-health` did, so no INSERT writes into a freshly emptied topic.
- `latest-offset`, `earliest-offset` or a bounded replay for the agent INSERTs. →
  `earliest-offset`, accepting more model calls and an ops wall that shows misses until the
  agents have caught up.
**Choice.**
- `uv run reset`:
  1. does not look for ops-sim and leaves `generator_state.json` alone;
  2. prints each target statement's SQL, then deletes it;
  3. waits up to 60 s for them to go;
  4. drops the five agents, then the tool, then the connection;
  5. empties the seven output topics (**superseded in part by D-076:** it writes a tombstone
     for every key of the three decision topics instead, and empties the others);
  6. ends with the rebuild steps (CREATE before INSERT, `uv run patch-agent` and its tunnel
     before 6.2) and a warning about the catch-up.

  Statements are matched on their text, with comments ignored. A name inside a
  `COMMENT '...'` clause doesn't count: the platform team's `remediation_decisions` DDL names
  three agents in its column comments, and deleting its `CREATE TABLE` statement would take a
  Terraform resource away (D-050). A name passed as a string, as in `AI_RUN_AGENT('…')`, does
  count.
- `uv run reset-all` is the old `reset`, renamed and otherwise unchanged.
- The six agent INSERTs (4.3 ×3, 5.2, 5.3, 6.4) read their table from the earliest offset, like
  2.2, 2.5, 5.1 and 6.1. The Terraform copies for a demo environment follow (D-069).
  **Superseded in part by D-089:** section 5's agent INSERTs are 5.1's two, the classifiers
  on `support_tickets`, and 5.3's, the responder; 5.2 is the router on `ticket_verdicts`. All
  four read from the earliest offset.
- `evaluate` expects a decision for every anomalous row, no longer only for those after the
  first decision.
**Why.** A participant who changes their detection or an agent wants to see the new version
over the whole history, not only over what arrives after the reset. Leaving the source topics
alone keeps the shared timeline going: ops-sim runs all day, and its state file stays in step
with the topics it numbers past (D-046, D-067, D-068, D-070).
**Impact.** More model calls: every agent INSERT replays up to 24 h of its table at every
start, and 6.4 calls the patch agent on the participant's laptop for every replayed critical
finding, about 6 s each. Started before the patch agent and its tunnel are up, 6.4 writes
`FAILED` for all of them. With `earliest-offset`, the only hard ordering rule left when
rebuilding is CREATE before INSERT. In a demo environment (D-069), reset deletes the
Terraform-run INSERTs and CREATEs too, so a plain apply runs them again; only after `reset-all`
does the README still say to apply with `-replace`. Files:
- Scripts: `scripts/reset.py` (new), `scripts/reset_all.py` (the old `reset.py`),
  `scripts/reset_health.py` (removed), and `scripts/common/lab_objects.py` (new), which holds
  the lab agents, tool and connection and the drops for both scripts. Also `pyproject.toml`
  and the docstrings of `scripts/common/flink.py` and `topics.py`.
- SQL: the six agent INSERTs, and the comments in 2.2, 2.5, 5.1, 6.1, the seven `sink_*.sql`
  and `sql/checks/remediation_call_rate.sql`.
- Platform team: `platform-team/modules/developer/statements.tf` (the six copies and the
  comment above them), `platform-team/variables.tf` and `platform-team/README.md`.
- Evaluate: `scripts/evaluation/decisions.py` and `scripts/evaluate.py`. Coverage is now
  counted from the first health row in range, and stays empty when no metric decision exists
  at all.

Tests:
- `tests/test_reset.py`, new, from `test_reset_health.py`. It covers the matcher both ways
  (output INSERTs, lab object names, comments and `COMMENT` clauses), finished statements
  deleted too, the order deletes → drops → empties, a stuck statement, and source topics and
  state never touched.
- `tests/test_reset_all.py`, the old `test_reset.py`.
- `tests/test_agent_sql.py`, `tests/test_evaluate_decisions.py`, `tests/test_sql_pipeline.py`
  (comments) and `tests/conftest.py`.

**Pending (live check).** Statement delete, the drops and delete-records were tested only
against fakes. In a participant environment with the labs running, check three things.
`uv run reset` deletes exactly the output INSERTs and the agent statements, drops the agents,
the tool and the connection, empties the seven output topics, and leaves ops-sim and the source
topics alone. The rebuilt INSERTs fill the tables again with no duplicates. And how long the
agents take to catch up on a full day's history. In a demo environment, also check that a plain
apply after `reset` creates the deleted statements again: this assumes the provider drops a
statement it can no longer find from the state, instead of failing.

**Amended by D-073.** Eight output topics, `ticket_decisions` among them, and the
`remediation_decisions` DDL names two agents in its column comments.

**Superseded in part by D-076.** `uv run reset` no longer empties the three decision topics,
`remediation_decisions`, `ticket_decisions` and `patch_decisions`: they are upsert tables, and it
writes a tombstone for every key, which Flink reads as a DELETE, so the progress statement takes
those decisions back out of the score. It empties the other five output topics as before, and
never touches the progress INSERT or `progress`. The ops-sim topics it never touches are five:
`answer_key` replaced `service_incidents`, `ticket_answer_key` and `cve_answer_key`. A rebuilt
agent INSERT now overwrites its decisions.

**Superseded in part by D-089.** Section 5 is 5.1 to 5.3: the two classifiers and their
INSERTs, the router, and the responder and its INSERT. Reset empties `ticket_verdicts` and
`ticket_backlog` where it emptied `p1_tickets`, deletes the router, and drops
`p1_ticket_classifier` and `non_p1_ticket_classifier` where it dropped `ticket_classifier`.

### D-072 · DECISION · One agent per use case: the release agent for web-gateway, a health agent for payments
**What.** Section 4 has two use cases, each with its own detector and table: web-gateway's
fixed error-rate threshold (lab 2.2, `service_error_rate`, D-067) and payments' ARIMA on
latency and traffic (labs 2.3–2.5, `service_health`, D-068). The agents didn't follow that
split. The release agent answered both web-gateway's error-rate breaches
(`4.3_insert_release_agent_errors.sql`) and payments' latency anomalies
(`4.3_insert_release_agent.sql`), and the capacity agent answered payments' traffic anomalies
(`4.3_insert_capacity_agent.sql`). One agent spanning two use cases confused participants. And
since D-068 retired `SCALE_OUT`, the capacity agent answered `INVESTIGATE_UPSTREAM` or
`OBSERVE` and made no capacity decision, so its name promised something it didn't do. Spec:
`.scratch/one-agent-per-use-case/spec.md`.
**Options.** Agreed with the user on 2026-11-27, who asked for a clear separation, one agent
per use case, so that no participant meets an agent serving two:
- (a) Keep the release agent shared and only rename the capacity agent. → Leaves the
  confusion: one agent, two use cases, two tables.
- (b) A third agent: the release agent for web-gateway, a new latency agent for payments and
  the capacity agent for payments' traffic. → payments would still have two agents, and two
  agents would roll back on the same rule.
- (c) Merge payments into one agent: the capacity agent, renamed `health_agent`, takes
  payments' latency anomalies too, and the release agent keeps web-gateway alone.
**Choice.** (c).
- **The release agent: web-gateway alone.** Trigger `ERROR_RATE_HIGH`, actions
  `ROLLBACK | OBSERVE`, the same rule as before: `ROLLBACK` only when Last Change is `DEPLOY`,
  Seconds Since Deploy is under 600 and Previous Version is not N/A. Its prompt loses the
  payments latency example and every mention of latency, `LATENCY_HIGH`,
  `ML_DETECT_ANOMALIES` and payments. Its two examples are web-gateway's: the 3.4.3
  `ROLLBACK`, and a new `OBSERVE` on a breach (131 of 500 requests failed, 26.2 percent) whose
  last deploy went live 41 minutes ago, so there is no recent release to blame.
- **The health agent: every payments anomaly.** `capacity_agent` is renamed `health_agent`,
  after the table it reads. Actions `ROLLBACK | INVESTIGATE_UPSTREAM | OBSERVE`; Target is the
  version for a `ROLLBACK`, otherwise N/A. Its framework, stopping at the first match:
  1. `INVESTIGATE_UPSTREAM` when the trigger is `TRAFFIC_LOW`, even when a deploy went live
     minutes ago;
  2. `ROLLBACK` when the trigger is `LATENCY_HIGH` and the release agent's three conditions
     hold, with Previous Version copied into Target;
  3. `OBSERVE` for everything else: `TRAFFIC_HIGH` (no surge is ever injected, so more traffic
     than forecast is noise or the rebound after a drop), or `LATENCY_HIGH` with no recent
     deploy or no previous version.

  Four examples, one per path, in the spec's order rather than the framework's: the payments
  `ROLLBACK` (893 ms against 226 ms, back to 2.9.4, moved from the release agent), the
  `INVESTIGATE_UPSTREAM` and the `OBSERVE` on `TRAFFIC_HIGH` (kept from the capacity agent),
  and an `OBSERVE` on `LATENCY_HIGH` whose deploy went live 41 minutes ago (moved from the
  release agent). The role paragraph says payments normally takes about 300 requests per
  window on 2 replicas, explains the three triggers and says no surge is expected. The prompt
  keeps the house shape: OUTPUT FORMAT with the three labelled lines, the examples, `---`, the
  role, DECISION FRAMEWORK and STRICT VALUES, in one single-quoted string with no apostrophe,
  on `llm_textgen_model` with the same `WITH` options.
- **One INSERT per use case.** Lab 4.3 is no longer a three-leg fan-out off shared tables but
  two INSERTs. The latency leg is deleted and `4.3_insert_release_agent.sql` is the old
  `_errors` file under its name: it reads `service_error_rate`'s HIGH rows, and its header
  now carries the explanation the latency leg had (the filter below the join, the earliest
  offset, `INVALID`, the null `ticket_id`), since 5.2, 5.3 and 6.4 point at it.
  `4.3_insert_health_agent.sql` reads `service_health` from the earliest offset, with
  `latency_status = 'HIGH' OR traffic_status IN ('HIGH', 'LOW')` in a derived table below the
  `LATERAL` join. Each table has one reader, so no window reaches two agents.
- **The trigger keeps its precedence and is computed once.** The derived table works out
  `TRAFFIC_LOW` when `traffic_status` is LOW, `TRAFFIC_HIGH` when it is HIGH, otherwise
  `LATENCY_HIGH`, and that one alias feeds both the agent's `Trigger:` line and
  `remediation_decisions.trigger`. A window whose traffic is flagged is a traffic problem,
  whatever latency does, as when the routing between the latency and capacity legs carried the
  rule. So every window gets exactly the trigger it got before, and ops-sim (which resolves by
  trigger and action, never by agent, D-065), `evaluate` and the wall see the same triggers.
- **One input shape for every trigger**, every field always present: `SERVICE payments
  (CRITICAL)`, `Trigger:`, the latency line (average, expected, upper bound), the traffic line
  (count, expected, band), `Last Change` with `Seconds Since Deploy`, and `Previous Version`.
  The two detectors share their configuration and windows (lab 2.4), so they warm up together
  and a flagged row has every forecast and bound; the numeric fields take no `COALESCE`, as in
  the old legs.
- **Terraform (`deploy_labs`).** `create_release_agent`, `create_health_agent`,
  `insert_release_agent` (the error-rate INSERT) and `insert_health_agent`, chained in lab
  order after `insert_service_health`; `create_capacity_agent`, `insert_release_agent_errors`
  and `insert_capacity_agent` go. 16 lab statements, 31 statements and 38 resources with
  `deploy_labs`. No `moved` blocks: every renamed resource's SQL changed too, so Terraform
  replaces it either way.
- **Names everywhere else.** `LAB_AGENTS`, `uv run reset`'s printed steps, `reset-all`'s
  docstring, the wall's one comment that named an agent (it matches decisions by trigger),
  opsgen's docstrings and fixtures (a payments decision is `health_agent`, a web-gateway one
  stays `release_agent`), `sql/checks`, and `remediation_decisions`' header and column
  comments: `agent_name` is `release_agent, health_agent or ticket_responder`, and `target` is
  the version for a `ROLLBACK` from the release agent or the health agent, since both roll
  back. `uv run reset` drops only the current agents, so a leftover `capacity_agent` stays; an
  old 4.3 capacity INSERT is still deleted, because it writes `remediation_decisions`.
- **`evaluate` scores triggers, not only agents.** `AGENT_FOR_TRIGGER` sends
  `ERROR_RATE_HIGH` to the release agent and the three payments triggers to the health agent.
  With one agent per table, the agent no longer carries the traffic-before-latency rule; the
  trigger does. So `expected_agent` became `expected_triggers(row)`, the trigger the 4.3 INSERT
  works out for each table that flagged the row, and coverage matches on (service, window,
  agent, trigger): a decision with the wrong trigger leaves its row missing and is itself
  unexpected, which keeps the precedence check the per-agent coverage gave. "One agent per
  window" (`two_agents`) replaces "Mutually exclusive". A decision's context shows what its
  agent was given: the error rate, or the latency, the request count and the last deploy.
- **Out of scope**: the detectors, `service_health`, `service_error_rate`, the simulator's
  incidents and expected actions, and the ticket and security sections. Historical records
  stay as they were: older entries here, `checkpoints/`, `runs/`, other `.scratch` features,
  and `tests/fixtures/opswall/remediation_decisions.jsonl`, the 2026-11-12 live run, whose
  payments `LATENCY_HIGH` rows say `release_agent`.
**Why.**
- **Participants.** One agent per use case lets section 4 read as two stories, each with its
  own detector, table, INSERT and agent. An agent that answered web-gateway's breaches and
  payments' latency left participants unsure which use case it served.
- **The name.** The capacity agent has made no capacity decision since D-068 retired
  `SCALE_OUT`. `health_agent` names what it reads, `service_health`, and covers latency and
  traffic alike.
- **A merge, not a third agent.** A payments latency agent beside the release agent would
  make two agents that both roll back on the same rule, and payments would still have two
  agents, so it wouldn't be one per use case either. The merged rules don't conflict:
  `TRAFFIC_LOW` comes first, so a drop right after a deploy is still investigated upstream, as
  the separate legs had it.
- **The trigger in SQL, not in the prompt.** Computed once by the INSERT, every window keeps
  its trigger, so nothing downstream that keys on triggers moves, and the agent never has to
  choose between latency and traffic.
- One long-running statement fewer in section 4.
**Pending (live check).**
- The health agent against the answer key on Confluent Cloud: ≥ 95 % correct on every path,
  in particular no `ROLLBACK` on a `TRAFFIC_LOW` window that falls within 600 s of a deploy.
- Section 4 with two long-running INSERTs instead of three, against the pool's 10 CFU.
**Impact.** Four issues under `.scratch/one-agent-per-use-case/issues/`.

Issue 01 (the agents and their INSERTs): `sql/4.2_release_agent.sql` (web-gateway only; the
header names its one INSERT and D-072), `sql/4.2_health_agent.sql` (from
`4.2_capacity_agent.sql`), `sql/4.3_insert_release_agent.sql` (the old
`4.3_insert_release_agent_errors.sql`, under the deleted latency leg's name),
`sql/4.3_insert_health_agent.sql` (from `4.3_insert_capacity_agent.sql`). Comments:
`sql/sink_remediation_decisions.sql` (its header, `agent_name` and `target`),
`sink_service_error_rate.sql` and `sink_service_health.sql` ("the two agent INSERTs" was no
longer true), and "4.3 legs" → "4.3 INSERTs" in `5.2_insert_ticket_classifier.sql`,
`5.3_insert_ticket_responder.sql` and `6.4_insert_security_agent.sql`. The checks:
`sql/checks/remediation_routing.sql`, rewritten with three problems (the wrong agent for the
trigger, new; a window that reached two agents; the ticket routing), its row in
`sql/checks/README.md`, and `remediation_call_rate.sql` (its routing paragraph; the anomalous
count's `CASE` is the health INSERT's filter). Tests: `tests/test_agent_sql.py` (`HEALTH_AGENT`
for `CAPACITY_AGENT`, and the two 4.3 INSERTs; the release agent web-gateway only, with the
same rule and its two examples, their error-rate arithmetic checked; the health agent's four
examples, framework order and role; the health INSERT's filter; the trigger computed once and
used twice; the precedence, run on the `CASE` through the file's small SQL evaluator, whose
tokenizer now takes a bare backticked column; the input shape, every column it reads named in
the derived table and present in `service_health`; both metric INSERTs parse the answer
alike; labs 4.2 and 4.3 two files each; no file under `sql/` names the capacity agent, the
`_errors` file, "4.3 legs" or a "fan-out leg"; the ticket and security parse comparisons made
against the release INSERT).

Issue 02 (`deploy_labs`): `platform-team/modules/developer/statements.tf` (the four resources,
copied from their `sql/` files; `insert_p1_tickets` waits for `insert_health_agent`;
`remediation_decisions` takes both column comments; the counts in its comments),
`modules/developer/outputs.tf` (`lab_statements`), `modules/developer/variables.tf`,
`platform-team/variables.tf` (16 statements; `flink_max_cfu` names seven long-running
statements in sections 2 to 5) and `terraform.tfvars.example`; `platform-team/README.md` (the
`-replace` on `create_health_agent`; the two agent INSERTs of 4.3, one per use case; nine
workshop INSERTs, 16 lab statements, 38 resources, and `16 to add, 0 to change, 7 to destroy`
on starting over; "release and health agents" in the cost paragraph; stacks applied before
D-072 need nothing dropped, since only `remediation_decisions`' column comments changed and
nothing reads them); `platform-team/tests/developer_module.tftest.hcl` (the new names; 31
statements, nine lab INSERTs) and `environments.tftest.hcl` (31); `tests/test_platform_team_sync.py`
(`COPIED_LAB_STATEMENTS`). `terraform fmt`, `validate` and `test` (23 passed) offline; no
apply.

Issue 03 (reset, `evaluate`, the wall, opsgen): `scripts/common/lab_objects.py`
(`LAB_AGENTS`), `scripts/reset.py` (step 2 prints 4.2's two agents, then 4.3's two INSERTs),
`scripts/reset_all.py` (docstring), `scripts/evaluation/decisions.py` (`HEALTH_AGENT`,
`AGENT_FOR_TRIGGER`, `expected_triggers`, coverage by trigger, `two_agents`, `describe`, the
docstring), `scripts/evaluate.py` (the routing note, "One agent per window" in the report and
in Acceptance, the missing list with agent and trigger, the unexpected line),
`scripts/opswall/state.py` (the `DecisionMark.agent` comment), `opsgen/sinks.py` (docstring).
Tests: `tests/test_evaluate_decisions.py`, rewritten for one agent per table (health rows on
payments; the trigger-to-agent map, an agent no lab creates, the wrong trigger for a row, a
window in both tables, the context for every health trigger, a render of the routing
section), `tests/test_reset.py` (also: every file the next steps name exists under `sql/`),
`test_reset_all.py`, `test_opswall_state.py`, `test_evaluate_tickets.py`,
`tests/test_agent_sql.py` (`HEALTH_AGENT` from the scorer, so the prompt is checked against
`ALLOWED_ACTIONS` again; the scorer's `expected_triggers` agrees with the INSERT's `CASE`),
and the fixtures in `opsgen/tests/test_engine.py`, `test_simulation.py`, `test_decisions.py`
and `test_output.py`. `scripts/evaluate.py`, `test_engine.py` and `test_output.py` also take
`ruff format`'s fixes to a few lines already unformatted at HEAD.
`opsgen/tests/test_deploy_clock.py` keeps `release_agent` on its web-gateway decision.

Issue 04 (this entry and the docs): D-068's heading and a closing note. The prose docs needed
nothing more: the root `README.md` is the title and the video, issue 02 had updated
`platform-team/README.md`, and `PLAN.md` is the gitignored Phase 0 plan, kept as history.
`uv run pytest`: 961 passed.

Amends D-032 (routing and coverage by trigger), D-067 (the release agent's error-rate INSERT is
`4.3_insert_release_agent.sql`, and its prompt names one trigger), D-069 and its D-070
amendment (16 statements, 38 resources, `create_health_agent` among the seven replaced on
starting over) and D-071 (five agent INSERTs, not six). Partly supersedes D-068 (the metric
agents).

**Amended by D-073.** The 4.3 INSERTs write no `ticket_id`, `remediation_decisions`'
`agent_name` is `release_agent` or `health_agent`, and `remediation_routing.sql` checks two
problems: the ticket routing went with the ticket rows.

**Amended by D-076.** `remediation_decisions` is an upsert table keyed by `(window_end,
service_name)`, so a window keeps one decision, the last written. A window that reached two
agents can no longer be seen: `two_agents`, "One agent per window" in `evaluate`'s report and in
Acceptance, and `remediation_routing.sql`'s second problem are gone. The wrong agent for a
trigger is still checked, on the decision that is left.

**Amended by D-102.** The release agent's rule: `ROLLBACK` only when the window's log lines show
exceptions from web-gateway's code, the last change is `DEPLOY` and the previous version is not
null. The 600 s condition and `seconds_since_deploy` leave its input and prompt; `log_lines` joins
them, from `web_gateway_log_windows`. Its examples are a `ROLLBACK` (exceptions in the logs), an
`OBSERVE` on a network fault (a release just went live, the logs all INFO) and an `OBSERVE` on the
window a rollback landed in.

### D-073 · DECISION · One decisions table per use case: the ticket responder writes `ticket_decisions`
**What.** D-068 put the ticket responder's decisions (lab 5.3) into `remediation_decisions`,
with a nullable `ticket_id`, "so there is one decisions table for ops-sim, the wall and
`evaluate`". It didn't hold up. A ticket row faked the metric shape: the ticket's `event_time`
in `window_end`, an `agent_name` and a `trigger` (`HIGH_SEVERITY_TICKET`) that never changed,
a `target` that was always null. Every reader had to branch on `ticket_id`: the wall
(`apply_decision` sent such a record to its ticket), `evaluate` (`DecisionRow.is_ticket`, and a
"misrouted" check that only existed because three agents shared the table), the SQL checks
(`WHERE ticket_id IS NULL` in every leg, and a whole "ticket routing" leg), and the two 4.3
INSERTs wrote a ninth value, `CAST(NULL AS STRING)`. ops-sim, the first of the three readers
D-068 named, decoded a ticket row only to resolve nothing with it. Section 6 had already gone
the other way: D-070 gave the security agent its own `patch_decisions`, because every reader
of `remediation_decisions` would have misread its rows. Spec:
`.scratch/split-ticket-decisions/spec.md`.
**Options.** Agreed with the user on 2026-11-27. The branches that mattered:
- Keep D-068's one table and its branches, or one decisions table per use case. → One per use
  case, the rule D-070 had followed for section 6 without stating it.
- Which agents share a table. → Those whose input is the same kind and who answer in the same
  shape. The release agent and the health agent both decide on a service window, so section 4
  keeps one table. A ticket is not a window.
- What a ticket decision row holds: the decision and a `ticket_id` to join on, the whole ticket
  copied from `ticket_triage`, or the ticket's identifiers. → The identifiers: its time, id,
  source and subject, then the decision.
- `remediation_decisions` renamed for its two remaining writers, or kept. → Kept, with its
  pre-D-068 columns.
- ops-sim reads the ticket decisions too, or not. → Not: tickets are fire and forget for it.
- The wall shows the split, or not. → Not: plumbing only.
**Choice.**
- **One decisions table per use case, shaped by its input.** Section 4 →
  `remediation_decisions` (the release agent and the health agent). Section 5 →
  `ticket_decisions` (the ticket responder). Section 6 → `patch_decisions`, unchanged (D-070).
  A future use case gets its own table and never adds columns to an existing one.
- **`ticket_decisions`** (`sql/sink_ticket_decisions.sql`), self-contained like
  `patch_decisions`: the ticket first, copied from `ticket_triage`, then the decision. Seven
  columns, in this order: `event_time` TIMESTAMP(3), when the ticket was created; `ticket_id`;
  `source` (`ZENDESK` or `SERVICENOW`); `subject`; `action` STRING NOT NULL, `ROLLBACK`,
  `SCALE_OUT` or `INVESTIGATE_UPSTREAM`, or `INVALID` when the call failed or the answer did
  not parse; `reason`; `raw_response`. A 5 s watermark on `event_time`. No `agent_name`,
  `trigger` or `target`, no `service_name` (always checkout) or `priority` (always P1), and no
  description or classifier reason, which `ticket_triage` holds under the same `ticket_id`. The
  `WITH` options are exactly `ticket_triage`'s (append, delete cleanup, read-uncommitted,
  create-time, 24 h, earliest-offset, Avro, one bucket). The wall already reads a
  `ticket_triage` or `patch_decisions` record's Kafka timestamp as the moment an agent's run
  ended, and reads a `ticket_decisions` one the same way. No Real-Time Context Engine:
  `rtce_topics` stays `[patch_decisions]`, since nothing asks about ticket decisions over MCP.
  The file name is load-bearing: `tests/test_agent_sql.py` finds the columns an INSERT writes
  in `sink_<table>.sql`. **Superseded in part by D-089:** `priority` is no longer always P1,
  since the responder answers the HIGH P2 and P3 tickets too. The table still has no
  `priority` column: the wall and `evaluate` take it from `support_tickets`. The wall reads
  the verdicts' Kafka timestamps from `ticket_verdicts`, not `ticket_triage`.
- **`remediation_decisions` goes back to its pre-D-068 shape** and keeps its name: eight
  columns, `ticket_id` dropped. Its comments: `agent_name` `release_agent` or `health_agent`;
  `trigger` `LATENCY_HIGH`, `ERROR_RATE_HIGH`, `TRAFFIC_HIGH` or `TRAFFIC_LOW`; `action`
  `ROLLBACK`, `INVESTIGATE_UPSTREAM`, `OBSERVE` or `INVALID`, no `SCALE_OUT`; `window_end` only
  a window's end; `target` keeps D-072's comment. Its header names two writers, the two 4.3
  INSERTs.
- **The writers.** Lab 5.3's INSERT writes `ticket_decisions`: `tr.event_time`,
  `tr.ticket_id`, `tr.source`, `tr.subject`, the action's `CASE`, the reason and
  `a.agent_response`. Its HIGH filter, its input and its parsing don't change. The two 4.3
  INSERTs lose their trailing `CAST(NULL AS STRING)`. The copies in `statements.tf` follow,
  character for character.
- **ops-sim never reads `ticket_decisions`.** It keeps tailing `remediation_decisions`. It never
  had ticket code: a ticket row decoded like any other and resolved nothing, since checkout
  never has an incident (D-065). Only docstrings and tests named ticket rows. `SCALE_OUT` can no
  longer reach it at all.
- **The wall: plumbing only, nothing on screen changes.** A fifteenth consumer thread reads
  `ticket_decisions` as the `patch_decisions` one does: 10 minutes back, with Kafka timestamps
  (`use_kafka_ts=True`; without it the answer falls back to the ticket's `event_time` and the
  Responder bars lose their length). `apply_ticket_decision`, keyed by `ticket_id` in the
  pattern of `apply_patch_decision`, replaces `_apply_ticket_decision`: it reads `event_time`
  when nothing has set it yet, the `action` (`INVALID` when missing), the `reason`, and the
  Kafka timestamp as `answered_at`, the earliest winning. `apply_decision` is metric only. The
  Responder lane, its tooltip, the Issues panel's "Median time to remediate", the status and the
  header look as before.
- **The wall's dead `SCALE_OUT` goes.** Since D-068 only a ticket row could carry `SCALE_OUT`
  in `remediation_decisions`, and now none can, so its `FIX_ACTIONS` entry, the "Scaled out to N
  replicas" status and its `targetText` case in `opswall.js` are removed. `ACTION_WORDS` keeps
  "Scale out" for the Responder bars.
- **`evaluate`.** `ticket_decisions` joins the ticket tables (`--ticket-decisions-topic`,
  `--ticket-decision-rows`, `--dump-ticket-decisions`), and `--decisions-topic`,
  `--decision-rows`, `--dump-decisions` and `--no-decisions` are metric only. The ticket half
  reads a row type of its own, `TicketDecision` in `scripts/evaluation/tickets.py`, since
  `DecisionRow.from_record` requires a `window_end` and a `service_name`. The misrouted and
  bad-target checks go: a table with one writer and no agent, trigger or target column can't
  hold either mistake. The routing error, a decision on a ticket with no HIGH verdict, stays,
  and so do the first answer per ticket by Kafka timestamp, the unexpected answers and the
  `INVALID` actions. `TICKET_RESPONDER`, `SCALE_OUT` and the responder's three actions
  (`RESPONDER_ACTIONS`) move to `tickets.py`; `HIGH_SEVERITY_TICKET` is gone; `DecisionRow`
  loses `ticket_id` and `is_ticket`. `score_tickets(tables, range_from, range_to)` finds the
  decisions in `TicketTables`. An empty `ticket_decisions` gets the ticket tables' usual hint
  ("has no rows yet"), and a stack applied before D-073, which has no such topic, gets "doesn't
  exist yet", as a missing `p1_tickets` does.
- **The SQL checks.** `remediation_routing.sql` loses its third problem, the ticket routing,
  and the first two lose their `ticket_id` filters. `remediation_call_rate.sql` counts the metric
  decisions with a plain `COUNT(*)` over `remediation_decisions`, and the ticket decisions with
  one over `ticket_decisions`.
- **Terraform and the counts.** `create_ticket_decisions_table` sits in the `depends_on` chain
  between `ticket_triage` and `critical_cves`, and `flink_statements` lists it. `OUTPUT_TOPICS`
  gains `ticket_decisions`, after `ticket_triage`, so `uv run reset`, `reset-all`, the readiness
  check and `provision` pick it up. 15 tables (7 source and 8 output), 16 statements and 23
  resources per developer; with `deploy_labs`, 32 statements and 39 resources; 15 topics on the
  wall.
- **Stacks built before D-073** (`platform-team/README.md`, "Updating stacks you built
  earlier", in place of D-068's steps): `uv run reset` to stop the agent INSERTs, ``DROP TABLE
  `remediation_decisions`;`` in `RIVER-OOPS-DEMO-CLUSTER`, apply (it recreates the table
  without `ticket_id` and creates `ticket_decisions`), then restart 4.3 and 5.3. Without the
  drop, `IF NOT EXISTS` keeps the nine-column table and the 4.3 INSERTs, which write eight
  values, fail. On such a stack `uv run reset` ends with `Topic ticket_decisions: MISSING` and
  exits nonzero, after it has deleted the statements and dropped the agents; the README says so.
- **Out of scope**: the attendee walkthrough `docs/tracks/PRE-PROVISIONED.md`, which is not in
  this repo and which the user carries over by hand (lab 5.3's table, any "one table of
  decisions" claim, any query that reads ticket decisions from `remediation_decisions` or
  filters on `ticket_id`, `HIGH_SEVERITY_TICKET` or `ticket_responder`, the counts); the wall's
  silence on a missing topic, true of every topic. Historical records stay as they were: D-068's
  body (it gets pointers), `checkpoints/` and the other `.scratch` features.
**Why.**
- **The fan-in bought nothing.** One decisions table for ops-sim, the wall and `evaluate` only
  moved the split into each reader: ops-sim resolved nothing with a ticket row, and the wall,
  `evaluate` and the checks each set the ticket rows apart before doing anything with them. The
  cost was a table whose columns meant different things from row to row.
- **Shaped by its input.** A table reads honestly when every row fills every column with the
  same meaning. The two section 4 agents' rows do: a service, a window, an agent, a trigger, a
  target for a rollback. A ticket has none of the window's columns and an identity of its own,
  so it gets its own table, as D-070's findings did.
- **The ticket's identifiers, copied.** The wall and `evaluate` key a decision by `ticket_id`.
  `event_time` carries the watermark and gives the wall the ticket's time even when the
  decision arrives before the ticket's other records. `source` and `subject` make a row
  readable on its own, in the Console or a dump, without a join. Copying the rest would store
  the ticket twice, and `service_name` and `priority` are constants here.
- **One writer, nothing to misroute.** With one writer and no agent, trigger or target column,
  the misrouted and bad-target checks and the routing check's ticket leg could never fail, so
  they go rather than stay as dead code. The same goes for the wall's `SCALE_OUT` metric path.
- **Nothing visible changes**, so the live check of the wall is that it looks as it did.
**Pending (live check).** After the README's migration steps, the apply and a restart of 4.3
and 5.3: checkout's Responder bars still read e.g. "Scale out in 6s", not "No answer", which
also answers D-068's question about the decisions' Kafka timestamp for this table; the tooltip
shows the action and the reason, and "Median time to remediate" is filled in. `uv run evaluate`
scores the responder's answers, and its metric half is unchanged. `remediation_call_rate.sql`'s
"ticket decisions" tracks its "HIGH ticket_triage rows", and `remediation_routing.sql` returns
no rows. `uv run reset` empties `ticket_decisions` too.
**Impact.** Five issues under `.scratch/split-ticket-decisions/issues/`. `uv run pytest`: 961
passed before, 967 after issue 01, 967 after 02, 965 after 03, and 961 after 04 and 05.

Issue 01 (the tables, their writers, Terraform, the topic lists and the checks):
`sql/sink_ticket_decisions.sql` (new: the seven columns, `ticket_triage`'s `WITH` block and
watermark, and a header in the style of `sink_patch_decisions.sql`: no RTCE, ops-sim doesn't
read it, why read-uncommitted), `sql/sink_remediation_decisions.sql` (`ticket_id` gone, the
comments reverted, two writers, a D-073 paragraph on where the other two agents write, and a
migration pointer to the README), `sql/5.3_insert_ticket_responder.sql` (the INSERT, and the
header paragraphs that explained the fan-in), `sql/4.3_insert_release_agent.sql` and
`sql/4.3_insert_health_agent.sql` (no trailing null, and no sentence about it),
`sql/sink_ticket_triage.sql` (5.3 writes `ticket_decisions`), `sql/checks/remediation_routing.sql`
(leg 3 gone; legs 1 and 2 lose `ticket_id IS NULL` and their `ticket_id` output column, and leg 1
its `HIGH_SEVERITY_TICKET` exclusion), `remediation_call_rate.sql` and `sql/checks/README.md`.
Terraform: `platform-team/modules/developer/statements.tf` (`create_ticket_decisions_table`,
which `critical_cves` now depends on; the `remediation_decisions` heredoc and the copies of the
three agent INSERTs regenerated from `sql/`; the counts; the RTCE note says `ticket_decisions`
gets none), `modules/developer/outputs.tf`, `modules/developer/main.tf`, `platform-team/main.tf`,
`platform-team/outputs.tf` and `platform-team/README.md` (the table list, the 23 resources,
sixteen statements, fifteen tables in the readiness row, 39 and 23 in the demo, fifteen topics,
eight output topics, and the migration steps above in place of D-068's);
`platform-team/tests/developer_module.tftest.hcl` and `environments.tftest.hcl` (16 and 32
statements, `ticket_decisions`' columns and options, no `ticket_id` in `remediation_decisions`,
5.3 writes `ticket_decisions`; RTCE still on exactly one topic). Python:
`scripts/common/topics.py` (`ticket_decisions` after `ticket_triage`, in lab order), and the
docstrings and messages of `scripts/reset.py`, `scripts/reset_all.py` and
`scripts/preprovisioned/provision.py`. Tests: `tests/test_agent_sql.py` (no `ticket_id` among the
metric columns; the responder's seven; `test_no_4_3_insert_writes_a_ticket`; the reverted
comments checked against the scorer's agents and actions; three tests on the new table),
`tests/test_schema_vs_ddl.py`, `tests/test_platform_team_sync.py`, `tests/test_reset.py` (its
help test now normalizes whitespace, since argparse wrapped the longer description),
`tests/test_reset_all.py`, `tests/test_preprovisioned_readiness.py` (15 tables), and the schema
in `opsgen/tests/test_decisions.py`, which is compared with the DDL. `terraform fmt`,
`init -backend=false`, `validate` and `test` (23 passed) offline; no apply.

Issue 02 (the wall): `scripts/opswall/consumer.py` (`TICKET_DECISIONS_TOPIC`, its thread after
`ticket_triage`, fifteen topics, the Kafka-timestamp comment), `scripts/opswall/state.py`
(`apply_ticket_decision`; `apply_decision` without its `ticket_id` branch, with a docstring;
`FIX_ACTIONS` is `ROLLBACK` and `INVESTIGATE_UPSTREAM`; no "Scaled out" status; the module
docstring and the `Ticket` comments), `static/opswall.js` (no `SCALE_OUT` in `targetText`),
`scripts/opswall/app.py` (fifteen topics). `apply_ticket_decision` doesn't fill the ticket's
`source` and `subject` from the decision, so it reads exactly what the spec lists. Tests:
`tests/test_opswall_state.py` (`_respond` sends the seven-column record through
`apply_ticket_decision`; "a ticket decision stays out of the metric rows" now sends two
responder decisions that way; a decision without a `ticket_id` is ignored; the `SCALE_OUT` tile
case is gone; a payments metric test answers `INVESTIGATE_UPSTREAM` where it answered
`SCALE_OUT`), `tests/test_opswall_ingest.py` (`TICKET_DECISIONS_SCHEMA`, a ticket decision
through the real Avro path, 15 topics; `DECISIONS_SCHEMA`, left unused, deleted).

Issue 03 (`evaluate`): `scripts/evaluation/tickets.py` (`TICKET_DECISIONS`, `TICKET_RESPONDER`,
`SCALE_OUT`, `RESPONDER_ACTIONS`; `TicketDecision`, where a null or blank action reads as
`INVALID`, as on the wall; `TicketTables.decisions`; `score_tickets` and `TicketReport` without
`bad_targets` and `misrouted`; the docstring), `scripts/evaluation/decisions.py` (the ticket
constants, `DecisionRow.ticket_id`, `is_ticket` and the filter gone; `ACTIONS` is `ROLLBACK`,
`INVESTIGATE_UPSTREAM` and `OBSERVE`; `DecisionReport.read` counts every decision; the
docstring), `scripts/evaluation/detection.py` (docstring), `scripts/evaluate.py` (the options;
`_load_tickets` reads `ticket_decisions` after `ticket_triage`; `remediation_decisions` is read
for the metric half only; `_render_tickets` without the misrouted and bad-target lines; the
docstring). Tests: `tests/test_evaluate_tickets.py` (`TicketDecision` answers; the end-to-end
harness writes `ticket_decisions`; the usual empty-table hint; the dump round trip on the new
options; the first answer by Kafka timestamp; `ticket_decisions` among the missing tables; the
misrouted and bad-target tests gone), `tests/test_evaluate_decisions.py` (D-068's ticket section
gone), `tests/test_agent_sql.py` (the responder's constants from `tickets.py`, and `ACTIONS =
(*METRIC_ACTIONS, SCALE_OUT)`, so the 4.3 INSERTs are still checked never to accept
`SCALE_OUT`).

Issue 04 (ops-sim), docstrings and tests only: `opsgen/decisions.py` (the feed reads the two 4.3
agents' decisions; the responder writes `ticket_decisions`, which ops-sim never reads),
`opsgen/engine.py` (`Decision` no longer says that `SCALE_OUT` leaves the replicas alone),
`opsgen/tests/test_decisions.py` (D-068's four ticket-decision tests and their helpers gone; the
one on a health decision with a null `ticket_id` only repeated other tests once the column
went).

Issue 05 (this entry and the docs): `DECISIONS.md` (this entry; "Superseded in part by D-073"
pointers in D-068, its heading and a closing note; one-line amendments to D-034, D-050, D-065,
D-070, D-071 and D-072 where a sentence had become false), `docs/data-flow.md` (checkout's flow
ends in `ticket_decisions`; `remediation_decisions` is web-gateway's and payments'; the layout)
and `docs/data-flow.html`, regenerated with the gitignored `.scratch/data-flow/build.py`, whose
hard-coded drawing now ends checkout's row in `ticket_decisions` and drops checkout's tab up to
`remediation_decisions`. The sweep of the tree for `remediation_decisions` and `ticket_id`
found no other claim that ticket decisions live in `remediation_decisions`, and one stale
comment: `DecisionReport.bad_targets` in `scripts/evaluation/decisions.py` named a wrong replica
count, a check gone since D-068.

Amends D-034 (eight columns again), D-050 (Terraform creates `ticket_decisions`, and
`remediation_decisions` without `ticket_id`), D-065 (ops-sim never sees a ticket decision),
D-069 (23 resources per developer; 32 statements and 39 resources with `deploy_labs`), D-071
(eight output topics; the DDL's comments name two agents) and D-072 (no null `ticket_id`, the
`agent_name` comment, the routing check's ticket leg). Partly supersedes D-068 (where the ticket
responder writes, `remediation_decisions.ticket_id`, and what was built on the shared table).

**Amended by D-076.** `ticket_decisions` is an upsert table keyed by `(event_time, ticket_id)`:
`evaluate` scores a ticket's row, the latest value, no longer its first answer by Kafka
timestamp, and `uv run reset` writes a tombstone for every key instead of emptying the topic.
14 tables (5 source, 8 output and `progress`), 16 statements and 23 resources per developer, 32
statements and 39 resources with `deploy_labs`, and 14 topics on the wall, where this entry has
15 tables and 15 topics.

**Superseded in part by D-089.** A ticket decision's priority is no longer a constant: the
responder answers every HIGH verdict, P2 and P3 tickets included. `ticket_decisions` keeps its
seven columns.

**Amended by D-091.** Section 4 no longer keeps one table: the release agent writes
`web_gateway_decisions` and the health agent `payments_decisions`, so this entry's rule, one
decisions table per use case, holds with no exception. `ticket_decisions` and `patch_decisions`
are now `checkout_decisions` and `code_security_decisions`.

### D-074 · DECISION · checkout's timeline redrawn on the security row's design, one renderer for both rows
**What.** checkout's "Tickets and agent runs" (spec decision 34) was still the div timeline of
D-068. Its lane chips sat inside the plot and covered its left edge; a P1 was a full-height line
with a label; the bar labels fought each other and the chips, so they hid; two bars in one lane
drew over each other; every bar was a tab stop of its own; and the Responder lane was blue. The
security row's issue 13 (D-070) had fixed the same problems on its own timeline. Spec:
`.scratch/checkout-tickets/issues/13-timeline-redesign.md`.
**Options.** Settled with the user in a grilling session on 2026-11-28. The branches that mattered:
- A copy of the security row's renderer for checkout, or one renderer both rows configure. → One
  renderer. A copy would drift, and the div timeline it replaces had checkout as its last user.
- The pill's label: the words of the ticket's latest run (the responder's if it took the ticket
  over, else the classifier's), or a ticket-level label the state would compose. → The latest
  run's words, as the security row's pill reads its run's. The responder starts the moment a HIGH
  verdict lands, so "High in 4s" never shows on a pill: it goes from "Working 3s" to the
  responder's "Working 0s". Accepted; the tooltip carries the verdict.
- The tone of those words: by the outcome, or by whether the outcome was right. → By the outcome:
  the answer key stays the Issues panel's and `evaluate`'s (spec decision 36), and the wall's
  timeline shows what the agents said, not a score.
**Choice.**
- **One SVG timeline, configured per row.** `drawSecurityTimeline` and its helpers became
  `drawTimeline` and neutral helpers (`timelineChart`, `timelineItems`, `drawBar`, `arrow`,
  `updateMark`, `placePills`, `TL_Y`, `TL_GUTTER`, `TL_BAR`, …), and the timeline's classes went
  from `sc-*` to `tl-*`. A row's config (`TICKET_TIMELINE`, `SECURITY_TIMELINE`) says the title,
  the legend if any, the gutter's words, its two lanes (each with an accent square for a Streaming
  Agent or a dashed lavender one for an external agent, and a chip or a detail line), how an item
  is built from the snapshot, its tooltip, what its pill says, and how an item's bars and handoff
  are drawn. The security row looks exactly as before. The old div timeline is gone: `updateTimeline`,
  `timelineParts`, `updateChips`, `placeLabels`, `overlaps`, `runTip`, `pct`, the old
  `TICKET_TIMELINE` and `timelineHTML` (the two names now hold checkout's config and the shared
  title line), and its `.tk-*` CSS; the left side's `.tk-*` classes stay.
- **checkout's layout** is the security row's, band for band and px for px (260 px tall, a 118 px
  gutter, a 340 px plot at 1440 px): the pills; "P1 tickets" and a diamond per P1 ticket; the
  "Classifier" lane with its chip; "↓ High verdict" in the gap; the "Responder" lane with its chip;
  "Other tickets" and a faint tick per P2 or P3, one style for both; the axis. The title line has
  "Tickets and agent runs" alone: no legend, since nothing is hatched, and no "Both agents idle" /
  "1 of 2 agents working", since the chips say each lane's state.
- **Both agents are Streaming Agents**, so both lanes' squares, bars and "Working" chips are the
  accent; the Responder's blue goes, and `--blue` stays the wall's focus colour. Their handoff is
  one-way, through `ticket_triage`, so it is one accent arrow down, from the classifier's bar's
  bottom edge to the responder's bar's top edge at the moment the responder starts: no reply
  arrow, no band, no hatch, and no text on the bars. Each lane splits on its own tracks.
- **A P1 ticket's marks**: its diamond, the one tab stop, with a dotted link to its classifier
  run; its pill, the ticket id over the latest run's label in its tone's colour (the id alone
  before lab 5.1 routes it); and one tooltip for every part of it, with the subject, priority, id
  and source, and each agent's label, verdict or action and reason (or that it is still waiting,
  or gave no answer). While one ticket is hovered or focused, the others' marks and the ticks dim.
- **The state says the words and their tone.** Each ticket run gets `tone` (`_ticket_tone`, beside
  `_ticket_run`): the classifier's "good" for HIGH, "muted" for LOW, "bad" for INVALID and "No
  answer"; the responder's "good" for any action but INVALID, "bad" for INVALID and "No answer";
  null while open. Each gets `track` and `split` from `_tracks`, now one rule for any lane, keyed by
  the run's ticket or finding: checkout's two lanes each on their own, over every run the state
  holds. Each mark gets `subject` and `sourceName`. `agentsText` and `agentsWorking` go. The lanes
  JSON and the other rows' snapshots don't change.
**Why.**
- **The security row's principles hold for checkout's chart**: a gutter for the lane names, so no
  text sits in the plot; a track for the important items, each with a diamond and a two-line
  sticky pill; faint ticks for the rest; a gap between the lanes for the handoff; split tracks for
  overlapping runs; one tooltip, one chain highlight and one tab stop per item; and the state, not
  the page, saying the words and their tone.
- **The difference is the Streaming Agents.** The security row's second lane is an external agent
  that our agent calls over A2A and waits on, so it has its own colour, a hatch, a call down, a
  reply up and a band. checkout's responder is another Streaming Agent that picks the ticket up
  from a topic once the classifier is done: nothing waits, nothing comes back, so one colour and
  one arrow say it.
- **One renderer** keeps the two rows lined up on the wall, the same bands at the same heights, and
  a fix to one row's timeline reaches the other.
**Impact.** `scripts/opswall/state.py` (`_ticket_tone` and `VERDICT_TONES`; `_tracks(runs,
id_of)` for one lane of either row; `_ticket_row` assigns each lane's tracks over every run and
drops `agentsText` and `agentsWorking`; `_ticket_run_json` writes `tone`, `track` and `split`; the
marks' `subject` and `sourceName`; the module docstring), `scripts/opswall/static/opswall.js` (the
"Ticket row" and "Security row" sections configure the new "Timeline" section; the old div
timeline gone), `scripts/opswall/static/opswall.css` (the timeline's rules renamed `tl-*`, the
old timeline's `.tk-*` rules gone, the left side's kept). Tests, written first:
`tests/test_opswall_state.py` (21 new tests: `tone` for each verdict and each action, null while
open, "bad" for "No answer", and by the outcome, not whether it was right; `track` and `split` on
lone runs, two and three that overlap, and a live run split the moment a second starts, in each
lane; a track holding as an earlier run leaves the window; the responder's tracks apart from the
classifier's; the security row and the service rows unchanged. Existing tests changed with the
fields: checkout's keys, the marks with `subject` and `sourceName`, the full run dicts, the lanes
without `agentsText`, and the security row's issue 13 test, which now expects checkout's runs to
carry `tone`, `track` and `split`; two counter tests lost their `agentsWorking`) and
`tests/test_opswall_server.py` (no `agentsText` or `agentsWorking`). 27 failed before the change:
the 21 new tests, those five and the server test. `uv run pytest`: 961 passed before, 982 after.
The page has no tests. The throwaway harness
`.scratch/checkout-tickets/research/issue13_wall_render.py`, a copy of the security row's issue 13
harness with the same held clock and seeded records, passes 1083 of 1083 checks in headless Chrome.
They cover eight checkout frames at 1440 and 820 px (High then Roll back, with the arrow and the
green pill; Low; the classifier's Invalid and No answer; the responder's Invalid and No answer;
both agents live, with a P1 lab 5.1 hasn't routed yet; two overlapping classifier runs on tracks 0
and 1; three P1 tickets, the oldest pill dropped at 1440 px; the P2 and P3 ticks), hover and the
dimming from every part of a ticket, the focus walk across the diamonds, the axis at 600 px and
reduced motion. The other rows are checked against HEAD's page drawn from HEAD's state in the
security harness's twelve scenes at 1440 and 820 px: web-gateway's, payments' and the security
row's crops are the same PNG byte for byte, web-gateway's and payments' DOM is HEAD's, and the
security row's is HEAD's once `sc-` reads `tl-`. The security row hovered and focused is the same
image, DOM and tooltip as well. checkout's taller chart moves the rows below it down 63 px at 820
px, so HEAD's page holds its checkout row at the height of ours for the crops; in place, the page's
dot grid round the rows and the anti-aliasing of payments' traffic line differ, as a control on
HEAD's own rows shows. Docs: this entry, D-068's "Amended by D-074", a line in D-070's issue 13
paragraph, and `.scratch/checkout-tickets/spec.md` (decision 34's "Redrawn by issue 13", and item 13
in its Issues list). `docs/data-flow.md` doesn't change: no data moves differently. Amends D-068
(spec decision 34's timeline) and D-070 (its issue 13 renderer is now shared).

### D-075 · DECISION · The ops wall opens the data-flow diagram over itself
**What.** A way to show `docs/data-flow.html`, the data-flow diagram, from the ops wall without
leaving it: the wall's websocket and its drawing keep running while the diagram is up.
**Options.** Settled with the user in a grilling session on 2026-11-28. The branches that mattered:
- Over the browser window, or the Fullscreen API. → The window. The Fullscreen API takes Esc for
  itself, so Esc would leave fullscreen and the overlay open.
- How the wall gets the diagram: a route that reads `docs/data-flow.html`, or a copy in
  `static/`. → The route: one file, and a rebuild shows on the next open.
- The diagram in an iframe, or its SVG pulled into the page in a shadow DOM. → The iframe: the
  diagram's page-wide CSS (`html`, `body`, `svg`, `text`) stays out of the wall's, at the cost of
  one Esc listener on the iframe's window.
- A `#data-flow` in the URL, so Back closes it and a reload reopens it. → No: `/data-flow` alone
  is the direct link.
**Choice.**
- **`GET /data-flow`** serves `docs/data-flow.html`, read on every request, with the index's
  no-cache headers.
- **A "Data flow" link** in the header, before "Updated", in the connection label's type. It is a
  real `<a href="/data-flow">`: a plain click opens the overlay, a click with a modifier opens the
  diagram in a new tab. "Data flow (/)" on hover.
- **`/` opens it too**, from anywhere on the wall, with Shift (some layouts need it for `/`) but
  not Cmd, Ctrl or Alt, and does nothing while it is open. The session had settled on no key; the
  user asked for this one after it.
- **The overlay** is a modal `<dialog>` over the whole window with the diagram in an iframe,
  loaded on the first open and kept. It opens and closes at once, with no zoom or pan: the
  diagram fits the window. While it is open the wall behind keeps taking and drawing snapshots,
  but is inert and doesn't scroll; the wall's tooltip hides as it opens.
- **It closes** on a 32 px × in the top-right corner (the tooltip's colours, "Close (Esc)" on
  hover) or Esc, from the wall's page or, after a click in the diagram, from the iframe's. Focus
  goes back to what had it before the overlay opened, the link after a click, and the wall is
  where it was. Opened with `/` from no element in particular, there is nothing to give focus back
  to: a click in the diagram would leave it in the hidden iframe, with every key going there, so
  closing takes focus off anything inside the dialog.
**Why.** The diagram explains what the wall shows, and a presenter switches between the two in
front of the room: a new tab or a navigation would drop the wall's connection and its place.
**Impact.** `scripts/opswall/server.py` (`DATA_FLOW` and the `/data-flow` route),
`scripts/opswall/static/index.html` (the link and the dialog), `opswall.css` (`.diagram-link`,
`.diagram`, `.diagram-close`, `html.diagram-open`), `opswall.js` (the "Data flow" section).
Tests: `tests/test_opswall_server.py` (the route serves the diagram with no-cache), written first;
`uv run pytest`: 982 passed before, 983 after. The page has no tests; a throwaway CDP harness
passed 34 of 34 checks in headless Chrome at 1440 × 900: open on a click, on Enter and on `/`
(and Shift+7 sending `/`), not on Cmd, Ctrl or Alt with `/`; focus on the ×, the dialog over the
whole window, the wall still updating and not scrolling, Esc from the page and from inside the
diagram, the ×, focus back on the link at the same scroll, focus not left in the iframe after
`/`, a click in the diagram and Esc, the iframe kept, Cmd-click to a new tab. A CDP Escape hides the page in headless Chrome (no animation
frames, so the dialog's `close` event waits); the harness brings it back to the front after
each Esc. `docs/data-flow.md` doesn't change: no data moves differently.

### D-076 · DECISION · One answer key, upsert decision tables and a running score per use case
**What.** Each use case was scored by different code, in different places, over different time
ranges. The ground truth was split over three topics, each with its own shape:
`service_incidents` (D-037, D-046), `ticket_answer_key` (D-068) and `cve_answer_key` (D-070).
The wall matched a detection block to an incident by overlap in time with a 30 s grace, while
tickets and findings were matched by id, and its Issues panels counted over the last 10 minutes.
`uv run evaluate` ran on demand and had no CVE half. Nothing scored inside Confluent Cloud.
D-071 made every INSERT read from the earliest offset, so that a participant can reset, redeploy
and have the whole history decided again, but no score followed them through that: nothing said
"web-gateway: 212 anomalies, 209 correct, 1 wrong action, 0 false alarms" over everything in the
topics. Spec: `.scratch/scoring/spec.md`.
**Options.** Decided with the user in a grilling session on 2026-11-28 (six rounds). The
branches that mattered:
- How a metric decision is tied to its incident: (A) natural keys, the `service_name` and an
  event-time overlap between the decision's window and the incident; (B) a window trace id that
  ops-sim stamps on the metrics and the labs carry through; (C) per-sample ids collected into
  each window with `ARRAY_AGG`. → (A). Tickets and findings were already matched by their own
  ids.
- Interval joins or regular joins in the statement that keeps the score. → Regular joins. The
  research for the session ruled interval joins out on Confluent Cloud: a lab started late
  writes its decisions behind the watermark, so they arrive late, turn into false alarms and
  leave the anomalies they answer unanswered; a plain `deadline` column can't be a time bound,
  so the planner silently falls back to a regular join; and a deduplication after the join may
  produce updates anyway.
- How a reset reaches the score: a reset input topic that `uv run reset` writes and the score
  reads, or tombstones in the decision topics. → Tombstones, on decision tables made upsert
  tables.
- Compaction or delete cleanup on those upsert topics. → Delete cleanup with 24 h retention, as
  on `service_deployments`.
- A missed column or none. → None.

Two more points came up while writing the spec, and the user agreed to both on 2026-11-28: a
PATCH whose patch failed counts as a wrong action, and `progress` has no `updated_at` column.
**Choice.**
- **One answer key, `answer_key`**, replaces the three (`sql/source_answer_key.sql`,
  `schemas/answer_key.avsc`). It holds the anomalies only, one record each: every injected
  incident (web-gateway and payments), every truly HIGH ticket (always a P1) and every critical
  finding, PATCH and DISMISS alike, since each one reaches `patch_decisions`. The rule is:
  everything that should reach its use case's decisions table, with the action it should get
  there. A record's absence says the item is a negative: a P1 ticket with no record is LOW, and
  a finding with no record is not critical. ops-sim still knows every ticket's severity, for its
  console lines and summaries; it just stops publishing the LOW ones, and it writes a ticket's or
  finding's record on the same tick as its `support_tickets` or `cve_scans` record.
  - Nine columns, in this order: `event_time`; `trace_id`, the anomaly's own id (`incident_id`,
    `ticket_id` or `finding_id`); `service_name`, the score's key (`web-gateway`, `payments`,
    `checkout`, or `code-security` for a finding); `anomaly_type` (`BAD_DEPLOY`,
    `UPSTREAM_DROP`, `BAD_DEPLOY_ERRORS`, `HIGH_TICKET` or `CRITICAL_FINDING`);
    `expected_action`; `expected_trigger`, for incidents only; `started_at`, when an incident's
    degradation began or a ticket's or finding's `event_time`; `deadline`, for incidents only;
    `ended_at`. The old answer keys' options, a 5 s watermark, no key columns, and the raw
    `trace_id` as the Kafka key.
  - Two records per incident, tied by `trace_id`, as in `service_incidents`, so the wall can
    still draw an incident that a correct answer ended early (D-065). `deadline` is
    `started_at` plus the engine's cap, set when the incident starts (`inc.scheduled_end`, 35 s
    today, in whole seconds) and never moved by an early answer. Tickets and findings get one
    record.
  - Incident ids and ServiceNow ticket ids share the `INC` prefix (`INC0042`, `INC0041872`);
    every reader matches within a `service_name`, so they never meet.
  - ops-sim writes it (`ANSWER_KEY_TOPIC`; `emit_incident` kept its name). The progress
    statement, the wall and `evaluate` read it; no lab and no agent does.
- **"On time" is measured in event time, never wall-clock time.** A metric decision counts
  toward an incident only if its window overlaps `[started_at, deadline)`; ticket and finding
  decisions have no time condition.
- **The three decision tables are upsert tables**, keyed by their leading columns:
  `remediation_decisions` by `(window_end, service_name)`, unique because each service has one
  agent (D-072); `ticket_decisions` by `(event_time, ticket_id)`; `patch_decisions` by
  `(event_time, finding_id)`. The two time keys are the item's own `event_time`, fixed per item.
  Confluent Cloud wants key columns first, so no column moved and no lab's SQL changed.
  - Each gets `PRIMARY KEY (...) NOT ENFORCED`, `DISTRIBUTED BY` the key `INTO 1 BUCKETS`,
    `'changelog.mode' = 'upsert'` and `'value.fields-include' = 'all'`, which keeps every column
    in the value, so readers parse a decision as before. Every other option and the watermarks
    stay; the tests hold each table to its old options plus exactly these four.
  - The key columns' NOT NULL is left implicit, as on `service_deployments` (D-016): Flink adds
    it to every primary-key column. `ticket_triage` and `critical_cves` always carry the two
    columns; a null one would fail the INSERT.
  - A second run of an agent INSERT now overwrites its decisions instead of writing them twice,
    and 6.4's header says so.
- **The readers.** A tombstone has no value, so a reader that acts on one decodes the key.
  - ops-sim already skipped a tombstone before decoding: only a comment, the docstring and a
    test changed.
  - The wall decodes a tombstone's key and forgets that decision (`delete_decision`,
    `delete_ticket_decision`, `delete_patch_decision`), so the replayed decision for the key is
    accepted like a first one. Keep-first still holds between two live records (D-063). It keeps
    one metric decision per window and service, the table's key, no longer per window and
    agent.
  - `evaluate` reads `remediation_decisions` and `ticket_decisions` with upsert semantics, the
    latest value per key with tombstoned keys dropped (`read_topic(keys=True)` and
    `latest_per_key` in `scripts/common/topic_reader.py`), and their dumps hold those rows.
    "One agent per window" (`two_agents`) and the duplicate-decision count are gone, since the
    key rules them out. A ticket's answer is its row, the latest value, no longer its first
    answer by Kafka timestamp.
- **The wall and `evaluate` read `answer_key`.**
  - The wall has one consumer for it in place of three, and dispatches on `service_name`:
    web-gateway and payments to the incidents, checkout to the tickets (a ticket with no record
    is LOW), code-security to the findings. The Issues panels keep their wall-clock rules, 30 s
    and 60 s over the last 10 minutes: they are the live view, and `progress` is the score.
  - `evaluate` reads it once, for both halves. `--answer-key-topic`, `--answer-key-rows` and
    `--dump-answer-key` replace `--incidents`, `--dump-incidents` and the ticket answer key's
    options, and an offline run needs `--answer-key-rows` for `--rows` and `--ticket-rows`
    alike. Every P1 ticket created in range is scored, LOW when it has no record. Still no CVE
    half.
- **The progress statement.** Terraform creates the `progress` table and its INSERT in every
  environment, not behind `deploy_labs`: the score belongs to the platform, like the tables, and
  no lab writes it. The DDL is `sql/sink_progress.sql` and the INSERT `sql/insert_progress.sql`,
  both copied into `statements.tf` (`tests/test_platform_team_sync.py` checks the table with
  whitespace normalized and the INSERT character for character). The chain is
  `create_patch_decisions_table` → `create_progress_table` → `llm_textgen_model` →
  `insert_progress` → the labs' statements.
  - `progress`: `service_name` STRING NOT NULL, then `anomalies`, `correct`, `wrong_action` and
    `false_alarms`, INT NOT NULL, the type SUM gives over the INSERT's 0s and 1s. Keyed by
    `service_name`, upsert, `'value.fields-include' = 'all'`, delete cleanup with 24 h,
    read-uncommitted, earliest-offset, one bucket, no watermark. Four rows, one per
    `service_name` of `answer_key`; the wall adds up the Total. A row is rewritten whenever its
    counts change, so retention never expires a live one.
  - Per `service_name`, over everything the topics hold: **`anomalies`**, each anomaly counted
    once by its first record (`ended_at IS NULL`), those in flight included; **`correct`**,
    anomalies whose decision has the expected action, the trigger ignored, and for a PATCH only
    if the patch didn't fail; **`wrong_action`**, anomalies whose decision has another action,
    INVALID, OBSERVE on an incident and a PATCH with `patch_status = 'FAILED'` among them;
    **`false_alarms`**, decisions that match no anomaly and do something (ROLLBACK,
    INVESTIGATE_UPSTREAM, SCALE_OUT or PATCH). OBSERVE and DISMISS are no action, and OBSERVE
    is the right answer to the detector's own false alarm (D-032); INVALID is a failed call.
  - Matching: an anomaly gets at most one decision, and a later decision on it counts nowhere,
    neither as an answer nor as a false alarm. An incident's decision is its service's
    `remediation_decisions` row on the earliest window, by `window_end`, that overlaps
    `[started_at, deadline)`. The table has no `window_start`, so the test is `window_end >
    started_at AND window_end - INTERVAL '10' SECOND < deadline`, the 10 s being labs 2.2 and
    2.5's window size, written in by hand. A ticket's or finding's decision is the row with its
    id.
  - The shape: regular joins, a retracting rank (partitioned by `(service_name, trace_id)`),
    anti joins for the false alarms, and an aggregation that retracts, into the upsert sink. No
    offset hints, since the four tables default to the earliest offset; no state time-to-live,
    so the joins remember every row a tombstone may take back out; and it names no lab agent,
    tool or connection, so `uv run reset` never matches it.
- **Reset.** `uv run reset` deletes the lab statements and waits for them to go, as before,
  then writes a tombstone for every live key of `remediation_decisions`, `ticket_decisions` and
  `patch_decisions` (`DECISION_TOPICS`, `tombstone_topics` in `scripts/common/topics.py`)
  instead of emptying them:
  - it reads each topic from the beginning to the high watermarks taken just before, with a
    fresh group and no commits, and read-uncommitted: a deleted statement may leave an open
    transaction, and a read-committed consumer would wait at the last stable offset until that
    transaction timed out;
  - it keeps the latest record per (partition, raw key bytes), and for every key whose latest
    record isn't a tombstone already writes one with the same key bytes into the same
    partition, since librdkafka's partitioner is not Flink's;
  - it checks delivery from each topic's own delivery reports;
  - a read that doesn't reach the end within 120 s tombstones nothing for that topic and is a
    problem, keyless records are skipped, and a second reset in a row writes nothing.

  It empties the other five output topics with delete-records and drops the agents, the tool
  and the connection, as before. It never deletes the progress statement and never empties
  `progress`: `PROGRESS_TOPIC` is in none of reset's lists. The progress statement retracts by
  itself. `uv run reset-all` is unchanged in kind: it deletes every running statement, the
  progress INSERT among them, empties fourteen topics, `progress` included even with
  `--keep-source`, and says to ask the platform team to re-apply.
- **The score on the wall.** A fourteenth consumer reads `progress` from the earliest offset
  and decodes its key; the latest record per service wins, with no first write time kept, and a
  tombstone zeroes that use case. The snapshot's `score` key carries four rows (web-gateway,
  payments, checkout and Code security incidents) and their Total, which `trim` leaves alone. A
  plain table under `<main id="rows">`, headed Use case, Anomalies, Correct, Wrong action and
  False alarms, until it is redesigned.
- **Counts.** 14 tables (5 source, 8 lab output and `progress`), 16 statements and 23
  resources per developer; 32 statements and 39 resources with `deploy_labs`; 14 topics on the
  wall. `SOURCE_TOPICS` has five, `OUTPUT_TOPICS` stays the eight lab tables, `DECISION_TOPICS`
  names the three decision topics, and `PROGRESS_TOPIC` stands apart.
- **Out of scope**: a per-service reset (the design allows one), a CVE half in `evaluate`, the
  score table's design, a missed or late count or a trend over time; the attendee walkthrough
  `docs/tracks/PRE-PROVISIONED.md`, which is not in this repo and which the user carries over by
  hand (any query on the three old answer keys, a `SELECT *` on a decision table now showing a
  changelog, the `progress` table, the counts); and `CLAUDE.md` pointing at a `GLOSSARY.md` and
  a `docs/adr/` that don't exist. Historical records stay as they were: older entries here, which
  get pointers, `checkpoints/` and the other `.scratch` features.
**Why.**
- **One answer key, one rule.** One record per anomaly, named by the anomaly's own id and its
  use case, lets one statement score all four use cases, and the absence of a record makes the
  negatives free. The three shapes had each needed a reader of their own in the wall and
  `evaluate`.
- **Event time** because a replay writes every decision again with today's Kafka timestamp
  (D-071), and it must still be able to score perfectly. A window that starts at or after the
  deadline holds data from after the incident would have ended by itself: detecting it from
  there is of little use.
- **Natural keys (A)** because `remediation_decisions` already has `window_end` and
  `service_name`, and `answer_key` the incident's span, so the match needs no change to any lab.
  (B) and (C) would put a new column into every metric lab, all the way to
  `remediation_decisions`.
- **Tombstones on upsert tables** because Flink reads a tombstone on an upsert table as a DELETE
  of its key, and every join and aggregation downstream retracts the deleted row: a reset brings
  the score down with no extra machinery, where a reset input topic would have had the score
  itself tell old decisions from new. Delete-records can't do it: it takes the records out of
  the log, but a statement that has already read them never hears of it. The same key makes a
  redeploy without a reset overwrite its decisions instead of writing them twice.
- **Delete cleanup** because the upsert behaviour comes from the changelog mode and the key, not
  from compaction, and Kafka rejects delete-records on a compact-only topic, which would break
  `reset-all`.
- **Regular joins** because, with an aggregation that retracts, they handle a late lab and a
  tombstone alike, where an interval join drops a late lab's decisions (above).
- **No missed column** because a regular join has no clock, so Flink can't tell "missed" from
  "not answered yet". A perfect score is `correct = anomalies`, with zeros elsewhere.
- **A failed PATCH is a wrong action**, since the patch agent was unreachable and the wall's
  Issues panel already counts it as missed. **No `updated_at`**, since Flink has no value for it
  that stays correct under retractions (`CURRENT_TIMESTAMP` is non-deterministic in an updating
  pipeline), and the record's Kafka timestamp already says when the row was last written.
**Not checked live.** Everything was tested offline: `uv run pytest`, and `terraform test` with
every provider mocked. After the migration in `platform-team/README.md` and an apply, check:
- whether Confluent Cloud accepts `'value.fields-include' = 'all'` on the three decision tables
  and `progress`. If not, the fallback is to merge the decoded key into the record, which
  `latest_per_key` and the wall's `decode_record` already do;
- whether it accepts the key columns first, for the three primary keys and for `progress`; with
  `event_time`, also the watermark column, in the keys of `ticket_decisions` and
  `patch_decisions`; with the implicit NOT NULL, so that the registered schemas show
  `event_time`, `ticket_id` and `finding_id` as non-null; and with the nullable `ticket_triage`
  and `critical_cves` columns, and `answer_key.service_name`, inserted into NOT NULL keys;
- `EXPLAIN` on the progress INSERT: a ChangelogNormalize on each decision table, regular joins,
  a retracting Rank with `rn` not output, three anti joins and a GroupAggregate into the upsert
  sink, with no IntervalJoin, no OverAggregate and no SinkUpsertMaterializer; and the counts as
  INT NOT NULL;
- Confluent Cloud's default `sql.state-ttl`. The INSERT assumes none: a TTL would let old
  anomalies and decisions fall out of the counts, and a tombstone for an expired row would do
  nothing;
- that a tombstone from `uv run reset` reaches the progress statement as a DELETE, so each row
  drops to its anomalies with zeros elsewhere and climbs back with the replay; and that
  `ticket_decisions` and `patch_decisions`, whose watermark is on a key column, accept the
  DELETEs, though a tombstone carries the producer's time as its Kafka timestamp. The first reset
  prints `N key(s) tombstoned` per topic, a second `0 key(s) tombstoned, N already were`;
- whether the progress INSERT needs `-replace` after `reset-all`. A plain apply should create it
  again, on D-071's assumption that the provider drops a statement it can no longer find from
  the state; a FAILED one, which `reset-all` leaves alone, does need `-replace`;
- what the Real-Time Context Engine serves from `patch_decisions` now that it is an upsert topic
  with an Avro key and tombstones: every record or the latest per key, what it does with a
  tombstone, whether it reads the key (`uv run setup-rtce --lightning patch_decisions` after a
  second run of 6.4, and again after a reset); and whether its RTCE topic survives the
  migration's `DROP TABLE` of `patch_decisions`;
- the `progress-key` schema's shape, a record holding `service_name` or a plain string (the wall
  reads both), and whether the counts register as plain `int`; and that `SELECT * FROM
  progress` shows exactly four keys;
- the CFU cost of the always-on INSERT: every environment now runs one statement all the time,
  even with no labs, against `flink_max_cfu`.
**Impact.** Nine issues under `.scratch/scoring/issues/`. `uv run pytest`: 983 passed before,
979 after issue 01, 981 after 02, 990 after 03, 995 after 04, 1028 after 05 and 06, which ran in
parallel, 1095 after 07, 1104 after 08 and 1104 after 09. `terraform test`: 24 passed after 01,
25 after 04 and 26 after 07; `fmt`, `init -backend=false` and `validate` offline; no apply.

Issue 01 (`answer_key`): `sql/source_answer_key.sql` and `schemas/answer_key.avsc` (new);
`sql/source_service_incidents.sql`, `source_ticket_answer_key.sql`, `source_cve_answer_key.sql`
and their three `.avsc` (deleted); the headers of `source_support_tickets.sql`,
`source_cve_scans.sql`, `sink_ticket_triage.sql`, `sink_ticket_decisions.sql` and
`sink_patch_decisions.sql`. ops-sim: `opsgen/groundtruth.py` (`answer_key_record`, which
`start_record` and `end_record` use), `tickets.py` (`NewTicket(ticket, true_severity,
expected_action)` with an `answer_key` property, `ANOMALY_TYPE`), `findings.py` (`NewFinding`,
`SERVICE`, `ANOMALY_TYPE`), `kafka_io.py`, `sinks.py`, `driver.py`, `cli.py`, `simulation.py`
and `__init__.py`. Terraform: `create_answer_key_table` in `statements.tf`, third in the chain;
the headers of `modules/developer/main.tf`, root `main.tf` and `outputs.tf`; both tftest files.
`scripts/common/topics.py` (`SOURCE_TOPICS`), and the docstrings of `reset.py`, `reset_all.py` and
`preprovisioned/provision.py`; `platform-team/README.md` (the tables paragraph and the counts).
Tests: `opsgen/tests/test_incident_records.py` (the deadline follows `Config`), `test_tickets.py`,
`test_findings.py`, `test_output.py`, `test_decisions.py`, `test_deploy_clock.py`;
`tests/test_schema_vs_ddl.py`, `test_platform_team_sync.py`, `test_kafka_io_and_rtce.py`,
`test_preprovisioned_readiness.py`, `test_reset_all.py`, `test_reset.py`; and bridges in
`test_opswall_ingest.py` and `test_evaluate_detection.py`, which issues 02 and 03 removed.

Issue 02 (the wall reads it): `scripts/opswall/consumer.py` (one `ANSWER_KEY_TOPIC` thread in
place of three), `app.py`, `state.py` (`apply_answer_key`, dispatching to `_incident_truth`,
`_ticket_truth` and `_finding_truth`; `Ticket.true_severity` LOW until a record says HIGH).
Tests: `tests/test_opswall_state.py` (+2: a P1 is LOW until its record comes; each record
reaches its item by `service_name`, with an incident and a ServiceNow ticket sharing
`INC0041872`), `tests/test_opswall_ingest.py` (records as ops-sim writes them, through
`schemas/answer_key.avsc`).

Issue 03 (`evaluate` reads it): `scripts/evaluate.py` (`ANSWER_KEY`, `_load_answer_key` read
once after `support_tickets`, `_load_filed_tickets`, the options), `scripts/evaluation/detection.py`
(`INCIDENT_SERVICES`, `Incident.from_record`), `tickets.py` (`AnswerKey(ticket_id,
expected_action)`, `answer_keys_from_records`, `TicketResult.truth` the severity string),
`decisions.py` (docstring). Tests: `tests/test_evaluate_detection.py`, `test_evaluate_tickets.py`
(+7), `test_evaluate_decisions.py` (+1).

Issue 04 (upsert decision tables): `sql/sink_remediation_decisions.sql`,
`sink_ticket_decisions.sql` and `sink_patch_decisions.sql` (the key, the options and the
headers), `sql/6.4_insert_security_agent.sql` (header only: a second run overwrites); the three
heredocs in `statements.tf`; `platform-team/tests/developer_module.tftest.hcl`
(`the_decision_tables_are_upsert_tables`); `opsgen/decisions.py` (comment and docstring). Tests:
`opsgen/tests/test_decisions.py` (a keyed tombstone is skipped before decoding),
`tests/test_schema_vs_ddl.py` (`DECISION_KEYS`, `_without_the_key`, the key test),
`tests/test_agent_sql.py`.

Issue 05 (the readers apply tombstones): `scripts/common/topic_reader.py` (`read_topic(keys=)`,
`latest_per_key`), `scripts/evaluate.py` (`_read_table(upsert=)`, the report without "One agent
per window" and the duplicates), `scripts/evaluation/decisions.py` (`two_agents` and
`Coverage.duplicates` gone), `tickets.py`, `scripts/opswall/consumer.py` (`decode_key`,
`_tail(delete=)`), `state.py` (the three delete appliers). Tests: `tests/test_topic_reader.py`
(new), `test_evaluate_decisions.py`, `test_evaluate_tickets.py`, `test_opswall_ingest.py`,
`test_opswall_state.py`.

Issue 06 (reset tombstones): `scripts/common/topics.py` (`DECISION_TOPICS`, `_kafka_config`,
`kafka_consumer`, `kafka_producer`, `tombstone_topics`), `scripts/reset.py` (`EMPTIED_TOPICS`, the
new steps 3 and 4, the help and closing text). Tests: `tests/conftest.py` (`FakeKafka` and its
consumer, producer and messages), `tests/test_reset.py` (+13), `test_reset_all.py`.

Issue 07 (the progress statement): `sql/sink_progress.sql` and `sql/insert_progress.sql` (new);
`statements.tf` (`create_progress_table`, `insert_progress`), `modules/developer/outputs.tf`,
`modules/developer/main.tf`, root `main.tf` and `outputs.tf`, both tftest files
(`the_progress_table_and_its_insert_are_created`; 16 and 32 statements);
`scripts/common/topics.py` (`PROGRESS_TOPIC`), `reset_all.py` (fourteen topics, the closing
line), `preprovisioned/provision.py` (`PROGRESS_TABLE`), `reset.py` (docstring). Tests:
`tests/test_progress_sql.py` (new: the columns, the key and options, the service names against
opsgen, the matching, the false-alarm lists against the lab INSERTs, the CASE expressions run
through a small evaluator), `test_platform_team_sync.py`, `test_reset.py` (reset never matches
the progress INSERT), `test_reset_all.py`, `test_preprovisioned_readiness.py`.

Issue 08 (the score table): `scripts/opswall/consumer.py` (the fourteenth thread), `app.py`,
`state.py` (`apply_progress`, `delete_progress`, the snapshot's `score`, `SCORE_SERVICES`,
`SCORE_NAMES`), `static/index.html`, `opswall.js` (`renderScore`), `opswall.css` (`.score*`).
Tests: `tests/test_opswall_state.py` (+6), `test_opswall_ingest.py` (+3),
`test_opswall_server.py`.

Issue 09 (this entry and the docs): `DECISIONS.md` (this entry, and pointers in D-037, D-046,
D-063, D-068, D-069, D-070, D-071, D-072 and D-073), `docs/data-flow.md` (one `answer_key` in the
ground-truth strip; the progress statement and `progress` in a score group; ops-sim writes four
inputs and `answer_key`; the wall reads `progress` for its score table) and `docs/data-flow.html`,
regenerated with the gitignored `.scratch/data-flow/build.py`, whose drawing now has the one
answer key and the score group, with the edges into the progress statement;
`platform-team/README.md` (the tables paragraph, the 23 resources, sixteen statements with the
progress INSERT running, fourteen tables, 39 and 23 in the demo, ten INSERTs running, fourteen
topics, `17 to add` on starting over, `-replace` only for a FAILED progress INSERT, the migration
steps, a row for `reset-all`'s re-apply message, the cost) and `platform-team/variables.tf`
(`flink_max_cfu`'s description); `sql/checks/remediation_routing.sql` (the "a window reached two
agents" leg deleted, since the key rules it out), `remediation_call_rate.sql` (the decision totals
count the latest decision per key, not calls), `sql/checks/README.md`; and
`sql/4.3_insert_release_agent.sql` (its header says reset empties `service_error_rate`).

Supersedes D-037 and D-046 (`service_incidents` as the answer key), the answer-key parts of D-068
and D-070, and D-071's emptying of the three decision topics by `uv run reset`. Amends D-063 (one
decision per window and service on the wall), D-069 (Terraform runs one INSERT in every
environment), D-072 (no `two_agents`, no "One agent per window", no two-agent check) and D-073
(a ticket's answer is its row; fourteen tables and fourteen topics on the wall).

**Amended by D-079.** The per-service reset left out of scope exists: `uv run reset --use-case
<web-gateway|payments|checkout|code-security>` does what the plain reset does for one use case.
For web-gateway and payments it tombstones only their own keys in `remediation_decisions`:
`tombstone_topics(..., service_name=)` decodes each key and keeps those whose `service_name` is
the use case. The score's semantics don't change: that service's `correct`, `wrong_action` and
`false_alarms` drop to 0 and climb back as its statements replay. In a shared environment one
progress INSERT scores every team, a plain `reset` refuses, and `reset-all` refuses without
`--presenter`.

**Superseded in part by D-089.** A truly HIGH ticket is no longer always a P1: a tenth of the
P2 and P3 tickets are too, and each gets its `answer_key` record under the same rule. `evaluate`
scores every ticket in range, at any priority, each in its lane.

**Amended by D-091.** The per-service tombstone above is gone: web-gateway and payments have a
decisions table each, so `reset --use-case` tombstones every key of its own and decodes none. The
three decision tables are four: `web_gateway_decisions`, `payments_decisions`,
`checkout_decisions` and `code_security_decisions`.

### D-077 · DECISION · Every Terraform statement has a fixed name: its resource name with hyphens
**What.** The platform team's Terraform left `statement_name` unset, so the provider gave each
statement a generated `tf-…` name. The Console, `confluent flink statement list` and `uv run
reset` (which prints every statement it deletes) showed ids instead of what each statement does.
The user asked for real names on 2026-11-28.
**Options.**
- (a) The resource name with hyphens (`create-service-metrics-table`, `llm-textgen-model`,
  `insert-progress`, `create-release-agent`).
- (b) The `sql/` file name (`source-service-metrics`, `lab-2-2-…`).
- (c) Either with a prefix per owner (platform, demo).
**Choice.** (a). All 32 `confluent_flink_statement` resources set `statement_name`: the 16 of
every stack and the 16 behind `deploy_labs`. A lab resource keeps `count` as its first line.
`tests/test_platform_team_sync.py` checks that each name is its resource name with hyphens,
that the names are unique, and that each follows Confluent's rule: lowercase letters, digits
and hyphens, starting and ending with a letter or digit, at most 100 characters.
**Why.** A name in the Console maps to its Terraform address at a glance, with nothing to keep
in step: one name per resource, in the same words. Names are unique within an environment, and
every developer has their own (D-050), so fixed names can't collide between developers. Nothing
matches statements by name: `uv run reset` matches their SQL (D-071), and `reset-all` deletes
every running statement.
**Consequences.**
- **The provider can't rename a statement.** `statement_name` isn't ForceNew, and an update
  accepts only `stopped`, the principal and the compute pool. A stack applied before this
  change therefore needs `-replace` on its statements once (README, "Updating stacks you built
  earlier"). Every statement is `IF NOT EXISTS` or an INSERT, so replacing them leaves the
  tables and the model, and restarts the progress INSERT from the earliest offset. A demo stack
  runs `uv run reset` first, because its `CREATE AGENT`, `CREATE TOOL` and `CREATE CONNECTION`
  fail while their objects exist (D-069).
- **A taken name doesn't clear itself.** When the provider's double POST answers 409 ("already
  exists"), the statement the first POST created holds the name, outside the state. With
  generated names a re-run created a second statement beside it. Now that statement has to be
  deleted before the re-run (README, "If the apply stops").
**Not checked live.** The one-time `-replace` on an existing stack, and the 409 recovery.
**Impact.** `platform-team/modules/developer/statements.tf` (32 `statement_name`s and the
header); `platform-team/README.md` (the statements' names, "If the apply stops", and the
one-time `-replace`); `tests/test_platform_team_sync.py`
(`test_each_statement_is_named_after_its_resource`); the fake statement names in
`tests/test_reset.py` and `tests/test_reset_all.py`.

**Amended by D-079.** "Every developer has their own" environment is no longer the only case:
a shared environment (`platform-team/shared-env/`) calls `modules/workshop_stack` once, so it
holds one set of the 16 platform names, plus `create-patch-agent-connection` with
`patch_agent_url` and no other lab statement, and the names still can't collide. The statements live in `platform-team/modules/workshop_stack/statements.tf`, and every
address gains `.module.workshop_stack`. `uv run reset --use-case` matches SQL too, never names.

**Superseded by D-087.** The statements set no name again.

### D-078 · DECISION · The ops wall's rows show their record as JSON beside their table; a chart's hot mark dims the rest
**What.** How the ops wall's tooltips work on the list rows and the metric charts, from the design
in `inspiration/tooltip/` (a copy of `opswall.js` and `opswall.css` with these two features added).
**Options.** Settled with the user in a grilling session on 2026-11-28. The branches that mattered:
- Row tooltips alone, or the charts' hot marks too. → Both: the design gives the metric charts
  the timelines' hover as part of the same change.
- Port the design's code as it is, or rebuild the idea. → As it is. It is our working copy plus
  the two features, so nothing of ours is lost.
- Every row a tab stop. → Yes, at the cost of up to 27 more Tab presses (the lists' 5, 7, 5 and 5
  rows, the score table's 5): a tooltip the pointer can reach, the keyboard reaches too.
- What each row's JSON holds, and its times as the wall's `HH:MM:SS` or local ISO 8601. → The
  design's fields, times as local ISO 8601 with the offset.
**Choice.**
- **Row tooltips.** Every row of Releases, Aggregated records, Tickets and Scan findings, and of
  the score table (Total included), shows what it stands for as JSON (`ROW_INFO`, one function
  per table, snake_case keys) beside its table: on the right, else on the left, else under the
  row (over it at the window's foot), its caret at the row. The row lights while the tooltip
  shows: the raised grey with a 2 px edge, or a deeper accent tint on a row the accent marks
  already. Values that flag the row (a rolled-back release's status and time, a P1, a critical
  finding's score, a window's flagged statuses, a score's wrong actions and false alarms) are in
  the accent. A ticket's JSON carries its classifier's and responder's runs, a finding's its
  security agent's run (with the wait on the patch) and the external agent's reply. When the rows
  move under a still pointer, the tooltip goes to the row now under it; the focus's stays on its
  row. It replaces D-068's "its tooltip the whole record" for an aggregated record (the plain
  `key: value` lines) and the native `title` on a ticket's subject.
- **Hot marks.** While a box, a deploy line or a detection mark of a metric row's charts is hot
  (under the pointer, or the crosshair on its second, or focused), every other mark of that row's
  charts dims, and a hot incident's box deepens. An incident's box and the detection marks it
  owns share its key (`data-hk`), so either lights the other; a deploy's lines, one per chart,
  share the deploy's.
- The other tooltips (a chart's crosshair, a box, a deploy, a timeline's diamond and bars) still
  follow the pointer, as before.
**Why.** A row shows a cut-down line; the record behind it, with the agents' runs, is what a
presenter is asked about. Beside the table, the tooltip leaves the row readable and stays put as
the pointer moves along it. The hot marks make an incident and its detections read as one on the
charts, as they already do on the timelines.
**Known limit.** A run's `started_at` and `took` come from its place on the timeline, which is
clipped to the 2 minutes on show: a run that began before the timeline's left edge reads as
starting there.
**Impact.** `scripts/opswall/static/opswall.js` (the "Row tooltips" and "Hot marks" sections,
`besideTip`, `placeBeside`, `recheckBeside`; `recordTip` gone), `opswall.css` (the rows' light,
`.tip.json` and its caret, the `.j-` colours, `.chart.has-hot`; `.tip .record` gone). The
snapshot doesn't change: every field the JSON reads was already in it, so `state.py` and its
tests don't change (`uv run pytest` on the four ops wall test files: 191 passed). The page has no
tests. The live wall couldn't start here (no credential card), so a throwaway CDP harness served
the page from an `OpsWallState` filled with made-up records (the state tests' helpers, the
snapshot frozen) and passed 41 of 41 checks in headless Chrome at 1440 × 1200:
- every row of the six tables is a tab stop with a tooltip;
- hovering each table's first row shows parseable JSON right of its table, with that row alone lit;
- the rolled-back release, the P1 and the critical finding are flagged and tinted;
- an answered ticket carries both runs;
- the tooltip hides on leaving, and stays on its row through the snapshots under a still pointer;
- focus and Tab move the tooltip from row to row, and blur hides it;
- an incident's box lights its own marks on both charts and dims the deploy it doesn't own;
- the crosshair's tooltip isn't JSON and lights the incident;
- going from the plot onto a row hands over to the row's tooltip;
- at 900 px the lists' tooltips go left and the score table's under or over the row, all in the window;
- no page errors.

### D-079 · DECISION · A shared workshop environment: three teams in one cluster, a scoped reset and presenter guards
**What.** `platform-team/` gives every person their own environment: one stack per email, each
with its own cluster, pool, fourteen tables, model and progress INSERT, and a deploy that finds
"your" environment by a name built from your email. The hackathon on 2026-12-08 has three teams
in **one** environment, which the platform team provisions once, with the tables, the model and
the scoring statement in place, and every participant EnvironmentAdmin on it. The per-developer
path stays, for later workshops and for the presenter's demo environment. Sharing one cluster
broke three assumptions in the Python tooling:
- `uv run reset` deletes every lab statement it recognises in the environment, so it would
  wipe every team's work;
- any card holder could start a second live ops-sim, which doubles everyone's source data, or
  run `reset-all`, which stops every running statement, `insert-progress` included;
- the deploy picked an environment by the email-named pattern or a prompt, so the presenter,
  an OrganizationAdmin who sees every environment, landed silently in their own
  `<name>-xxxx_env`.

A follow-up the same day (issue 07): each code-security team was to create lab 6.2's connection
to the presenter's patch agent itself, with the URL the presenter handed out.

Spec: `.scratch/shared-workshop-env/spec.md` (decisions 20–24 for the follow-up).
**Options.** Decided with the user in a grilling session on 2026-11-30 (five rounds). The
branches that mattered:
- One cluster for every team, a cluster per team, or one cluster with each team's tables under
  a prefix. → One cluster, one set of fourteen tables, one `insert-progress`. **Per-team
  clusters** were rejected: reset lists statements across the whole environment, so it would
  need a filter anyway; each cluster's ops-sim reacts to its own cluster's decisions (D-065), so
  it would take one sim per cluster; and the ops wall and the deploy would have to handle
  several clusters. **Namespacing the tables by prefix** was rejected because it means
  rewriting every lab and the sim's topic names.
- How the teams share one set of tables. → One use case per team, payments (the ARIMA use case)
  as the joker for a team that finishes early. The use cases already have their own output
  tables and their own row in `progress`, keyed by service; the only table two of them share is
  `remediation_decisions`, between web-gateway and payments, under different keys. So a reset
  that can clean up one use case is enough.
- A mode of the per-developer root, or a second root. → A second root with its own state and
  tfvars, and what the two have in common in a module both call.
- How the deploy knows the environment is shared: a `--shared` flag, a marker resource, or the
  team pools. → The team pools, which it already fetches.

Out of scope: per-team scoring statements and an ops wall that reads several clusters; a
score-only reset; restricting participants to their team's pool (FlinkDeveloper per pool); the
deploy asking "which team?"; and the participants' walkthrough, which isn't in this repo.
**Choice.**
- **`platform-team/modules/workshop_stack`**, given an environment's ID and name, owns
  everything the two roots have in common: the cluster `RIVER-OOPS-DEMO-CLUSTER`, the Schema
  Registry and Flink region lookups, the platform pool `RIVER-OOPS-DEMO-pool`, the 60 s pause,
  the 16 platform statements and the RTCE topic, and the labs' 16 behind `deploy_labs`,
  unchanged. `statements.tf` moved there, so there is still one copy of every statement, and
  `tests/test_platform_team_sync.py` reads it there. `modules/developer` keeps the environment
  and its binding, and calls the module. This differs slightly from the session's wording ("a
  module that takes the cluster and pool as inputs"): both roots need the same cluster and pool
  under the same fixed names, so the module owns them. No `moved` blocks: the user recreates
  environments freely. The module also outputs `compute_pool_name`, and every
  `flink_statements` entry names its `compute_pool` and holds its `statement`, for the shared
  root's output and tests. Its `create_patch_agent_connection` input (bool, no default) turns
  on lab 6.2's connection alone: its count is `var.deploy_labs ||
  var.create_patch_agent_connection ? 1 : 0`, and every other lab statement keeps
  `var.deploy_labs`. The per-developer stack passes `false`.
- **`platform-team/shared-env/`**, a second root:
  - Inputs: `confluent_cloud_api_key` and `_secret`, an OrganizationAdmin Global key, as
    today; `environment_name`, required and used as-is; `participant_emails`, a flat list,
    instructors included, each already a user, with today's duplicate check and no sanitizer,
    since nothing is named after an email; `teams`, with no default (at least one, distinct
    case-insensitively, each fit for a pool name); `region`, `flink_max_cfu` and
    `csp_hosted_model`, with today's defaults; and `patch_agent_url`, optional (`""`), with the
    per-developer validation (a scheme, no trailing slash). No `deploy_labs`, and no team
    membership or use-case assignment.
  - Resources: one environment (Stream Governance ESSENTIALS); `workshop_stack` with
    `deploy_labs = false` and `create_patch_agent_connection = var.patch_agent_url != ""`, so
    with a URL also lab 6.2's connection, on the platform pool; one
    `RIVER-OOPS-DEMO-<team>-pool` per team, each with
    `max_cfu = flink_max_cfu`; and one EnvironmentAdmin binding per participant on `User:<id>`,
    never through an SSO group mapping. Every participant can see and change every team's work.
  - Outputs: `workshop`, one block with the environment's name, ID and Console URL, the cluster
    ID, the patch agent's endpoint (or `none`), every pool's name and ID (the platform pool
    first) and the participants bound, with no per-person rows; and `validation`, the
    `service_metrics` schema link.
- **The deploy.**
  - `uv run deploy --track pre-provisioned --environment <name-or-id>` takes an exact ID, else
    an exact name, and beats the single-environment shortcut, the pattern and the prompt. It
    never prompts: no match, or a name several environments share, stops and lists the
    environments to choose from.
  - With `--environment`, a card for another environment stops the deploy: "run `uv run
    destroy` first". This check runs whenever the card file exists, not only when its keys are
    reusable (a deviation): re-minting into the new environment would also switch silently.
  - A pool named `RIVER-OOPS-DEMO-<x>-pool` beside the platform pool (`TEAM_POOL_NAME`) puts
    `AIOPS_SHARED_ENV=1` in the card as its last line, and a "Shared environment" section in
    its `.md`: use your team's pool, the presenter runs the generator, start over with
    `--use-case`. The card keeps the platform pool as `AIOPS_COMPUTE_POOL_ID`. A per-developer
    card is byte for byte what it was.
  - In a shared environment the deploy skips "Start the generator now?" and says the presenter
    runs the generator.
- **`uv run reset --use-case web-gateway|payments|checkout|code-security`** cleans one use
  case. `USE_CASES` in `scripts/reset.py` gives each one its output tables, its lab objects and
  the decision table it shares; the rest is worked out from those, with no branch for any one
  use case.

  | use case | statements deleted (any phase) | objects dropped | topics |
  |---|---|---|---|
  | web-gateway | INSERT INTO service_error_rate; the INSERT INTO remediation_decisions naming `release_agent`; CREATE AGENT release_agent | release_agent | empty service_error_rate; tombstone web-gateway's keys in remediation_decisions |
  | payments | INSERT INTO service_health; the INSERT INTO remediation_decisions naming `health_agent`; CREATE AGENT health_agent | health_agent | empty service_health; tombstone payments' keys in remediation_decisions |
  | checkout | INSERTs into p1_tickets, ticket_triage, ticket_decisions; both CREATE AGENTs | ticket_classifier, ticket_responder | empty p1_tickets, ticket_triage; tombstone all of ticket_decisions |
  | code-security | INSERTs into critical_cves, patch_decisions; CREATE CONNECTION/TOOL/AGENT | security_agent, patch_agent_tool, patch_agent_connection | empty critical_cves; tombstone all of patch_decisions |
  | code-security, shared environment | INSERTs into critical_cves, patch_decisions; CREATE TOOL/AGENT (Terraform's CREATE CONNECTION stays) | security_agent, patch_agent_tool | empty critical_cves; tombstone all of patch_decisions |

  The sources, `answer_key`, `progress` and `insert-progress` stay, as for the plain reset. The
  score keeps D-076's semantics: that service's `correct`, `wrong_action` and `false_alarms`
  drop to 0, `anomalies` keeps counting, and the score climbs back as the re-run statements
  replay from the earliest offset. `--use-case` works in every environment; without it, reset
  is what it was. An INSERT into `remediation_decisions` that names neither agent belongs to no
  use case: only the plain reset deletes it.
- **The guards.** When the card has `AIOPS_SHARED_ENV=1` (`is_shared_env` in
  `scripts/common/credentials.py`), live `ops-sim` and `reset-all` refuse without
  `--presenter`, and `reset` refuses without `--use-case`, with no `--presenter` way past it.
  Each guard sits right after its command loads the card and before anything connects, and
  exits 1 with an `Error:` line saying why and a line saying what to run instead. Nothing else
  is guarded: `setup-rtce`, `destroy`, `evaluate`, `ops-wall` and `patch-agent` touch nothing
  shared, and `ops-sim --dry-run` needs no card. `reset-all`'s local ops-sim check stays as it
  was: `--force` gets past it, `--presenter` doesn't.
- **The workshop.** The presenter runs the only live ops-sim, the screen-shared ops wall and the
  patch-agent tunnel. One patch agent serves the whole code-security team, because it keeps no
  per-user state.
- **The presenter's patch agent** (issue 07, the user's decisions 20–24). The presenter or the
  platform team starts `uv run patch-agent --public-url <tunnel URL>` and its tunnel before the
  apply, the same way as for the demo environment, with no tunnel product required, and puts
  the URL in `patch_agent_url`. The apply then creates only the connection, a character-exact
  copy of 6.2's first statement with the URL filled in; the team runs 6.2's `CREATE TOOL`, then
  6.3 and 6.4. Without the URL there is no connection, and a later apply with it adds one.
  In a shared environment no reset drops the connection: `reset --use-case code-security`
  leaves it and Terraform's `create-patch-agent-connection` statement alone and still deletes
  the tool's statement, and `reset-all --presenter` keeps it and says so (its COMPLETED
  statement survives anyway). Per-developer resets are unchanged. The rule is
  `SHARED_ENV_KEEPS` and `resettable` in `scripts/common/lab_objects.py`; `scope()` in
  `scripts/reset.py` is the one place it changes a use case, with code-security's
  `shared_next_steps`. The connection stays on the single `depends_on` chain: with the labs
  off, its `depends_on` points at a count-0 resource, which is still a node in Terraform's
  graph, so it waits for `insert_progress` through the twelve empty lab statements. A new
  tunnel URL means dropping the agent, the tool and the connection, applying with `-replace` on
  the connection's statement, and creating the tool and the agent again
  (`shared-env/README.md`, "If the tunnel URL changes"). Participants do sections 2–6; sections 7–9 (RTCE, Lightning) are out for
  them, but the RTCE topic on `patch_decisions` is still created. Instructors rehearse in the
  per-developer root's `demo` workspace. The shared environment gets one fresh apply for the
  workshop and isn't touched before then.
- **Docs.** `platform-team/shared-env/README.md`, for the platform team, the participants and
  the presenter. No `GLOSSARY.md`.
**Why.**
- **One cluster**, because reset, ops-sim, the ops wall and the deploy all assume one cluster
  per environment, and the use cases already split the tables and the score by service. The
  missing piece was a reset for one use case, and D-076's keyed tombstones already allowed it.
- **A second root**, so the per-developer root keeps its place, its state and its behaviour,
  and the module keeps one copy of every statement for both.
- **Detection by the team pools**, because the pools are what makes an environment shared, the
  deploy already lists them, and a flag or a marker could disagree with them.
- **Guards, not permissions**: every participant needs EnvironmentAdmin for their own
  statements. The harm is a command run in the wrong environment: a second sim doubles every
  team's sources, and a plain reset or `reset-all` wipes every team's work.
- **The platform pool stays in the card**, because only the readiness check and reset's DROPs
  use it, and keeping it there needs no "which team?" question.
- **Terraform creates the presenter's connection**, because the URL is known before the apply
  and one connection serves the whole team: participants need no URL, the demo environment
  already works this way, and keeping it out of every reset means a team can't take it away
  from itself, since only the platform team's apply creates it again.
**Not checked live.** Everything was tested offline: `uv run pytest`, and `terraform test` with
every provider mocked. Nothing ran against Confluent Cloud: no plan, no apply. After the apply,
check:
- that the org's Flink quotas allow `len(teams) + 1` pools of `flink_max_cfu` (default 10) in
  one environment and region: 4 pools for 3 teams;
- that a participant's key, EnvironmentAdmin on the environment, lists the team pools from
  `/fcpm/v2/compute-pools`, so their card says shared, and that a participant who sees only that
  environment lands in it;
- that Flink registers `remediation_decisions`' key with `service_name` as a field, so a scoped
  reset tombstones only its own service's keys, and that this brings only that service's row of
  `progress` down and back up;
- a per-developer stack applied before this change, the `demo` workspace included: with no
  `moved` blocks, its next plan destroys its 20 workshop resources (36 with `deploy_labs`) and
  creates them again under `.module.workshop_stack`, and a new statement can fail with 409 on
  its fixed name (D-077). Both READMEs say to destroy and apply again instead;
- that the connection's statement completes against the presenter's live tunnel, and that
  Confluent orders it after `insert_progress` in a real apply. The order was checked only in
  a mocked `terraform test` apply with `TF_LOG=trace`: the apply graph links the connection to
  `insert_progress` through the empty lab nodes, and the walk starts it only after them.
**Impact.** Seven issues under `.scratch/shared-workshop-env/issues/`. `uv run pytest`: 1105
passed before; 03 added 41 (1146), 04 added 46 (1192), 05 added 31 (1223), 1223 after 06, and
07 added a net 18 (1241). `terraform test`: the per-developer root passes 27 runs after 01 (26
before), with 51 assertions after 01 and 53 after 02 (49 before) and 5 `expect_failures`
through 06; 07 brings it to 31 runs, 59 assertions and 6 `expect_failures`. `shared-env/`
passes 13 after 02 (15 assertions, 7 `expect_failures`) and 16 after 07 (21 assertions, 9
`expect_failures`); `fmt`, `init -backend=false` and `validate` offline in both roots.

Issue 01 (`workshop_stack`): `platform-team/modules/workshop_stack/main.tf`, `outputs.tf`,
`variables.tf` and `versions.tf` (new), and `statements.tf`, moved from `modules/developer/`
with `confluent_environment.main.*` replaced by `var.environment_id` and
`var.environment_name`; `platform-team/modules/developer/main.tf`, `outputs.tf`, `variables.tf`
and `versions.tf`; the root `main.tf` header; `platform-team/tests/workshop_stack.tftest.hcl`
(new: the runs on moved resources) and `developer_module.tftest.hcl`; the header lines of
`sql/source_answer_key.sql`, `source_cve_scans.sql`, `source_service_metrics.sql`,
`source_support_tickets.sql`, `sink_critical_cves.sql`, `sink_p1_tickets.sql`,
`sink_patch_decisions.sql`, `sink_progress.sql`, `sink_remediation_decisions.sql`,
`sink_service_error_rate.sql`, `sink_service_health.sql`, `sink_ticket_decisions.sql` and
`sink_ticket_triage.sql`; `platform-team/README.md` (three `-replace` addresses and the Files
table). Tests: `tests/test_platform_team_sync.py` (the new path).

Issue 02 (`shared-env/`): `platform-team/shared-env/versions.tf`, `providers.tf`,
`variables.tf`, `main.tf`, `outputs.tf`, `terraform.tfvars.example` and
`tests/shared_env.tftest.hcl` (all new); `modules/workshop_stack/outputs.tf`
(`compute_pool_name`, `compute_pool` in `flink_statements`) and its `main.tf` header;
`modules/developer/outputs.tf` (a comment); `platform-team/tests/workshop_stack.tftest.hcl`
(+2 assertions).

Issue 03 (the deploy): `deploy.py` (`--environment`); `scripts/preprovisioned/lookup.py`
(`TEAM_POOL_NAME`, `Resources.shared`, `choose_environment(..., wanted)`,
`UnknownEnvironmentError`), `provision.py` (`_refuse_another_environment`, `wanted` through
`_mint` and `_build`, the shared output and no generator prompt); `scripts/common/card.py`
(`SHARED_ENV_SECTION`, the last field) and `credentials.py` (`SHARED_ENV_FIELD`,
`is_shared_env`). Tests: `tests/test_preprovisioned_lookup.py`, `test_card_and_meta.py` and
`test_preprovisioned_deploy.py` (new).

Issue 04 (`reset --use-case`): `scripts/reset.py` (`UseCase`, `USE_CASES`, `--use-case`, the
scoped messages and next steps); `scripts/common/topics.py` (`tombstone_topics(...,
service_name=)`, `key_deserializer`), `lab_objects.py` (`drop_lab_objects(..., only=)`),
`topic_reader.py` (`decode_key`, moved here, and `schema_registry`); `scripts/opswall/consumer.py`
(imports `decode_key`; `ruff format`). Tests: `tests/test_reset.py` (+46) and
`tests/conftest.py` (a Schema Registry seam).

Issue 05 (`--presenter`): `opsgen/cli.py` and `scripts/reset_all.py` (`--presenter`, the guard,
`SHARED_ENV_REFUSAL`; reset-all imports `USE_CASES` from `scripts.reset` for its message),
`scripts/reset.py` (the guard). Tests: `tests/test_presenter_guards.py` (new) and
`opsgen/tests/test_output.py` (the pinned flag set).

Issue 06 (this entry and the docs): `DECISIONS.md` (this entry, and "Amended by D-079" in D-076
and D-077); `platform-team/shared-env/README.md` (new); `platform-team/README.md` (a pointer
to `shared-env/`, what `modules/developer` and `modules/workshop_stack` each hold, the
recreated stacks under "Updating stacks you built earlier", rehearsing here, and
`--environment` for the demo). The labs' "start over" notes now name their use case:
`sql/2.2_service_error_rate.sql`, `2.5_service_health.sql`, `4.3_insert_release_agent.sql`,
`5.1_p1_tickets.sql`, `6.1_critical_cves.sql`, `6.3_security_agent.sql` and
`6.4_insert_security_agent.sql` say `uv run reset --use-case <service>`, which works in every
environment, and what that reset drops. They are leading comments, which the sync test strips,
so `statements.tf` is unchanged.

Issue 07 (the presenter's patch agent): `platform-team/modules/workshop_stack/variables.tf`
(`create_patch_agent_connection`), `statements.tf` (the connection's count, its comments and
precondition message, the header's counts and the chain note), `outputs.tf` (`statement` in
every `flink_statements` entry); `modules/developer/main.tf` (passes `false`) and `outputs.tf`
(a comment); `platform-team/shared-env/variables.tf` (`patch_agent_url`), `main.tf` (the header
and the module call), `outputs.tf` (the patch agent's line), `terraform.tfvars.example` and
`README.md` (the tunnel first, the plan count, the COMPLETED connection, the code-security team,
the runbook, "If the tunnel URL changes", troubleshooting); `platform-team/README.md` (the
module's Files row); `scripts/common/lab_objects.py` (`SHARED_ENV_KEEPS`, `resettable`,
`drop_lab_objects(..., shared=)` and its heading), `scripts/reset.py` (`scope`,
`shared_next_steps`, `shared` through the helpers), `scripts/reset_all.py` (keeps the
connection in a shared environment); the leading comments of `sql/6.1_critical_cves.sql`,
`6.2_patch_agent_tool.sql`, `6.3_security_agent.sql` and `6.4_insert_security_agent.sql`; this
entry, and "Amended by D-079" in D-070. Tests: `tests/test_platform_team_sync.py` (the count),
`tests/test_reset.py`, `tests/test_presenter_guards.py`,
`platform-team/tests/workshop_stack.tftest.hcl`, `environments.tftest.hcl` and
`shared-env/tests/shared_env.tftest.hcl`.

Amends D-070 (in a shared environment the presenter's patch agent is the only one, and
Terraform creates its connection), D-076 (its out-of-scope per-service reset is now `reset
--use-case`) and D-077 (one set of the fixed names per environment, the shared one included;
`statements.tf` moved).

**Amended by D-085.** Terraform no longer creates lab 6.2's connection in the shared
environment, and no reset keeps it there: the code-security team creates it.

**Superseded in part by D-089.** checkout's scoped reset deletes the INSERTs into
`ticket_verdicts` and `ticket_decisions`, the router into `ticket_triage` and `ticket_backlog`,
and the three CREATE AGENTs; drops `p1_ticket_classifier`, `ticket_responder` and
`non_p1_ticket_classifier`; empties `ticket_verdicts`, `ticket_triage` and `ticket_backlog`; and
tombstones all of `ticket_decisions`. `flink_max_cfu` defaults to 50, so the quota check is for
four pools of up to 50 CFUs each.

**Amended by D-091.** The per-service tombstone of the shared table is gone, and with it the
unchecked assumption about `remediation_decisions`' key schema: web-gateway and payments have a
decisions table each, and `reset --use-case` tombstones every key of its own.

### D-080 · DECISION · sql/ holds only the end-to-end statements, one folder per service
**What.** `sql/` held the walkthrough's stepping stones beside the statements the end-to-end
flow runs: the 2.1 joins, the 2.2 error-rate query without its INSERT, the 2.3 windowing and
the 2.4 detection queries, and the developer checks in `sql/checks/` (D-026). Nothing deploys
or runs them: the hackathon has no participant guide and no live check pass, so they only
had to be kept in step with the INSERTs.
**Choice.** Delete them (the four 2.1 files, `2.2_error_rate.sql`, the two 2.3 files, the two
2.4 files and `sql/checks/`), and put each remaining statement in its service's folder:
`sql/web-gateway/` (service_error_rate, lab 2.2, the release agent and its INSERT),
`sql/payments/` (service_health, lab 2.5, the health agent and its INSERT), `sql/checkout/`
(its three output tables and labs 5.1 to 5.3) and `sql/code-security/` (its two output tables
and labs 6.1 to 6.4). At the top stay the five source tables, since ops-sim writes them all,
`support_tickets` and `cve_scans` included, and what more than one service uses:
`sink_remediation_decisions.sql`, `sink_progress.sql` and `insert_progress.sql`. File names are unchanged and stay unique across the folders, so the
tests find a file by its name (`SQL.rglob(name)`).
**Why.** The repo holds what the platform team and the presenter deploy, and a folder per
service matches the use cases `uv run reset --use-case` already scopes by (D-079).
**Impact.** `tests/test_sql_pipeline.py` keeps its checks on the two INSERTs and loses the ones
that only kept the step files in step (the shared CTEs, each INSERT equal to its query, the
2.1 joins, the windowing step). The checks' one test in `tests/test_agent_sql.py` keeps its
lab 6.4 half. `opsgen/tests/test_engine.py` reads the detector config from lab 2.5 and
`tests/test_opswall_state.py` the threshold from lab 2.2. `scripts/patchagent/app.py` reads lab
6.2 from `sql/code-security/`. Paths in `statements.tf`'s comments, the schemas' docs,
`scripts/evaluate.py`'s hints and the SQL headers follow the move. Supersedes D-026; older
entries keep the old paths.

### D-081 · DECISION · The ops wall's rows in a 2x2 grid; their medians move from the Issues panels to the score
**What.** The wall stacked one full-width row per service, each with an Issues panel beside it
(injected, detected of injected with the missed line, the median times to detect and to
remediate, over the last 10 minutes, D-068), and the score under the rows (D-076). The user
wanted the four rows side by side, and the score as the one place for the numbers.
**Options.** For the medians: (a) the wall keeps working them out and shows them as two score
columns; (b) Flink works them out in `progress`; (c) drop them. For a row's body: (a) its left
column at about 40 % beside its charts; (b) its left column at the design's 600 px beside its
charts when the row is wide enough, above them otherwise.
**Choice.**
- A 2x2 grid of rows: web-gateway and payments on top, checkout and the security row under
  them. The snapshot sends the rows in that order, the score's (it sent checkout second). The
  page has no maximum width; under 1400 px the grid is one column. The two rows of a grid row
  are as tall as each other. The rows have no Issues panel.
- (b) for the body, at the design's sizes: the 600 px left column, the charts' heights as they
  were. A container query on the row moves its charts or timeline below the left column when
  the row is narrower than 1024 px, where the design's 1320 px media query did on a full-width
  row. On a 1920 px screen at 100 % the cells stack and the page scrolls; zoomed out to about
  80 % they are side by side, and the four rows and the score fit on one screen.
- (a) for the medians: each score row carries its use case's `medianTimeToDetect` and
  `medianTimeToRemediate`, in seconds and in words, over the last 10 minutes, each use case
  timed as its Issues panel was (state.py's docstring). The Total has none ("—"). The headers
  say "last 10 min" and the subtitle "Counts: running total · Medians: last 10 min"; the table
  is capped at 1000 px. Injected, detected and missed are gone from the wall: progress's counts
  stand in for them.
**Why.**
- Not in Flink: `progress` scores in event time only, so that a replay still scores perfectly
  (D-071, D-076), and no answer time is an event time: the decisions' times are Kafka write
  times and `detected_at` is wall-clock. Flink would also need a median aggregate the repo has
  never used. Too much for two columns eight days before the hackathon.
- 40 % fell at the first render: payments' Σ cluster (250 px and its line) left its records
  list about 45 px, and checkout's sources left its tickets about 120 px. The user chose to
  keep every size: scrolling or zooming out is fine.
**Impact.** In `state.py`, `_incident_medians`, `_ticket_medians` and `_finding_medians` replace
the three `_*_issues`, `_score_json` takes their results, and `issues` leaves the rows.
`opswall.js` loses the Issues panel and `renderIssues`, and draws the two median cells, with
`median_time_to_detect_seconds` and `median_time_to_remediate_seconds` in a score row's tooltip.
The opswall tests follow. `sql/sink_progress.sql`'s comment on a FAILED patch still names the
Issues panel: its Terraform copy must match it, and Flink and Terraform stay as they were.
Supersedes D-068's frame and Issues panel; adds two columns to D-076's score.
**Amended by D-083:** the score is a scoreboard of cards, and the Total carries pooled medians.

### D-082 · DECISION · web-gateway's error blips: errors that rise and stay under lab 2.2's threshold
**What.** web-gateway's errors chart showed two levels only: 0.5 % (normal and good deploys) or
40 % (a bad deploy). Every rise was a breach, so the 25 % line never had anything to tell apart.
The user wanted rises below 25 %, and spikes the filter doesn't catch, shaped on the filter's
condition rather than random.
**Options.** (a) Random noise on the error share; (b) shapes built on lab 2.2's rule: a window is
HIGH when `SUM(error_count) >= 0.25 * SUM(traffic_count)` over a 10-second, epoch-aligned
`TUMBLE`, so only a window's sum counts, never a second's rate.
**Choice.** (b), three kinds, none of them an incident (no answer-key record, nothing for an
agent to do):
- **ELEVATED**: 15-40 s at 6-15 %, a raised band under the line.
- **BURST**: 1-3 s at 40-90 % inside one window. Its seconds cross the line on the chart; the
  window's other seconds dilute it to at most 15 % (seconds x rate ≤ 1.5).
- **SPLIT**: 4 or 6 s centred on a window boundary, half in each window. In one window the
  burst would be 27-30 % and flagged (offline, at least 87 % of the time at the lowest rates);
  split by the boundary it is 13.5-15 % in each window and never is. It is the tumbling window's
  blind spot, made on purpose.
Each kind keeps every window it touches at or under `BLIP_MAX_WINDOW_RATE` (15 %) on average.
At each web-gateway deploy, good or bad, a blip is planned with probability
`Config.blip_share` (0.4), kind uniform, between the first boundary after start + 40 s (past a
bad deploy's last window, [+30, +40)) and the next deploy, so a blip never shares a window with
a bad deploy. About 18 an hour, against about 27 bad deploys. Own RNG, `Random(seed + 5)`: the
deploy clock, the shared schedule, and traffic and latency are the same with or without blips
(`binomial` draws once per request whatever the share). Dated from the deploys, so the same
however incidents end. `--no-incidents` turns them off. ops-sim prints a console line at each
blip's start (`ERROR BLIP`, its kind, rate, length and expected window shares).
**Why.** A 25 % threshold is only interesting when the data comes near it: a band under the
line shows that the rule doesn't fire on any rise, a burst shows that the rule judges windows
and not seconds, and a split shows what a tumbling window misses. A blip window flagged by
accident would be a false positive with no incident behind it, so the shapes leave 10 points
of margin, more than 5 standard deviations at about 500 requests a window.
**Measured.** Offline (`.scratch/web-gateway-threshold/research/blip_check.py`, output in
`blip_check.out`), with `opsgen.distributions` at 50 rps: each kind at its highest rate, 100,000
windows each, none at or over 25 %, the highest 22.9 %. The real `Simulation`, 20 seeds x 3 h,
nothing resolved (every bad deploy runs 35 s): no HIGH window outside a bad deploy; blip windows
up to 19.9 %, single seconds up to 98 %.
**Impact.** `opsgen/engine.py` (`ErrorBlip`, `plan_blip`, the blip constants and
`ERROR_RATE_THRESHOLD`; `Config.blip_share`; `Engine.blip_rng`, the plan at each deploy,
`effect_for`, a `blip` event), `opsgen/simulation.py` (the sixth RNG stream), `opsgen/sinks.py`
(the console line and the dry-run JSON). Tests: the new `opsgen/tests/test_error_blips.py` (the
threshold matches lab 2.2's SQL; every blip in its slot and under the cap in every window; each
kind's shape; lab 2.2's rule flags only bad deploys' windows with a blip between every two
deploys; blips change only errors; `--no-incidents`; the console line), and
`test_deploy_clock.py`'s baseline check runs without blips. Nothing reads them downstream: no
SQL, Terraform, wall or `evaluate` change.

**Amended by D-102.** Lab 2.2's rule no longer flags only bad deploys' windows: a network fault,
40 % of requests failing for 35 s from a good deploy's start, breaches too, and `evaluate` lists
those windows as "breaches with no bad release", not as false positives. Blips keep their slots,
which start after a fault's 35 s as after a bad deploy's, so a blip never meets a fault. The lab
2.2 test is now `test_lab_2_2_flags_only_bad_releases_and_network_faults`.

### D-083 · DECISION · The score becomes a scoreboard; the Total's medians pool every use case
**What.** The user wanted the score table redrawn after a mock: a hero card with the Total's
accuracy as a ring and a level with XP, tiles for its counts and two medians, then a team
leaderboard of cards. The mock's median tiles need a wall-wide median, which D-081 left out.
**Options.** For those tiles: (a) pool every use case's times into one median; (b) drop the
two tiles; (c) keep them as "—".
**Choice.** (a), the user's pick. `_score_json` pools the times of every use case (the
`_*_times` helpers return the raw lists) and gives the Total the same four median keys as a row.
The page, in `opswall.js` and `opswall.css`:
- Hero: accuracy = the Total's correct / its anomalies, so every anomaly weighs the same (not
  an average of the use cases' accuracies). A level from the correct answers, seven named
  (`LEVELS`, from "Wolverine", for its self-healing, at 0 to "Self-healing legend" at 350), with
  no XP and no progress bar: the ring shows the progress.
- Leaderboard: a card per use case, ranked by accuracy as the table was. "To go" (still open)
  = anomalies − correct − wrong action. Its bar has 24 segments split by largest remainder
  between correct, wrong, false alarms and open, each nonzero count getting at least one.
  One card under the other at every width.
- Layout: the leaderboard on the left, the Total on the right (its top at the first card's):
  the hero across the top, then the counts in one column and the medians in the other, the
  mock's hero-beside-tiles grid transposed. Under 1100 px the Total goes over the leaderboard.
- The pill says "Live · running totals" and follows the connection, as the header's lamp does:
  the counts are running totals, so the mock's "last 10 min" would mislead.
**Why.** A tile that is always "—" tells nothing. Pooling mixes what each use case times (an
incident's detection, a ticket's classification, a finding's decision), but a headline number
for the whole wall is what the scoreboard is for, and each card keeps its own medians.
**Impact.** `state.py` (`Times`, `_incident_times`, `_ticket_times`, `_finding_times`,
`_score_json`), `index.html`, `opswall.js` (`renderScore` and the hero and card helpers,
`showConn`), `opswall.css`. Tests: the Total's medians in `test_opswall_state.py`,
`test_opswall_server.py` and `test_opswall_ingest.py`, plus one pooling test. Amends D-081.

### D-084 · DECISION · The demo environment gets its own Terraform root, `platform-team/demo/`
**What.** The demo (D-069) was a `demo` workspace of the per-developer root, with its own
`demo.tfvars`, behind the root variables `deploy_labs` and `patch_agent_url`. Every plan there
needed `terraform workspace select demo` and `-var-file=demo.tfvars`, and a plan without the
file would tear the demo down and build the workshop's stacks in its state. The user wanted one
folder for the demo, as `shared-env/` is for the shared environment (D-079).
**Choice.**
- `platform-team/demo/`: a root with its own state and `terraform.tfvars`, calling
  `../modules/developer` with `deploy_labs = true`. One `presenter_email`, an
  `environment_name` used as given (no random suffix, so no third copy of the name
  sanitizer), and a required `patch_agent_url` with the old validation. One output, `demo`,
  with the presenter's `uv run deploy --environment <name>`. The plan adds 38, the developer
  stack's 23 less the suffix plus the labs' 16. The restart's `-replace` addresses are
  `module.demo.module.workshop_stack.…`.
- The per-developer root loses `deploy_labs` and `patch_agent_url` and passes `false` and `""`
  to `modules/developer`, so the workshop's apply can't start the labs' statements at all.
  `modules/developer` and `modules/workshop_stack` are unchanged.
**Why.** A folder makes the demo's state and variables obvious and removes the
workspace-and-var-file trap. The presenter already passed `--environment`, since an
OrganizationAdmin sees every environment, so the email-derived name bought nothing.
**Not checked live.** A demo apply from the new root.
**Impact.** `platform-team/demo/` (new: `main.tf`, `variables.tf`, `outputs.tf`,
`versions.tf`, `providers.tf`, `terraform.tfvars.example`, `README.md`, `tests/demo.tftest.hcl`,
which takes over the demo runs of `tests/environments.tftest.hcl`); `platform-team/variables.tf`,
`main.tf`, `terraform.tfvars.example`; `platform-team/README.md` ("A demo environment" now
points to `demo/README.md`) and `shared-env/README.md` (its links and comparison table);
comments in `modules/workshop_stack/statements.tf` and `sql/code-security/6.2_patch_agent_tool.sql`.
Amends D-069.

### D-085 · DECISION · The shared environment's Terraform no longer creates lab 6.2's connection
**What.** In the shared environment (D-079) the platform team's apply created lab 6.2's
connection to the presenter's patch agent, from `patch_agent_url` in its `terraform.tfvars`: the
presenter's tunnel had to be up before the apply, and the code-security team ran only 6.2's
`CREATE TOOL`. The user asked to remove the connection and the URL from the shared-env
Terraform.
**Choice.**
- `shared-env/` has no `patch_agent_url` and creates no lab statement: 16 statements, and the
  `workshop` output has no patch agent line. `modules/workshop_stack` loses
  `create_patch_agent_connection`, which only `shared-env/` set: the connection is back behind
  `deploy_labs` alone, so only the demo root (D-084) creates it.
- The code-security team runs 6.2 in full, once for the team, against a running patch agent:
  the presenter's or one of its own. The apply no longer waits for a tunnel.
- The resets keep nothing in a shared environment: `lab_objects.SHARED_ENV_KEEPS`,
  `resettable`, `reset.scope` and code-security's shared next steps are gone, so `reset
  --use-case code-security` and `reset-all --presenter` drop the connection there too, as in a
  per-developer environment. A changed tunnel URL is now a scoped reset and 6.1 to 6.4 again.
**Why.** The keep rule only existed because Terraform created the connection; with the team
creating it, keeping it would leave a stale connection that 6.2's `CREATE CONNECTION` then fails
on.
**Not checked live.** A shared apply without the connection, and a scoped reset that drops a
team's connection there.
**Impact.** `platform-team/shared-env/` (`main.tf`, `variables.tf`, `outputs.tf`,
`terraform.tfvars.example`, `tests/shared_env.tftest.hcl`, `README.md`);
`modules/workshop_stack/` (`variables.tf`, `statements.tf`, `outputs.tf`),
`modules/developer/main.tf`, `tests/workshop_stack.tftest.hcl`, `platform-team/README.md`'s Files
table; `scripts/common/lab_objects.py`, `scripts/reset.py`, `scripts/reset_all.py`;
`tests/test_reset.py`, `tests/test_presenter_guards.py`, `tests/test_platform_team_sync.py`; the
headers of `sql/code-security/6.1`, `6.2` and `6.4`. Amends D-079.

### D-086 · DECISION · The per-developer root moves to `platform-team/per-developer/`
**What.** With `shared-env/` (D-079) and `demo/` (D-084) in folders of their own, the
per-developer root was the only one left at the top of `platform-team/`, mixed with the shared
modules and their tests. The user asked to move it to its own folder too.
**Choice.**
- `platform-team/per-developer/`: the root's `.tf` files, its README (the per-developer guide,
  which keeps steps 1 to 6 that the other guides link to), `tests/naming.tftest.hcl`,
  `tests/environments.tftest.hcl`, and `terraform.tfvars.example`, restored from `HEAD` (it was
  deleted in the working tree) without its demo block. It calls `../modules/developer`.
- The module tests move to `modules/tests/`, run from `modules/`, whose `versions.tf` is a
  configuration that creates nothing and carries the roots' provider pins.
- The top `README.md` is a short index: which folder to use when, the shared modules, the
  offline checks.
**Why.** One folder per way of running the workshop, each with its own state and tfvars, and
the shared code beside them.
**Impact.** The moves above; links and comments to the old paths in `shared-env/`, `demo/`,
`scripts/preprovisioned/lookup.py`, `tests/test_preprovisioned_lookup.py` and the headers of five
`sql/` files. Amends D-079 and D-084 (their paths).

### D-087 · DECISION · Terraform's statements set no name again
**What.** The fixed names of D-077 sometimes blocked re-applying the stack: a statement an
earlier attempt left outside the state (the provider's double POST, a failed statement, one
still being deleted) kept its name, and the re-run failed with 409 "already exists" until
someone deleted it by hand. The user asked on 2026-12-01 for the statements to have no name.
**Choice.** No `confluent_flink_statement` sets `statement_name`; the provider generates a
`tf-…` name for each. `tests/test_platform_team_sync.py` (`test_no_statement_sets_a_name`)
checks that none of the 34 does. The Python REST client (`scripts/common/flink.py`) keeps its
names: the API needs one to poll a statement, and each call makes a new one.
**Consequences.**
- A re-run after a 409 sends a fresh name and goes through. The statement the failed attempt
  created stays beside it; a `RUNNING` INSERT among those has to be deleted.
- The Console and `confluent flink statement list` show `tf-…` ids again; tell statements
  apart by their SQL. `uv run reset` matches SQL, never names (D-071), so it is unaffected.
- `statement_name` is optional and computed, so a stack applied with the fixed names plans no
  change: each statement keeps its name until it is next created.
**Not checked live.** A re-run after a 409, and the no-change plan on a named stack.
**Impact.** `modules/workshop_stack/statements.tf` (34 `statement_name`s and the header),
`modules/workshop_stack/outputs.tf` (a comment), `per-developer/README.md` (the statements'
names, "If the apply stops", "Updating stacks you built earlier"),
`tests/test_platform_team_sync.py`. Supersedes D-077.

### D-088 · DECISION · Scanners re-report, and lab 6.1 deduplicates before the critical filter
**What.** A real scanner re-reports every finding on every scan; ops-sim never did, so the code
security use case never showed what a repeat costs: one more model call, and for a `PATCH` a
second patch of the same package. The user asked on 2026-12-02 for a deduplication step before
the agent call, with the simulator reporting the same repository and CVE more than once. Spec:
`.scratch/cve-dedup/spec.md`.
**Options.** Decided with the user in a grilling session on 2026-12-02 (five rounds). The
branches that mattered:
- The dedup key: `cve_id` alone, or `(repository, cve_id, package)`. → The three. One CVE has a
  different right answer per repository (`PATCH` in payments, `DISMISS` in web-gateway).
- Today's independent draws, or one truth per finding. → One truth: a re-report repeats its
  first report word for word but for a new `finding_id` and `event_time`, else a keep-first
  dedup could drop a report whose answer differs.
- How re-reports are scheduled: a random earlier finding at any time, periodic scans in bursts,
  or 1 to 3 re-reports within 2 to 10 minutes. → The last; ordinary findings too.
- Running out of findings (about 30 critical ones with fixed truths, gone in under 30 minutes):
  a bigger catalogue, accept it, or mint CVE ids. → Minted `CVE-2026-4xxxx` ids on the existing
  package profiles, half of new findings reusing a recent CVE in another repository.
- Where the dedup runs: inside 6.1's one INSERT after the filter, or its own statement over
  every report first. → Its own statement, first, into a new `cve_findings`, both in 6.1's file
  (as 6.2's pair), no renumbering.
- The SQL: `ROW_NUMBER() … ORDER BY event_time ASC = 1`, a window dedup, or the `DEDUPLICATE`
  function. → `ROW_NUMBER`: on Confluent Cloud a keep-first dedup on a time attribute is
  append-only; processing time does not exist there; a window dedup only dedups within a window.
  Its cost is a wait for the watermark, about 10 s.
- The wall: mark repeats and duplicates, or leave it. → Leave it; the spec records the marking
  as a later option.
**Choice.**
- ops-sim: new findings as today (about 4 a minute, 30 % critical, half `PATCH`), each
  re-reported 1 to 3 times 2 to 10 minutes later, about 12 reports a minute; minted CVE ids from
  a counter starting at 40000 that skips the 12 catalogue ids and is kept in the state file;
  `answer_key` only for a critical finding's first report; the console marks repeats.
- Lab 6.1, renamed `6.1_cve_findings_and_critical_cves.sql`: `INSERT INTO cve_findings` keeps the
  first report of each `(repository, cve_id, package)` from `cve_scans`, no state time-to-live;
  `INSERT INTO critical_cves` filters `cvss_score >= 9.0` from `cve_findings`. Terraform creates
  `cve_findings` (`sql/code-security/sink_cve_findings.sql`) and copies both INSERTs; `uv run
  reset --use-case code-security` covers both.
- `finding_id` now identifies a report; the column keeps its name.
**Why.** Each finding costs one agent call and at most one patch, and a team that skips the
dedup sees the cost: a `PATCH` on a repeat matches no `answer_key` record, so the score already
counts it a false alarm.
**Not checked live.** The insert-only plan, the watermark wait, and whether the `critical_cves`
Kafka timestamp makes the wait show on the wall or eat into its 60 s give-up: issue 12 of
`.scratch/code-security-incidents/`.
**Impact.** `opsgen/findings.py`, `opsgen/finding_templates.py`, `opsgen/state.py`,
`opsgen/sinks.py`, `opsgen/driver.py` and their tests; lab 6.1, `sink_cve_findings.sql`,
`sink_critical_cves.sql`'s header, `statements.tf` and its tests, `scripts/reset.py`,
`docs/data-flow.md` and the SQL tests. Amends D-070 (what a finding is, the generator, lab 6.1).

### D-089 · DECISION · checkout runs two SLA lanes: a classifier per lane, then a router after the agents
**What.** checkout's pipeline routed almost nothing. Lab 5.1 copied the P1 tickets into
`p1_tickets`, and the P2 and P3 tickets stopped there; lab 5.2's classifier wrote every verdict,
HIGH or LOW, to `ticket_triage`, where the responder picked out the HIGH ones. Nothing separated
what needs triage from what can wait, and nothing read a P2 or P3, which was safe only because
the generator never made one truly HIGH (D-068: "the filter never drops a real outage"). Real
service desks run two SLAs: a fast path for the P1s, and the rest screened too, because
reporters sometimes file a real outage low. The user asked on 2026-12-03 for the architecture to
show that. Spec: `.scratch/checkout-sla-lanes/spec.md`.
**Options.** Decided with the user in a grilling session on 2026-12-03 (four rounds, then
dropping `p1_tickets`). The branches that mattered:
- One classifier for every priority, or one per SLA lane. → One per lane, each its own Flink
  statement, so the P1s never wait behind the busier P2/P3 stream.
- Where the verdicts split into queues: in each classifier's INSERT, or after the agents. →
  After. A Confluent Cloud INSERT has exactly one target, and no column picks the topic: the
  `topic` metadata column is read-only. A statement set whose INSERTs each called the agent
  would call it once per INSERT: Flink never reuses `LATERAL TABLE` (correlate) sub-plans (its
  own `SubplanReuseTest` has a TODO for exactly that), and Confluent Cloud allows no
  `table.optimizer.*` option. Writing every verdict once and routing it afterwards is the only
  layout with one model call per ticket, and it is the example in Confluent's statement-set
  documentation.
- Where INVALID goes. → To triage, to fail safe: a failed call on what might be a real outage
  lands in the queue that people and the responder watch, not in the backlog.
- The router as two INSERTs or one statement set. → One `EXECUTE STATEMENT SET`: both legs
  start, stop, fail and restart together, from the same offsets, so every verdict lands in
  exactly one queue for as long as the router runs. With two INSERTs one leg can be stopped, or
  never started, while the other runs. It is also one shared scan and one job.
- Keep `p1_tickets`, or let each classifier read `support_tickets`. → Drop it. D-068 kept it
  because "its own table makes routing on a field the lesson of 5.1"; that lesson moves to the
  router, which routes on the agent's verdict, and the lane with the SLA loses a hop.
- Renumber section 5, or keep 5.3 and add the second lane as 5.4. → Renumber. 5.1 builds both
  lanes, the P1 lane and the non-P1 lane, each its own statement; 5.2 routes their verdicts;
  5.3's responder answers the HIGH tickets from both lanes. The file numbers are the order to
  run them in: 5.1.0 and 5.1.1 the two agents, 5.1.2 and 5.1.3 their INSERTs, 5.2 the router,
  5.3.0 and 5.3.1 the responder and its INSERT. The grilling first kept 5.3 and added the lane
  as 5.4; the user renumbered after testing the statements on Confluent Cloud.
- A `priority` column in `ticket_decisions`, a wall badge for an escalated P2 or P3, per-lane
  medians on the wall. → None: the wall and `evaluate` know the priority from
  `support_tickets`, and the per-lane comparison lives in `evaluate`.
**Choice.**
- Labs, in `sql/checkout/`, numbered in the order to run them. 5.1, both lanes:
  `5.1.0_p1_ticket_classifier.sql`, `p1_ticket_classifier`, the old `ticket_classifier` renamed
  with its prompt and options unchanged; `5.1.1_non_p1_ticket_classifier.sql`,
  `non_p1_ticket_classifier`, with the same output format and rules, the framing flipped (calm
  wording, a provider blamed or the low priority itself never make a ticket LOW) and three P2/P3
  examples written for the prompt; then their INSERTs, `5.1.2_insert_p1_ticket_classifier.sql`,
  `WHERE priority = 'P1'` in a derived table under the lateral join, and
  `5.1.3_insert_non_p1_ticket_classifier.sql`, `WHERE priority <> 'P1'`. 5.2:
  `5.2_ticket_triage_and_backlog.sql`, the router and the repo's first statement set, `severity
  <> 'LOW'` into `ticket_triage` and `severity = 'LOW'` into `ticket_backlog`; the filters are
  complementary and `severity` is NOT NULL, so every verdict lands in exactly one queue. 5.3:
  the responder, `5.3.0_ticket_responder.sql` and `5.3.1_insert_ticket_responder.sql`, its
  wiring unchanged and still `WHERE severity = 'HIGH'`, so it spends no call on INVALID; it
  answers the HIGH tickets from both lanes, its prompt no longer assumes a P1, and its ROLLBACK
  example is a P3. Both classifier INSERTs write every verdict to `ticket_verdicts`, with the
  old 5.2 INSERT's columns and parsing. Every one of these INSERTs reads from the earliest
  offset (D-071). `5.1_p1_tickets.sql` and `sink_p1_tickets.sql` are deleted, the old 5.2 files
  are renamed to 5.1.0 and 5.1.2, and the old 5.3 files to 5.3.0 and 5.3.1.
- Tables: `ticket_verdicts` and `ticket_backlog` are new, with `ticket_triage`'s ten columns and
  options. `ticket_triage` now holds HIGH and INVALID only, `ticket_backlog` LOW only, and
  `p1_tickets` is gone. `ticket_decisions` changes only in its comments: its header no longer
  says the priority is always P1.
- ops-sim: `NON_P1_HIGH_SHARE = 0.1`, so 10 % of P2 and P3 tickets are truly HIGH, about 0.28 a
  minute, beside the P1s' 0.5. The severity draw runs for every ticket, so each seed's ticket
  stream changes, and no other stream moves. Six new HIGH templates, one per action at P2 and
  at P3, each written calmly by a reporter who files it low yet still saying that many customers
  can't buy right now. `answer_key` is unchanged: it already writes a record for every truly
  HIGH ticket, whatever its priority.
- The score: `progress` counts every truly HIGH ticket at any priority, with no logic change. A
  team that hasn't run 5.1's non-P1 lane sees the non-P1 outages as misses.
- `evaluate` reads `ticket_verdicts`, `ticket_triage`, `ticket_backlog` and `ticket_decisions`
  (`--verdicts-topic`, `--verdict-rows`, `--dump-verdicts` and their backlog twins are new, and
  the three `p1_tickets` options go). One matrix per lane, each against 95 %; the non-P1 lane
  also reports its outages caught (truly HIGH P2/P3 called HIGH, against 95 %, with the missed
  ids), since a model that always answers LOW scores 90 % accuracy. The responder is scored on
  every truly HIGH ticket called HIGH. Routing checks replace the filter leaks, each with a
  target of none: duplicate verdicts in `ticket_verdicts`, a verdict in the wrong queue, and a
  verdict in neither queue after a 2-minute grace, with a hint naming the router. Ticket →
  verdict medians are per lane.
- The wall reads `ticket_verdicts` where it read `p1_tickets` and `ticket_triage`: 13 topics.
  Three lanes, "P1 classifier", "Non-P1 classifier" and "Responder": a run starts at the
  ticket's `support_tickets` Kafka timestamp, in the lane of its priority, and a HIGH verdict in
  either hands off to the responder. "Open tickets" and "Agents on tickets" (`openTickets`)
  replace "Open P1" and "Agent resolving P1" (`openP1`). The score's medians stay over truly
  HIGH P1s.
- Terraform creates `ticket_verdicts` and `ticket_backlog` and no `p1_tickets`: 20 statements
  in every environment. `deploy_labs` copies 5.1 ×4, 5.2 and 5.3 ×2, chained in file order, so
  the demo has 19 lab statements, six of them agents, and 39 in all.
  `uv run reset --use-case checkout` empties the three verdict tables, tombstones
  `ticket_decisions`, deletes the lab statements and drops the three agents; it finds the router
  by the `INSERT INTO` targets inside `EXECUTE STATEMENT SET … END`.
  `flink_max_cfu` defaults to 50 in per-developer, shared-env and demo (the spec named the first
  two; demo runs every lab statement, so it follows).
**Why.** One agent and one lane can't show a service desk's two SLAs: a fast path for the P1s
and a screen for the outages filed low. The lanes keep the cost with the stream, since a P2 or
P3 costs no P1-classifier call and the other way round, and splitting after the agents keeps one
model call per ticket. INVALID in triage means a failed call never hides an outage in the
backlog.
**Not checked live.** The user checked on 2026-12-03 that Confluent Cloud accepts and runs a
two-INSERT statement set. Not checked: that Terraform's `confluent_flink_statement` takes the
router's `EXECUTE STATEMENT SET`; that reset deletes a running router; the non-P1 classifier's
accuracy and outages caught on the understated templates, with Haiku; that `flink_max_cfu = 50`
fits the organisation's Flink quota (in the shared environment, three team pools and the
platform pool, each up to 50); the replay of about 4,000 calls when 5.1.3 starts on 24 hours of
tickets; the latency of the router's extra hop.
**Impact.** `opsgen/tickets.py`, `opsgen/ticket_templates.py`, `opsgen/driver.py` (the banner's
`P2/P3-HIGH=10%`), `opsgen/cli.py`'s docstring and their tests; `sql/checkout/` (above), the
comments of `sink_ticket_triage.sql`, `sink_ticket_decisions.sql`, `source_support_tickets.sql`,
`source_answer_key.sql`, `insert_progress.sql` and `6.4_insert_security_agent.sql`, and
`all-sql-statements.txt`; `terraform/modules/workshop_stack/` (`statements.tf`, `outputs.tf`),
the three roots' `variables.tf`, tfvars examples and READMEs, and the `.tftest.hcl` counts;
`scripts/common/topics.py`, `lab_objects.py`, `scripts/reset.py` (`_insert_targets`),
`reset_all.py`, `scripts/preprovisioned/provision.py`; `scripts/evaluate.py` and
`scripts/evaluation/tickets.py`; `scripts/opswall/consumer.py`, `app.py`, `state.py`,
`static/opswall.js` and `opswall.css`; the SQL, reset, evaluate and wall tests;
`docs/data-flow.md` and `.html`. `uv run pytest`: 1250 after issue 01, 1332 after issue 04.
Amends D-069 (the labs' statements behind `deploy_labs`), D-074 (checkout's timeline has three
lanes) and D-080 (`sql/checkout/` holds four tables and labs 5.1 to 5.3). Partly supersedes
D-068 (P2 and P3 always LOW, `p1_tickets` and its routing lesson, every verdict in
`ticket_triage`, `flink_max_cfu` at 10), D-071 (its lab list), D-073 (`ticket_decisions`'
priority always P1), D-076 (a truly HIGH ticket always a P1) and D-079 (checkout's scoped
reset, the pools' default ceiling).

### D-090 · DECISION · The hackathon gets inputs, decision tables and `progress` only; the wall's hackathon view is the default
**What.** At the hackathon on 2026-12-08 the teams design their own architecture, but every
environment came with the reference pipeline's seven intermediate tables, and the ops wall drew
its story from four of them. The user asked on 2026-12-03 for participants to get only the input
topics, the decision tables and `progress`, with the wall still showing the full story in a demo.
Spec: `.scratch/hackathon-view/spec.md`.
**Options.** Decided with the user in a grilling session on 2026-12-03 (four rounds). The
branches that mattered:
- Remove the seven from Terraform, gate them on `deploy_labs`, or gate them on a variable of
  their own. → A variable, `intermediate_tables`, default `false`. Only `demo`, whose lab
  statements write them, sets it.
- How the wall picks its view: a flag, the card's `AIOPS_SHARED_ENV`, or missing topics. → A
  flag, the hackathon view the default and `--demo` today's wall. A team could create a table
  named like an intermediate one, so missing topics can't decide it.
- Recompute the derivable intermediate tables in the wall (lab 2.2's rule, lab 6.1's filter), or
  draw only what is produced. → Only what is produced: the inputs, the decisions as they land,
  and the score. A recomputed rule shows what the reference pipeline would detect, not what the
  team built. Web-gateway's 25 % line stays, because the participants are told the threshold.
- Agent actions after the fact from `progress`, or live from the decision tables. → Live, from
  the decision tables. `progress` holds four counters per use case and no time column.
- Timing: from `progress`, or in the wall from `answer_key` and the decisions. → In the wall.
  Diffs of `progress` records can't pair an anomaly's start with its answer. A Flink timing
  column would be an average, and a reset's replay would skew it. Time to detect needs the
  intermediate tables, so the hackathon view shows time to remediate only.
- Hide the score's anomaly count, which rises the moment an anomaly's `answer_key` record is
  written. → Show it: the leak can't easily be reverse-engineered.
- reset in a shared environment with team-named tables. → `--topics` and `--prefix` empty a
  team's own topics, and `--use-case` only tombstones that use case's decisions.
**Decision.**
- **Terraform:** without `intermediate_tables`, 13 platform statements: the five inputs, the
  three decision tables, `progress` and its INSERT, the model, and `hackathon_ready` and its
  INSERT. `demo` keeps 39.
- **Readiness check:** the deploy's check no longer requires the intermediate tables.
- **reset:**
  - `reset --topics a,b,c` and `reset --prefix <p>` delete records only. They refuse input
    topics, `progress`, `hackathon_ready`, internal topics and decision tables.
  - `reset --use-case` tombstones that use case's decision keys and nothing else.
  - Plain `reset` and `reset-all` skip a missing intermediate topic.
- **The wall's hackathon view:**
  - It reads nine topics and draws nothing from `answer_key` but the remediate medians.
  - Metric rows get a mark per decision instead of detection blocks.
  - Payments' row shows its raw `service_metrics` records where its windows were, every 5th
    second's, with a packet and a push per record, as web-gateway's Releases list has.
  - Checkout has one "Decisions" lane, and security no open runs.
  - No time-to-detect, and no data-flow link. (`--presenter` shows it, D-104.)
- **Checkout's medians:** they cover every truly HIGH ticket, any priority, in both views.
- **`answer_key`:** it stays. `progress` scores against it. Teams are asked not to read it.
**Why.** A team handed the reference pipeline's tables would build the reference pipeline. The
hackathon is about learning Flink, so the wall shows what a team's architecture produces and how
fast, not what the reference rules would have found.
**Not checked live.** Terraform applying the gated chain; `reset --topics`/`--prefix` against
Confluent Cloud; the hackathon view against live topics and team-built pipelines.
**Impact.** `terraform/modules/workshop_stack/` and `modules/developer/`, `terraform/demo/main.tf`,
the `.tftest.hcl` files, `tests/test_platform_team_sync.py`, the `shared-env` and `demo` READMEs;
`scripts/preprovisioned/provision.py`, `scripts/common/topics.py`, `scripts/reset.py`,
`scripts/reset_all.py`; `scripts/opswall/` (`app.py`, `consumer.py`, `state.py`, `static/`); their
tests. `uv run pytest`: 1332 before, 1343 after issue 02, 1350 after issue 03, 1365 after issue
04, 1389 after issue 05. `terraform test`: `modules` 20, `demo` 6, `per-developer` 7,
`shared-env` 13.
Amends D-050 (Terraform pre-creates the lab output tables: now only the decision tables
everywhere, the intermediate ones in `demo`), D-071 and D-079 (reset and its scoped reset),
D-081 (the medians) and D-089 (the score's medians over truly HIGH P1s).

**Amended by D-091.** `UseCase.shared` is gone: `USE_CASES` maps each use case to its own
decisions table, and `reset --use-case` tombstones all of it. 14 platform statements (four decision
tables), 40 in `demo`, and ten topics on the wall's hackathon view.

### D-091 · DECISION · One decisions table per use case, named after it: `remediation_decisions` splits in two
**What.** Every decisions table now belongs to one use case and is named `<use-case>_decisions`,
the `--use-case` id with `-` → `_`:

| Use case (`--use-case`, `service_name`) | Old table | New table |
|---|---|---|
| `web-gateway` | `remediation_decisions` | `web_gateway_decisions` |
| `payments` | `remediation_decisions` | `payments_decisions` |
| `checkout` | `ticket_decisions` | `checkout_decisions` |
| `code-security` | `patch_decisions` | `code_security_decisions` |

`uv run reset --use-case X` must start one use case over and leave every other use case's
tables, offsets and statements as they were. web-gateway and payments shared
`remediation_decisions` (D-073: the release agent and the health agent both decide on a service
window, "so section 4 keeps one table"), so the scoped reset special-cased it: `UseCase.shared`,
and a `service_name=` filter in `tombstone_topics` that decoded every record key through Schema
Registry (`topics.key_deserializer`, with a Schema Registry seam in `tests/conftest.py`). It
rested on an assumption D-079 lists as never checked live: that Flink registers the key schema
with a `service_name` field. The other two tables were named inconsistently, `ticket_decisions`
by its input and `patch_decisions` by its output. Spec:
`.scratch/decision-tables-per-use-case/spec.md`.
**Options.** Decided with the user in a grilling session on 2026-12-04. The branches that
mattered:
- Check the key schema live and keep the shared table, or split it. → Split: one decisions table
  per use case, no exceptions. D-073's own rule, "a future use case gets its own table and never
  adds columns to an existing one", now holds with no exception.
- Keep `remediation_decisions` for one of the two, or name every table after its use case. →
  After its use case, the name `reset --use-case`, `progress` and the wall already use.
  `remediation_decisions` is retired with no alias.
- New shapes (drop `agent_name`, `trigger` and `service_name`, constant per table now), or exact
  copies. → Exact copies: the 4.3 INSERTs, the readers and the progress statement change only
  names, and the progress statement can read the two section 4 tables as one.
- How `insert_progress` reads the two section 4 tables: a leg each, or one `UNION ALL`. → One
  `UNION ALL`, so the incident and false-alarm legs, and their scoring, stay in one place. The keys
  cannot collide: `service_name` differs.
- Rename the intermediate tables, the agents and the functions named after a kind of record too.
  → No: only the decisions tables.
**Choice.**
- **Tables.** `web_gateway_decisions` and `payments_decisions` are each an exact copy of
  `remediation_decisions`: the same eight columns (`agent_name`, `trigger` and `service_name`
  included, though each is the same on every row of a table), the same `PRIMARY KEY (window_end,
  service_name) NOT ENFORCED` and `WITH` options. `checkout_decisions` and
  `code_security_decisions` are `ticket_decisions` and `patch_decisions` renamed. The DDL files
  follow the names, in the use case's folder next to their writer:
  `sql/web-gateway/04_create_table_web_gateway_decisions.sql`,
  `sql/payments/04_create_table_payments_decisions.sql`,
  `sql/checkout/10_create_table_checkout_decisions.sql`,
  `sql/code-security/08_create_table_code_security_decisions.sql`.
  `sql/sink_remediation_decisions.sql` is deleted. The file names are load-bearing: the tests
  find a table's DDL as `*_create_table_<table>.sql`.
- **Each use-case folder is its steps, in run order.** Every file under `sql/<use-case>/` holds
  one statement and is named `NN_<action>_<name>.sql`: a two-digit step, then `create_table`,
  `insert`, `create_agent`, `create_connection` or `create_tool`, so sorting by name gives the
  order to run them. Lab numbers stay in the header comments only. The decision tables are steps
  too, though Terraform creates them up front: IF NOT EXISTS makes running them again harmless.
  Lab 6.1's two INSERTs and lab 6.2's connection and tool are a file each, and
  `uv run patch-agent` prints both 6.2 files, the connection first. The platform's files
  (`source_*.sql`, `sink_progress.sql`, `insert_progress.sql`, `hackathon_ready.sql`,
  `insert_hackathon_ready.sql`) stay in `sql/`. `tests/test_sql_layout.py` checks the names, one
  statement per file, and that each statement uses only the platform's objects and what an
  earlier step of its folder created.
- **Only the decisions tables are renamed.** The intermediate tables, the sources, `progress`,
  `hackathon_ready`, every agent, tool and connection, and `insert_progress`'s CTE
  `incident_decisions` keep their names. Identifiers that name a table follow it: the Terraform
  resources (`create_<table>_table`, `confluent_rtce_topic.code_security_decisions`), the
  `outputs.tf` keys, tftest run names, the topic constants (`CHECKOUT_DECISIONS_TOPIC`,
  `CODE_SECURITY_DECISIONS_TOPIC`, evaluate's `CHECKOUT_DECISIONS` and
  `FILL_CHECKOUT_DECISIONS`), the `setup-rtce --lightning` choices and the Schema Registry
  subjects in tests. Names of a kind of record stay: `apply_ticket_decision`,
  `apply_patch_decision`, `apply_decision`, the `delete_*`. No `moved {}` blocks: environments
  are recreated.
- **`insert_progress`** reads the two section 4 tables through one CTE, `metric_decisions`, a
  `UNION ALL` of `web_gateway_decisions` and `payments_decisions`, which the incident leg and the
  false-alarm leg both read, scored as before. The checkout and code-security legs change only
  names.
- **Readers** read both section 4 tables and route on `service_name` as before.
  - ops-sim's `DecisionFeed`: one consumer, assigned both topics (`DECISIONS_TOPICS`), waits until
    both exist and decodes each record with its own topic's schema.
  - The ops wall: one consumer thread per topic, both calling `apply_decision` and
    `delete_decision`. The hackathon view reads 10 topics, the demo view 14.
  - evaluate: `--decisions-topic` and `--decision-rows` take comma-separated lists, read as one
    list of rows (default topics `web_gateway_decisions,payments_decisions`), and
    `--dump-decisions` writes every table's rows to one file. The checkout flags are
    `--checkout-decisions-topic`, `--checkout-decision-rows` and `--dump-checkout-decisions`.
  - RTCE: `setup-rtce --lightning`'s section 4 example is `payments_decisions`, with no `WHERE`
    (every row is payments'), beside `code_security_decisions`. Terraform's RTCE topic is
    `code_security_decisions`.
- **reset tombstones a use case's whole table.** `USE_CASES` maps each use case to its table, and
  `reset --use-case X` tombstones every live key of it, as the plain reset does for all four.
  Deleted: `UseCase` and its `shared` flag; `_tombstone_use_case`, folded into `_scoped_reset` as
  one `tombstone_topics` call; `tombstone_topics`' and `_tombstone_topic`'s `service_name=` with
  its key decoding and its "of other services left alone" count; `topics.key_deserializer`; the
  Schema Registry seam in `tests/conftest.py`; and their tests. Kept: `topic_reader.decode_key`
  and `schema_registry`, which `read_topic` and the ops wall still use.
- **Counts.** 14 platform statements (eleven tables), 21 with `intermediate_tables`, 40 in
  `demo`; 21 resources per developer, 19 plus a pool per team and a binding per participant in
  `shared-env`, 46 in `demo`. `reset-all` empties 17 topics. The readiness check looks for ten
  tables, four of them `DECISION_TOPICS`.
- **Docs.** The four terraform READMEs, `docs/data-flow.md` and `.html`,
  `docs/insert-progress.html` and `all-sql-statements.txt`. The sweep also fixed what D-090 left
  stale: the D-079 scoped reset that deleted statements and dropped agents, still described in
  `terraform/shared-env/README.md` and in the headers of labs 2.2, 2.5, 4.3 (web-gateway), 5.1.2,
  5.1.3, 5.2, 6.1, 6.3 and 6.4 (which now name the plain `uv run reset`, as before D-079), and the
  READMEs' table, statement, resource and topic counts. The per-developer README's migration notes
  for stacks applied before D-070 to D-076 are gone: such a stack predates D-079, which already
  says to destroy it and apply again.
**Why.** A scoped reset that must leave the other use cases alone is simplest when a use case
owns its table outright: a tombstone for every key, the same thing the plain reset does for all
four, with no key decoded and no assumption about Flink's key schema. One naming rule makes each
table findable from its use case.
**Not checked live.** Terraform creating the renamed and new tables and the RTCE topic on
`code_security_decisions`; the progress statement's `UNION ALL` on Confluent Cloud; ops-sim's one
consumer on two topics and the wall's second decisions thread against live topics; `reset
--use-case` against Confluent Cloud. Old topics and Schema Registry subjects on live clusters are
not cleaned up: environments are recreated.
**Impact.** `sql/` (the four DDL files, the 4.3 INSERTs, `11_insert_checkout_decisions.sql`,
`09_insert_code_security_decisions.sql`, `insert_progress.sql`, the comments of
`sink_progress.sql`, `source_answer_key.sql`, `06_create_table_ticket_triage.sql` and
`01_create_table_ticket_verdicts.sql`, the reset notes above, and every use-case file renamed to
its step, with the cross-references in their headers); `terraform/modules/workshop_stack/`
(`statements.tf`, `outputs.tf`, `main.tf`), `modules/developer/main.tf`, the `per-developer` and
`shared-env` `main.tf` and `outputs.tf`, the `.tftest.hcl` files and the four READMEs;
`scripts/common/topics.py`, `topic_reader.py`, `scripts/reset.py`, `reset_all.py`,
`setup_rtce.py`, `scripts/evaluate.py`, `scripts/evaluation/decisions.py` and `tickets.py`,
`scripts/opswall/` (`app.py`, `consumer.py`, `state.py`, `static/opswall.js`),
`scripts/preprovisioned/provision.py`; `opsgen/cli.py`, `decisions.py`, `engine.py`;
`tests/conftest.py`, the wall fixture (now `payments_decisions.jsonl`) and the tests of each;
`docs/data-flow.md` and `.html` and `docs/insert-progress.html`, regenerated with the gitignored
`.scratch/data-flow/build.py` and `.scratch/insert-progress/build.py`; `all-sql-statements.txt`.
The numbered layout also touched `scripts/patchagent/app.py` and the comments that name the files
in `statements.tf` and the scripts. `uv run pytest`: 1390 before and after issue 01, 1413 after
issue 02, 1411 after issues 03 and 04, 1425 with the numbered layout. `terraform test`: `modules`
20, `demo` 6, `per-developer` 7, `shared-env` 13.
Amends D-073 (section 4 no longer keeps one table), D-076 and D-079 (the per-service tombstone of
the shared table is gone) and D-090 (`UseCase.shared` is gone; the counts). Renames, with no
change of meaning, the tables of D-070 and D-089.

### D-092 · DECISION · Agents answer one JSON object and take one; INSERTs parse with JSON_VALUE
**What.** All six agents answered in labeled lines (`Action: …`, `Target: …`, `Severity: …`,
`Reason: …`, `Patch: …`), and the six INSERTs that call `AI_RUN_AGENT` read them back with
repeated `UPPER(TRIM(REGEXP_EXTRACT(...)))` chains. The security agent copied the patch agent's
prose reply ("Patched … in commit e73f47b, started …Z, finished …Z") into its `Patch:` line,
and lab 6.4 and the ops wall pulled the commit and the times out of it with more regexes
(`scripts/patchagent/reply.py`'s `REPLY_*`, `scripts/opswall/state.py`'s `PATCH_LINE`). The patch
agent read its one fixed request line with a regex too (`reply.REQUEST`). The inputs were built
with `CONCAT` and `COALESCE(…,'N/A')`. `AI_RUN_AGENT` returns `ROW<status STRING, response
STRING>` and `CREATE AGENT` has no output schema, so the format lives in the prompt and the
parse in SQL. Spec: `.scratch/agent-json-output/spec.md`.
**Options.** Decided with the user in a grilling session on 2026-12-05. The branches that
mattered:
- Parse in a view per agent, or in the INSERT. → In the INSERT: each agent feeds exactly one
  statement, so a view would have one reader.
- Tolerate an answer in a code fence or with text around it, or count it INVALID. → INVALID at
  first, with no extraction regex (`REGEXP_EXTRACT(response, '(?s)(\{.*\})', 1)` was turned
  down). The first live run fenced every answer (below), so a ```` ```json ```` fence is now
  stripped with two `REPLACE`s, still no regex; any other text around the object stays INVALID,
  the same path as a failed call.
- Keep `'N/A'` for a missing input value, or let it through as JSON `null`. → `null`, Flink's
  default for `JSON_OBJECT` (`NULL ON NULL`).
- A `summary` key in the answers. → None: `reason` stays the only free text.
- Rewrite the SQL evaluator in `tests/test_agent_sql.py` for `JSON_VALUE`, or drop it. → Drop it
  and every test that ran it, the input and health-trigger ones included, with no replacement
  for those; four static checks come in.
- `ALTER AGENT` scripts and a cutover plan for live environments. → None: they are recreated.
**Choice.** Every agent's final answer is exactly one JSON object on one line, and nothing else:
no markdown, no code fence, no text before or after it. Keys in the order the lines had (the
answer first, then `reason`), enumerations upper-case, `null` for what does not apply, never an
omitted key or `""`. `reason` is one or two sentences on one line, under 500 characters. Each
contract is a comment block just above its `CREATE AGENT`:

| Agent | Keys, in order |
|---|---|
| `release_agent` | `action` (ROLLBACK or OBSERVE), `target` (the version, or null), `reason` |
| `health_agent` | `action` (ROLLBACK, INVESTIGATE_UPSTREAM or OBSERVE), `target`, `reason` |
| `p1_ticket_classifier`, `non_p1_ticket_classifier` | `severity` (HIGH or LOW), `reason` |
| `ticket_responder` | `action` (ROLLBACK, SCALE_OUT or INVESTIGATE_UPSTREAM), `reason` |
| `security_agent` | `action` (PATCH or DISMISS), `reason`, `patch` |

`patch` is the patch agent's reply, copied unchanged as an object, after a successful tool call;
`{"summary":null,"commit":null,"started_at":null,"finished_at":null,"error":"<a few words on
why>"}` after a failed one; and `null` for a DISMISS, which calls nothing.
- **The patch agent speaks JSON.** The request is
  `{"repository":"payments","cve_id":"CVE-2026-46471","package":"jsonwebtoken","installed_version":"8.5.1","fixed_version":"9.0.0"}`,
  copied from the security agent's input and read with `json.loads` (`parse_request`: exactly
  those five string keys). Anything else is still patched, its text echoed in `summary`. The
  reply is one compact line: `summary`, `commit`, `started_at`, `finished_at` and `error`,
  always null in a reply, so `patch` has the same keys in every case. `commit` is still the first
  7 hex digits of the request text's SHA-1, so the prompt's example commit is now `656f06c`. The
  agent card's skill says it answers one JSON object, its example is the JSON request, and the
  console prints the request and the reply as sent.
- **Inputs are built with `JSON_OBJECT`.** The keys are the source column names, except the
  computed `trigger`, `error_rate_pct` and `threshold_pct`, and two renames: the classifier's
  `reason` goes to the responder as `classifier_said`, the scanner's `finding` to the security
  agent as `scanner_said`. The same fields and rounding as before, numbers as JSON numbers.
- **Prompts.** `OUTPUT FORMAT` still opens each prompt (the tftest checks it), and the block is
  now the JSON contract. Example inputs and answers are one-line JSON: `Input: {…}`, then the
  answer as the bare object, with no label, exactly as the agent must write it (the release and
  health prompts still show no input). The rules name keys instead of
  labels ("last_change is DEPLOY", "previous_version is not null", "copy previous_version into
  target") and keep their meaning. The responder's "There is no Target line" is gone. The
  security agent still calls the tool once, only on PATCH, and never invents a commit; it puts
  the reply, unchanged, as `patch`.
- **INSERTs parse once.** The innermost SELECT, `r`, holds the source and the `LATERAL
  TABLE(AI_RUN_AGENT(...))` and strips a code fence once:
  ``REPLACE(REPLACE(a.`agent_response`, '```json', ''), '```', '') AS `answer` ``. The SELECT
  above it, `p`, reads each field exactly once with `JSON_VALUE` on `answer`
  (`UPPER(TRIM(…'$.action'))`, `TRIM(…'$.reason')`, `NULLIF(TRIM(…'$.target')), 'N/A')`,
  `$.patch.commit`, `$.patch.started_at`, `$.patch.finished_at`), works out `(agent_status =
  'SUCCESS' AND answer IS JSON OBJECT) AS is_valid`, and passes the response on unchanged as
  `raw_response`. The outer SELECT holds only `CASE`, `TO_TIMESTAMP` and the parsed names. Sources, filters, hints, agent names and sink columns are
  unchanged.
- **Derived values keep their meaning.** `action` and `severity` are the parsed value when
  `is_valid` and it is allowed, else `INVALID`. `patch_status` is `PATCHED` for a valid PATCH
  with a commit, `FAILED` for any other valid PATCH, `N/A` otherwise. `patch_started_at` and
  `patch_finished_at` go through `TO_TIMESTAMP` as before; `raw_response` keeps the full answer.
- **The ops wall** shows `patch.summary` from `raw_response` (a ```` ```json ```` fence stripped
  first, as in lab 6.4), or `FAILED: <error>` when
  `summary` is null and `error` is set, else nothing. `CARD_FAILED_ANSWER` stays.
- **Tests.** Four static checks: every example answer in a prompt is one JSON object with exactly
  its contract's keys and an allowed value; every INSERT reads only `$.` paths of its agent's
  contract; the patch agent's reply has exactly the keys under `$.patch` (and the failure
  object's); every example input has exactly the keys its INSERT's `JSON_OBJECT` builds. The
  patch agent and wall tests use JSON fixtures.
- **Gone.** The evaluator; `reply.REQUEST`, `REPLY_COMMIT`, `REPLY_STARTED` and
  `REPLY_FINISHED`; `PATCH_LINE` and `_patch_line`; every `REGEXP_EXTRACT` on an answer and
  every `CONCAT` and `COALESCE(…,'N/A')` on an input. No `REGEXP` is left in `sql/`.
**Why.** One format, read one way: the prompt names the keys, the INSERT reads each with one
`JSON_VALUE`, and the patch agent's reply travels as an object, so no regex in SQL, the wall or
the patch agent has to agree with a label in a prompt. The static checks hold the prompts, the
INSERTs and the reply to the same keys.
**Live, 2026-12-05.** The first run, payments alone: the health agent decided all three windows
right (ROLLBACK to 2.9.325 for INC1927's bad deploy, INVESTIGATE_UPSTREAM twice for INC1929's
drop) and wrapped every answer in a ```` ```json ```` fence despite the prompt, so all three were
written INVALID with a null reason and target. Hence the fence strip above, in all six INSERTs
and the wall. Three more anomalies (INC1935, INC1936, INC1939) were decided right too, and two of
the answers began `Answer: {…}`: the model copied the label the prompts' examples put before
each answer. So the examples now show the answer as the bare object, and the six agents are
recreated. Of the first six live answers, none came back as the bare object (four fenced, two
labelled); extracting from the first `{` to the last `}` was offered again as a safety net and
not taken. Code-security, after the re-apply: all 21 findings decided right (14 PATCH, all bare
JSON; 7 DISMISS), but three DISMISS answers began with a written analysis before the object and
were INVALID, and in one of them (SCAN-010202, a dev dependency) the agent, by its own account,
had called patch_agent_tool before deciding, then dismissed. The prompt now says to decide with
the framework first and call the tool only after deciding PATCH, never to find out; only the
security agent is recreated. A no-regex extraction from the first `{`
(`REPLACE(SUBSTRING(response FROM POSITION('{' IN response)), '```', '')`), which would have
saved the three, was offered and not taken.
**Consequences.** An answer with any text around the object other than a ```` ```json ````
fence is INVALID; the regexes found a label anywhere, markdown bold included. A live environment needs its six agents
recreated: `uv run reset`, which drops them and deletes the statements, then a plain apply; or
`uv run reset-all`, then an apply with `-replace` on the six `CREATE AGENT` statements (and lab
6.2's connection and tool), as `terraform/demo/README.md` says under "Starting the demo over".
The user runs the apply.
**Not checked live.** `JSON_OBJECT`, `IS JSON OBJECT` and `JSON_VALUE` on Confluent Cloud; how
`JSON_OBJECT` writes a DOUBLE (`cvss_score`, which the examples show as `9.8`), a `ROUND(DOUBLE,
0)` (probably `298.0`) and a CHAR literal; whether the other agents keep to one line with no
more than a fence around it, and whether the security agent copies the reply object unchanged.
The checklist, after the re-apply:
1. For each of the six agent INSERTs, its SELECT alone with a `LIMIT` (10 rows, say), so the
   agent is called a bounded number of times: the action or severity is in its set, `reason` is
   filled, `target` only on a ROLLBACK, and for 6.4 a PATCH has `commit_sha` and both patch
   times.
2. The INVALID share of each decisions table and of `ticket_verdicts` once the INSERTs have
   caught up, and `raw_response` of the INVALID rows.
3. The agent runtime's system log table (Open Preview), its `MODEL_RESPONSE` rows, for answers
   that broke the contract: a fence, text around the object, an omitted key.
**Impact.** `sql/` (the six `CREATE AGENT` files and the six agent INSERTs, the comments of
`08_create_table_code_security_decisions.sql`), `terraform/modules/workshop_stack/statements.tf`;
`scripts/patchagent/` (`reply.py`, `app.py`, `executor.py`, `__init__.py`),
`scripts/opswall/state.py`, the docstring of `scripts/evaluation/decisions.py`;
`tests/test_agent_sql.py`, `test_patch_agent.py`, `test_opswall_state.py`,
`test_opswall_ingest.py`, `test_progress_sql.py`; `all-sql-statements.txt`, regenerated from
`sql/`, which also dropped the `'connector'` and `kafka.message-timestamp-type` options its table
sections still had. `uv run pytest`: 1442 passed before, 1431 after issue 01, 1441 after issue 02,
1452 after issues 03 and 04, each with the one `service_error_rate` failure that predates it.
`terraform test`: `modules` 20.
Amends D-070 (the patch agent's request and reply, the `Patch:` line and lab 6.4's parse).

### D-093 · DECISION · `uv run debug-agent` shows participants their wrong decisions; each agent's invalid answer is named after it
**What.** Participants couldn't see why their pipeline scored badly. `uv run evaluate` is a
developer tool, not in the walkthrough, with no code-security half. A decision row didn't record
what its agent was given, and every unusable answer was a bare `INVALID`, which covers a failed
call, an answer that isn't one JSON object and a JSON answer whose action or severity is missing
or not allowed, without saying which agent to look at. Spec: `.scratch/debug-agent/spec.md`.
**Options.** Decided with the user in a grilling session on 2026-12-05. The branches that
mattered:
- Rebuild the agent's input in Python from the source rows, or store it. → Store it, in a new
  `agent_input` column: rebuilding would copy six `JSON_OBJECT`s into Python, read
  participant-created topics the tool can't know, and show the original input rather than an
  edited one.
- One invalid value per cause (call failed, not JSON, value not allowed) or one per agent. → One
  per agent: finding the cause is the participants' job.
- Python recognises the new values by an `INVALID_` prefix, or by the allowed set. → The allowed
  set: anything outside an agent's answers is invalid, whatever wrote it.
- Score like `evaluate` or like `progress`. → Like `sql/insert_progress.sql`, the score on the
  wall, action only.
- Show every record, or the wrong ones. → The wrong ones by default, with icons; `--all` for the
  rest.
**Choice.**
- **Invalid values.** The six INSERTs that call `AI_RUN_AGENT` write
  `INVALID_CHECK_<AGENT NAME IN CAPITALS>_OUTPUT` where they wrote `INVALID`:
  `INVALID_CHECK_RELEASE_AGENT_OUTPUT`, `INVALID_CHECK_HEALTH_AGENT_OUTPUT`,
  `INVALID_CHECK_P1_TICKET_CLASSIFIER_OUTPUT`, `INVALID_CHECK_NON_P1_TICKET_CLASSIFIER_OUTPUT`,
  `INVALID_CHECK_TICKET_RESPONDER_OUTPUT` and `INVALID_CHECK_SECURITY_AGENT_OUTPUT`, still for all
  three cases. No SQL consumer uses the literal (the router sends `severity <> 'LOW'` to triage,
  the responder takes `severity = 'HIGH'`, progress compares with `expected_action`), so none
  changes. The ops wall and `evaluate` treat any value outside an agent's allowed answers as
  invalid, a blank too, and still show "Invalid".
- **`agent_input`.** `web_gateway_decisions`, `payments_decisions`, `checkout_decisions` and
  `code_security_decisions` get a nullable `agent_input STRING` just before `raw_response`: the
  JSON object the agent was given. Each of their INSERTs builds the `JSON_OBJECT` once and passes
  the same column to `AI_RUN_AGENT` and to the sink. `ticket_verdicts` doesn't change.
- **`uv run debug-agent --use-case web-gateway|payments|checkout|code-security`.** Reads Kafka
  with the participant's card, only the platform's topics (one decisions table, `answer_key`,
  `support_tickets` or `cve_scans`). Matches decisions to anomalies as progress does and prints,
  by default, the newest 10 wrong records of the last 60 minutes: ❌ wrong, 🚨 false alarm, ❔ no
  decision (2 minutes after the anomaly started); `--all` adds ✅ right and ➖ counts nowhere. Each
  record shows the agent's input, its response exactly as it came, and the expected answer: the
  one-line JSON object the lab's agent should have written, with the expected action, a
  placeholder reason, and for a ROLLBACK the input's `previous_version` as target.
Built 2026-12-05 in three issues (`.scratch/debug-agent/issues/`), uncommitted. `uv run pytest`:
1458 passed before, 1508 after issue 01, 1517 after issue 02, 1558 after issue 03, 1566 with the JSON expected answer, each with the
one `service_error_rate` failure that predates it. `terraform test`: `modules` 20. Not checked
live: whether Confluent Cloud accepts a derived table's column as `AI_RUN_AGENT`'s prompt
argument, and the tool's Kafka reads. The wall now shows "Invalid" for an action outside its
agent's own set (SCALE_OUT on payments, for example), which only a team's own INSERT can write.
Amends D-092 (the INSERTs' `INVALID` and their input) and D-091 (the four decisions tables).

### D-094 · DECISION · The decisions tables keep no column their readers can work out
**What.** Three columns of the decisions tables held nothing a reader couldn't work out from the
row or the table. `code_security_decisions.patch_status` was `PATCHED`, `FAILED` or `N/A`, a pure
function of `action` and `commit_sha`, and `NOT NULL`, so a hackathon team's own 6.4 INSERT had to
copy lab 6.4's `CASE`. `agent_name` in `web_gateway_decisions` and `payments_decisions` was a
literal per INSERT since D-091 gave each agent its own table. `web_gateway_decisions.trigger` was
always `ERROR_RATE_HIGH`.
**Options.** Decided with the user on 2026-12-05: anything that does not need to stay goes. Kept,
after a sweep of every INSERT: `ticket_backlog.severity` (always LOW when the router is right, but
`evaluate` checks it to catch a wrong router), `service_error_rate.error_status` (the detector's
verdict, which 4.3 filters on), `payments_decisions.trigger` (three values), the copied identity
columns (readers need them without parsing `agent_input`), and `service_name` in both section 4
tables (constant per table, but half the key, and every reader matches on it).
**Choice.**
- **Tables.** `patch_status` leaves `code_security_decisions`, `agent_name` both section 4 tables,
  `trigger` `web_gateway_decisions`. Their INSERTs stop writing them; the Terraform copies follow.
- **A failed patch** is a PATCH with no `commit_sha`. The progress statement counts it wrong (the
  same score as before), and so do `debug-agent` and the wall, which still reads "Patch agent
  unreachable" and takes only patched findings into the time to remediate. The RTCE example asks
  for `commit_sha IS NOT NULL`.
- **Agent and trigger** come from the table: ops-sim takes them from the topic, `evaluate` and the
  wall from the service (web-gateway: release agent, `ERROR_RATE_HIGH`). `evaluate` drops its
  routing check: with the agent implied by the table there is nothing to compare, and a payments
  trigger the health agent doesn't own is still unexpected in coverage. The wall's decision
  tooltip loses its agent.
Built 2026-12-05, uncommitted. `uv run pytest`: everything passes but the one `service_error_rate`
failure that predates it. `terraform test`: `modules` 20. Not checked live: Lightning's
`IS NOT NULL`. The tables changed shape, so they are dropped and created again on the next apply.
Amends D-070 (`patch_status`), D-091 (the section 4 tables' shared shape) and D-032 (routing errors).

### D-095 · DECISION · The agent INSERTs drop is_valid
**What.** The six INSERTs that call `AI_RUN_AGENT` worked out `is_valid` (`agent_status =
'SUCCESS' AND answer IS JSON OBJECT`) and kept the parsed value only when it held. `JSON_VALUE`
already returns null for an answer it cannot parse, and a failed call's answer is Flink's error,
no JSON, so its action reads null too, and a null fails the `IN` list like any other word.
`IS JSON OBJECT` and `JSON_VALUE` parse with the same parser, so text around the object is
treated alike either way.
**Choice.** Decided with the user on 2026-12-05. `is_valid` and `a.agent_status` leave the six
INSERTs and their Terraform copies; the outer `CASE` reads `WHEN <value> IN (...) THEN <value>
ELSE 'INVALID_CHECK_<AGENT>_OUTPUT'`. It stays: it keeps the column non-null and names the agent
(D-093), the router sends a non-LOW verdict to triage and progress counts an invalid answer as a
wrong action, both of which a null would break. The one case `is_valid` caught alone, a call
that failed but still answered a JSON object with an allowed value, is not known to happen.
Built 2026-12-05, uncommitted, with D-094. `uv run pytest`: everything passes but the one
`service_error_rate` failure that predates it. `terraform test`: `modules` 20.
Amends D-092 (the parse) and D-093.

### D-096 · DECISION · The agent INSERTs have three levels
**What.** Each agent INSERT nested four or five SELECTs over one source table: the input, the
call with the fence strip, a parse level that only named JSON_VALUE results, and the outer
SELECT that decided the action. The parse level existed because the decision's
`CASE WHEN action IN (...) THEN action` names the parsed action twice. The health INSERT had a
fifth level, which only worked out the trigger and listed every column again.
**Choice.** Decided with the user on 2026-12-05. A level stays only where it names a value used
more than once: the derived table builds `agent_input` (called with, and written), and the level
that calls the agent names `answer`, the response without its fence (read once per field), and
`raw_response`. The parse moves into the outer SELECT. The decision is a simple `CASE`
on the parsed value, with each allowed answer written as itself
(`CASE UPPER(TRIM(JSON_VALUE(answer, '$.action'))) WHEN 'ROLLBACK' THEN 'ROLLBACK' ... ELSE
'INVALID_CHECK_<AGENT>_OUTPUT' END`). A `CASE` of literals of different lengths comes out as
VARCHAR, with no padding, as seen live for D-025. The health INSERT works out its trigger inside
the JSON_OBJECT and writes the trigger column as `JSON_VALUE(agent_input, '$.trigger')`, so the
column is the trigger the agent was told. Nothing written changes. The filters stay in the
derived table below the LATERAL join, where they cannot cost an agent call.
Built 2026-12-05, uncommitted. `uv run pytest`: everything passes but the one
`service_error_rate` failure that predates it. `terraform test`: `modules` 20.
Amends D-092 (the parse) and D-095.

### D-097 · DECISION · The agent INSERTs write the answer as it parsed
**What.** The six agent INSERTs mapped any answer outside the agent's set to
`INVALID_CHECK_<AGENT>_OUTPUT` (D-093, D-095, D-096), which kept the action or severity column
non-null. Every reader already knows the agent's answers, so the label told them nothing a null
does not.
**Choice.** Decided with the user on 2026-12-05. The INSERTs write
`UPPER(TRIM(JSON_VALUE(answer, '$.<field>')))` as is: an allowed answer, another word, or null
for a failed call or an answer that did not parse. The health trigger, built inside the
JSON_OBJECT, is the one `CASE` left in an agent INSERT. `NOT NULL` leaves the action of the
four decisions tables and the severity of `ticket_verdicts` and `ticket_triage`; their comments
say anything outside the answers, null included, is invalid. `ticket_backlog.severity` stays
`NOT NULL`, always LOW. The consumers that compared against the label now treat null as invalid:
- the lab 5.2 router's triage leg reads `severity IS DISTINCT FROM 'LOW'`, so a null verdict
  goes to triage, and the two legs stay complementary;
- `insert_progress` counts an anomaly as a wrong action when it has a decision (its key is not
  null) whose action `IS DISTINCT FROM` the expected one; a plain `<>` would be null for a null
  action and the anomaly would look unanswered. The anti-join branches use `IN` lists, which a
  null fails;
- ops-sim decodes a null action as a decision that resolves nothing;
- debug-agent prints `decided null`; the ops wall and `uv run evaluate` already mapped None to
  invalid.
`IS DISTINCT FROM` and the nullable columns are not yet seen live on Confluent Cloud.
The tables changed shape, so they are dropped and created again on the next apply.
Built 2026-12-05, uncommitted. `uv run pytest`: everything passes but the one
`service_error_rate` failure that predates it. `terraform test`: `modules` 20.
Amends D-093 (the `INVALID_CHECK_<AGENT>_OUTPUT` labels are gone), D-095 and D-096 (the
decision `CASE`).

### D-098 · DECISION · The hackathon team pages live in site/, on GitHub Pages
**What.** Each team needs its use case's tables in front of it: the inputs it reads and the
decisions table it writes. A small static site gives every team a page.
**Choice.** Decided with the user on 2026-12-05. `site/` holds a home page with a card per use
case (web-gateway, payments, checkout, code-security, the wall's order) and a page per use case
that shows the input CREATE TABLE statements one below the other on the left and the output's
on the right, in small type (a narrow screen stacks them). `.github/workflows/pages.yml`
publishes only `site/`, on a push to `main` that touches `site/**` or by hand; `docs/` stays
unpublished, since `docs/data-flow.html` draws the reference pipeline. The statements are copied
word for word from the heredocs in `statements.tf` and kept in step by hand, with no generator
and no sync test, because they rarely change now. A column whose name is in both an input and
the output has its name in the wall's blue on every side; derived columns (`window_end`,
`trigger`, `target`) stay plain. An output column the progress statement reads (the metric
decisions' `window_end` and `action`; `checkout_decisions`' `ticket_id` and
`action`; `code_security_decisions`' `finding_id`, `action` and `commit_sha`) has its whole
line tinted in the wall's amber, so a name that also travels keeps its blue. COMMENT strings
are in the wall's label grey. `site.css` copies
the wall's tokens and its vendored Geist fonts rather than linking `opswall.css`. Dark only, as
the wall (D-035). What each page says to its team comes later.
Built 2026-12-05, uncommitted. The user sets Settings → Pages → Source to "GitHub Actions" once.

### D-098 · DECISION · The section 4 decisions tables drop service_name
**What.** `web_gateway_decisions` and `payments_decisions` wrote `service_name`, though every row
of each holds the same one: labs 2.2 and 2.5 filter their source to web-gateway and to payments.
D-094 kept the column because it was half the key and every reader matched on it. In the
hackathon a team's INSERT has to carry it from `service_metrics` to the table, spelled exactly
`web-gateway` or `payments`: any other spelling matches no incident, so ops-sim resolves
nothing and progress counts the incidents unanswered and the ROLLBACKs as false alarms, in a
progress row of their own. `checkout_decisions` and `code_security_decisions` never had it.
**Choice.** Decided with the user on 2026-12-06: it is redundant, so it goes. Each reader takes
the service from the table it reads, as they already took the agent and web-gateway's trigger
(D-094):
- **The tables.** No `service_name`; the key is `window_end` alone (`PRIMARY KEY`,
  `DISTRIBUTED BY`), since a table holds one service, decided by one agent (D-072). The two 4.3
  INSERTs stop writing it. Their agents are still told the service, in `agent_input`.
- **progress.** `metric_decisions` writes each table's service as a literal
  (`'web-gateway' AS service_name`, `'payments'`), as the checkout and code-security branches
  already did. The two literals differ in length; Flink types such a pair as an unpadded
  VARCHAR, as seen live for the CASE of D-025, so `'payments'` still matches answer_key's.
- **ops-sim** takes the service from the topic (`opsgen/decisions.py` `SERVICES`).
- **The ops wall's consumer** adds its topic's service to every section 4 record and tombstone
  key (`DECISION_SERVICES`), so the state's appliers are unchanged.
- **`uv run evaluate`** adds each table's service to the rows it reads (`DECISIONS_SERVICE`), so
  the scoring and `--dump-decisions` are unchanged; a dump still carries it.
- **`uv run debug-agent`** compares no service: its rows and anomalies are one use case's already.
- **The RTCE example** selects no `service_name`.
- `uv run reset` tombstones raw key bytes and needs nothing. The intermediate tables
  (`service_error_rate`, `service_health`) keep the column: no hackathon team writes them
  (D-090), and their readers were not part of this.
The tables changed shape, so they are dropped and created again on the next apply. Not checked
live: the progress literals' type, and that Confluent Cloud registers the one-column key as an
Avro record, which the readers' key decoder expects (it decodes a primitive key only as a
string). Built 2026-12-06, uncommitted. `uv run pytest`: everything passes but the one
`service_error_rate` failure that predates it. `terraform test`: `modules` 20.
Amends D-094 (service_name kept), D-076 (the two tables' key) and D-091.

### D-099 · DECISION · service_error_rate drops service_name
**What.** Lab 2.2's INSERT filters `service_metrics` to web-gateway, so every row of
`service_error_rate` held `service_name = 'web-gateway'`, the same case D-098 removed from the
decisions tables. Its readers were lab 4.3's web-gateway INSERT, which put it in the agent's
input, the ops wall, which sends each row to a service by it, and `uv run evaluate`, which
matches rows to incidents and decisions by service and window.
**Choice.** Decided with the user on 2026-12-06: the column goes, the table now has 11 columns.
- **Lab 2.2's INSERT** still filters on `m.service_name` and joins `service_deployments` on it,
  but no longer carries it into the window or writes it.
- **Lab 4.3's web-gateway INSERT** writes `KEY 'service_name' VALUE 'web-gateway'`, so the agent
  is given the same input as before and its prompt is unchanged.
- **The ops wall's consumer** adds web-gateway to every row of the topic, as it does for the
  decisions tables (`TOPIC_SERVICES`, renamed from `DECISION_SERVICES`).
- **`uv run evaluate`** adds web-gateway to every row it reads, from Kafka or `--error-rate-rows`,
  so a `--dump-error-rate` dump still carries it and reads back through `--rows` as before.
- The DDL also loses `'value.fields-include' = 'all'`, which does nothing on a table with no key
  and was the only difference from its Terraform copy: the sync test that had failed since
  2c42da2 passes now.
`service_health` keeps its `service_name`: it holds payments alone too, but was not part of
this. The table changed shape, so it is dropped and created again on the next apply. Built
2026-12-06, uncommitted. `uv run pytest`: everything passes. `terraform test`: `modules` 20.
Amends D-067 (the table's columns) and D-098.

### D-100 · DECISION · A use-case page frames its exercise; the hints page holds the patterns
**What.** The team pages of D-098 showed only the input and output CREATE statements. Each team
needs the exercise around them, without the reference solution: what the use case is about, what
counts, and where to start.
**Choice.** Decided with the user on 2026-12-06, built for checkout first; the other three use
cases follow one at a time, on the same rules:
- **The split.** A use-case page (`site/<use-case>.html`) holds what is particular to the use
  case: the story, the job, the two DDLs, the runbook of its actions, how it is scored, its
  unscored requirements, edge cases, what the team is given and the house rules. Every Flink or
  agent mechanic is a pattern on `site/hints.html`, with placeholder names (a bookshop's returns
  desk, never a use case's own tables). The page shows no SQL beyond the DDLs.
- **One hard rule.** The decisions table is always written by an INSERT that calls
  `AI_RUN_AGENT`; everything before it is the team's design. The page fills `agent_input` and
  `raw_response` for `uv run debug-agent`, and asks for a `team-<use-case>-` prefix on the team's
  own tables, so `uv run reset --use-case <use-case> --prefix team-<use-case>` starts it over.
- **Diagrams, not words.** A black-box flow (input, the team's dashed design with an agent always
  last, the output), a chart of the input that shows the use case's trap without numbers, and
  invented examples of each action's cue, never taken from ops-sim's templates.
- **Edge cases, not milestones.** A first draft had four milestones with nudge questions and
  hint links; the user replaced them with edge cases, a plain list, no cards. Each item has an
  invented ticket, the outcome it should get (no row, a row with its action, a row for each) and a one-line reason, or
  for a failed call an open question. They say what should happen, never how to build it. One
  House rules line links `hints.html#checkout`. The hints script leaves a hash that names a hint
  alone, so the browser scrolls to it (`hints.html#h-<slug>`); a use-case hash still filters.
- **Domain facts are stated, numbers are not.** For checkout: reporters set priorities badly,
  what a real outage is, the three actions in plain words (not the prompt's order), the four
  score outcomes, and priority lanes and a backlog as unscored requirements of the service desk.
  The null-action loophole (a row with no action on a non-outage counts nowhere) stays unsaid.
Checkout's page teaches filtering before the call, JSON in and out, two agents in a chain and a
statement set; dedup, window joins and tools are left to the use cases that need them. Six hints
were added: *Create an agent*, *Make the agent answer in JSON*, *Call an agent with JSON and
parse its answer*, *Create a table for your own results* (all use cases), *Send one stream to two
tables* and *Hand one agent's reasoning to the next* (checkout). The priority chart's grey is a
deliberate neutral; its two colours pass the CVD and contrast checks on the panel surface.
**code-security**, on the same rules, decided and built 2026-12-06 after checkout:
- The story opens general, at the user's request: agents write code, CI/CD ships it fast, every
  release is scanned, and the hard part is deciding on a patch, which agents can do given the
  context. Then River Shop's facts: the scanner repeats every finding with a new `finding_id`, that a finding is
  one CVE in one package in one repository, that the team acts only from CVSS 9.0, and that a
  critical score isn't a risk on its own. No chart beside the story: a stacked bar of the
  scanner's reports was built and the user removed it as making little sense.
- The runbook states the policy the answer key follows (PATCH: a runtime dependency of a deployed
  service whose vulnerable code is used; DISMISS otherwise), with four invented findings on one
  CVE as cues. The CVSS 9.0 cut is a stated business rule: an ordinary finding's sentence never
  says where its package sits, so no agent could work it out.
- The patch agent is the presenter's, deployed as a LangGraph agent, or the team's own (any A2A
  agent that keeps the contract; `uv run patch-agent` behind a tunnel). It sits outside the dashed design, joined to the
  design (not to a particular agent) by a two-way tool call, with its request and reply as a
  contract. One rule: a PATCH counts only with a commit the patch agent returned.
- Scoring is matched on the first report's `finding_id`; a PATCH without a commit is wrong, a
  PATCH on a repeat or a non-critical finding a false alarm. That extra DISMISS rows count
  nowhere stays unsaid. The unscored requirement is *One call per finding*: the model budget.
- Seven edge cases (a repeat, one CVE in two repositories, an alarming 8.9, a 10.0 in build
  scripts, shipped but never called, the patch agent unreachable, a patch whose answer didn't
  parse). Three hints, tagged code-security: *Keep the first of each* (`h-dedup`), *Give an agent
  a tool* (`h-tool`) and *Read a nested object out of the answer* (`h-nested-json`).
**web-gateway**, on the same rules, decided and built 2026-12-06 after code-security:
- The hackathon has no `service_error_rate` (D-090), so a team starts from `service_metrics`
  and `service_deployments`. The story opens general (releases ship many times an hour, a bad one
  breaks things at once, errors also rise for reasons a rollback won't fix), then states the
  breach as River Shop's business rule, numbers included: a quarter or more of requests failing in
  a 10-second window on the clock's marks. ops-sim's blips (D-082) are shaped against exactly that
  line, and the progress statement reads `window_end` as a 10-second window, so no team could
  find the line by itself.
- A chart beside the story, invented and without numbers: the per-second failing share over
  10-second window bars (orange in breach, grey under), the breach line and release markers. A
  bad release breaches at once; a later two-second burst crosses the line but its window
  doesn't. It shows the trap: a per-second spike looks like a breach.
- The runbook: ROLLBACK a breach that starts right after a release with a version before it
  (named in `target`), OBSERVE any other. Four invented breaches as cues, all a third failing:
  just released, released long ago, right after a rollback, nothing to return to.
- The job diagram has two inputs and a dashed arrow back from `web_gateway_decisions` to
  `service_deployments`: ops-sim carries out a ROLLBACK that lands while the bad release is live
  (D-065), and the wall ties the rollback to the answer.
- Scoring: a bad release is matched to the first row whose window overlaps it; a ROLLBACK
  overlapping none is a false alarm; later rows count nowhere, and the score reads event time.
  That OBSERVE or null rows elsewhere count nowhere stays unsaid. The unscored requirement is
  *Roll back before on-call does*: only a ROLLBACK that lands while the release is live changes
  anything.
- Eight edge cases (a bad release, a good one, a two-second burst, a burst across a mark, raised
  errors under the line, the window the rollback lands in, nothing to return to, a failed call).
  One new hint, *Do the arithmetic before the call* (`h-arithmetic`, web-gateway and payments:
  CAST to DOUBLE, NULLIF, TIMESTAMPDIFF), and a paragraph on when a window's row comes out
  (watermarks, a temporal join waiting on both sides) in *Take the state at the end of the
  window*.
- The DDL comments a hackathon team sees no longer name the reference design: lab numbers, the
  demo's agents (the responder, the security agent) and its intermediate tables (`ticket_triage`,
  `critical_cves`, `service_error_rate`) are gone from `service_metrics`, `support_tickets`,
  `cve_scans`, `web_gateway_decisions`, `checkout_decisions` and `code_security_decisions`, in
  sql/, statements.tf and the pages alike. IF NOT EXISTS keeps the old comments on existing
  tables until they're dropped and applied again.
**payments**, on the same rules, decided and built 2026-12-06 after web-gateway:
- The story opens general (a service fails in more than one way, each with its own fix: a bad
  release makes it slow, a caller that stops sending makes it quiet), then River Shop's rule
  without a number: an anomaly is a 10-second window on the clock's marks whose latency is far
  above usual or whose traffic is far below it. Payments' incidents are far out of range (D-059),
  so no team needs a precise line, and the unscored requirement asks for a learned one.
- A chart beside the story, invented, two small charts on one time axis (latency above, traffic
  below, each over its usual range): a bad release moves latency alone, and under a minute after
  its rollback a drop moves traffic alone. It shows the trap: a recent change in sight that isn't
  the cause.
- The runbook: ROLLBACK (latency far up, traffic as usual, right after a release with a version
  before it), INVESTIGATE_UPSTREAM (traffic far down, whatever changed before), OBSERVE (anything
  else that looks off). Four invented windows as cues, with word chips, not multipliers.
- The job diagram has two dashed return arrows: an upstream fix brings traffic back
  (service_metrics), a ROLLBACK changes the version (service_deployments). ops-sim carries out a
  right fix only when the row's `trigger` matches the incident (D-065), so a House rules line says
  so; the score never reads `trigger`, and the page doesn't say that.
- Scoring as on web-gateway, with INVESTIGATE_UPSTREAM as the drop's fix and a second false-alarm
  action. The unscored requirement is *Learn what normal is*: what judges a window unusual
  learns from payments' own history, since a fixed line goes stale (the hackathon's traffic is
  flat, so a fixed line still scores).
- Eight edge cases (a bad release, a drop right after a rollback, busy after a drop, barely out
  of range, the echo after an anomaly, the window the fix lands in, an anomaly while the detector
  warms up, a failed call). One new hint, *Learn what normal is* (`h-learn-normal`, payments:
  ML_DETECT_ANOMALIES over a TUMBLE, its result fields, warm-up, the band, the echo, where it
  starts reading), with bookshop values that aren't the demo's.
- `payments_decisions.window_end` now names the 10-second window, like web-gateway's; the test
  that pinned a window_end comment to the table its INSERT reads now pins the 10-second wording.
Built 2026-12-06, uncommitted. Amends D-098 (the pages now carry instructions).

### D-101 · DECISION · The ops wall and the team pages have a light theme
**What.** D-035 kept the wall dark-only, "light later if an attendee asks"; the team pages (D-098)
followed it. The user asked for a light theme on both.
**Choice.** Asked for by the user on 2026-12-06:
- **Who picks.** A Dark | Light control in each header (the wall's beside A− 100% A+, the pages'
  at the right after Hints), the theme on show pressed. A pick is kept in localStorage
  (`opswall.theme` on the wall's origin, `site.theme` on the pages'); with none, the system's
  `prefers-color-scheme`, followed as it changes. No key for it. `theme.js` (one in
  `scripts/opswall/static/`, a copy in `site/`) runs in `<head>` and sets `<html data-theme>` before
  the first paint, so a light page never flashes dark; the CSS has one light block,
  `:root[data-theme="light"]`, so no palette is written twice. The setup page loads it too, with
  no control.
- **The light palette.** The same tokens, stepped: a `#F4F5F7` page with a `#D9DCE1` dot grid
  under white panels, `#E2E5E9`/`#D3D7DD` lines, text `#15171B` to `#6B727C`. Each hue is darkened
  until it reads as text on white at 4.5:1 or more: amber `#A86200` (an ochre), blue `#2563D0`,
  green `#18814A`, crit `#D23434`, the external lane `#7650D6`. The wall's tooltip goes white with a
  soft shadow. The pages' outage orange stays `#E76624` (3.3:1 on white), with a dark label on its
  bar; the calm grey lightens to `#A9AFB8`.
- **Tints follow.** Every hardcoded `rgba()` tint in both stylesheets is now a `color-mix()` of its
  token at the same strength, and the few literal greys are tokens (`--grid`, `--track`,
  `--line-strong`, `--shadow`; the pages' `--outage`, `--calm`, `--on-outage`). Dark renders as
  before.
- **Not themed.** `docs/data-flow.html`, the diagram the demo view opens over the wall: its
  generator (`.scratch/data-flow/build.py`) writes hex into SVG attributes, so it stays dark.
Built 2026-12-06, uncommitted. Supersedes D-035.

### D-102 · DECISION · web-gateway's release agent reads the logs: a network fault breaches like a bad release
**What.** Every web-gateway breach of lab 2.2's threshold (25 % of requests failing in a 10-second
tumbling window) came from a bad release: blips never breach (D-082) and good releases add no
errors. Deploys are 60-90 s apart, so the release agent's `seconds_since_deploy < 600` always held,
and its rule came down to `CASE WHEN last_change = 'DEPLOY' THEN 'ROLLBACK' ELSE 'OBSERVE' END`.
The agent served no purpose. Spec: `.scratch/web-gateway-logs/spec.md`.
**Options.**
- What the agent needs to tell apart: (a) nothing new, keep the rule (a CASE would do); (b) a new
  cause with a new action, or other non-release causes (upstream, clients); (c) one new cause that
  breaches exactly like a bad release in the metrics but leaves web-gateway's own logs normal, with
  the actions kept at `ROLLBACK | OBSERVE`.
- The new cause in the score: (a) an answer-key record of its own; (b) none, like a blip.
- The agent INSERT's join to the logs: a temporal join on the log windows (keyed by a constant
  `service_name`, versioned by `window_end`), an interval join on `$rowtime`, or a regular join
  on `window_end`. The temporal join works but needs a watermark on `window_end` in both tables
  and a forced key column; the user kept the regular join for simplicity.
- The wall: (a) a log panel or a "network" label; (b) no new element.
**Choice.** (c), (b), the regular join and (b), decided with the user in a grilling session on
2026-12-06. Keep everything simple: a small LLM must be able to decide.
- **`web_gateway_logs`**, a new shared input (`event_time TIMESTAMP(3)`, `message STRING`), no
  `service_name` (only web-gateway logs, as D-099 dropped it from `service_error_rate`), append,
  one bucket, watermark 1 s like `service_metrics`, created by Terraform in every environment and
  listed wherever the inputs are. A steady 2 lines a second, at tick + 250 ms and + 750 ms, so a
  10-second window of logs matches the metrics' window (20 lines). The level is in the text, like a
  raw log line: `INFO GET /search 200 41ms` (2xx and 3xx only), or `ERROR GET /cart 500
  NullPointerException: ... at CartHandler.java:88`, an exception in the gateway's own code. While
  a bad release degrades web-gateway, each line is ERROR with the incident's error share (0.40);
  at every other time (good releases, network faults, blips, the baseline) every line is INFO.
  8 INFO routes and 7 Java exception templates (`opsgen/log_templates.py`). The logs draw from
  their own RNG, `Random(seed + 6)`, so the metrics and every schedule are unchanged by them.
  ops-sim produces them with no key.
- **The network fault** (`NETWORK_FAULT`, console `NETWORK FAULT`): in the metrics a bad release,
  40 % of web-gateway's requests failing, traffic and latency unchanged. It starts on the same tick
  as a good release, so `seconds_since_deploy` matches a bad release's, and runs its full 35 s:
  another team fixes it. Modelled like a blip (D-082): no incident, no answer-key record, a console
  line and a dry-run event at its start. A ROLLBACK during one does nothing on the platform
  (`Engine.resolve` drops a decision that matches no active incident) and prints nothing.
- **The deploy clock** (D-067): each deploy is bad with probability ½, good followed by a network
  fault with probability ¼ (`Config.network_fault_share`, 0.25), plain good otherwise, from one
  uniform draw, so the fault share never changes which deploys are bad, nor the gaps. The first
  three are fixed: good, bad, good + network fault, so each story plays in the first four minutes.
  "Never three good in a row" is gone. `--seed` still reproduces the clock; schedules differ from
  earlier runs. At `network_fault_share = 0` the faults' share is plain good, the opening's third
  deploy included; `--no-incidents` stops faults with the clock. Blips keep their slots, after a
  fault's 35 s too, so a blip never meets a fault.
- **Scoring is unchanged.** A network fault has no answer-key record, so a ROLLBACK on one of its
  windows is already a false alarm in `progress` and `debug-agent`, and an OBSERVE counts nowhere.
- **The reference solution** (`deploy_labs`). A new intermediate table, `web_gateway_log_windows`
  (`window_start`, `window_end`, `log_lines`), gated with the others (`intermediate_tables`, D-090),
  and its lab 4.3 INSERT: a 10-second `TUMBLE` over `web_gateway_logs`, `LISTAGG(message, ' | ')`
  (the separator must be a literal: Confluent Cloud Flink rejected `CHR(10)`). The release
  agent's INSERT joins `service_error_rate`'s HIGH rows to it with a regular
  INNER equi-join on `window_end` and adds `log_lines` to `agent_input`; `seconds_since_deploy`
  leaves the input (the column stays in `service_error_rate`). The release agent rolls back only
  when all three hold: the log lines show exceptions, `last_change` is `DEPLOY`, and
  `previous_version` is not null; OBSERVE otherwise. `last_change` stays for the window a rollback
  lands in, which still breaches with the bad release's exceptions in its logs. Three examples: a
  ROLLBACK (exceptions in the logs), an OBSERVE on a network fault (a release just went live, the
  logs all INFO, the reason names the network team) and an OBSERVE on the window a rollback landed
  in. The house shape of D-092. The SQL files are renumbered in lab order: `03_` and `04_` are the
  log windows' table and INSERT, then `05_create_agent_release_agent.sql`,
  `06_create_table_web_gateway_decisions.sql` and `07_insert_web_gateway_decisions.sql`.
- **`uv run evaluate`.** A web-gateway HIGH window outside every bad release is no false positive
  and gets no echo tag: it is listed for information as "breaches with no bad release: N" (in
  practice each is a network fault), only within the scored range and only when N > 0. An acting
  decision (ROLLBACK; INVESTIGATE_UPSTREAM on payments) on a window that overlaps no incident at
  all is a false alarm, progress's rule, in place of the plain "outside" line.
- **The ops wall.** No new element. In the demo view, a ROLLBACK on a breach no incident owns
  reads "False alarm" in the scoreboard's false-alarm tone (`.false`) over the action, instead of
  green "Mitigated"; an OBSERVE still reads "Answered". The rule covers INVESTIGATE_UPSTREAM too,
  as progress does. Two fixes in both views: the "Rolled back to v…" tile follows the ROLLBACK
  records in `service_deployments`, not ROLLBACK decisions (so it also shows on-call's rollback
  after a missed bad release, for 120 s); and a breach is never owned by an incident that ended at
  or before the latest DEPLOY before the end of the breach's first window (the 30 s grace could
  hand a fault on the next release to the previous bad release). The hackathon view's diamonds are unchanged.
- **The web-gateway page** (`site/web-gateway.html`): a sentence in the story (some breaches come
  from the network, another team's job); the runbook rolls back when `web_gateway_logs` shows
  exceptions, the last change was a release and there is a version to return to, and calls a
  breach with normal logs the network, so OBSERVE; the cue "went live long before" becomes "a
  release just went live, but the logs are all INFO", the first cue adds that its logs show
  exceptions, and the caption says the logs pick the action too; a new edge case, a network fault right after
  a good release → no ROLLBACK; `web_gateway_logs` in the job diagram (a third input), the input
  and output prose, its DDL hand-copied from `statements.tf` (D-098) and What you're given; and
  `agent_input` holds what the agent was given, log lines included. The hints page gains its two
  patterns (TUMBLE + LISTAGG; a join of two per-window tables on `window_end`) only after the user
  has checked the reference SQL on Confluent Cloud Flink.
**Why.**
- The threshold says something is wrong; web-gateway's own logs say whether the release did it.
  A network fault matches a bad release on every number the agent had, so no CASE on the metrics
  can tell them apart, and reading a window's log lines for exceptions is a judgement a small LLM
  can make.
- Keeping `ROLLBACK | OBSERVE` and leaving the fault out of the answer key changes neither the
  score, `progress` nor `debug-agent`: a ROLLBACK on a fault is a false alarm by the rules they
  already have.
- The logs' own RNG and the one uniform draw per deploy keep everything else a seed produces where
  it was; the fixed opening shows each story within minutes of a start.
- The regular join needs no watermark; an interval or temporal join waits on watermarks. A
  regular join keeps every row, so a
  `STATE_TTL('e'='1h', 'w'='1h')` hint drops each side's rows an hour after they arrive: Confluent
  Cloud warned HIGH_STATE_OPERATOR_WITHOUT_TTL without it, and a window's two rows arrive seconds
  apart.
- **`service_error_rate` moves from ten buckets to one.** One row every 10 seconds spread over ten
  partitions left each empty for minutes, which stalls the watermark of any event-time operator on
  the table (a team's interval or temporal join). The table must be dropped and re-created: a
  table's bucket count can't change in place.
**Impact.** Built 2026-12-06 in four issues (`.scratch/web-gateway-logs/issues/`), uncommitted.
- ops-sim (01): `opsgen/engine.py` (`DeployClock`'s three kinds and `OPENING`,
  `NETWORK_FAULT_SHARE`, `Config.network_fault_share`, `NetworkFault`, `Event.fault`,
  `Engine.fault`, `Engine.degrading`), the new `opsgen/log_templates.py`, `simulation.py`
  (`LOG_OFFSETS_MS`, the seventh RNG stream, `Tick.logs`), `kafka_io.py` (`LOGS_TOPIC`,
  `emit_logs`, no key), `sinks.py` (the console line, the dry-run JSON, `key=null`), `driver.py`,
  `cli.py` (`--show-records web-gateway` prints the log records too), `__init__.py`,
  `deployments.py`; `scripts/tuning/sweep.py` unpacks the longer `Tick`. Tests: the new
  `opsgen/tests/test_network_faults.py` and `test_web_gateway_logs.py`; `test_deploy_clock.py`,
  `test_error_blips.py`, `test_output.py`, `test_decisions.py`, `test_incident_records.py`,
  `test_tickets.py`, `test_findings.py`.
- Terraform and the reference SQL (02): the new `sql/source_web_gateway_logs.sql`,
  `schemas/web_gateway_logs.avsc`, `sql/web-gateway/03_create_table_web_gateway_log_windows.sql`
  and `04_insert_web_gateway_log_windows.sql`; the release agent and its INSERT (`05_`, `07_`,
  renamed from `03_` and `05_`) and `06_create_table_web_gateway_decisions.sql` (was `04_`); the
  renamed paths in `sql/checkout/`, `sql/code-security/` and `sql/payments/` comments and in
  `all-sql-statements.txt`. `terraform/modules/workshop_stack/statements.tf` (the input, the
  intermediate table, the lab INSERT; platform statements 14 → 15, intermediate tables 7 → 8, lab
  statements 19 → 20), the `flink_statements` outputs of `workshop_stack`, `developer`,
  `per-developer` and `shared-env`, and every `.tftest.hcl`. `scripts/common/topics.py`
  (`SOURCE_TOPICS`, `OUTPUT_TOPICS`, `INTERMEDIATE_TOPICS`), `scripts/preprovisioned/provision.py`
  (the readiness check), `scripts/reset.py`, `scripts/reset_all.py`, `scripts/debug_agent.py`.
  Tests: `test_platform_team_sync.py`, `test_schema_vs_ddl.py`, `test_agent_sql.py`,
  `test_reset.py`, `test_reset_all.py`, `test_preprovisioned_readiness.py`,
  `test_presenter_guards.py`, `test_debug_agent.py`, and `test_opswall_ingest.py` (the wall reads
  every source but `web_gateway_logs`).
- evaluate and the wall (03): `scripts/evaluation/detection.py` (`ServiceSummary.no_bad_release`),
  `scripts/evaluation/decisions.py` (`ACTING`, `DecisionReport.false_alarms`),
  `scripts/evaluate.py`, `scripts/opswall/state.py` (`_owner`, `_status` and `_fix_status` take the
  deploys; `falseAlarm` in a block), `static/opswall.js`, `opswall.css`. Tests:
  `test_evaluate_detection.py`, `test_evaluate_decisions.py`, `test_opswall_state.py`.
- The page and this record (04): `site/web-gateway.html`; `docs/data-flow.md` and
  `docs/data-flow.html`, regenerated by `.scratch/data-flow/build.py` with web-gateway's logs as a
  second row (the drawing 90 px taller; the generator also takes D-097's "invalid" wording, which
  the drawing had been edited by hand to carry); this entry and the notes on D-067, D-072 and
  D-082.
Not checked live, for the user to confirm on the next apply (re-apply Terraform): the regular
join runs and emits one row per breach with `log_lines` filled; `LISTAGG(message, ' | ')` over
a tumbling window is accepted as written; the release agent's new prompt and examples behave.
Amends D-067, D-072, D-082 and D-100 (the
web-gateway page).

### D-103 · DECISION · The brand is R-Taco: Real Time Agentic Center of Operations
**What.** The repo used two names: "River Shop", the store in the narrative, the agents' prompts
and the generator's data, and `RIVER-OOPS-DEMO`, the prefix of the cluster and pool names
(D-003). The wall and the team pages were titled "Real Time Agentic Operations Center".
**Choice.** The user's: both names go; the brand is **R-Taco**, Real Time Agentic Center of
Operations.
- "River Shop" becomes "R-Taco" in every prompt (`sql/`, `statements.tf`,
  `all-sql-statements.txt`), column comment, the generator's tickets (an R-Taco gift card, the
  discount code `TACO20` for `RIVER20`), docstrings, the site's copy and the data-flow and
  insert-progress pages (and their generators in `.scratch/`).
- The prefix becomes `R-TACO-DEMO`: `R-TACO-DEMO-CLUSTER`, `R-TACO-DEMO-pool`,
  `R-TACO-DEMO-<team>-pool`, the key names in `provision.py`; the example environments are
  `r-taco-demo` and `r-taco-workshop`.
- The wall and every team page are titled "Real Time Agentic Center of Operations", its capitals
  (R, T, A, C, O) in `--accent`, so the acronym reads; the heading's accessible name is "R-Taco:
  Real Time Agentic Center of Operations". The tabs read "Ops wall — R-Taco",
  "R-Taco — Real Time Agentic Center of Operations" and "<page> — R-Taco".
**Impact.** Earlier entries and `checkpoints/` keep the old names as history. Re-apply Terraform:
the cluster and the pools take the new names, and the agents' prompts change.
Supersedes D-003.

### D-104 · DECISION · `ops-wall --presenter`: the data-flow diagram behind a password
**What.** D-090 kept the data-flow link (and its `/` key) to the demo view: the diagram draws the
reference pipeline, which a team building its own shouldn't be handed. The presenter wants to show
it on their own wall during the hackathon, and no one else to be able to.
**Choice.** The user's: a flag, `uv run ops-wall --presenter`, like `reset-all --presenter`
(D-079), that asks for a password (no echo) before anything starts; a wrong one stops the wall
(`ops-wall: wrong presenter password`, exit 1).
- The diagram is the presenter's wall's only, in either view: `--presenter` shows it in the
  hackathon view, `--demo --presenter` in the demo view, and `--demo` alone no longer does.
  Otherwise `--demo` would show it without the password.
- A wall without it doesn't serve `/data-flow` either (404), so typing the URL doesn't get it.
- The code holds a salted PBKDF2-SHA256 hash (600 000 rounds), `PRESENTER_PASSWORD_HASH` in
  `scripts/opswall/app.py`, not the password; the user has it. To change it, replace the hash
  with `_password_hash("<new>")`.
- `OpsWallState(diagram=...)` puts `diagram` in the snapshot, and the page shows the link and
  takes `/` while it is true (`opswall.js`, `render()`).
**Impact.** `scripts/opswall/app.py`, `server.py`, `state.py`, `static/opswall.js`;
`terraform/demo/README.md` (the presenter's `--demo` takes `--presenter` for the diagram);
`test_opswall_server.py`, `test_opswall_state.py`. The password guards the wall, not the
drawing: `docs/data-flow.html` is in the repo (and on its GitHub Pages), and anyone with the code
can edit the check out.
Amends D-090.

### D-105 · DECISION · The heading is an R-TACO lockup; the wall's tab reads "R-Taco"
**What.** D-103 titled the wall and the team pages "Real Time Agentic Center of Operations" with
its capitals in `--accent`. The name itself, R-Taco, showed nowhere on the page, and amber capitals
alone undersold the acronym.
**Choice.** The user's, from four prototyped headings (a lockup, the name folding into R-TACO,
split-flap tiles, a console prompt; the throwaway branch `prototype/r-taco-wordmark`): the
**lockup**. **R-TACO** set big (27 px, bold), its hyphen in `--accent`; a 1 px rule in
`--line-strong`; then what it stands for as a two-line caption, "Real Time Agentic / Center of
Operations", in Geist Mono capitals spaced 0.16 em, `--text-3`, the initials in `--text`.
- The same on the wall (`opswall.css`, scaled by `--fs`) and on every team page (`site.css`, which
  takes the wall's `--line-strong`). The heading's accessible name stays "R-Taco: Real Time Agentic
  Center of Operations".
- The wall's tab reads "R-Taco" (was "Ops wall — R-Taco"). The site's tabs are unchanged.
**Impact.** `scripts/opswall/static/index.html`, `opswall.css`; `site/*.html`, `site/site.css`.
No Terraform.
Amends D-103.

### D-106 · DECISION · The data-flow diagram follows the wall's theme, and focuses one use case
**What.** D-101 left `docs/data-flow.html` dark, since its generator wrote hex into SVG
attributes. On a light wall, the diagram opened dark over it. The user asked for the diagram to
follow the theme, and for one button per use case that shows that use case alone.
**Choice.** Asked for by the user on 2026-12-06:
- **Theme.** `.scratch/data-flow/build.py` writes the palette as CSS custom properties, the wall's
  tokens in both themes (`:root` and `:root[data-theme="light"]`), and the SVG takes every colour from
  the stylesheet or a `style` attribute. An inline script picks the theme as `theme.js` does: the
  wall's `opswall.theme` from localStorage (the same origin at `/data-flow`), else the system's. A
  pick made while the diagram is loaded reaches it as a storage event. The diagram has no
  Dark | Light control of its own. In light, the edges take `#868D97`, a step darker than the wall's
  corner grey, so they keep dark's contrast. The use-case outlines are darkened to 4.5:1 on white
  (`#1475de`, `#088a1c`, `#dc2a74`, `#14809e`), as D-101 did the wall's hues.
- **Focus.** A row under the subtitle: **Focus** with All, web-gateway, payments, checkout and Code
  security incidents, each with its outline's swatch, in the wall's segmented-control look. A use
  case's button hides everything that belongs only to the others; a second click, or All, shows
  them again. The focus is kept while the page is loaded, not stored. Each element is tagged
  `data-uc` (two keys for `service_deployments` and `service_metrics`, which web-gateway and payments
  share). ops-sim, the ground truth, the score and the ops wall are untagged and always shown. The
  ops-sim bus is now one path per input, so it ends at the last input still shown. The drawing
  moved 44 units down to make room for the row. Hiding keeps every position as it is: no re-layout.
**Impact.** `docs/data-flow.html` (regenerated), `docs/data-flow.md`; the gitignored generator.
No Terraform; no wall code.
Amends D-101.

### D-107 · DECISION · The hints page explains `debug-agent` and `reset`
**What.** A participant runs two scripts during the hackathon, `uv run debug-agent` and the scoped
`uv run reset`. The team pages named each in one line, in the House rules and in two hints, with no
word on their flags or on what debug-agent prints. The user asked for a section on the hints page
that explains both.
**Choice.** Settled with the user on 2026-12-07:
- A **Tools at your disposal** block between the filter and the hint cards, under its heading alone.
  One card per script, `#debug-agent` and `#reset`, eyebrow "Script", tagged `all` so the filter never hides them. The two
  cards stand side by side in a `.split`, one height; a narrow screen stacks them.
- **debug-agent.** Three commands: the default, `--wrong`, and `--all --minutes 15 --limit 30`. Then
  the flags, in the user's words: `--use-case` with its four values, `--wrong` / `--false-alarm` /
  `--correct`, `--limit`, `--minutes`. No `--creds`:
  a participant has one card. The card doesn't describe the output, as the user asked: the script's
  own legend and panel titles explain it.
- **reset.** Titled "Reset your progress to start over"; "First, stop your INSERT statements" before
  the commands; `--use-case <uc> --prefix team-<uc>` as the command, `--use-case` alone, `--topics`
  for tables outside the prefix. A Flags list, one bullet per flag (`--use-case` with its four values,
  `--prefix`, `--topics`) and what it takes back or empties. It deletes no statement and drops no
  agent, so Run starts each statement again. It closes on "Remember, you can reset another team's
  progress with `uv run reset`, but you should not", the picture carrying the quote (the scoped reset only
  asks for a use case, so team isolation stays by convention, D-079). At the line's right, small
  (180 px), the Uncle Ben still the user supplied (`site/great-power.jpg`, 360 px wide for sharp
  screens). A plain `reset` and `reset-all`
  go unmentioned: both refuse a participant's shared-env card and say why.
- The commands name the use case the filter selects (`--use-case checkout`, `team-checkout`),
  `<use-case>` with none selected. A hash naming an element of the block, like a hint's, selects
  nothing. The shell lines reuse the `.sql` block, `#` comments in `.cmt`: no new CSS.
- The hint cards below get a heading of their own, **Flink Tips** (`#h-flink-tips`, a `.sec.tips`
  like the tools' `.sec.scripts`), so each section is about one thing: the two tools, then the SQL
  patterns.
- The use-case pages, the home page and the README are unchanged.
**Impact.** `site/hints.html`, `site/great-power.jpg`, three rules in `site/site.css`. No Terraform;
no script change.
Amends D-100 (the hints page).

### D-108 · DECISION · Every event_time watermark trails by 1 ms
**What.** The hints page gained an Important notes section: a table that carries an event time
puts its watermark on it. Its interval was 5 s on ten tables, 1 s on `service_metrics` and
`web_gateway_logs` and 1 ms on `service_deployments`. The user wanted one value for every table,
simple to explain.
**Options.** (a) Keep 5 s and tell web-gateway and payments 1 s; (b) `AS event_time` with no
interval; (c) Confluent Cloud's default (180 ms on `$rowtime`, only without a WATERMARK clause);
(d) 100 ms, with `service_deployments` kept at 1 ms; (e) 1 ms everywhere.
**Choice.** (e), with the user on 2026-12-07: `INTERVAL '0.001' SECOND` on every table with an
`event_time` watermark, Flink's ascending-timestamps strategy. The note says 1 ms and why not
`AS event_time` alone.
**Why.**
- **(b) makes ties late.** Flink's strictly ascending strategy only lets a row larger than the
  newest timestamp through. ops-sim stamps every service's sample with the same time each second,
  every service's heartbeat with the same tick, and about 3 % of tickets and 9 % of scan reports
  share their second with another. 1 ms lets a tie through.
- **Ops-sim's topics are never out of order.** One producer writes each topic's one partition
  tick by tick, so 1 ms makes no row late; a longer interval only adds wait.
- **No event-time operator reads an agent's output.** The agent-written tables (`ticket_verdicts`,
  the four decision tables) are read by filters, agent calls, the progress INSERT's regular and
  anti joins, and Python. So nothing there can drop a late decision, whatever the interval.
- **`service_deployments` needs exactly 1 ms, so one value means 1 ms.** Its heartbeat is stamped
  on the tick at a window's end; only 10.000 s − 1 ms reaches the window's last millisecond. 2 ms,
  100 ms or 180 ms make each window wait for the next heartbeat, 15 s instead of 10 s
  (`_first_tick_reaching`, D-064's test). `service_metrics` (stamped tick + 999 ms) and
  `web_gateway_logs` (+ 250 ms) reach it on the tick too.
- **The dedup waits less.** Lab 6.1 writes a first report once a report with a later
  `event_time` arrives, about 5 s at 12 reports a minute, down from about 10 s.
**Impact.** The `WATERMARK` lines of the five source tables and the seven checkout and
code-security tables in `sql/` and `terraform/modules/workshop_stack/statements.tf`, their
comments, `all-sql-statements.txt` (those lines only); the DDL copies on `site/` and the dedup
hint's wait; `workshop_stack.tftest.hcl` and `tests/test_schema_vs_ddl.py`,
`tests/test_sql_pipeline.py` (the dedup header says about 5 s). Rolling out: the tables are
`CREATE TABLE IF NOT EXISTS`, so drop them and apply again.
**Pending (live check):** detection still at ~10 s on the wall; lab 6.1's findings reach the agent
sooner.
Amends D-064 and D-088.

### D-109 · DECISION · Accuracy counts false alarms
**What.** The scoreboard's accuracy was `correct / anomalies`, so a false alarm (a decision that
matches no anomaly and does something, D-076) cost nothing: an agent that rolled back on every
window scored as well as one that acted only on incidents.
**Choice.** The user's, on 2026-12-07, over a second precision score: one accuracy, `correct /
(anomalies + false_alarms)`. Each false alarm counts as one more thing the team got wrong.
- It is the correct share of a card's bar, which already splits correct, wrong, false-alarm and
  open over that same total. One number still ranks the leaderboard.
- `false_alarms` stays per acting decision: two rollbacks in a row on normal traffic are two false
  alarms, the pipeline's mistake. An OBSERVE on a detector false alarm still costs nothing.
- A use case with neither anomalies nor false alarms shows "—" and sinks; one with only false
  alarms shows 0 %.
**Impact.** `scripts/opswall/static/opswall.js` (`accuracyOf`, `pctText`, the score tooltip's
`accuracy`). The ratio is the page's; `progress` and its Flink INSERT are unchanged, so no Terraform.
Amends D-076.

### D-110 · FIX · Ctrl-C stops ops-sim between ticks, and a lost record says so
**What.** A checkout false alarm on 2026-12-07 was a right decision: ZD-53598, a P2 from the
really-HIGH SCALE_OUT template, decided SCALE_OUT, but `answer_key` had no record for it. It was
the last ticket before the user stopped ops-sim. Each tick produces a ticket, then its answer-key
record, and flushes at its end; `run_realtime`'s `except KeyboardInterrupt` saved the state and
left without flushing, so a Ctrl-C inside that tick dropped what was still queued. The two
topics are sent apart, so the ticket landed and its answer key didn't. The producer had no
delivery callback, so nothing said so. Nothing was overwritten: ops-sim only appends.
**Choice.**
- The first Ctrl-C only sets a flag (`StopRequest`, installed in the main thread for the loop's
  life); the loop checks it between ticks, so the tick it lands in finishes, flush included.
  Then the state is saved and the sink's new `close` runs. A second Ctrl-C stops at once, as
  before, and still closes the sink.
- `KafkaSink.close` flushes for up to 30 s (a tick's flush waits 5) and prints how many records
  were still queued, if any. `DryRunSink.close` flushes.
- The producer's `on_delivery` callback prints `ops-sim: record not delivered to <topic>: <error>`
  for each record Kafka refused or that timed out.
**Impact.** `opsgen/driver.py`, `opsgen/kafka_io.py`, `opsgen/sinks.py`;
`opsgen/tests/test_realtime_stop.py` (a real SIGINT from inside a tick, once and twice),
`tests/test_kafka_io_and_rtce.py` (the callback and `close`), the recording sink in
`opsgen/tests/test_incident_records.py`. ZD-53598 itself stays a false alarm until a
`reset-all`.

### D-111 · DECISION · Checkout's hints give the statement set, not the conditions
**What.** Two checkout hints handed teams part of their design: *Hand one agent's reasoning to
the next* gave the whole chain (the first agent's reason in the second's input, the filter under
the call), and *Send one stream to two tables* gave both `WHERE` clauses, with a paragraph on why
`IS DISTINCT FROM` and not `<>` keeps a failed call's null verdict.
**Choice.** The user's, on 2026-12-07: both are simple enough for teams to work out, so they do.
- *Hand one agent's reasoning to the next* is gone.
- *Send one stream to two tables* shows only `EXECUTE STATEMENT SET`: each INSERT ends in
  `WHERE ...;`, and the prose says a statement set runs several INSERTs as one statement, each
  picking its own rows. The null paragraph is gone.
**Impact.** `site/hints.html`. Amends the checkout hints listed under D-100.

### D-112 · DECISION · A hint on why the agent gets the state at window_end; the window-state hint drops the temporal join
**What.** web-gateway and payments take `version`, `previous_version` and `last_change` with
`LAST_VALUE`, and no hint said why the *last* row: the window's numbers are about the past, but the
agent's answer is about now. And *Take the state at the end of the window* gave away the temporal
join: its statement joined `my_samples` to `my_states` `FOR SYSTEM_TIME AS OF`, a paragraph said how a
temporal join holds rows and why a versioned table re-emits, and it linked the temporal-join docs.
**Choice.** The user's, on 2026-12-07.
- New hint *Decide on what's live now* (web-gateway · payments), right after it, in records, not
  prose: the user found an abstract explanation harder to follow than real rows and the expected
  output. Two web-gateway windows in a row, each its ten rows (`event_time`, `traffic_count`,
  `error_count`, `version`, `previous_version`, `last_change`) at the left, the row the window writes
  and the expected answer at the right: 3.4.4 deploys at second 3 → `ROLLBACK` to 3.4.3; the rollback
  lands at second 7 → `OBSERVE`, since after a `ROLLBACK` `previous_version` is the bad release. The
  last row and the state the window takes from it share the green highlight; a dashed rule marks the
  change. Below 1280 px the hint stacks, so the records never lose a column.
- *Take the state at the end of the window* windows `my_rows`, a table with a count and a state on
  every row: no join, no temporal-join paragraph, no temporal-join docs link. It keeps one sentence:
  a window's row comes out once the watermark passes `window_end`. *What you get* links the new hint.
- `site.css` gains the records table (`.records`), a full-width intro (`.wide`) and the early stack
  (`.records-hint`).
**Impact.** `site/hints.html`, `site/site.css`. The *Put a 1 ms watermark* note still names "an
interval or temporal join" among the joins on event time. The reasoning is drawn out in
`.scratch/last-value-explainer/index.html`.

### D-113 · DECISION · Hints titled "How to …", four hints gone, two notes added
**What.** The hint titles described outcomes ("Learn what normal is") rather than the Flink piece
each shows. Four hints handed teams what they're meant to find: *Take the state at the end of the
window* (the `LAST_VALUE` statement, now that the records hint shows the outcome), *Keep the first
of each* (code-security's deduplication), *Give an agent a tool* and *Read a nested object out of
the answer* (basics teams look up). And nothing told teams to hint their reads to the earliest
offset, or why the table prefix matters.
**Choice.** The user's, on 2026-12-07.
- Every hint's title is "How to …", naming the Flink piece where there is one: *How to
  ML_DETECT_ANOMALIES*, *How to CREATE AGENT*, *How to CREATE MODEL*, *How to ask for JSON in
  USING PROMPT*, *How to AI_RUN_AGENT and parse with JSON_VALUE*, *How to read nested SELECTs*,
  *How to filter with WHERE before AI_RUN_AGENT*, *How to CREATE TABLE*, *How to EXECUTE STATEMENT
  SET*, *How to keep the state at window_end* (the records hint, D-112), *How to CAST and NULLIF
  before the call*, *How to WATERMARK your event time*; the scripts *How to debug your agent* and
  *How to reset your progress*. Links in the text carry the new titles; the ids are unchanged.
- Removed: `h-window-state`, `h-dedup`, `h-tool`, `h-nested-json`. `LAST_VALUE` is no longer named
  anywhere on the site. web-gateway's page links the records hint instead; code-security's page
  keeps "one of you creates the connection and the tool, once, for the team" and drops the pointer.
- Two notes after the watermark one, for all use cases. *How to read from earliest-offset*: the
  `/*+ OPTIONS('scan.startup.mode'='earliest-offset') */` hint on every table a statement reads,
  after the name and before the alias, also inside `TUMBLE`; it puts the starting point in the
  statement whatever the table says (every workshop table already defaults to the earliest
  offset, so it changes nothing on them); the price is that a re-run writes its rows again, so
  reset first. Docs: SQL hints' dynamic table options, CREATE TABLE's options. *How to prefix your
  table names*: `team-<use-case>-`, filled by the filter as the scripts' commands are; the teams
  share one environment and cluster; `reset --prefix` empties them in one go; backticks for the
  hyphens; models and agents the same.
**Impact.** `site/hints.html`, `site/web-gateway.html`, `site/code-security.html`. Amends D-112
(its window-state hint is gone) and the hints listed under D-100.

### D-114 · DECISION · The data-flow diagram opens the patch agent into a LangGraph deployment
**What.** For the story of section 6, the user wanted the diagram to show the patch agent as one of
several agents deployed to LangGraph, and that deployment reading a Confluent Cloud topic through
the Real-Time Context Engine.
**Choice.** Asked for by the user on 2026-12-07. A button after the focus row, **Patch agent:
LangGraph**, swaps the patch agent's purple box for a purple dashed container, "LangGraph · a graph
of agents": the patch agent as supervisor (the A2A edge now ends on it), handing off to a
dependency agent, a test agent and a review agent, each edge two-headed. A purple dashed edge,
captioned "Real-Time Context Engine · MCP" and "reads the latest log lines", runs from the
container to `web_gateway_logs`, under the ops wall and up the left of the frame; it shows only
when both its ends do (D-115). The user picked `web_gateway_logs` over
`code_security_decisions`, the one topic with `confluent_rtce_topic` today: the drawing tells the
story, not the Terraform. The arrow points at the topic, as asked, although an edge elsewhere in
the drawing points the way data flows. The three worker agents are illustrative: `uv run
patch-agent` is still one graph. With the view on, the code security dip widens to wrap the
deployment, and `answer_key`'s bus runs 117 units lower, under it. The page keeps those 117
units with the view off too: a first build grew the drawing when the view opened, so the page
rescaled on every click, and the user did not want that. The price is a blank strip at the
bottom with the view off, and a drawing about 5 % smaller on a 16:9 screen. Off, the drawing is as before. Not
stored, like the focus.
**Impact.** `docs/data-flow.html` (regenerated), `docs/data-flow.md`; the gitignored generator.
No Terraform; no wall code.
Amends D-106.

### D-115 · DECISION · The data-flow focus buttons toggle use cases, several at once
**What.** D-106's focus showed one use case alone: a second use case's button replaced the first.
The user wanted each button to toggle its use case, with several shown at once.
**Choice.** Asked for by the user on 2026-12-07. Each use case's button adds its use case to the
ones shown, or takes it out; **All** clears the pick, and with none picked every use case shows,
as before. An element tagged `data-uc` shows when any of its keys is picked. The Real-Time Context
Engine's edge (D-114), nested in a `sec` group and a `wg` group, shows only with both picked, or
under All. The script marks hidden elements `data-off`; the per-use-case CSS rules are gone. With
the pick undone, the drawing is as with no pick, pixel for pixel. The pick is not stored.
**Impact.** `docs/data-flow.html` (regenerated), `docs/data-flow.md`; the gitignored generator.
Amends D-106 and D-114.

### D-116 · DECISION · The data-flow diagram has a presentation view with the pipeline as a box
**What.** The diagram draws the reference pipeline, so presenting the architecture with it gives
the solution away: which topics merge, where and how, and when each agent is called. The user
wanted a presentation mode that keeps the arrows from the input topics to the output topics but
shows a big black box instead of the nodes in between.
**Choice.** Asked for by the user on 2026-12-07. A button after the LangGraph one, **View:
Presentation**, hides every intermediate topic, Flink statement, Streaming Agent and edge caption
(each wrapped in a `pm-off` group) and shows a `pm-on` group instead: a box between the inputs'
column and the decision tables', from above the logs row to below the code security row, titled
"Your pipeline" with "Flink statements and Streaming Agents" under it. Each input runs into its
left side in its row, its right side runs into each decisions table in its row, and the A2A edge
leaves its bottom. The box sits over the use cases' outlines, so each shows its inputs on the left
and its decisions on the right; the outlines' subtitles go, since "error-rate threshold" and
"ARIMA anomaly detection" name the approach, and no participant page uses them. The legend shows
the box and "Flink statement" (the progress statement, the platform's) instead of agent and the
two Flink shapes. ops-sim, the loop, ground truth, the score, the ops wall, the patch agent and the
LangGraph view are unchanged; the focus still works (the box belongs to every use case). Not
stored, like the focus. Hover text is unchanged: the decision tables' still name their agents.
**Impact.** `docs/data-flow.html` (regenerated), `docs/data-flow.md`; the gitignored generator.
The full view is as before, pixel for pixel.

### D-117 · DECISION · The data-flow diagram opens in its presentation view, and P toggles it
**What.** The user wanted the presentation view (D-116) on by default, and the letter P to toggle
it while the diagram is open.
**Choice.** Asked for by the user on 2026-12-07. The page opens with the view on (`data-pm` on the
SVG, the button pressed); the full drawing is a click or a P away. P toggles it, Shift+P too, but
not with Cmd, Ctrl or Alt, which stay the browser's; a held key toggles once. The button's tooltip
says "Presentation (P)". Over the wall (D-075), keys go to the wall until a click in the diagram, so
the wall passes P on to the diagram while the dialog is open: it dispatches the keydown into the
iframe's document, and the diagram's own handler toggles. After a click in the diagram, its window
takes P itself and the wall never sees it, so P never toggles twice. The wall has no other use for
P. Still not stored: every open of the page starts in the presentation view, but the wall keeps
its iframe, so a view picked there lasts until the wall reloads.
**Impact.** `docs/data-flow.html` (regenerated), `docs/data-flow.md`, the gitignored generator;
`scripts/opswall/static/opswall.js` (the P pass-through). Amends D-116.

### D-118 · DECISION · The data-flow diagram draws one node per operation
**What.** A circle stood for a whole statement: web-gateway's error rate was one circle captioned
"temporal join · 10 s window · error rate ≥ 25 %", and the filters and the join on window_end
inside the agents' INSERTs were edge captions or not drawn at all. The user wanted one node per
operation, one after the other, with a legend for each kind, and the rest of the diagram the same.
**Choice.** Asked for by the user on 2026-12-07, read off the statements in
`all-sql-statements.txt`. A circle computes, a diamond keeps rows; a glyph inside says which:
⋈ with a clock a temporal join, ⋈ a join, three boxes a tumbling window, Σ an aggregation, a spike a
detection (the 25 % threshold or ARIMA), a plain diamond a filter, 1 a dedup, a fork a route. Each
caption gives the specifics ("10 s window", "error rate ≥ 25 %", "HIGH only"); the hover says which
statement the operation is in. The nodes:
- web-gateway: the logs' window (LISTAGG); temporal join → window → threshold; then, in the
  release agent's INSERT, the join on window_end with the log windows and the HIGH-only filter.
- payments: temporal join → window → ARIMA; the anomalies-only filter in the agent's INSERT.
- checkout: the two priority filters in the classifiers' INSERTs, the route, and the HIGH-only
  filter in the responder's INSERT.
- code security: as before, the dedup with its glyph.
- the score: the progress statement's joins, then its counts per use case; `progress` narrows to
  130 to make room.
The temporal join's WHERE on the service, and the progress statement's UNION ALL, stay in the
hover text, not nodes. The rows' columns moved right to fit (the section 4 agents to 1120, the
checkout lane's columns by up to 40); code security's row did not move. The legend has two rows,
the second the eight operations; the presentation view's second row has only the score's join and
aggregate. The presentation view is otherwise unchanged.
**Impact.** `docs/data-flow.html` (regenerated), `docs/data-flow.md`; the gitignored generator.
Amends D-102 (the join on window_end is a node, not a caption) and D-089 (the priority filters are
nodes).

### D-119 · DECISION · A simple data-flow diagram: three use cases, four unnamed nodes each
**What.** The user wanted a simpler version of the data-flow diagram that shows plainly that the
workshop has three use cases, without payments, at the highest level.
**Choice.** Asked for by the user on 2026-12-08. A page of its own, `docs/data-flow-simple.html`,
built by `.scratch/data-flow/build_simple.py`, beside the full diagram, which is unchanged.
- Three use-case outlines, web-gateway, checkout and Code security incidents, each a row of four
  nodes: one input topic, one **Flink** node, one **Streaming Agents** node, one decisions topic.
  Payments isn't drawn.
- Nothing is named: the boxes say what they are ("input", "Flink", "Streaming Agents",
  "decisions", "answer key", "external agent"), not which topic or agent. web-gateway's three
  inputs are one input; checkout's three agents are one node. The hover text says what each holds
  or does, without names.
- A first version drew every input and agent by name, Flink as one node across the three rows;
  the user asked for this one instead.
- No score: neither the progress statement nor `progress`. ops-sim, the answer key with the ops
  wall, the external agent over A2A and the web-gateway loop stay. No buttons (no focus,
  LangGraph or presentation view); it follows the wall's theme as the full diagram does.
**Impact.** `docs/data-flow-simple.html` (new), `docs/data-flow.md`; the gitignored generator. Not
linked from or served by the wall. No Terraform.

### D-120 · DECISION · `ops-wall --demo` listens on 8081
**What.** The wall listened on 8000 in either view, so the demo view couldn't run beside the
hackathon one on the same machine without `--port`.
**Choice.** Asked for by the user on 2026-12-08: with `--demo` the default port is 8081; without it,
8000 as before. An explicit `--port` wins in either view.
**Impact.** `scripts/opswall/app.py` (`--port` has no argparse default; `main` picks it). No
Terraform.

### D-121 · DECISION · `uv run create-statements` creates the platform's Flink statements over the REST API
**What.** Terraform ran the workshop's 43 Flink statements as heredoc copies of the `sql/` files,
ordered by a `depends_on` chain with `count = 0` placeholder nodes, and its state drifted from
Confluent: statements an earlier attempt left behind blocked re-applies with 409 (D-077, D-087).
The user finds Terraform bad for this and asked on 2026-12-10 for the statements to go through the
Flink SQL REST API or the Confluent CLI.
**Options.** (a) The CLI: on Cloud it logs in with email/password or SSO only, `--sql` is inline
text, there is no catalog flag and no labels. (b) The REST API (`sql/v1`), which the repo already
calls with the Global key (`scripts/common/flink.py`).
**Choice.** (b), grilled with the user in `.scratch/statements-rest-api/` (spec and issue 01).
`uv run create-statements --environment <name or ID> --tfvars terraform/<root>/terraform.tfvars`
(the key from the root's tfvars file, else from `CONFLUENT_CLOUD_API_KEY` and
`CONFLUENT_CLOUD_API_SECRET`; the file's `environment_name` too, unless `--environment` is given)
sends the 15 platform statements, and with `--labs` the demo stack's 43, plus the RTCE topic on
`code_security_decisions` right after its table. It reads the `sql/` files directly, with the
comments removed and the hints kept; the model comes from the new `sql/create_model_llm_textgen.sql`
(`--model`). Each statement has a fixed name, `platform-<path under sql/>`, and every run looks it
up: RUNNING or COMPLETED with the same SQL is skipped, FAILED, STOPPED or changed is deleted and
created again, and a lab CREATE AGENT, TOOL or CONNECTION whose SQL changed stops the run with "run
`uv run reset`". A `SHOW TABLES` probe must complete first; then one statement at a time, in
Terraform's order, each waited on until RUNNING or COMPLETED (5 minutes at most). The first failure
stops the run with Flink's detail and exceptions. HTTP errors are retried, and a 409 on create is
an earlier attempt, waited on by name. `--dry-run` changes nothing. No labels, no pruning.
**Consequences.**
- Lab 6.2's endpoint comes from Terraform alone (the user, 2026-12-11: "if the patch_agent url leaves
  terraform, the script should not run"). `--labs` needs `--tfvars` of a root that declares
  `variable "patch_agent_url"` and sets it, and stops otherwise; there is no `--patch-agent-url`.
- Phase 1: Terraform is unchanged and still creates the statements, so the command is not run live
  yet (it would duplicate Terraform's `tf-…` statements). Issue 02 removes the statements and the
  RTCE topic from Terraform, after the user's review.
- The RTCE topic is looked up by name (`GET /rtce/v1/rtce-topics/{topic}`), not by listing.
**Not checked live.** Everything is tested offline (`tests/test_create_statements.py`, 114 tests).
Unverified: that `spec.statement` comes back as sent, the 409 on a taken name, the shape of
`…/exceptions`, the RTCE create, the unqualified CREATE MODEL, and whether the probe catches what
Terraform's 60 s pause was for.
**Impact.** `scripts/create_statements.py` (new), `scripts/common/flink.py` (`send` with retries,
`FlinkSession.for_environment`, `get`, `create`, `delete`, `exceptions`, `FlinkAPIError`),
`sql/create_model_llm_textgen.sql` (new), `pyproject.toml` (`create-statements`),
`tests/test_create_statements.py` (new). No Terraform change.

### D-122 · DECISION · Terraform drops its Flink statements and the RTCE topic
**What.** Phase 2 of D-121. With `uv run create-statements` in place, the user reviewed it and
asked on 2026-12-11 for the statements to leave Terraform (`.scratch/statements-rest-api/`, issue
02).
**Choice.** Terraform builds the environments, the clusters, the pools and the role bindings, and
nothing that runs SQL:
- `modules/workshop_stack/statements.tf` is gone (the 43 statements and the RTCE topic), with the
  60 s `time_sleep`, the Flink-region, organization and Schema Registry lookups, the
  `flink_statements` and `rtce_topics` outputs and the variables only the statements used
  (`environment_name`, `deploy_labs`, `intermediate_tables`, `csp_hosted_model`,
  `patch_agent_url`, `principal_id`, the key and its secret). The roots lose `data "http"
  "key_owner"` and the `http` and `time` providers.
- `csp_hosted_model` leaves every root: the model is `create-statements --model`.
- `patch_agent_url` stays declared and validated in the demo root only, used by no resource:
  `create-statements --labs` reads it there and refuses a root without it (D-121).
- Per-developer: one `create-statements --environment <env>` run per environment, documented.
- No existing environments (the user), so no `removed` blocks and no migration.
**Consequences.**
- The order is a fresh apply, then `create-statements`. Starting the demo over is plain `uv run
  reset`, which deletes the agents' completed CREATE statements, then `create-statements --labs`;
  `reset-all` leaves those statements, so `reset` follows it.
- `tests/test_platform_team_sync.py` and the "same as Terraform" test are gone;
  `tests/test_sql_layout.py` reads the model from `sql/create_model_llm_textgen.sql`. The
  Terraform tests keep the infrastructure and validation runs.
- The READMEs, the `.tf` header comments, the root `sql/` headers and the `lookup.py` comment say
  `create-statements` where they said Terraform.
**Not checked live.** `terraform fmt`, `init -backend=false`, `validate` and `test` pass offline in
all four directories, but for shared-env's two runs on the team pools' names, which fail since
4684ffc renamed the pools to `<team>-pool` and are not this change's. No apply, no live run.
**Amended 2026-12-11** (`.scratch/remove-per-developer/`). The scripts' "ask your platform team to
re-run their apply" / "re-apply" messages now say "ask your platform team to run `uv run
create-statements`". `terraform destroy` deletes the pool, which stops the statements (Confluent
docs: a pool delete is never refused), then the environment with what's in it; whether the stopped
statements go with it is not documented or checked live, and Confluent deletes terminal statements
after 30 days. No cleanup command before destroy. The per-developer root is gone (D-123), and the
shared-env pool-name runs pass.
**Impact.** `terraform/modules/**`, the three roots' `main.tf`, `variables.tf`, `versions.tf`,
`outputs.tf`, `terraform.tfvars.example`, `tests/`, the four READMEs, ten root `sql/` headers,
`scripts/preprovisioned/lookup.py` (comment), `scripts/create_statements.py` (comment),
`tests/test_create_statements.py`, `tests/test_sql_layout.py`, `tests/test_progress_sql.py`
(`sink_progress.sql`'s reworded sentence), `tests/test_platform_team_sync.py` (deleted).

### D-123 · DECISION · No per-developer setup; `uv run deploy --demo` marks the demo card
**What.** 4684ffc renamed the shared environment's team pools to `<team>-pool`, and the deploy,
which told a shared environment from a per-developer one by `^R-TACO-DEMO-.+-pool$` (D-079),
stopped recognising it: shared cards lost `AIOPS_SHARED_ENV=1`, and the ops-sim / reset /
reset-all guards with it. The user doesn't want a name-based check, and on 2026-12-11 dropped the
per-developer setup altogether (grilled in `.scratch/remove-per-developer/`).
**Choice.**
- Two setups stay: `terraform/shared-env/` and `terraform/demo/`. `terraform/per-developer/` is
  deleted, and `modules/developer` is inlined into the demo root (its environment and the
  presenter's EnvironmentAdmin binding). `modules/workshop_stack` stays.
- Every card the deploy writes is shared unless `uv run deploy --demo` is given. The pools are
  never looked at. Forgetting the flag fails safe: the presenter gets the guards and adds it. The
  card field `AIOPS_SHARED_ENV=1` and its readers are unchanged. A re-run that reuses the card
  keeps its value, whatever `--demo` says.
- The deploy's email-name search (`<local part>-xxxx_env`) is gone: `--environment` wins, one
  visible environment is used, several give a "Which environment?" prompt.
- Team pools stay `<team>-pool`, as 4684ffc made them.
- `deploy --track` is gone: it had one value, the default. The command is plain `uv run deploy`.
- A non-shared card is a "demo card". The per-developer guide's common checks (tools, key, users,
  quotas, region, networking), Cost, Terraform state and troubleshooting moved to
  `terraform/README.md` and the shared-env guide.
**Consequences.** Replaces D-079's pool-based detection. The demo output prints the deploy command
with `--demo`. No existing environments, so no `moved` blocks.
**Impact.** `deploy.py`, `scripts/preprovisioned/{lookup,provision}.py`, `scripts/common/{card,
credentials}.py`, `opsgen/cli.py`, `scripts/reset_all.py` (wording), `scripts/create_statements.py`
(`choose_environment` call), their tests; `terraform/per-developer/` and `terraform/modules/developer/`
(deleted), `terraform/demo/`, `terraform/shared-env/` tests and comments; the three READMEs.

### D-124 · DECISION · `reset-all` deletes every statement that names a lab object
**What.** `reset-all` dropped the agents, lab 6.2's tool and its connection but left their
COMPLETED CREATE statements. `create-statements --labs` skips a statement it finds with the same
SQL, so after `reset-all` the agents never came back and the agent INSERTs failed. Plain `reset`
already deletes those statements.
**Choice.** `reset-all` deletes the running statements and every statement, in any phase, that
names a lab agent, tool or connection (`reset.uses_lab_object`), waits until they are gone, then
drops the objects. `reset-all` → `create-statements --labs` works on its own.
**Consequences.** Participants' own completed CREATE statements go too; harmless, since their
agents are dropped anyway.
**Impact.** `scripts/reset_all.py` (`_delete_statements`), `tests/test_reset_all.py`, the demo README.

### D-125 · DECISION · The ops wall shows the data-flow diagram to everyone
**What.** Since D-104 the wall's "Data flow" link, its `/` key and `/data-flow` existed only on
`ops-wall --presenter`, after the presenter's password: the diagram draws the reference pipeline.
On 2026-12-11 the user asked not to hide it behind `--presenter` any more.
**Choice.** Both views always link to and serve the diagram. `ops-wall --presenter`, the password
hash and the prompt are gone, with the snapshot's `diagram` field and the page's gating. The
diagram's own presentation view (D-116, D-117) is unchanged.
**Impact.** `scripts/opswall/{app,server,state}.py`, `static/opswall.js`, `static/index.html`,
`tests/test_opswall_{server,state}.py`, `terraform/demo/README.md`. `ops-sim --presenter` and
`reset-all --presenter` are separate flags and stay.

### D-126 · DECISION · `create-statements` rebuilds a changed lab agent, tool or connection
**What.** Run before the patch-agent tunnel was up, `create-statements --labs` created lab 6.2's
connection with a stale `patch_agent_url` (a CREATE CONNECTION doesn't contact its endpoint), and
the tool failed. With the URL fixed in tfvars, the next run stopped at the connection ("its SQL
changed … run `uv run reset`"), as D-121 decided. Plain `reset` deletes every lab INSERT, drops all
six agents, tombstones the four decision tables and empties the intermediate topics: the whole demo
over, for one URL. The user asked on 2026-12-15 to delete what failed and deploy it again instead.
**Choice.** A lab CREATE AGENT, TOOL or CONNECTION found FAILED, STOPPED or with changed SQL is
rebuilt by the command: the later statements in the run that use its object, directly or through
another lab object (`users`, matched with `reset.uses_lab_object`), are deleted, the last first;
then each object is dropped with `DROP <kind> IF EXISTS` as a `platform-drop-…` statement deleted
once done, the users' first; then its own statement is recreated, and the run creates the users'
when it reaches them. For the connection that is the tool, `security_agent` and the code-security
INSERT; for an agent, its INSERT. A failed DROP stops the run with Flink's reason. `--dry-run` prints
`rebuild` and `create again (after the rebuild of …)`. `uv run reset` is no longer the next step of
any create-statements failure.
**Consequences.** The rebuilt INSERT replays from the earliest offset (D-071), so the agent runs, and
the security agent calls the patch agent, for every retained row again; its upsert decision table is
overwritten. Only the run's own `platform-…` statements are deleted: a hand-run statement that uses
the object isn't, and its DROP may fail.
**Impact.** `scripts/create_statements.py` (`lab_object`, `users`, `_drop`, `_clear_for_rebuild`,
`decide`'s `rebuild`, `RESET_STEP` gone), `tests/test_create_statements.py`, `terraform/demo/README.md`,
`.scratch/statements-rest-api/spec.md` (decision 11).

### D-127 · DECISION · No `deploy --demo`: explicit flags instead of a shared card
**What.** The user found `uv run deploy --demo` confusing: one deploy flag decided, through the
card's `AIOPS_SHARED_ENV=1`, whether `ops-sim`, `reset` and `reset-all` refused (D-079, D-123).
On 2026-12-16 they asked to drop it and have the commands take the right flags instead.
**Choice.**
- `deploy --demo` is gone, with the `AIOPS_SHARED_ENV` card field, `is_shared_env`, the Ready
  block's `Shared:` line and closing lines, and the card `.md`'s "Shared environment" section. An
  old card's field is ignored. `deploy --environment` stays.
- `uv run reset` on its own does nothing: an argparse error says to pass `--all`, or `--use-case`,
  `--topics` or `--prefix`. `--all` is the old `reset-all`, with `--keep-source` and `--force`; it
  goes alone, and those two go only with it. Its local ops-sim check runs only without
  `--keep-source`, since kept sources leave nothing to refill. The scoped resets are unchanged.
- The old plain reset (delete the lab statements, tombstone every decision, keep the sources and
  the progress INSERT) is gone, with its matcher (`writes_output_table`, `is_target`). The demo
  starts over with `reset --all --keep-source`, then `create-statements --labs`.
- `uv run reset-all` is gone: its code is `reset --all` in `scripts/reset.py`.
- Live `ops-sim` requires `--presenter` in every environment, the demo's included, so a
  participant can't start a second generator. `--dry-run` needs no flag.
**Consequences.** Replaces D-123's card guard; D-079's guards are now flags. No command reads the
environment's kind any more. `ops-wall --demo` is a separate flag and stays.
**Impact.** `deploy.py`, `scripts/preprovisioned/provision.py`, `scripts/common/{card,credentials}.py`,
`scripts/reset.py`, `scripts/reset_all.py` (deleted), `pyproject.toml`, `opsgen/cli.py`, comments in
`scripts/common/{topics,flink,lab_objects}.py`, `scripts/opswall/state.py` and
`sql/{sink,insert}_progress.sql`; the reset, deploy, card and guard tests; `terraform/demo/`
(`outputs.tf`, `main.tf`, `terraform.tfvars.example`, test); the three READMEs.

### D-128 · DECISION · `ops-sim` is `data-gen`, `ops-wall` is `dashboard`
**What.** On 2026-12-16 the user asked to rename the two commands, and chose to rename everything
with them: the prose and the Python packages too.
**Choice.**
- `uv run ops-sim` is `uv run data-gen`, and its package `opsgen/` is `datagen/` (tests in
  `datagen/tests/`). `uv run ops-wall` is `uv run dashboard`, and `scripts/opswall/` is
  `scripts/dashboard/`, its `opswall.{css,js}` `dashboard.{css,js}`, `OpsWallState`
  `DashboardState`, `tests/test_opswall_*.py` `tests/test_dashboard_*.py` and
  `tests/fixtures/opswall/` `tests/fixtures/dashboard/`.
- In prose "the ops wall" and "the wall" are "the dashboard"; "wall-clock" stays. The page's CSS
  class `.wall` is `.dashboard`, and the localStorage keys are `dashboard.theme` and
  `dashboard.textSize`, so a browser's saved theme and text size start over. The Kafka consumer
  groups' prefixes and the loggers follow (`data-gen-decisions-…`, `dashboard.server`).
- `reset --all` looks for a running `data-gen` (`datagen`, `datagen.cli`).
- History is left as it was: earlier decisions here, `PLAN.md`, `checkpoints/` and `.scratch/`,
  apart from the `.scratch` builders of `docs/data-flow*.html` and `docs/insert-progress.html`.
  `inspiration/Ops wall redesign.html` and the `opswall-redesign` issues keep their names.
**Consequences.** The flags are unchanged: `data-gen --presenter` (D-127), `dashboard --demo`,
`dashboard --validate-setup`. The comments of ten platform SQL files changed (the six sources,
`hackathon_ready`'s two and `progress`'s two), so the next `create-statements` recreates those
statements; `CREATE TABLE IF NOT EXISTS` leaves the tables as they are.
**Impact.** Every tracked file outside the history that named either command, both packages,
`pyproject.toml` (entry points, wheel packages, sdist, testpaths), `site/`, `docs/`, the
READMEs, `terraform/shared-env/outputs.tf`, `all-sql-statements.txt`.

### D-129 · DECISION · `create-statements --labs` is `--with-solution`
**What.** On 2026-12-16 the user found `--labs` unclear: it doesn't say that the run also creates
the solution, the statements the attendees write in the labs.
**Choice.** The flag is `--with-solution`, with no `--labs` alias. It still adds the eight
intermediate tables and the labs' twenty statements to the platform's fifteen, and still needs
`--tfvars` of a root that declares `patch_agent_url`. In text that means what the flag adds, "the
labs' statements" is "the solution", as in the data-flow diagram's presentation view (D-116);
"lab 6.2" and "lab objects" keep meaning the exercises. In code, `args.labs` is
`args.with_solution`, `selected(labs)` `selected(with_solution)` and the statement kind `LAB`
(`"lab"`) `SOLUTION` (`"solution"`).
**Consequences.** The demo output prints the command with `--with-solution`. Two platform SQL
files' comments changed (`hackathon_ready.sql`, `sink_progress.sql`), so the next
`create-statements` recreates those statements.
**Impact.** `scripts/create_statements.py`, `tests/test_create_statements.py`, comments in
`scripts/reset.py` and `tests/test_reset_all.py`; `terraform/demo/` (`outputs.tf`, `main.tf`,
`variables.tf`, `terraform.tfvars.example`, its test), `terraform/modules/workshop_stack/main.tf`;
the three READMEs.

### D-130 · DECISION · Every agent logs into one `agent_logs` table
**What.** On 2026-12-17 the user asked for Confluent's streaming-agent system log table
(docs: Monitor Streaming Agents) as part one of an agent-monitoring exercise: one table for all
agents, always created, and every `AI_RUN_AGENT` call writing to it.
**Choice.** `sql/agent_logs.sql` is the docs' DDL as written, plus `IF NOT EXISTS`: the eight
required columns (`agent_name`, `job_id`, `request_id`, `statement_name`, `iteration`, `type`,
`data`, `metrics`), `'value.format' = 'avro-registry'`, no comments and no other options. The
schema is fixed (no custom columns), and its `agent_name` column tells the six agents and the three
teams apart, so one table serves the whole environment. It is a platform statement, sent by
every `create-statements` run, right after the four decision tables. `AI_RUN_AGENT`'s arguments
are positional (`agent_name, prompt [, request_id] [, system_table]`), so each solution INSERT now
passes a `request_id` before `'agent_logs'`: the id of the row its agent decides on, so a decision
joins to its log rows. That is `ticket_id` for the two classifiers and the responder,
`finding_id` for the security agent and `CAST(window_end AS STRING)`, the decision tables' key,
for the release and health agents.
**Consequences.** It is a platform table like `progress`: `uv run deploy` checks that it exists,
`reset --all` empties it, and `--topics` and `--prefix` refuse it, since the teams
share it. `reset --use-case` leaves it alone, because an append-only log can't be cleared one use
case at a time. The six solution INSERTs changed, so the next `create-statements --with-solution` recreates
them, replaying from the earliest offset. `all-sql-statements.txt` is regenerated from `sql/`
with every comment stripped. The participant material (hints, site pages, data-flow diagrams)
still shows the two-argument call; that is part two.
**Impact.** `sql/agent_logs.sql` (new), the six agent INSERTs; `scripts/create_statements.py`,
`scripts/common/topics.py`, `scripts/reset.py`, `scripts/preprovisioned/provision.py`; their
tests and `tests/test_agent_sql.py`; `all-sql-statements.txt`; `terraform/demo/main.tf`'s comment,
both Terraform READMEs and `provision.py`'s docstring. These no longer count statements or
tables: one table more changed counts in seven places, three of which went stale anyway. Only
`test_the_default_run_sends_the_16_platform_statements_and_with_solution_all_44` pins the counts;
the other tests use `len(ALL)` and `len(PLATFORM)`.

### D-131 · DECISION · `create-statements --retry` ticks which FAILED statements to create again
**What.** On 2026-12-17 the user asked for a retry flag. A run sometimes fails for a passing
reason, most often in code-security: lab 6.2's A2A endpoint doesn't answer the first time, so the
tool can't read the agent card. They want to pick which FAILED statements to retry from a menu,
retried in creation order.
**Choice.** `--retry` reads every statement the run would send, lists the FAILED ones in creation
order in a `questionary` checkbox menu with nothing ticked (arrows move, space ticks, enter
retries), and hands the ticked ones to the normal run, in creation order whatever order they were
ticked in. Each is deleted and created again as a normal run would. A ticked agent, tool or
connection is rebuilt (D-126), so the later statements that use it are created again with it and
named before the run. That matters most for the first-run case: the run stopped at the tool, so
the security agent and its INSERT were never sent. `questionary` is a new dependency; the menu
needs a terminal. Without `--with-solution` the solution's statements aren't candidates, and a
FAILED one there is named with that hint. `--retry` and `--dry-run` exclude each other.
**Consequences.** Nothing changes without `--retry`: a plain run still recreates every FAILED
statement it reaches. After a retry, the statements the stopped run never reached and that weren't
taken along are counted, with the plain command as the next step.
**Impact.** `scripts/create_statements.py` (`with_their_users`, `pick`, `retry`, `--retry`),
`tests/test_create_statements.py`, `pyproject.toml` (questionary);
`terraform/demo/README.md`, `terraform/shared-env/README.md`.

### D-132 · DECISION · `uv run langfuse` sends `agent_logs` to the presenter's local Langfuse
**What.** On 2026-12-17 the user asked whether a connector, perhaps the HTTP Sink, could send
`agent_logs` (D-130) into the Langfuse running in Docker on their laptop, as part of the agent
monitoring PR. It can, with Flink shaping the rows first.
**Choice.** The user chose the managed HTTP Sink V2 over a local Python consumer or a
self-managed Connect worker. It is opt-in and the presenter's, for either stack:
`uv run langfuse --url <tunnel URL> --env-file <path>` runs after `deploy` and reads the
credential card, and the key pair from the dotenv file (`LANGFUSE_PUBLIC_KEY`,
`LANGFUSE_SECRET_KEY`): the user didn't want to export the keys.
- Langfuse itself runs from upstream's Docker Compose file, pinned to v4.99.0, the version tested.
  Langfuse 3 and 4 have no single image: they need Postgres, ClickHouse, Redis and MinIO beside
  the web app and the worker. That one file stands alone (named volumes only), so the README's
  "Running Langfuse locally" downloads it into `langfuse/` instead of cloning the repository, and
  writes its `.env` with random secrets (`LANGFUSE_IMAGE_TAG=4.99.0` among them). The `.env` also
  sets `COMPOSE_PROJECT_NAME=r-taco-langfuse`. Compose otherwise names the project after its
  directory, so any other checkout in a directory named `langfuse` shares its volumes. On
  2026-12-17 a Langfuse source clone did exactly that: Postgres kept that stack's password, and
  langfuse-web looped on P1000. The key pair goes in `langfuse/keys.env`. `.gitignore` holds `/langfuse/`, anchored so `sql/langfuse/` stays.
- A cloudflared tunnel in front of `localhost:3000` makes Langfuse reachable, as the patch agent
  is. The command first checks that Langfuse answers through it and takes the keys.
- It creates `sql/langfuse/01_create_table_agent_logs_otlp.sql`, a `raw` table with one `val`
  column, and `02_insert_agent_logs_otlp.sql`, reusing create-statements' `apply_one`. A changed,
  FAILED or STOPPED statement is deleted and created again. create-statements never sends them.
- The INSERT writes each row as one complete OTLP/JSON request body. Langfuse 4 takes data only
  through its OTLP endpoint (`/api/public/otel/v1/traces`); the old ingestion API is deprecated.
  The connector can't build that body itself: the ids are hex, the times nanoseconds, and `data`
  needs escaping. Ids are MD5 hashes, and times come from `$rowtime`, since agent_logs has no time
  column. The INSERT reads from the earliest offset, so earlier calls are sent too.
- One trace per agent and request id, named after the agent, in a session named after the request
  id, so a ticket's classifier and responder share one. The ticket stream and the 10-second windows
  are shared too, so a ticket's session also holds every team's agents on that ticket, and a
  window's session the health and the release agent's calls on it: a session is everything the
  agents decided about one request or window. Each row is one observation, a span with no parent:
  - `CHAT_MESSAGES` and `MODEL_RESPONSE` become `generation`s
  - `TOOL_CALL_REQUEST` and `TOOL_RESPONSE` become `tool`s
  - `ERROR` becomes an `event` at level ERROR
  - `data` is one attribute, the input of a `CHAT_MESSAGES` or `TOOL_CALL_REQUEST` row and the
    output of any other, so no row sends a null input or output
  - `metrics`, `iteration`, `job_id` and `statement_name` go into metadata; a NULL `metrics` is
    sent as `{"stringValue":null}`, which Langfuse 4.99 stores as `metrics: null` (its source,
    `OtelIngestionProcessor.convertValueToPlainJavascript`)
  Pairing a request with its response waits until real rows show what `data` holds.
- No root `agent` span. A spike against Langfuse 4.99 showed a span sent twice is kept twice, so
  a root would need a keep-first dedup on agent and request id. On Confluent Cloud that dedup is
  append-only because it emits a key's first row only once the watermark passes it, and
  agent_logs has the default watermark, 180 ms behind each partition's latest `$rowtime`. A root
  would wait for a later row in its partition or for the partition's idle timeout (10 seconds,
  growing to 5 minutes with the statement's age), and a row more than 180 ms late would be
  dropped. A span without a parent is a root to Langfuse, and every row carries
  `langfuse.trace.name` and `langfuse.session.id`, so a trace is named and in its session from
  its first row, and gets a root span's input and output.
- The `langfuse-sink` connector (HTTP Sink V2) reads `agent_logs_otlp` with the card's Kafka key
  and POSTs each record as it is, Basic auth with the key pair, with
  `x-langfuse-ingestion-version: 4` so traces show at once. Running the command again sends the
  config again, which covers a new tunnel URL; it then waits up to five minutes for `RUNNING`.
- `--off` deletes the connector and the INSERT. The table stays, and Langfuse keeps what it got.
- The data-flow diagram has a **Monitor with: LangFuse** button, after **Patch agent: LangGraph**,
  off by default, not stored, no key. Pressed, it draws a dotted line from each agent into
  `agent_logs`, each tagged with its use case, then a column under the score group (`agent_logs`,
  the INSERT as a new "to JSON" operation, `agent_logs_otlp`, the `langfuse-sink` connector as a
  new blue shape) and Langfuse below the frame in the external purple. The presentation view draws
  one line from the box instead of the six; the column stays in both views, as the presenter's.
  The generator's stale "R-Taco" title became "Real-Taco" before the rebuild.
**Consequences.** `reset --all` empties `agent_logs_otlp` when it exists and skips it otherwise;
`--topics` and `--prefix` refuse it; `--use-case` leaves it alone. `reset --all` also deletes the
INSERT, as it deletes every running statement, so the command runs again after it. A recreated
INSERT replays agent_logs, and Langfuse then holds those observations twice. `uv run destroy`
deletes the Kafka key the connector reads with, so `--off` comes first. Not yet run against
Confluent Cloud: the SQL's time arithmetic (`TIMESTAMPDIFF` and `DATE_FORMAT` on `$rowtime`) and
the connector config are checked offline only.
**Impact.** `sql/langfuse/`, `scripts/langfuse_export.py`, `pyproject.toml` (the `langfuse`
command), `scripts/common/topics.py`, `scripts/reset.py`, `tests/test_langfuse_export.py`,
`tests/test_create_statements.py`, `tests/test_reset.py`, `tests/test_reset_all.py`,
`all-sql-statements.txt`, `README.md`, `terraform/demo/README.md`, `terraform/shared-env/README.md`,
`docs/data-flow.md`, `docs/data-flow.html` (from the gitignored `.scratch/data-flow/build.py`).

### D-133 · DECISION · `dashboard --dummy` feeds the dashboard in-process, with no Kafka
**What.** On 2026-12-22 the user asked to run the dashboard in `--demo` with dummy data behind a
`--dummy` flag, looking as if it read Confluent Cloud, in the production data format.
**Choice.** `scripts/dashboard/dummy.py` replaces the consumer threads with one in-process thread
that calls the same `DashboardState` appliers with the dicts the consumer would decode: Flink's
TIMESTAMP(3) as naive UTC datetimes, TIMESTAMP_LTZ as aware ones, `service_name` added where the
consumer adds it, and the Kafka timestamp as `kafka_ts`. No credential card, Kafka or Schema
Registry.
- The inputs come from data-gen's `Simulation`, with its default schedule.
- The rest is a fake of the reference pipeline, following each lab INSERT's rules.
  `service_error_rate` uses lab 2.2's 25 % rule. `service_health` uses a forecast band in place of
  ML_DETECT_ANOMALIES, with the same 12-window warm-up. The agents answer every anomalous window,
  ticket, HIGH verdict and first report of a critical CVE. They take a few seconds and are right
  about 85 % of the time, with a few unparsed answers and failed patches. A metric agent's answer
  goes back to the simulation, as with live data-gen (D-065). `progress` is scored as
  `sql/insert_progress.sql` scores it.
- It works in both views; the hackathon view gets no intermediate topics, as with Kafka (D-090).
- It backfills the ~11 minutes the consumers read on connect, then runs in real time.
  `--seed` makes a run reproducible.
- The page shows nothing different; only the terminal says the data is dummy.
**Impact.** `scripts/dashboard/dummy.py`, `scripts/dashboard/app.py`, `README.md`.
