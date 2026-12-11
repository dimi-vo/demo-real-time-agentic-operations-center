# Shared workshop environment: one environment for every team

Read this if you run a **team workshop** of the Self-Healing IT workshop in **one shared
Confluent Cloud environment**: as the platform team that builds it, as a participant, or as
the presenter. The other setup is a presenter's demo environment, [`../demo/`](../demo/README.md).
The checks both start with are in [`../README.md`](../README.md#before-either-setup); this guide
links to them rather than repeating them (D-079).

## What this is

This Terraform root builds **one environment for every team**, with one Kafka cluster in it,
and `uv run create-statements` then creates one set of the tables, one model and one progress
`INSERT`, the running score. Each team gets its own Flink compute pool for its own statements,
and every participant is **EnvironmentAdmin** on the environment. Each team takes one use case and writes that use case's labs.

**Why one set of tables is enough.** Each use case already has its own decision table (D-091)
and its own row in `progress`, keyed by service, and each team creates the tables in between
itself (D-090). So teams don't need tables of their own from the platform, only a way to start a
single use case over: `uv run reset --use-case <service>`. Per-team clusters were rejected: each
cluster would need its own `ops-sim`, because the generator reacts to its own cluster's
decisions, and the ops wall and the deploy would have to handle several clusters.

**Isolation between teams is by convention only.** Every participant can see and change every
team's work, the platform's statements included. Terraform knows neither who is in a team nor
which use case it takes: you tell the teams.

**Three commands change in a shared environment.** The deploy writes `AIOPS_SHARED_ENV=1` into
every credential card unless it is run with `--demo`, which only the demo's presenter uses
(D-123). With that line in the card:

- live `uv run ops-sim` refuses without `--presenter`, because a second generator would double
  every team's source data;
- `uv run reset-all` refuses without `--presenter`, because it stops every running statement in
  the environment, the progress `INSERT` included;
- a plain `uv run reset` refuses, because it would delete every team's statements, agents and
  decisions. `uv run reset --use-case <service>`, with `--topics` or `--prefix` for the team's
  own topics, is the way to start over.

Nothing else is guarded. `setup-rtce`, `destroy`, `evaluate`, `ops-wall` and `patch-agent` touch
nothing shared, and `ops-sim --dry-run` needs no card.

## The platform team

| When | Step |
|---|---|
| A week or more before | [1. Check the prerequisites](#1-check-the-prerequisites) |
| | [2. Write `terraform.tfvars`](#2-write-terraformtfvars) |
| | [3. Run the offline checks](#3-run-the-offline-checks) |
| A few days before | [Rehearse elsewhere](#rehearse-elsewhere) |
| Shortly before | [4. Apply](#4-apply) |
| | [5. Check the environment and hand it out](#5-check-the-environment-and-hand-it-out) |
| During | [A late participant, a removed team](#a-late-participant-a-removed-team) |
| Afterwards | [6. Tear down](#6-tear-down) |

The cluster and the pools bill from the moment they're created. The environment gets **one
fresh apply** shortly before the workshop and isn't touched before then.

### 1. Check the prerequisites

The [checks before either setup](../README.md#before-either-setup) apply here, with a few
differences:

- **Tools and key:** their [step 1](../README.md#1-install-the-tools-and-sign-in) and
  [step 2](../README.md#2-get-an-organizationadmin-global-api-key). This root runs with the same
  Global key, owned by an `OrganizationAdmin`. It creates no service accounts and no API keys:
  that one key is the provider credential, and `uv run create-statements` signs the platform's
  statements with it.
- **Every participant is a user in the org,** instructors and the presenter included: their
  [step 3](../README.md#3-check-that-everyone-is-a-user-in-your-organization). An email
  that isn't a user fails the plan; this root never invites anyone.
- **Quotas:** their [step 4](../README.md#4-check-your-quotas): one environment and
  one cluster. **Also check the Flink limits.** Each pool gets `max_cfu = flink_max_cfu`
  (default 50, D-089), and there are `len(teams) + 1` pools in one environment and region: with
  three teams, that is 4 pools with a ceiling of 50 CFUs each, 200 in all. Not checked yet:
  whether that fits your organization's Flink quota. Check the org's quotas on compute pools
  and CFUs for that environment and region before the apply. Not checked yet: which quota codes
  cover these. If `confluent service-quota list organization` doesn't show them, ask Confluent
  Support or your account team.
- **Region:** their [step 5](../README.md#5-check-the-region). Participants skip sections 7–9 (the
  Real-Time Context Engine and Lightning), but `create-statements` still turns the Real-Time
  Context Engine on for `code_security_decisions`, so the region must support it.
- **Networking:** their [step 6](../README.md#6-check-networking-and-access). The generator runs
  on the presenter's laptop only, and the patch agent's tunnel on whoever's laptop runs it, so
  outbound 9092 and the tunnel matter there first. Participants' bindings must still be direct,
  never through an SSO group mapping: API keys don't carry group-mapped permissions.

### 2. Write `terraform.tfvars`

Run everything from this folder, `terraform/shared-env/`. It has its own state and its own
`terraform.tfvars`, separate from the demo root's.

```bash
cd terraform/shared-env
cp terraform.tfvars.example terraform.tfvars
```

Edit `terraform.tfvars`:

- `confluent_cloud_api_key` / `confluent_cloud_api_secret`: the Global key (or export
  `TF_VAR_confluent_cloud_api_key` / `TF_VAR_confluent_cloud_api_secret` and delete the lines).
- `environment_name`: the environment's display name, used as-is, with no suffix: letters,
  digits, `_` and `-`, starting and ending with a letter or digit. It is also the Flink catalog
  every statement uses, and the name the presenter passes to `uv run deploy --environment`.
- `teams`: one name per team, at least one. Each team gets a pool, `<team>-pool`,
  so a name is letters, digits, `_` and `-`, starting with a letter or digit. Names are compared
  case-insensitively, so `Red` and `red` are the same team twice.
- `participant_emails`: everyone, instructors and the presenter included, as `confluent iam user
  list` shows them. Emails are compared case-insensitively, so list each person once. Nothing is
  named after an email here, so there is no name to sanitize.
- Optionally `region` (default `us-east-1`) and `flink_max_cfu` (default 50). `flink_max_cfu` is
  the ceiling for each pool, the platform pool included.

There is no patch agent URL, so `create-statements --labs` refuses this root: the participants
write every lab statement, lab 6.2's connection included (D-085).

### 3. Run the offline checks

```bash
terraform fmt -check -recursive
terraform init -backend=false
terraform validate
terraform test
```

They touch nothing in Confluent Cloud: `terraform test` runs `tests/shared_env.tftest.hcl` with
every provider mocked, and needs Terraform 1.7 or later. It checks one environment and one
cluster, `len(teams) + 1` pools with the agreed names, one EnvironmentAdmin binding per
participant, the `workshop` output, and the input validations.

### Rehearse elsewhere

Instructors rehearse in a demo environment ([`../demo/`](../demo/README.md)), **never in the
shared environment.** A rehearsal's source data, decisions and score would sit in the shared
topics from the start. Only `reset-all` empties the sources, and it stops the progress `INSERT`
until the next `create-statements`.

### 4. Apply

Shortly before the workshop:

```bash
terraform init
terraform plan -out=terraform.tfplan
terraform apply terraform.tfplan
rm terraform.tfplan
```

**`terraform plan`** ends with `Plan: N to add, 0 to change, 0 to destroy.`, where **N is 3,
plus one per team and one per participant**:

1. One environment, with the Stream Governance Essentials package
2. The 2 resources of `modules/workshop_stack`: the cluster and the platform pool
3. One Flink compute pool per team, `<team>-pool`
4. One `EnvironmentAdmin` role binding per participant, on their user directly

With `terraform.tfvars.example`'s four teams and two emails, that is 9. The count is worked out
from the code, not from a live plan.

It fails before creating anything if your key or secret is wrong, an email isn't a user, the
same person or team appears twice, a team name doesn't fit in a pool name,
or `environment_name` isn't a valid display name.

**`rm terraform.tfplan`:** the saved plan contains your API secret in plain text. So does the
state, `terraform.tfstate` in this folder: protect it as
[Terraform state](../README.md#terraform-state) says.

**If the apply stops,** follow
[If the apply or create-statements stops](../README.md#if-the-apply-or-create-statements-stops).

**Then create the statements,** from the repository root:

```bash
uv run create-statements --tfvars terraform/shared-env/terraform.tfvars
```

It reads the Global key and `environment_name` from the file, waits until the cluster is ready
for Flink, then creates the platform's fifteen statements one at a time, in order, and turns the
Real-Time Context Engine on for `code_security_decisions`. If a statement fails, it stops and
prints Flink's reason; fix that and run the same command again. It skips what already runs.

### 5. Check the environment and hand it out

```bash
terraform plan                       # must report: No changes.
terraform output -raw workshop
terraform output -raw validation
confluent flink statement list --environment <env-id> --cloud aws --region <region>
```

`workshop` is everything you hand out, in one block. There is no row per person: everyone gets
the same environment and picks their team's pool by hand.

```text
Environment:   r-taco-workshop (env-a1b2c3)
Console:       https://confluent.cloud/environments/env-a1b2c3
Cluster:       lkc-x1y2z3

Flink compute pools, the platform's first, then one per team:
  R-TACO-DEMO-pool  lfcp-p0p0p0
  team-1-pool       lfcp-a1a1a1
  team-2-pool       lfcp-b2b2b2
  team-3-pool       lfcp-c3c3c3

Participants, each EnvironmentAdmin on the environment (2):
  jane.doe@example.com
  john.smith@example.com
```

`validation` prints one Console link to the `service_metrics` topic's **schema** tab. The topic
must exist and have a registered schema: the topics stay empty until the presenter starts
`ops-sim`, so a registered schema, not messages, is what proves the `CREATE TABLE` ran.

The platform's fifteen statements, named `platform-…`, should be `COMPLETED`, apart from the
progress `INSERT`, `RUNNING`, all on the platform pool.

Then tell everyone the environment's name and Console URL, and tell each team its pool's name
and the use case it takes ([the use cases](#the-use-cases)).

### A late participant, a removed team

- **Someone joins late:** add their email to `participant_emails` and re-run the
  `plan -out` / `apply` / `rm` commands. The plan says `1 to add, 0 to change, 0 to destroy`:
  their binding. Then they run the deploy.
- **Removing an email** destroys only that person's binding. Each binding belongs to its exact
  email string, so changing an entry replaces its binding.
- **Removing a team destroys its pool, and whatever runs on it.** Renaming a team does the same
  and creates a new, empty pool. Don't do either during the workshop.

### 6. Tear down

1. The presenter stops `ops-sim`. Whoever runs the patch agent stops it and its tunnel.
2. **Each participant runs `uv run destroy`.** It deletes the three API keys their deploy minted
   and their local card; the environment stays.
3. **You run, from this folder,** `terraform destroy`. It lists everything it will delete and
   asks you to type `yes`. It deletes the pools, which stops the statements running on them,
   then the environment with what is in it. Whether the stopped statements go with the
   environment is not checked live; Confluent deletes terminal statements after 30 days.

## Participants

1. **Sign in and deploy.** Sign in to the Console, run `confluent login`, then, from the
   workshop repository:

    ```bash
    uv run deploy
    ```

   It mints a Global, a Kafka and a Schema Registry key for your own account and writes them to
   your credential card. With one environment visible, it uses that one. **If your key sees
   more than one,** for example because you are an OrganizationAdmin, it asks "Which
   environment?"; or add `--environment <name>`.
2. **Check that the card says shared.** In its Ready block, the deploy prints the shared
   environment's name as `Catalog:` and `Shared:   yes`, and at the end: "This is a shared
   environment: the presenter runs the generator; watch the ops wall on the shared screen."
   Your card's `.md` has a "Shared environment" section, and its `.env` ends with
   `AIOPS_SHARED_ENV=1`. If the catalog is another environment, or `Shared:` says
   `no (--demo)`, see [Troubleshooting](#troubleshooting).
3. **Check that you're ready for the hackathon:**

    ```bash
    uv run validate-setup
    ```

   It reads `hackathon_ready`, a topic the platform team's `create-statements` writes one record into, with
   the keys on your card, and prints
   `{"status":"OK","details":"If you can read this you are ready for the hackathon"}`. If it
   can't, it says why on one line, such as a missing topic (ask the platform team to run
   `uv run create-statements` again) or a refused key. `uv run ops-wall --validate-setup` shows the same record in
   your browser, with "Waiting for the setup check…" until it arrives.
4. **Use your team's pool** for every statement you start, `<team>-pool`: pick
   it in the Console or in VS Code. The card's `AIOPS_COMPUTE_POOL_ID` is the platform pool,
   which runs the platform's statements, the score among them. Statements of yours on it would
   share its CFUs with the score.
5. **Don't run `ops-sim`.** The presenter runs the only generator; a second one would double
   every team's source topics. The deploy doesn't offer to start it, and `ops-sim` refuses
   anyway. `uv run ops-wall` is fine on your own laptop: it only reads.
6. **Start over with `uv run reset --use-case <service>`** ([The scoped reset](#the-scoped-reset)),
   after stopping your team's statements: it deletes none. A plain `uv run reset`, which the
   labs' own notes name, refuses here.
7. **Never run `uv run reset-all`.** It would stop every team's statements; it refuses anyway.
8. **When you're finished,** run `uv run destroy`.

Several people in a team may run statements. Not overwriting each other is the team's job.

### The use cases

Participants do sections 2 to 6. Sections 7 to 9 (the Real-Time Context Engine and Lightning)
are out. Each team takes one use case. **Payments is the joker,** left for a team that finishes
early, and a fast team can take more than one. The names are the ones in `progress`, on the ops
wall, and in `--use-case`.

| Use case | Labs | Input topics | Decision table | Lab objects |
|---|---|---|---|---|
| `web-gateway` | 2.2, 4.2's release agent, its 4.3 `INSERT` | `service_metrics`, `service_deployments` | `web_gateway_decisions` | `release_agent` |
| `payments` (the joker) | 2.3 to 2.5, 4.2's health agent, its 4.3 `INSERT` | `service_metrics`, `service_deployments` | `payments_decisions` | `health_agent` |
| `checkout` | 5.1 to 5.3 | `support_tickets` | `checkout_decisions` | `p1_ticket_classifier`, `non_p1_ticket_classifier`, `ticket_responder` |
| `code-security` | 6.1 to 6.4 | `cve_scans` | `code_security_decisions` | `patch_agent_connection`, `patch_agent_tool`, `security_agent` |

**checkout creates its three agents once** (D-089): one person runs each `CREATE AGENT`, 5.1's
two and 5.3's, for the team, since the environment holds one of each.

**code-security creates lab 6.2's connection itself** (D-085). One person runs 6.2, both
statements, once for the team: the environment holds one connection and one tool. Its endpoint
is the tunnel URL of a running `uv run patch-agent`: the presenter's, or one of the team's own,
started as lab 6.2 says. One patch agent serves the whole team: it keeps no per-user state.
Whoever runs it keeps it and its tunnel up for the whole workshop: Flink fetches the patch
agent's card on every call to the security agent, so without them every critical finding's
decision fails.

### The scoped reset

```bash
uv run reset --use-case web-gateway      # or payments, checkout, code-security
uv run reset --topics a,b,c              # your team's own topics, by name
uv run reset --prefix team-checkout      # your team's own topics, by prefix
```

They combine in one run: `uv run reset --use-case checkout --prefix team-checkout`. None of them
looks at Flink: they delete no statement and drop no agent, tool or connection (D-090), since
teams name their own and reset can't find them. **Stop your team's statements first.** A running
`INSERT` would write into an emptied topic again, or a decision again after its tombstone. Every
run prints that warning first.

- **`--use-case`** writes a tombstone for every live key of that use case's own decision table,
  the one in [the use cases](#the-use-cases) (D-091). Flink reads a tombstone as a DELETE, so
  `progress` takes those decisions back out.
- **`--topics` and `--prefix`** empty your team's own topics with delete-records; the tables
  stay. The whole run refuses, with nothing emptied or tombstoned, if a named or matched topic
  is an input topic, `progress`, `hackathon_ready`, an internal topic (a name starting with `_`)
  or a decision table (use `--use-case` for those), if a named topic doesn't exist, or if the
  prefix matches nothing.
- **Everything else stays:** every statement, agent, tool and connection, the other use cases'
  decision tables, the sources, `answer_key`, `progress`, the progress `INSERT` and the
  presenter's `ops-sim`.
- **The score:** that service's row drops back. `correct`, `wrong_action` and `false_alarms` go
  to 0, and `anomalies` keeps counting. They climb again as your statements, started again with
  Run, replay from the earliest offset, over the up to 24 hours the source topics keep.
- All three work in a demo environment too.

## The presenter's runbook

You run the only live `ops-sim` and the ops wall on the shared screen, and, if the code-security
team uses yours, the patch agent behind its tunnel. Your email must be in `participant_emails`.

1. **Keep the laptop awake,** from before the apply to the end of the workshop. Plug it in and
   keep the lid open. In a terminal of its own:

    ```bash
    caffeinate -dis
    ```

   `pmset -g assertions` lists its assertions while it runs. When the Mac sleeps, `ops-sim` runs
   only in short dark wakes and fills the gaps with past event times, and a tunnel on it dies, so
   every patch fails. On a long run on 2026-11-29 the Mac idle-slept on battery and most `PATCH`
   decisions came back `FAILED`. After a stall, check `pmset -g log | grep -E 'Sleep|DarkWake'`
   before you blame Flink: lag measured against event time can't tell a sleeping generator from
   a slow statement.
2. **If the code-security team uses your patch agent, start it and its tunnel** before they
   reach lab 6.2. Open a tunnel in front of port 8001, then, in a terminal of its own:

    ```bash
    uv run patch-agent --public-url <tunnel URL>
    ```

   No tunnel product is required. If you use a cloudflared quick tunnel, read the
   `--protocol http2` note in the platform guide's
   [step 6](../README.md#6-check-networking-and-access). Hand the URL to the code-security team
   for 6.2's `CREATE CONNECTION`, and keep both running for the whole workshop.
3. **Deploy into the shared environment by name:**

    ```bash
    uv run deploy --environment <name>
    ```

   As an OrganizationAdmin you see every environment; without `--environment`, the deploy asks
   "Which environment?". If you still have a card for
   another environment, such as the demo's, the deploy stops with "run `uv run destroy` first":
   run `uv run destroy`, then deploy again. Leave out `--demo`, and check that the deploy prints
   `Shared:   yes`.
4. **Start the generator** after `create-statements`, and leave it running for the whole workshop:

    ```bash
    uv run ops-sim --presenter
    ```

   It fails on its first `answer_key` record until `create-statements` has registered that
   topic's schema.
5. **Open the ops wall on the shared screen:** `uv run ops-wall`. Add `--host 0.0.0.0` to show it
   on a second device.
6. **Never run `reset-all` during the workshop.** It stops every running statement in the
   environment, every team's and the progress `INSERT`, drops every agent, the tool and the
   connection, and empties all seventeen topics. `uv run reset-all --presenter` is for
   afterwards only. The platform team then runs `create-statements` again, which starts the
   progress `INSERT` again, `FAILED` or not.
   Your own plain `uv run reset` refuses too: it has no `--presenter`.

### If the tunnel URL changes

A quick tunnel gets a new URL each time it starts, for example after the laptop slept. `ALTER
CONNECTION` can't change an endpoint, and `CREATE CONNECTION` fails while the connection exists,
so the code-security team starts its use case over with the new URL:

1. Stop the team's 6.4 `INSERT`, then drop the agent, the tool and the connection, in that
   order, since each uses the next: ``DROP AGENT IF EXISTS `security_agent`;``, then the same
   with `DROP TOOL` for `patch_agent_tool` and `DROP CONNECTION` for `patch_agent_connection`.
2. `uv run reset --use-case code-security`. It tombstones every decision in
   `code_security_decisions`, the findings decided while the tunnel was down among them.
3. Run 6.2 to 6.4 again, 6.2's `CREATE CONNECTION` with the new URL. 6.4's `INSERT` replays
   `critical_cves` from the earliest offset, so every finding is decided again.

## Troubleshooting

The three guards print their reason on the first line and the way out on the second.

| You see | What it means |
|---|---|
| `Error: this card is for a shared environment, where a second live ops-sim would double every team's source topics.` | `ops-sim` was started with a shared card. A participant: don't; the presenter's generator is already running. The presenter: add `--presenter`. |
| `Error: this card is for a shared environment, where reset-all would stop every team's statements (insert-progress too) and empty all 17 topics.` | Start your use case over with `uv run reset --use-case <service>` instead. The presenter, after the workshop only: add `--presenter`. A separate check stops `reset-all` while a local `ops-sim` runs; only `--force` gets past that one. |
| `Error: this card is for a shared environment, where a plain reset would delete every team's statements, agents and decisions.` | Add `--use-case <web-gateway\|payments\|checkout\|code-security>`. There is no way past this guard: the full wipe is `reset-all --presenter`, after the workshop. |
| ``Error: your card points at <name> (<id>), not <wanted>; run `uv run destroy` first.`` | `--environment` names another environment than the card you already have, for example the presenter's demo card. A re-run keeps its card's environment, so run `uv run destroy`, then the deploy again. |
| `No environment you can see has the ID or the name '<name>'.` | A typo, or you aren't bound yet: your email isn't in `participant_emails`, or the apply hasn't run. The message lists the environments your key sees. |
| `<n> environments you can see are named '<name>'` | Pass the environment's ID to `--environment` instead. `terraform output -raw workshop` shows it. |
| `Your Global key sees no environment you're directly bound to.` | Your email is missing from `participant_emails`, the apply hasn't run, or you signed in with another account. |
| `Your platform team hasn't provisioned <name> (<id>) yet` | The environment is incomplete, most likely a stopped apply. The platform team re-runs the `plan -out` / `apply` / `rm` commands ([If the apply or create-statements stops](../README.md#if-the-apply-or-create-statements-stops)). |
| `Confluent Cloud refused a new Global key` | You already hold the 2 Global keys a user may own. Delete one under **API keys → My account**, then deploy again. |
| The Ready block's `Catalog:` isn't the shared environment, or `Shared:` says `no (--demo)` | You picked another environment at "Which environment?", or the card was written with `--demo` (a re-run keeps its card's value). Run `uv run destroy`, then `uv run deploy --environment <name>`, without `--demo`. |
| Lab 6.2's `CREATE CONNECTION` fails: the connection already exists | Someone in the team already created it: the environment holds one. Run only 6.2's `CREATE TOOL`, or, to point it elsewhere, see [If the tunnel URL changes](#if-the-tunnel-url-changes). |
| 6.4 writes decisions with a null action whose answer starts "Exception while initializing A2A client" | Flink can't reach the patch agent: it or its tunnel is down, or the tunnel's URL changed ([If the tunnel URL changes](#if-the-tunnel-url-changes)). |
| ``✗ table <name> is missing — ask your platform team to run `uv run create-statements`.`` (or `✗ model llm_textgen_model …`), from the readiness check at the end of the deploy | A statement didn't complete. The platform team runs `uv run create-statements --tfvars terraform/shared-env/terraform.tfvars` again ([4. Apply](#4-apply)). |
| The ops wall's score table shows 0 anomalies while `ops-sim` runs; or `The platform's progress INSERT, the running score, was stopped too: …` at the end of `reset-all --presenter` | The progress `INSERT` isn't running: someone ran `reset-all --presenter`, or it went `FAILED`. The platform team runs `create-statements` again, which recreates it. |

<details>
<summary>Reference</summary>

### Cost

One Standard Kafka cluster, and Flink compute on the platform pool and the team pools, CFUs on
demand up to `flink_max_cfu` each, from the apply to the destroy. The progress `INSERT` runs all
the time. The agents' model calls follow the one generator: each running copy of an agent
`INSERT` calls the model at the rates in [Cost](../README.md#cost). Two people running the same
agent `INSERT` double its calls.

### Files

| File | Purpose |
|---|---|
| `versions.tf` / `providers.tf` | The demo root's version pins; the Confluent provider configured with your Global key |
| `variables.tf` | Key/secret, `environment_name`, `participant_emails`, `teams` and their validations, `region`, `flink_max_cfu` |
| `main.tf` | User lookups, the environment, `../modules/workshop_stack`, one pool per team, one binding per participant |
| `outputs.tf` | The `workshop` block and the `validation` link |
| `terraform.tfvars.example` | The inputs, to copy to `terraform.tfvars` (gitignored) |
| `tests/` | Offline `terraform test` checks (every provider mocked) |

The statements are the repository's `sql/` files, which `uv run create-statements`
(`scripts/create_statements.py`) sends.

</details>
