# Shared workshop environment: one environment for every team

Read this if you run a **team workshop** of the Self-Healing IT workshop in **one shared
Confluent Cloud environment**: as the platform team that builds it, as a participant, or as
the presenter. The per-developer guide, [`../per-developer/README.md`](../per-developer/README.md), is the other way to run
the workshop; this guide links to its checks rather than repeating them (D-079).

## What this is

This Terraform root builds **one environment for every team**: one Kafka cluster, one set of
the sixteen tables, one model and one progress `INSERT`, the running score. Each team gets its
own Flink compute pool for its own statements, and every participant is **EnvironmentAdmin**
on the environment. Each team takes one use case and writes that use case's labs.

|  | Per-developer (`platform-team/`) | Shared (`platform-team/shared-env/`) |
|---|---|---|
| Environments | One per email, named `<local part>-<4 hex>_env` | One, named `environment_name`, as given |
| Kafka clusters | One per person | One, `RIVER-OOPS-DEMO-CLUSTER` |
| Flink compute pools | `RIVER-OOPS-DEMO-pool` per person | The platform pool, `RIVER-OOPS-DEMO-pool`, and one team pool per team, `RIVER-OOPS-DEMO-<team>-pool` |
| Tables, model, progress `INSERT`, RTCE topic | One set per person | One set for everyone; the statements run on the platform pool |
| Role bindings | Each person on their own environment | Every participant on the one environment |
| The labs' statements, started by Terraform (a demo) | No: that is [`../demo/`](../demo/README.md) | No |
| Lab 6.2's connection to the patch agent | Each developer creates it | The code-security team creates it, one for the team (D-085) |
| Who runs `ops-sim` | Each developer | The presenter only (`--presenter`) |
| Starting over | `uv run reset` | `uv run reset --use-case <service>` |
| Outputs | `handout`, `validation` | `workshop`, `validation` |

**Use the per-developer root** when everyone does every use case and runs their own
generator, and for the instructors' rehearsal. The presenter's demo environment has its own
root, [`../demo/`](../demo/README.md). **Use this one** for a team workshop, such as the
hackathon on 2026-12-08 with three teams.

**Why one set of tables is enough.** The use cases already have their own output tables and
their own row in `progress`, keyed by service. The only table two use cases share is
`remediation_decisions`, between web-gateway and payments, and each writes its own keys there.
So teams don't need tables of their own, only a way to clean up a single use case:
`uv run reset --use-case <service>`. Per-team clusters were rejected: reset lists statements
across the whole environment, so it would need that filter anyway. Each cluster would also need
its own `ops-sim`, because the generator reacts to its own cluster's decisions, and the ops wall
and the deploy would have to handle several clusters.

**Isolation between teams is by convention only.** Every participant can see and change every
team's work, the platform's statements included. Terraform knows neither who is in a team nor
which use case it takes: you tell the teams.

**Three commands change in a shared environment.** The deploy notices the team pools and writes
`AIOPS_SHARED_ENV=1` into the participant's credential card. With that line in the card:

- live `uv run ops-sim` refuses without `--presenter`, because a second generator would double
  every team's source data;
- `uv run reset-all` refuses without `--presenter`, because it stops every running statement in
  the environment, the progress `INSERT` included;
- a plain `uv run reset` refuses, because it would delete every team's statements, agents and
  decisions. `uv run reset --use-case <service>` is the way to start over.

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

The per-developer guide's checks apply here, with a few differences:

- **Tools and key:** its [step 1](../per-developer/README.md#1-install-the-tools-and-sign-in) and
  [step 2](../per-developer/README.md#2-get-an-organizationadmin-global-api-key). This root runs with the same
  Global key, owned by an `OrganizationAdmin`. It creates no service accounts and no API keys:
  that one key is the provider credential and signs every Flink statement.
  `terraform init` downloads the same providers, minus `hashicorp/random`.
- **Every participant is a user in the org,** instructors and the presenter included: its
  [step 3](../per-developer/README.md#3-check-that-every-developer-is-a-user-in-your-organization). An email
  that isn't a user fails the plan; this root never invites anyone.
- **Quotas:** its [step 4](../per-developer/README.md#4-check-your-quotas), with N = 1: one environment and
  one cluster. **Also check the Flink limits.** Each pool gets `max_cfu = flink_max_cfu`
  (default 50, D-089), and there are `len(teams) + 1` pools in one environment and region: with
  three teams, that is 4 pools with a ceiling of 50 CFUs each, 200 in all. Not checked yet:
  whether that fits your organization's Flink quota. Check the org's quotas on compute pools
  and CFUs for that environment and region before the apply. Not checked yet: which quota codes
  cover these. If `confluent service-quota list organization` doesn't show them, ask Confluent
  Support or your account team.
- **Region:** its [step 5](../per-developer/README.md#5-check-the-region). Participants skip sections 7–9 (the
  Real-Time Context Engine and Lightning), but the apply still turns the Real-Time Context Engine
  on for `patch_decisions`, so the region must support it.
- **Networking:** its [step 6](../per-developer/README.md#6-check-networking-and-access). The generator runs
  on the presenter's laptop only, and the patch agent's tunnel on whoever's laptop runs it, so
  outbound 9092 and the tunnel matter there first. Participants' bindings must still be direct,
  never through an SSO group mapping: API keys don't carry group-mapped permissions.

### 2. Write `terraform.tfvars`

Run everything from this folder, `platform-team/shared-env/`. It has its own state and its own
`terraform.tfvars`, separate from the per-developer root's.

```bash
cd platform-team/shared-env
cp terraform.tfvars.example terraform.tfvars
```

Edit `terraform.tfvars`:

- `confluent_cloud_api_key` / `confluent_cloud_api_secret`: the Global key (or export
  `TF_VAR_confluent_cloud_api_key` / `TF_VAR_confluent_cloud_api_secret` and delete the lines).
- `environment_name`: the environment's display name, used as-is, with no suffix: letters,
  digits, `_` and `-`, starting and ending with a letter or digit. It is also the Flink catalog
  every statement uses, and the name the presenter passes to `uv run deploy --environment`.
- `teams`: one name per team, at least one. Each team gets a pool, `RIVER-OOPS-DEMO-<team>-pool`,
  so a name is letters, digits, `_` and `-`, starting with a letter or digit. Names are compared
  case-insensitively, so `Red` and `red` are the same team twice.
- `participant_emails`: everyone, instructors and the presenter included, as `confluent iam user
  list` shows them. Emails are compared case-insensitively, so list each person once. Nothing is
  named after an email here, so there is no name to sanitize.
- Optionally `region`, `flink_max_cfu` and `csp_hosted_model`, with the per-developer defaults.
  `flink_max_cfu` is the ceiling for each pool, the platform pool included.

There is no `deploy_labs` and no patch agent URL: the participants write every lab statement,
lab 6.2's connection included (D-085).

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
participant, every platform statement on the platform pool, no lab statement, the `workshop`
output, and the input validations.

### Rehearse elsewhere

Instructors rehearse in their own per-developer environments or in a demo environment
([`../demo/`](../demo/README.md)), **never in the shared environment.** A rehearsal's source
data, decisions and score would sit in the shared topics from the start. Only `reset-all` empties the sources, and it stops the progress `INSERT` until
the next apply.

**The per-developer stacks need recreating.** The workshop's resources moved into
`modules/workshop_stack` (D-079), and no `moved` blocks were added. So an existing
per-developer stack is recreated under new addresses on its
next apply. Destroy it and apply again rather than applying over it
([Updating stacks you built earlier](../per-developer/README.md#updating-stacks-you-built-earlier)).

### 4. Apply

Shortly before the workshop:

```bash
terraform init
terraform plan -out=terraform.tfplan
terraform apply terraform.tfplan
rm terraform.tfplan
```

**`terraform plan`** ends with `Plan: N to add, 0 to change, 0 to destroy.`, where **N is 25,
plus one per team and one per participant**:

1. One environment, with the Stream Governance Essentials package
2. The 24 resources of `modules/workshop_stack`: the cluster, the platform pool, the 60-second
   pause, the twenty platform statements and the Real-Time Context Engine topic (items 4 to 27
   of the per-developer [list](../per-developer/README.md#7-create-the-instructors-environments))
3. One Flink compute pool per team, `RIVER-OOPS-DEMO-<team>-pool`
4. One `EnvironmentAdmin` role binding per participant, on their user directly

With `terraform.tfvars.example`'s three teams and two emails, that is 30. The count is worked out from the code, not from a
live plan.

It fails before creating anything if your key or secret is wrong, an email isn't a user, the
same person or team appears twice, a team name doesn't fit in a pool name,
or `environment_name` isn't a valid display name.

**`rm terraform.tfplan`:** the saved plan contains your API secret in plain text. So does the
state, `terraform.tfstate` in this folder: protect it as the per-developer guide says
([Terraform state](../per-developer/README.md#terraform-state)).

**If the apply stops,** follow the per-developer guide's
[If the apply stops](../per-developer/README.md#if-the-apply-stops). Addresses in this root have no
`module.developer["<email>"].` in front: the progress `INSERT` is
`module.workshop_stack.confluent_flink_statement.insert_progress`.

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
Environment:   river-oops-workshop (env-a1b2c3)
Console:       https://confluent.cloud/environments/env-a1b2c3
Cluster:       lkc-x1y2z3

Flink compute pools, the platform's first, then one per team:
  RIVER-OOPS-DEMO-pool         lfcp-p0p0p0
  RIVER-OOPS-DEMO-team-1-pool  lfcp-a1a1a1
  RIVER-OOPS-DEMO-team-2-pool  lfcp-b2b2b2
  RIVER-OOPS-DEMO-team-3-pool  lfcp-c3c3c3

Participants, each EnvironmentAdmin on the environment (2):
  jane.doe@example.com
  john.smith@example.com
```

`validation` prints one Console link to the `service_metrics` topic's **schema** tab. The topic
must exist and have a registered schema: the topics stay empty until the presenter starts
`ops-sim`, so a registered schema, not messages, is what proves the `CREATE TABLE` ran.

Of the twenty statements, nineteen should be `COMPLETED` and `insert-progress` `RUNNING`, all
on the platform pool.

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
   asks you to type `yes`.

## Participants

1. **Sign in and deploy.** Sign in to the Console, run `confluent login`, then, from the
   workshop repository:

    ```bash
    uv run deploy --track pre-provisioned
    ```

   It mints a Global, a Kafka and a Schema Registry key for your own account and writes them to
   your credential card. With one environment visible, it picks that one. **If your key sees
   more than one environment,** because you also have your own per-developer environment, or
   you are an OrganizationAdmin, add `--environment <name>`. Otherwise the deploy may pick your
   own `<name>-xxxx_env` by its name, or ask.
2. **Check that the card says shared.** The deploy prints `Shared: yes, it has team pools beside
   the platform pool`, and at the end: "This is a shared environment: the presenter runs the
   generator; watch the ops wall on the shared screen." Your card's `.md` has a "Shared
   environment" section, and its `.env` ends with `AIOPS_SHARED_ENV=1`. If none of that shows,
   you landed in another environment: see [Troubleshooting](#troubleshooting).
3. **Check that you're ready for the hackathon:**

    ```bash
    uv run validate-setup
    ```

   It reads `hackathon_ready`, a topic the platform team's apply writes one record into, with
   the keys on your card, and prints
   `{"status":"OK","details":"If you can read this you are ready for the hackathon"}`. If it
   can't, it says why on one line, such as a missing topic (ask the platform team to re-run
   their apply) or a refused key. `uv run ops-wall --validate-setup` shows the same record in
   your browser, with "Waiting for the setup check…" until it arrives.
4. **Use your team's pool** for every statement you start, `RIVER-OOPS-DEMO-<team>-pool`: pick
   it in the Console or in VS Code. The card's `AIOPS_COMPUTE_POOL_ID` is the platform pool,
   which runs the platform's statements, the score among them. Statements of yours on it would
   share its CFUs with the score.
5. **Don't run `ops-sim`.** The presenter runs the only generator; a second one would double
   every team's source topics. The deploy doesn't offer to start it, and `ops-sim` refuses
   anyway. `uv run ops-wall` is fine on your own laptop: it only reads.
6. **Start over with `uv run reset --use-case <service>`** ([The scoped reset](#the-scoped-reset)).
   The labs' own notes say the same, with their use case filled in. A plain `uv run reset`
   refuses here.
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
| `web-gateway` | 2.2, 4.2's release agent, its 4.3 `INSERT` | `service_metrics`, `service_deployments` | its own keys in `remediation_decisions` | `release_agent` |
| `payments` (the joker) | 2.3 to 2.5, 4.2's health agent, its 4.3 `INSERT` | `service_metrics`, `service_deployments` | its own keys in `remediation_decisions` | `health_agent` |
| `checkout` | 5.1 to 5.3 | `support_tickets` | `ticket_decisions` | `p1_ticket_classifier`, `non_p1_ticket_classifier`, `ticket_responder` |
| `code-security` | 6.1 to 6.4 | `cve_scans` | `patch_decisions` | `patch_agent_connection`, `patch_agent_tool`, `security_agent` |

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
```

It does what the plain reset does, for one use case only:

| Use case | Statements deleted (any phase) | Objects dropped | Topics |
|---|---|---|---|
| `web-gateway` | `INSERT INTO service_error_rate`; the `INSERT INTO remediation_decisions` that names `release_agent`; `CREATE AGENT release_agent` | `release_agent` | empties `service_error_rate`; tombstones web-gateway's keys in `remediation_decisions` |
| `payments` | `INSERT INTO service_health`; the `INSERT INTO remediation_decisions` that names `health_agent`; `CREATE AGENT health_agent` | `health_agent` | empties `service_health`; tombstones payments' keys in `remediation_decisions` |
| `checkout` | the `INSERT`s into `ticket_verdicts` and `ticket_decisions`; 5.2's router, whose statement set inserts into `ticket_triage` and `ticket_backlog`; the three `CREATE AGENT`s | `p1_ticket_classifier`, `non_p1_ticket_classifier`, `ticket_responder` | empties `ticket_verdicts`, `ticket_triage` and `ticket_backlog`; tombstones all of `ticket_decisions` |
| `code-security` | the `INSERT`s into `cve_findings`, `critical_cves` and `patch_decisions`; `CREATE CONNECTION`, `CREATE TOOL` and `CREATE AGENT` | `security_agent`, `patch_agent_tool`, `patch_agent_connection` | empties `cve_findings` and `critical_cves`; tombstones all of `patch_decisions` |

- **It cleans up your team's work on that use case, and your teammates' too,** by design:
  statements are matched by their SQL, whoever started them. It prints each statement's SQL
  before it deletes it, then the statements to run again, in lab order.
- **Everything else stays:** the other use cases' statements, objects and topics, the sources,
  `answer_key`, `progress`, the progress `INSERT` and the presenter's `ops-sim`.
- **The score:** that service's row drops back. `correct`, `wrong_action` and `false_alarms` go
  to 0, and `anomalies` keeps counting. They climb again as your re-run statements replay from
  the earliest offset, over the up to 24 hours the source topics keep.
- **An `INSERT INTO remediation_decisions` that names neither agent belongs to no use case,** so
  a scoped reset leaves it running. Write each 4.3 `INSERT` with its own agent, as the labs do.
- `--use-case` works in a per-developer environment too.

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
   `--protocol http2` note in the per-developer guide's
   [step 6](../per-developer/README.md#6-check-networking-and-access). Hand the URL to the code-security team
   for 6.2's `CREATE CONNECTION`, and keep both running for the whole workshop.
3. **Deploy into the shared environment by name:**

    ```bash
    uv run deploy --track pre-provisioned --environment <name>
    ```

   As an OrganizationAdmin you see every environment. Without `--environment`, the deploy would
   pick your own `<name>-xxxx_env` environment by its name, if you have one. If you still have a card for
   another environment, such as the demo's, the deploy stops with "run `uv run destroy` first":
   run `uv run destroy`, then deploy again. Check that the deploy prints `Shared: yes`.
4. **Start the generator** after the apply, and leave it running for the whole workshop:

    ```bash
    uv run ops-sim --presenter
    ```

   It fails on its first `answer_key` record until the apply has registered that topic's schema.
5. **Open the ops wall on the shared screen:** `uv run ops-wall`. Add `--host 0.0.0.0` to show it
   on a second device.
6. **Never run `reset-all` during the workshop.** It stops every running statement in the
   environment, every team's and the progress `INSERT`, drops every agent, the tool and the
   connection, and empties all sixteen topics. `uv run reset-all --presenter` is for afterwards only. The platform team then re-applies,
   which starts the progress `INSERT` again. If it had gone `FAILED`, add
   `-replace='module.workshop_stack.confluent_flink_statement.insert_progress'` to the plan.
   Your own plain `uv run reset` refuses too: it has no `--presenter`.

### If the tunnel URL changes

A quick tunnel gets a new URL each time it starts, for example after the laptop slept. `ALTER
CONNECTION` can't change an endpoint, and `CREATE CONNECTION` fails while the connection exists,
so the code-security team starts its use case over with the new URL:

1. `uv run reset --use-case code-security`. It deletes the team's statements, drops the agent,
   the tool and the connection, empties `cve_findings` and `critical_cves` and tombstones
   `patch_decisions`.
2. Run 6.1 to 6.4 again, 6.2's `CREATE CONNECTION` with the new URL. Each `INSERT` replays from
   the earliest offset, so findings decided while the tunnel was down are decided again.

## Troubleshooting

The three guards print their reason on the first line and the way out on the second.

| You see | What it means |
|---|---|
| `Error: this card is for a shared environment, where a second live ops-sim would double every team's source topics.` | `ops-sim` was started with a shared card. A participant: don't; the presenter's generator is already running. The presenter: add `--presenter`. |
| `Error: this card is for a shared environment, where reset-all would stop every team's statements (insert-progress too) and empty all 15 topics.` | Start your use case over with `uv run reset --use-case <service>` instead. The presenter, after the workshop only: add `--presenter`. A separate check stops `reset-all` while a local `ops-sim` runs; only `--force` gets past that one. |
| `Error: this card is for a shared environment, where a plain reset would delete every team's statements, agents and decisions.` | Add `--use-case <web-gateway\|payments\|checkout\|code-security>`. There is no way past this guard: the full wipe is `reset-all --presenter`, after the workshop. |
| ``Error: your card points at <name> (<id>), not <wanted>; run `uv run destroy` first.`` | `--environment` names another environment than the card you already have, for example the presenter's demo card. A re-run keeps its card's environment, so run `uv run destroy`, then the deploy again. |
| `No environment you can see has the ID or the name '<name>'.` | A typo, or you aren't bound yet: your email isn't in `participant_emails`, or the apply hasn't run. The message lists the environments your key sees. |
| `<n> environments you can see are named '<name>'` | Pass the environment's ID to `--environment` instead. `terraform output -raw workshop` shows it. |
| `Your Global key sees no environment you're directly bound to.` | Your email is missing from `participant_emails`, the apply hasn't run, or you signed in with another account. |
| The deploy prints no `Shared: yes` line, and the card has no "Shared environment" section | You landed in another environment, most likely your own per-developer one. Run `uv run destroy`, then `uv run deploy --track pre-provisioned --environment <name>`. |
| Lab 6.2's `CREATE CONNECTION` fails: the connection already exists | Someone in the team already created it: the environment holds one. Run only 6.2's `CREATE TOOL`, or, to point it elsewhere, see [If the tunnel URL changes](#if-the-tunnel-url-changes). |
| 6.4 writes `INVALID` decisions whose answer starts "Exception while initializing A2A client" | Flink can't reach the patch agent: it or its tunnel is down, or the tunnel's URL changed ([If the tunnel URL changes](#if-the-tunnel-url-changes)). |
| `✗ table <name> is missing — ask your platform team to re-run their apply` | A statement didn't complete. The platform team re-runs the apply ([If the apply stops](../per-developer/README.md#if-the-apply-stops)). |
| The ops wall's score table shows 0 anomalies while `ops-sim` runs | The progress `INSERT` isn't running: someone ran `reset-all --presenter`, or it went `FAILED`. The platform team re-applies, with the `-replace` above if it `FAILED`. |

The deploy's other messages are in the per-developer guide's
[When a developer comes to you](../per-developer/README.md#when-a-developer-comes-to-you).

<details>
<summary>Reference</summary>

### Cost

One Standard Kafka cluster, and Flink compute on the platform pool and the team pools, CFUs on
demand up to `flink_max_cfu` each, from the apply to the destroy. The progress `INSERT` runs all
the time. The agents' model calls follow the one generator: each running copy of an agent
`INSERT` calls the model about as often as in one developer's environment (the per-developer
[Cost](../per-developer/README.md#cost)). Two people running the same agent `INSERT` double its calls.

### Files

| File | Purpose |
|---|---|
| `versions.tf` / `providers.tf` | The per-developer root's version pins, minus `random`; the Confluent provider configured with your Global key |
| `variables.tf` | Key/secret, `environment_name`, `participant_emails`, `teams` and their validations, `region`, `flink_max_cfu`, `csp_hosted_model` |
| `main.tf` | Key-owner and user lookups, the environment, `../modules/workshop_stack`, one pool per team, one binding per participant |
| `outputs.tf` | The `workshop` block and the `validation` link |
| `terraform.tfvars.example` | The inputs, to copy to `terraform.tfvars` (gitignored) |
| `tests/` | Offline `terraform test` checks (every provider mocked) |

The statements themselves are in `../modules/workshop_stack/statements.tf`, the one copy both
roots use.

</details>
