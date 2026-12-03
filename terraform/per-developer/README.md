# Platform team guide: Self-Healing IT workshop

Read this if you are the platform team provisioning one Confluent Cloud environment
per developer for the **Confluent Intelligence "Self-Healing IT"** workshop. It is
everything you need to prepare, run and clean up the environments.

**A team workshop in one shared environment** (several teams in one cluster, the presenter
running the only generator) has its own Terraform root and guide:
[`../shared-env/`](../shared-env/README.md) (D-079). It links back here for the user, quota, region
and networking checks.

## What this does

This Terraform module builds **each developer's workshop stack**:

- **a new, empty environment**, named after their email (see [Environment names](#environment-names)), with the Stream Governance Essentials package, and a role binding that makes the developer **EnvironmentAdmin** on it through their own user account;
- **a Standard, single-zone Kafka cluster**, `RIVER-OOPS-DEMO-CLUSTER`, on AWS in `region` (default `us-east-1`, the same for everyone). The environment's Schema Registry comes up with it;
- **a Flink compute pool**, `RIVER-OOPS-DEMO-pool`, that scales on demand up to `flink_max_cfu` CFUs (default 50, D-089), sized for the eleven long-running statements of the workshop (the `INSERT`s of labs 2.2 and 2.5, the two agent `INSERT`s of 4.3, checkout's four: the two classifier `INSERT`s of 5.1, 5.2's router and 5.3's `INSERT`, then 6.1's two and 6.4), the platform's progress `INSERT`, which runs from the apply on (D-076), and ad-hoc queries (50 is not yet checked against your organization's Flink quota);
- **the workshop's tables and AI model:** five source tables, `service_metrics` (append-only, one metrics sample a second each for web-gateway and payments), `service_deployments` (upsert, keyed by `service_name`), `answer_key` (the simulator's answer key for every use case: the incidents, the truly HIGH tickets and the critical findings), `support_tickets` (checkout's support tickets) and `cve_scans` (CVE scan findings for River Shop's repositories), all empty until the developer runs `uv run ops-sim`; ten output tables, `service_error_rate`, `service_health`, `remediation_decisions`, `ticket_verdicts`, `ticket_triage`, `ticket_backlog`, `ticket_decisions`, `cve_findings`, `critical_cves` and `patch_decisions`, which the developer fills with `INSERT` statements in the labs (so the developer never writes a `CREATE TABLE`, and the ops wall can read all of its topics from the start), the three decision tables among them upsert tables, one decision per window, ticket or finding (D-076); `progress`, the running score, one row per use case, and the `INSERT` that keeps it filled from `answer_key` and the three decision tables, which runs all the time in every environment (D-076); and `llm_textgen_model` on the Confluent-hosted `anthropic.claude-haiku-4-5` (`csp_hosted_model`);
- **the Real-Time Context Engine on `patch_decisions`**, the security agent's decisions (section 6), so a coding agent can ask about them over MCP. `remediation_decisions` stays a Console step for the developers.

The environment and its binding are `../modules/developer`'s. Everything from the cluster on is
`../modules/workshop_stack`'s, which the shared root calls too, so both build the same workshop
from one copy of every statement (D-079).

It never starts the labs' statements, which attendees write themselves. **A demo
environment**, with the finished pipeline already running, has its own Terraform root and
guide: [`../demo/`](../demo/README.md) (D-084).

There is **no static/seed table**: unlike some workshops, this one builds all of its
data live from the generator, so there is nothing to seed and nothing to count.

**It creates no service accounts and no API keys.** Your only key is the
OrganizationAdmin Global key you run this module with. It is the provider credential
and signs every Flink statement, which runs as the key's owner.

**One environment per person, instructors included,** and no spares: an environment is
only useful to the person bound to it, and each one runs a Kafka cluster. Someone who
joins late is added in minutes ([step 9](#9-add-everyone-else)).

On the developer side, each person signs in to the Console (through SSO, if you use
it), runs `confluent login`, then `uv run deploy --track pre-provisioned` from the
workshop repository, with no Terraform. The deploy mints a Global, a Kafka and a
Schema Registry key for their own account and writes them to a local credential card.
It creates nothing else in the environment. The full developer steps are in the
[pre-provisioned walkthrough](../../docs/tracks/PRE-PROVISIONED.md).

## Your steps

| When | Step |
|---|---|
| A week or more before | [1. Install the tools and sign in](#1-install-the-tools-and-sign-in) |
| | [2. Get an OrganizationAdmin Global API key](#2-get-an-organizationadmin-global-api-key) |
| | [3. Check that every developer is a user in your organization](#3-check-that-every-developer-is-a-user-in-your-organization) |
| | [4. Check your quotas](#4-check-your-quotas) |
| | [5. Check the region](#5-check-the-region) |
| | [6. Check networking and access](#6-check-networking-and-access) |
| A few days before | [7. Create the instructors' environments](#7-create-the-instructors-environments) |
| | [8. Rehearse the developer flow](#8-rehearse-the-developer-flow) |
| Shortly before | [9. Add everyone else](#9-add-everyone-else) |
| | [10. Validate the environments](#10-validate-the-environments) |
| | [11. Developer access](#11-developer-access) |
| During | [When a developer comes to you](#when-a-developer-comes-to-you) |
| Afterwards | [12. Tear down](#12-tear-down) |
| Any time, separately | [A demo environment](../demo/README.md), in `../demo/` |

The clusters bill from the moment they're created, so apply everyone's stacks shortly
before the workshop; the instructors' go first, for the rehearsal.

## 1. Install the tools and sign in

You need:

- **Terraform 1.3 or later** (`terraform version`). `terraform init` downloads `confluentinc/confluent` (pinned to `2.94.0`), `hashicorp/http` (`3.6.3`), `hashicorp/time` (`0.14.2`) and `hashicorp/random`. The optional tests in `tests/` need Terraform 1.7 or later.
- **The Confluent CLI** (`confluent version`), for the checks below.

Sign in to the CLI as an OrganizationAdmin:

```bash
confluent login
```

## 2. Get an OrganizationAdmin Global API key

The module runs with one **Global** API key owned by an `OrganizationAdmin`.

```bash
confluent api-key list --resource global --current-user   # reuse one if you have its secret
confluent api-key create --resource global                # or create one (secret shown once)
confluent iam rbac role-binding list --principal User:<owner-id> --role OrganizationAdmin
```

A user can own at most 2 Global API keys. One row from the last command means the
owner is an `OrganizationAdmin`.

## 3. Check that every developer is a user in your organization

The module looks each email up and **never invites anyone:** an email that isn't a
user fails the plan.

```bash
confluent iam user list
```

Every developer's email must be in the `Email` column, exactly as you'll write it in
[step 7](#7-create-the-instructors-environments). If someone is missing:

- **With SSO,** ask them to sign in to [Confluent Cloud](https://confluent.cloud) once.
- **Without SSO,** `confluent iam user invitation create <email>` and have them accept it.

## 4. Check your quotas

With N people (instructors included), check there's room for N environments and
clusters:

```bash
confluent service-quota list organization --quota-code iam.max_environments.per_org
confluent service-quota list organization --quota-code iam.max_kafka_clusters.per_org
confluent service-quota list organization --quota-code kafka.max_kafka_creation.per_day
```

For each, `Applied Limit` minus `Usage` must be at least N. Leave headroom on
`kafka.max_kafka_creation.per_day` in case you replace a stack the same day. Raise a
quota through Confluent Support if needed.

## 5. Check the region

Everyone's cluster and compute pool go in the one `region` (default `us-east-1`):

```bash
confluent flink region list --cloud aws
confluent rtce region list
```

- **Flink:** the first command must list your region.
- **Real-Time Context Engine and Lightning Tables** (sections 7–9 of the workshop) are **AWS-only and in a subset of regions.** The second command must list your region too, since the apply turns RTCE on for every developer's `patch_decisions` topic (D-070). As of late 2026 the supported AWS regions are roughly: `us-east-1`, `us-east-2`, `us-west-2`, `ap-northeast-1`, `ap-northeast-2`, `ap-southeast-1`, `ap-southeast-2`, `ap-south-1`, `eu-central-1`, `eu-west-1`, `eu-west-2`.
- **The Confluent-hosted model** `anthropic.claude-haiku-4-5` (or the `csp_hosted_model` you set) must be offered there. No CLI command shows it; confirm with your Confluent account team, and the rehearsal ([step 8](#8-rehearse-the-developer-flow)) confirms it in practice.

## 6. Check networking and access

- **No IP filter blocks the developers' networks** from Kafka, Flink, Schema Registry or the management API.
- **Outbound 443 and 9092** from the developers' network: the generator runs on each laptop and produces to Kafka directly.
- **Outbound access for a tunnel** from the developers' laptops. In section 6, each developer runs `uv run patch-agent`, the external agent that the security agent calls over A2A, on their laptop, and opens a tunnel in front of it: Flink calls it at the tunnel's public URL. Which tunnel the lab uses is still a TODO (D-070). In D-070's smoke test, a cloudflared quick tunnel registered only with `--protocol http2`: that network blocked outbound UDP on port 7844, and cloudflared's default transport, QUIC, never connected. If a developer's tunnel can't connect on the day, the presenter's patch agent and its URL are the fallback.
- **Public networking only.** Each cluster is a Standard cluster on public endpoints.
- **Keep the module's direct role bindings.** Each developer must be `EnvironmentAdmin` *directly* on their user, not through an SSO group mapping — API keys don't carry group-mapped permissions, so a group-only developer can't deploy.
- **New, empty environments only.** The module always creates fresh environments; don't swap in existing ones.

## 7. Create the instructors' environments

Run everything from this folder, `platform-team/per-developer/`.

```bash
cp terraform.tfvars.example terraform.tfvars
```

Edit `terraform.tfvars`:

- `confluent_cloud_api_key` / `confluent_cloud_api_secret`: the Global key from [step 2](#2-get-an-organizationadmin-global-api-key) (or export `TF_VAR_confluent_cloud_api_key` / `TF_VAR_confluent_cloud_api_secret` and delete the lines).
- `developer_emails`: for now, only the instructors', as `confluent iam user list` shows them.
- Optionally `region`, `flink_max_cfu`, `csp_hosted_model`.

Then:

```bash
terraform init
terraform plan -out=terraform.tfplan
terraform apply terraform.tfplan
rm terraform.tfplan
```

**`terraform plan`** ends with `Plan: N to add, 0 to change, 0 to destroy.`, where **N
is 27 per person**:

1. A random name suffix
2. One environment
3. One role binding for the user
4. One Standard cluster
5. One Flink compute pool
6. A 60-second pause
7. Flink statement: create the `service_metrics` table
8. Flink statement: create the `service_deployments` table
9. Flink statement: create the `answer_key` table
10. Flink statement: create the `support_tickets` table
11. Flink statement: create the `cve_scans` table
12. Flink statement: create the `service_error_rate` table
13. Flink statement: create the `service_health` table
14. Flink statement: create the `remediation_decisions` table
15. Flink statement: create the `ticket_verdicts` table
16. Flink statement: create the `ticket_triage` table
17. Flink statement: create the `ticket_backlog` table
18. Flink statement: create the `ticket_decisions` table
19. Flink statement: create the `cve_findings` table
20. Flink statement: create the `critical_cves` table
21. Flink statement: create the `patch_decisions` table
22. The Real-Time Context Engine on the `patch_decisions` topic
23. Flink statement: create the `progress` table
24. Flink statement: create the `llm_textgen_model` model
25. Flink statement: the progress `INSERT`, which keeps running
26. Flink statement: create the `hackathon_ready` table, the setup check
27. Flink statement: the setup check's `INSERT`, which writes its one record and completes

It fails before creating anything if your key/secret is wrong, an email isn't a user,
the same person appears twice, or an email's local part has nothing to name an
environment after.

**`rm terraform.tfplan`:** the saved plan contains your API secret in plain text.

Then check:

```bash
terraform plan                       # must report: No changes.
terraform output -raw handout        # each person's environment name, ID and Console URL
confluent flink statement list --environment <env-id> --cloud aws --region <region>
```

Of the twenty statements, nineteen should be `COMPLETED` and the progress `INSERT` `RUNNING`.
Their names are generated `tf-…` ids (D-087): tell them apart by their SQL.

### If the apply stops

On a statement that failed with "technical difficulties on our end", re-run the same
`plan -out` / `apply` / `rm` commands. It is transient, and the statements are `IF NOT
EXISTS`, so a second run only adds what's missing.

A re-run also gets past `Statement with name "tf-…" already exists` (the provider's double
POST): no statement sets a name (D-087), so the re-run sends a fresh one. The statement the
failed attempt created stays behind, outside the state. A `COMPLETED` one is harmless; if it is
a `RUNNING` `INSERT`, delete it so only one copy writes:

```sh
confluent flink statement delete <name> --environment <env-id> --cloud aws --region <region>
```

### Updating stacks you built earlier

Re-running the apply on an existing stack adds the tables it doesn't have yet, but it
never changes a table that is already there: every statement is `CREATE TABLE IF NOT
EXISTS`. A table whose columns changed has to be dropped first, in every existing stack.
Stacks applied before D-070 need nothing dropped: the apply adds section 6's four tables
and `patch_decisions`' Real-Time Context Engine topic. Stacks applied before D-072 need
nothing dropped either: only `remediation_decisions`' column comments changed (`agent_name`
names the health agent in place of the capacity agent), and an existing table keeps its old
comments, which nothing reads.

The ticket responder's decisions moved out of `remediation_decisions` into their own
`ticket_decisions` table, and `remediation_decisions` lost the `ticket_id` column D-068 had
given it (D-073). In each stack applied before that:

1. Stop the statements that write `remediation_decisions`, the developer's lab 4.3 and 5.3
   `INSERT`s: `uv run reset` deletes them, with the developer's other lab statements, and
   drops the agents. It ends with `Topic ticket_decisions: MISSING` and a nonzero exit: the
   stack doesn't have that table yet, and step 3 creates it.
2. In a Flink SQL workspace of that environment (database `RIVER-OOPS-DEMO-CLUSTER`), run
   ``DROP TABLE `remediation_decisions`;``.
3. Re-run the `plan -out` / `apply` / `rm` commands above. Its statement's SQL changed, so
   the apply runs it again and creates `remediation_decisions` without `ticket_id`, and it
   creates `ticket_decisions`, next to any other table the stack doesn't have yet.

Without the drop, `IF NOT EXISTS` keeps the old nine-column table, and the lab 4.3
`INSERT`s, which now write eight values, fail. The developer then starts their lab
statements again, in the order `uv run reset` prints; 4.3 and 5.3 are the ones whose SQL
changed.

One topic, `answer_key`, replaced the three answer keys (`service_incidents`,
`ticket_answer_key` and `cve_answer_key`), the three decision tables became upsert tables, and
the platform gained `progress` and the `INSERT` that keeps it filled (D-076). In each stack
applied before that:

1. Stop `ops-sim`, then run `uv run reset`. It deletes the developer's lab statements and drops
   the agents.
2. In a Flink SQL workspace of that environment (database `RIVER-OOPS-DEMO-CLUSTER`), drop the
   three decision tables, which `IF NOT EXISTS` would keep as append tables, and the three old
   answer keys, which the apply doesn't drop: it only deletes the statements that created them.

    ```sql
    DROP TABLE `remediation_decisions`;
    DROP TABLE `ticket_decisions`;
    DROP TABLE `patch_decisions`;
    DROP TABLE `service_incidents`;
    DROP TABLE `ticket_answer_key`;
    DROP TABLE `cve_answer_key`;
    ```

3. Re-run the `plan -out` / `apply` / `rm` commands above. It creates `answer_key`, the three
   decision tables as upsert tables, `progress` and the progress `INSERT`.
4. Start `ops-sim`, then the developer's lab statements, in the order `uv run reset` printed.
   Apply first: `ops-sim` fails on its first `answer_key` record until the apply has registered
   the topic's schema.

Without the drops, `IF NOT EXISTS` keeps the three decision tables as append tables with no
key: a second run of an agent `INSERT` adds a second copy of every decision instead of
overwriting it, and `uv run reset` finds no key to tombstone, so the score never comes back
down. Not checked live: whether `patch_decisions`' Real-Time Context Engine topic survives its
table being dropped and created again. If it doesn't, add
`-replace='module.developer["<email>"].module.workshop_stack.confluent_rtce_topic.patch_decisions'` to the plan.

The statements no longer set a name (D-087). `statement_name` is computed, so on a stack
applied while they did, the plan shows no change: each statement keeps its old name until it is
next created, and then gets a generated one.

The cluster, the pool, the pause, the statements and the RTCE topic moved from
`modules/developer` into `modules/workshop_stack` (D-079), with no `moved` blocks. On a stack
applied before that, the plan destroys those 20 resources (36 in a demo stack) and creates
them again under `module.developer["<email>"].module.workshop_stack.…`.
**Destroy and apply again rather than applying over the stack.** The developer then runs `uv
run destroy` and `uv run deploy` again. Not checked live.

## 8. Rehearse the developer flow

Have an instructor run the whole developer flow in their own environment a few days
ahead: the [pre-provisioned walkthrough](../../docs/tracks/PRE-PROVISIONED.md)'s deploy,
generator, pipeline and agents.

For a team workshop in a [shared environment](../shared-env/README.md), rehearse here too,
never in the shared environment.

The agents call a Confluent-hosted model. **Confirm with your Confluent account team
how that inference is billed** in your organization. Sections 7–9 (Real-Time Context
Engine, Lightning Queries) depend on the region check in [step 5](#5-check-the-region).

## 9. Add everyone else

Add everyone's emails to `developer_emails`, then re-run:

```bash
terraform plan -out=terraform.tfplan
terraform apply terraform.tfplan
rm terraform.tfplan
```

Check the plan says `0 to change, 0 to destroy`, with **23 to add per new person**.
Each stack belongs to its exact email string, so **removing an email destroys that
person's whole stack**, and **changing an entry (even its case) replaces it** with a
new, empty one.

## 10. Validate the environments

```bash
terraform output -raw validation
```

It prints one Console link per developer to their `service_metrics` topic's **schema**
tab. Open each: the topic must exist and have a registered schema (the topics stay
empty until the developer runs `uv run ops-sim`, so a registered schema — not
messages — is what proves the `CREATE TABLE` ran). If a topic is missing, its
statement didn't complete — follow [If the apply stops](#if-the-apply-stops).

## 11. Developer access

```bash
terraform output -raw handout
```

```text
EMAIL                   ENVIRONMENT          ENVIRONMENT ID  CONSOLE URL
jane.doe@example.com    jane-doe-7f3a_env    env-a1b2c3      https://confluent.cloud/environments/env-a1b2c3
john.smith@example.com  john-smith-c21e_env  env-d4e5f6      https://confluent.cloud/environments/env-d4e5f6
```

**Send each developer their own row,** with a link to the
[pre-provisioned walkthrough](../../docs/tracks/PRE-PROVISIONED.md). They need the
environment name and the Console URL; the deploy finds the environment by itself.

## When a developer comes to you

| The developer sees | What to do |
|---|---|
| `Your platform team hasn't provisioned <name> (<id>) yet` | Their stack is incomplete, most likely a stopped apply. Re-run `plan -out` / `apply` / `rm` (see [If the apply stops](#if-the-apply-stops)). |
| `Your Global key sees no environment you're directly bound to.` | Their email is missing from `developer_emails`, or they signed in with another account. Check the [handout](#11-developer-access). |
| `✗ table <name> is missing — ask your platform team to re-run their apply` (or `✗ model llm_textgen_model …`), from the readiness check at the end of `uv run deploy`; `<name>` can be any of the sixteen tables, including the output tables `service_error_rate`, `service_health`, `remediation_decisions`, `ticket_verdicts`, `ticket_triage`, `ticket_backlog`, `ticket_decisions`, `cve_findings`, `critical_cves` and `patch_decisions`, and `progress` | A statement didn't complete; re-run the apply. |
| `The platform's progress INSERT, the running score, was stopped too: ask your platform team to re-apply.`, at the end of `uv run reset-all`; or the ops wall's score table shows 0 anomalies while `ops-sim` runs | The progress `INSERT` isn't running: `reset-all` deletes it with every other running statement. Re-run the apply, which starts it again; it counts everything the topics hold again (D-076). If the statement list shows it `FAILED`, the apply won't restart it: add `-replace='module.developer["<email>"].module.workshop_stack.confluent_flink_statement.insert_progress'` to the plan. |

A developer who sees `Confluent Cloud refused a new Global key` already holds the 2
Global keys a user may own — they delete one under **API keys → My account**.

## 12. Tear down

1. **Each developer runs `uv run destroy`** — it deletes only the three API keys their deploy minted (Global last) and their local card; the environment stays for you.
2. **You run, from this folder:**

    ```bash
    terraform destroy
    ```

    It lists everything it will delete (statements, compute pools, clusters, role
    bindings, environments) and asks you to type `yes`.

If a developer can't run step 1, their Kafka/SR keys are useless once the cluster is
gone, but their Global key keeps any other roles they hold — have them delete it under
**API keys → My account**.

## A demo environment

To show the finished pipeline without typing the labs, build a demo environment with the
labs' statements already running. It has its own Terraform root, state and variables, apart
from this one: [`../demo/`](../demo/README.md) (D-084).

<details>
<summary>Reference</summary>

### Environment names

Each environment is named after the email's local part, plus a random 4-character
suffix and `_env`. Characters other than letters, digits, `_` and `-` become `-` (runs
collapse to one), the result is cut to 40 characters and `-`/`_` is trimmed from the
ends; case is kept. `John.Doe@example.com` → `John-Doe-c21e_env`. **Don't rename the
environments, cluster or pool** — the deploy matches them by name.

### Cost

- **Per developer, apply → destroy:** a Standard Kafka cluster and Flink compute (CFUs on demand, up to `flink_max_cfu`). Developers' own statements keep running — and can keep using compute — until you destroy their stack, even after they run `uv run destroy`. The platform's progress `INSERT` runs from the apply on, in every environment, whether or not anyone runs a lab (D-076; its compute use is not measured yet). Plus the agents' AI model calls, while the developer's generator runs. The release and health agents fire only on anomalies, so their calls track incidents (about 45 an hour per developer). The P1 classifier fires on every P1 ticket, the non-P1 classifier on every P2 and P3 (D-089), and the responder on the tickets a classifier calls high severity, so their calls track tickets (about 72, 168 and 53, or about 290 an hour per developer). The security agent decides on every critical CVE finding, about 72 an hour per developer, and about 36 of them, the ones it patches, make a second model call after the patch agent answers. The patch agent runs on the developer's laptop and calls no model.

### Terraform state

State is local by default (`terraform.tfstate` in this folder). **It holds your Global
key's secret in plain text** (in every statement's credentials and the key-owner
lookup) and your developers' user details and environment IDs. Protect it like the key,
or use an encrypted backend (add a `backend` block before the first `init`).

### Files

| File | Purpose |
|---|---|
| `versions.tf` / `providers.tf` | Version pins; the Confluent provider configured with your Global key |
| `variables.tf` | Key/secret, `developer_emails` + validations, `region`, `flink_max_cfu`, `csp_hosted_model` |
| `main.tf` | User + key-owner lookups, name suffixes, one `../modules/developer` per email |
| `outputs.tf` | The `handout` table and the `validation` links |
| `terraform.tfvars.example` | The inputs, to copy to `terraform.tfvars` (gitignored) |
| `tests/` | Offline `terraform test` checks of this root: environment names and the handout (every provider mocked) |
| `../modules/developer/` | One developer's stack: environment and binding, and `../modules/workshop_stack` in that environment |
| `../modules/workshop_stack/` | The workshop in a given environment: cluster, pool, the five source tables, the ten output tables, `patch_decisions`' Real-Time Context Engine topic, `progress`, the model and the progress `INSERT` (`statements.tf`), and with `deploy_labs`, which only `../demo/` sets, the labs' 19 statements |
| `../modules/tests/` | The modules' own offline `terraform test` checks, run from `../modules/` |

</details>
