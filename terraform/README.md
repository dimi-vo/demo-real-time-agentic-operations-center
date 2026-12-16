# Platform team: Self-Healing IT workshop

The platform team's Terraform for the **Confluent Intelligence "Self-Healing IT"** workshop.
There are two ways to run it, each its own Terraform root with its own state and
`terraform.tfvars`. Pick a folder, `cd` into it, and follow its guide.

Terraform builds the environments, the clusters, the Flink pools and the role bindings. The
Flink statements and the Real-Time Context Engine topic come after the apply, from
`uv run create-statements` at the repository root, which reads the key from the root's
`terraform.tfvars` (D-121, D-122).

| Folder | What it builds | When to use it |
|---|---|---|
| [`shared-env/`](shared-env/README.md) | One environment for every team: one cluster, one set of tables, a Flink pool per team, every participant EnvironmentAdmin (D-079) | A team workshop, such as the hackathon on 2026-12-08 |
| [`demo/`](demo/README.md) | One presenter's environment, where `create-statements --with-solution` starts the solution too (D-069, D-084, D-129) | Showing the finished pipeline without typing the labs, or an instructor's rehearsal |

Both start with the same checks: [Before either setup](#before-either-setup). This guide also
holds what both share: [Cost](#cost), [Terraform state](#terraform-state),
[If the apply or create-statements stops](#if-the-apply-or-create-statements-stops) and
[Updating environments built earlier](#updating-environments-built-earlier).

## Before either setup

A week or more before, run these checks once.

### 1. Install the tools and sign in

You need:

- **Terraform 1.3 or later** (`terraform version`). `terraform init` downloads `confluentinc/confluent` (pinned to `2.94.0`). The optional tests in each root's `tests/` need Terraform 1.7 or later.
- **The Confluent CLI** (`confluent version`), for the checks below.

Sign in to the CLI as an OrganizationAdmin:

```bash
confluent login
```

### 2. Get an OrganizationAdmin Global API key

Both roots run with one **Global** API key owned by an `OrganizationAdmin`. It is the provider
credential, and `create-statements` signs every platform statement with it, so they run as the
key's owner. Neither root creates service accounts or API keys.

```bash
confluent api-key list --resource global --current-user   # reuse one if you have its secret
confluent api-key create --resource global                # or create one (secret shown once)
confluent iam rbac role-binding list --principal User:<owner-id> --role OrganizationAdmin
```

A user can own at most 2 Global API keys. One row from the last command means the
owner is an `OrganizationAdmin`.

### 3. Check that everyone is a user in your organization

Each root looks every email up (`participant_emails` in shared-env, `presenter_email` in the
demo) and **never invites anyone:** an email that isn't a user fails the plan.

```bash
confluent iam user list
```

Every email must be in the `Email` column, exactly as you'll write it in `terraform.tfvars`.
If someone is missing:

- **With SSO,** ask them to sign in to [Confluent Cloud](https://confluent.cloud) once.
- **Without SSO,** `confluent iam user invitation create <email>` and have them accept it.

### 4. Check your quotas

Each root creates one environment and one cluster. Check there's room for one of each per root
you apply:

```bash
confluent service-quota list organization --quota-code iam.max_environments.per_org
confluent service-quota list organization --quota-code iam.max_kafka_clusters.per_org
confluent service-quota list organization --quota-code kafka.max_kafka_creation.per_day
```

For each, `Applied Limit` minus `Usage` must be at least the number of roots you apply. Leave
headroom on `kafka.max_kafka_creation.per_day` in case you replace an environment the same day.
Raise a quota through Confluent Support if needed.

### 5. Check the region

Each root's cluster and compute pools go in its `region` (default `us-east-1`):

```bash
confluent flink region list --cloud aws
confluent rtce region list
```

- **Flink:** the first command must list your region.
- **Real-Time Context Engine and Lightning Tables** (sections 7–9 of the workshop) are **AWS-only and in a subset of regions.** The second command must list your region too, since `create-statements` turns RTCE on for `code_security_decisions` in either setup (D-070, D-091). As of late 2026 the supported AWS regions are roughly: `us-east-1`, `us-east-2`, `us-west-2`, `ap-northeast-1`, `ap-northeast-2`, `ap-southeast-1`, `ap-southeast-2`, `ap-south-1`, `eu-central-1`, `eu-west-1`, `eu-west-2`.
- **The Confluent-hosted model** `anthropic.claude-haiku-4-5` (or the `--model` you give `create-statements`) must be offered there. No CLI command shows it; confirm with your Confluent account team, and a rehearsal in a [demo environment](demo/README.md) confirms it in practice.

### 6. Check networking and access

- **No IP filter blocks the participants' or the presenter's networks** from Kafka, Flink, Schema Registry or the management API.
- **Outbound 443 and 9092** from those networks: the generator, on the presenter's laptop, produces to Kafka directly, and the dashboard reads from it.
- **Outbound access for a tunnel** from the laptop that runs the patch agent. In section 6, the security agent calls `uv run patch-agent`, the external agent, over A2A. It runs on a laptop, the presenter's or a participant's, behind a tunnel: Flink calls it at the tunnel's public URL. Which tunnel the lab uses is still a TODO (D-070). In D-070's smoke test, a cloudflared quick tunnel registered only with `--protocol http2`: that network blocked outbound UDP on port 7844, and cloudflared's default transport, QUIC, never connected. If a participant's tunnel can't connect on the day, the presenter's patch agent and its URL are the fallback.
- **Public networking only.** Each cluster is a Standard cluster on public endpoints.
- **Keep the roots' direct role bindings.** Everyone must be `EnvironmentAdmin` *directly* on their user, not through an SSO group mapping — API keys don't carry group-mapped permissions, so a group-only participant can't deploy.
- **New, empty environments only.** Both roots always create a fresh environment; don't swap in an existing one.

## If the apply or create-statements stops

A re-run of the same `plan -out` / `apply` / `rm` commands only adds what's missing.

`create-statements` stops at the first statement that fails and prints its name, its `sql/`
file, Flink's reason and what to do next. Once that is fixed, or for a transient "technical
difficulties on our end", run the same command again: it skips the statements already running
or completed, and deletes the failed one and creates it again.

## Updating environments built earlier

Re-running `create-statements` on an existing environment creates the statements it doesn't
have yet and skips the ones already there with the same SQL. A statement whose SQL changed is
deleted and created again, but `CREATE TABLE IF NOT EXISTS` never changes a table that is
already there: a table whose columns changed has to be dropped first, in every existing
environment.

## Cost

- **Per environment, apply → destroy:** a Standard Kafka cluster and Flink compute (CFUs on demand, up to `flink_max_cfu` per pool). Statements keep running — and can keep using compute — until you destroy the environment, even after their owners run `uv run destroy`. The platform's progress `INSERT` runs from `create-statements` on, whether or not anyone runs a lab (D-076; its compute use is not measured yet).
- **The agents' AI model calls,** while the generator runs, per running copy of each agent `INSERT`. The release and health agents fire only on anomalies, so their calls track incidents (about 45 an hour). The P1 classifier fires on every P1 ticket, the non-P1 classifier on every P2 and P3 (D-089), and the responder on the tickets a classifier calls high severity, so their calls track tickets (about 72, 168 and 53, or about 290 an hour). The security agent decides on every critical CVE finding, about 72 an hour, and about 36 of them, the ones it patches, make a second model call after the patch agent answers. The patch agent runs on a laptop and calls no model.

## Terraform state

State is local by default (`terraform.tfstate` in each root's folder). **It holds your Global
key's secret in plain text** (in the provider's configuration) and your participants' user
details and environment IDs. Protect it like the key, or use an encrypted backend (add a
`backend` block before the first `init`).

## Shared modules

| Folder | Purpose |
|---|---|
| `modules/workshop_stack/` | The workshop's infrastructure in a given environment: the cluster and the platform pool, `R-TACO-DEMO-CLUSTER` and `R-TACO-DEMO-pool` |
| `modules/tests/` | The modules' offline `terraform test` checks (every provider mocked) |

## Offline checks

Nothing here talks to Confluent Cloud. Run them from each folder: `modules/` and the two roots.

```bash
terraform fmt -check -recursive
terraform init -backend=false
terraform validate
terraform test
```
