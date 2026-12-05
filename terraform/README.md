# Platform team: Self-Healing IT workshop

The platform team's Terraform for the **Confluent Intelligence "Self-Healing IT"** workshop.
There are three ways to run it, each its own Terraform root with its own state and
`terraform.tfvars`. Pick a folder, `cd` into it, and follow its guide.

| Folder | What it builds | When to use it |
|---|---|---|
| [`shared-env/`](shared-env/README.md) | One environment for every team: one cluster, one set of tables, a Flink pool per team, every participant EnvironmentAdmin (D-079) | A team workshop, such as the hackathon on 2026-12-08 |
| [`demo/`](demo/README.md) | One presenter's environment with the labs' statements already running (D-069, D-084) | Showing the finished pipeline without typing the labs |
| [`per-developer/`](per-developer/README.md) | One environment per email, each with its own cluster, pool and tables | A workshop where everyone does every use case with their own generator, or an instructor's rehearsal |

The per-developer guide also holds the checks every setup starts with: the tools, the
OrganizationAdmin Global key, users, quotas, region and networking (its steps 1 to 6). The other
two guides link to them.

## Shared modules

All three roots build the workshop from one copy of every statement:

| Folder | Purpose |
|---|---|
| `modules/workshop_stack/` | The workshop in a given environment: the cluster, the platform pool, the eleven tables (the inputs, the four decision tables, `progress` and the setup check's), the model, the progress `INSERT`, `code_security_decisions`' Real-Time Context Engine topic, and, only in `demo/`, the seven intermediate tables (`intermediate_tables`) and the labs' 19 statements (`deploy_labs`) (`statements.tf`) |
| `modules/developer/` | One person's environment and EnvironmentAdmin binding, with `workshop_stack` in it. `per-developer/` calls it once per email, `demo/` once |
| `modules/tests/` | The modules' offline `terraform test` checks (every provider mocked) |

`tests/test_platform_team_sync.py`, at the repository root, keeps the statements in
`modules/workshop_stack/statements.tf` in step with `sql/`.

## Offline checks

Nothing here talks to Confluent Cloud. Run them from each folder: `modules/` and the three roots.

```bash
terraform fmt -check -recursive
terraform init -backend=false
terraform validate
terraform test
```
