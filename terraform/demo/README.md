# A demo environment: the finished pipeline, already running

Read this if you want to **show the finished Self-Healing IT pipeline** without typing the
labs. This Terraform root builds one presenter's environment with the labs' 19 statements
already running (D-069). It has its own state and its own `terraform.tfvars`, so the
workshop's apply ([`../per-developer/README.md`](../per-developer/README.md)) never starts them: attendees write those
statements themselves (D-084).

The demo environment is a per-developer stack (`../modules/developer`): a new environment, the
presenter's **EnvironmentAdmin** binding, and the workshop in it (the cluster, the pool, the
seventeen tables, the model, the progress `INSERT` and the Real-Time Context Engine on
`code_security_decisions`). `main.tf` sets `intermediate_tables = true`, so the seventeen
include the seven intermediate tables the labs write, which the other roots don't create
(D-090). The labs' statements come on top:
- the `INSERT`s of labs 2.2 and 2.5;
- the six agents of 4.2, 5.1, 5.3 and 6.3;
- the two agent `INSERT`s of 4.3, one per use case (D-072);
- checkout's two classifier `INSERT`s, both 5.1's, 5.2's router, one statement set, and
  5.3's `INSERT` (D-089);
- 6.1's two `INSERT`s, the deduplication and the critical filter (D-088), and 6.4's;
- lab 6.2's connection to the presenter's patch agent, and its tool.

They are copied from the repository's `sql/` files. The one difference is lab 6.2's
endpoint: `patch_agent_url`, the URL of the tunnel in front of the presenter's `uv run
patch-agent` (D-070). The connection's username and password, `workshop`, are in its SQL
text, as in the lab, so the state and the Console show them: `patch-agent` checks neither.

Do the per-developer guide's checks first: the [Global key](../per-developer/README.md#2-get-an-organizationadmin-global-api-key),
the [user](../per-developer/README.md#3-check-that-every-developer-is-a-user-in-your-organization),
[quotas](../per-developer/README.md#4-check-your-quotas) and [region](../per-developer/README.md#5-check-the-region).

## Building it

1. **Start the patch agent and its tunnel** on the presenter's laptop: `uv run patch-agent
   --public-url <tunnel URL>`, as in lab 6.2. Keep both running while `ops-sim` runs: Flink
   fetches the patch agent's card on every call to the security agent, so without them every
   critical finding's decision fails, `DISMISS` ones included.
2. **Write `terraform.tfvars`** in this folder (gitignored):

    ```bash
    cd platform-team/demo
    cp terraform.tfvars.example terraform.tfvars
    ```

    Fill in the Global key, `environment_name`, `presenter_email` and `patch_agent_url`, the
    tunnel's URL, with its scheme and no trailing slash.
3. **Apply:**

    ```bash
    terraform init
    terraform plan -out=terraform.tfplan
    terraform apply terraform.tfplan
    rm terraform.tfplan
    ```

    The plan adds **46**: the 27 resources of a developer's stack (the per-developer list in
    [step 7](../per-developer/README.md#7-create-the-instructors-environments), minus the random name
    suffix, plus the seven intermediate tables), then one Flink statement for each of the labs' 19
    statements. The saved plan holds
    your API secret in plain text, hence the `rm`.
4. **The presenter** runs `uv run deploy --environment <environment_name>` (the line
   `terraform output -raw demo` prints), then `uv run ops-sim` and `uv run ops-wall --demo`, as in
   the walkthrough. `--environment` matters: an OrganizationAdmin sees every environment. For the
   wall's "Data flow" diagram, add `--presenter`: it asks for the presenter's password.

`confluent flink statement list` then shows twelve statements `RUNNING`, the labs' eleven (5.2's
router among them) and the progress `INSERT`, and the other 28 statements `COMPLETED`.

**Only on empty output topics.** Apply the labs' statements only in the apply that creates the
environment, or right after `uv run reset` or `uv run reset-all`. Over output topics that
already hold rows, every replayed row of the seven append tables would be written a second time;
the four decision tables are upsert tables, so a replayed decision overwrites the old one
(D-076), but the agents are still called again for it. Every lab `INSERT` reads from the
earliest offset (D-071):
- 2.2, 2.5 and 6.1 replay their sources, up to the 24 hours the topics keep, and so do the two
  classifier `INSERT`s of 5.1 on `support_tickets`;
- the router and the other agents' `INSERT`s replay what those write, so the order Terraform
  starts them in (each once the one before is running, not once it has caught up) doesn't matter.

Over source data `ops-sim` has already written, the agents call the model for every replayed
anomaly, ticket and critical finding, and the security agent calls the patch agent for the ones
it patches, before they reach the live data and the wall catches up.

## Starting the demo over

1. Stop `ops-sim`, then run `uv run reset-all`. It stops every running statement, the
   progress `INSERT` among them, drops the six agents, then lab 6.2's tool and connection,
   and empties all seventeen topics, `progress` included.
2. Check that the patch agent and its tunnel are still running. If the tunnel's URL has
   changed, put the new one in `terraform.tfvars` as `patch_agent_url`.
3. Re-apply with the six agents, the connection and the tool replaced. Terraform still holds
   their completed `CREATE` statements, so it wouldn't run them again otherwise. The eleven lab
   statements that kept running, the router among them, and the progress `INSERT` are gone, so the apply starts them again by itself: the
   progress `INSERT` needs no `-replace` (D-071's assumption, that the provider drops a
   statement it can no longer find from the state; not checked live for this statement). If it
   had gone `FAILED` instead, `reset-all` leaves it alone and a plain apply won't restart it:
   add `-replace="$M.insert_progress"`.

    ```bash
    M='module.demo.module.workshop_stack.confluent_flink_statement'
    terraform plan -out=terraform.tfplan \
      -replace="$M.create_release_agent[0]" -replace="$M.create_health_agent[0]" \
      -replace="$M.create_p1_ticket_classifier[0]" -replace="$M.create_non_p1_ticket_classifier[0]" \
      -replace="$M.create_ticket_responder[0]" \
      -replace="$M.create_patch_agent_connection[0]" -replace="$M.create_patch_agent_tool[0]" \
      -replace="$M.create_security_agent[0]"
    terraform apply terraform.tfplan
    rm terraform.tfplan
    ```

    The plan says `20 to add, 0 to change, 8 to destroy`.
4. Start `ops-sim` again.

To keep the sources' history, and `ops-sim` running, use `uv run reset` in step 1 instead,
and skip step 4. It drops the same agents, tool and connection, writes a tombstone for every
decision in the four decision tables and empties the other seven output topics (D-076). It
leaves the progress `INSERT` running: the score falls to each use case's anomalies, with zeros
elsewhere, and climbs again as the replay comes in. It deletes the completed `CREATE`
statements too, so a plain `terraform apply` starts all nineteen again, with no `-replace`. The
agents then replay up to 24 hours of the sources through the model, and the patch agent,
before the wall catches up.

The same steps bring in a lab's changed SQL, or a new tunnel URL. A plain apply would replace
the changed statements in place: a replaced `INSERT` writes its output topic's rows a second
time (a decision table's are overwritten, but the agent is called again for every one), and a
replaced `CREATE AGENT`, `CREATE TOOL` or `CREATE CONNECTION` fails while its agent, tool or
connection exists. A new `patch_agent_url` changes the connection's statement, and `ALTER
CONNECTION` can't change an endpoint.

## Tearing it down

```bash
terraform destroy
```

Until then, the demo's statements keep running, and its agents call the model, and the
security agent the patch agent, while `ops-sim` runs.

<details>
<summary>Reference</summary>

### Cost

A Standard Kafka cluster and Flink compute (CFUs on demand, up to `flink_max_cfu`), from the
apply to the destroy, with twelve statements running all the time, the labs' eleven and the
progress `INSERT`. The agents' model calls follow
`ops-sim`, as in one developer's environment (the per-developer [Cost](../per-developer/README.md#cost)).

### Terraform state

Local, `terraform.tfstate` in this folder, apart from the per-developer root's. **It holds your
Global key's secret in plain text.** Protect it like the key.

### Files

| File | Purpose |
|---|---|
| `versions.tf` / `providers.tf` | The per-developer root's version pins, minus `random`; the Confluent provider configured with your Global key |
| `variables.tf` | Key/secret, `environment_name`, `presenter_email`, `patch_agent_url` and their validations, `region`, `flink_max_cfu`, `csp_hosted_model` |
| `main.tf` | Key-owner and user lookups, and `../modules/developer` with the labs on |
| `outputs.tf` | The `demo` block: the environment, the patch agent's endpoint and the presenter's deploy command |
| `terraform.tfvars.example` | The inputs, to copy to `terraform.tfvars` (gitignored) |
| `tests/` | Offline `terraform test` checks (every provider mocked) |

The statements themselves are in `../modules/workshop_stack/statements.tf`, the one copy every
root uses.

</details>
