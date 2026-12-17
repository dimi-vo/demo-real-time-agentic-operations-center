# A demo environment: the finished pipeline, already running

Read this if you want to **show the finished Self-Healing IT pipeline** without typing the
labs. This Terraform root builds one presenter's environment, and `uv run create-statements
--with-solution` then starts the solution in it, the labs' statements (D-069, D-122, D-129). It has
its own state and its own `terraform.tfvars`, and the workshop's environment
([`../shared-env/README.md`](../shared-env/README.md)) never gets `--with-solution`: attendees
write those statements themselves (D-084).

The demo root builds a new environment, the presenter's **EnvironmentAdmin** binding, and, with
`../modules/workshop_stack`, the cluster and the pool. `create-statements --with-solution`
creates the rest: the twenty tables, the model, the progress `INSERT` and the Real-Time Context
Engine on `code_security_decisions`. With `--with-solution`, the twenty include the eight intermediate
tables the labs write, which the other environments don't get (D-090). The labs' statements
come on top:
- the `INSERT`s of labs 2.2 and 2.5;
- the six agents of 4.2, 5.1, 5.3 and 6.3;
- the two agent `INSERT`s of 4.3, one per use case (D-072);
- checkout's two classifier `INSERT`s, both 5.1's, 5.2's router, one statement set, and
  5.3's `INSERT` (D-089);
- 6.1's two `INSERT`s, the deduplication and the critical filter (D-088), and 6.4's;
- lab 6.2's connection to the presenter's patch agent, and its tool.

`create-statements` reads them straight from the repository's `sql/` files. The one
difference is lab 6.2's endpoint: `patch_agent_url` in this folder's `terraform.tfvars`, the URL
of the tunnel in front of the presenter's `uv run patch-agent` (D-070). The connection's username
and password, `workshop`, are in its SQL text, as in the lab, so the Console shows them:
`patch-agent` checks neither.

Do the [checks before either setup](../README.md#before-either-setup) first: the
[Global key](../README.md#2-get-an-organizationadmin-global-api-key),
the [user](../README.md#3-check-that-everyone-is-a-user-in-your-organization),
[quotas](../README.md#4-check-your-quotas) and [region](../README.md#5-check-the-region).

## Building it

1. **Start the patch agent and its tunnel** on the presenter's laptop: `uv run patch-agent
   --public-url <tunnel URL>`, as in lab 6.2. Keep both running while `data-gen` runs: Flink
   fetches the patch agent's card on every call to the security agent, so without them every
   critical finding's decision fails, `DISMISS` ones included.
2. **Write `terraform.tfvars`** in this folder (gitignored):

    ```bash
    cd terraform/demo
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

    The plan adds **4**: the environment, the presenter's binding, the cluster and the pool.
    The saved plan holds your API secret in plain text, hence the `rm`.
4. **Create the statements**, the solution included, from the repository root:

    ```bash
    uv run create-statements --tfvars terraform/demo/terraform.tfvars --with-solution
    ```

    It reads the Global key, `environment_name` and `patch_agent_url` from the file, and
    creates the statements one at a time, in order. If one fails, it stops and prints Flink's
    reason; fix that and run the same command again. When the cause was passing (lab 6.2's A2A
    endpoint not answering yet, say), add `--retry` to tick which FAILED statements to create
    again: arrows move, space ticks, enter retries.
5. **The presenter** runs `uv run deploy --environment <environment_name>` (the line
   `terraform output -raw demo` prints), then `uv run data-gen --presenter` and
   `uv run dashboard --demo`, as in the walkthrough. `--environment` skips the "Which
   environment?" prompt: an OrganizationAdmin sees every environment.
6. **Optional, Langfuse.** With a tunnel in front of the presenter's local Langfuse
   (`cloudflared tunnel --url http://localhost:3000 --protocol http2`) and a key pair from its
   project in `langfuse/keys.env` (the README's "Running Langfuse locally"), `uv run langfuse --url
   <tunnel URL> --env-file langfuse/keys.env` creates `agent_logs_otlp`, the INSERT that fills it from `agent_logs`, and the `langfuse-sink`
   connector (D-132): one more statement `RUNNING`. `uv run langfuse --off` deletes the connector
   and the INSERT.

`confluent flink statement list` then shows the labs' `INSERT`s (5.2's router among them) and the
progress `INSERT` `RUNNING`, and every other statement `COMPLETED`.

**Only on empty output topics.** Run `create-statements --with-solution` only on a new environment, or
right after `uv run reset --all`. Over output topics that
already hold rows, every replayed row of the seven append tables would be written a second time;
the four decision tables are upsert tables, so a replayed decision overwrites the old one
(D-076), but the agents are still called again for it. Every lab `INSERT` reads from the
earliest offset (D-071):
- 2.2, 2.5 and 6.1 replay their sources, up to the 24 hours the topics keep, and so do the two
  classifier `INSERT`s of 5.1 on `support_tickets`;
- the router and the other agents' `INSERT`s replay what those write, so the order
  `create-statements` starts them in (each once the one before is running, not once it has
  caught up) doesn't matter.

Over source data `data-gen` has already written, the agents call the model for every replayed
anomaly, ticket and critical finding, and the security agent calls the patch agent for the ones
it patches, before they reach the live data and the dashboard catches up.

## Starting the demo over

1. Run `uv run reset --all --keep-source` (D-127). It stops every running statement, the
   progress `INSERT` among them, deletes every statement that names a lab agent, tool or
   connection, the completed `CREATE`s included, drops the six agents, then lab 6.2's tool and
   connection, and empties the output topics, `progress`, `agent_logs` and `agent_logs_otlp` if it
   exists. It keeps the sources and the generator's state, so `data-gen` can keep running.
2. Check that the patch agent and its tunnel are still running. If the tunnel's URL has
   changed, put the new one in `terraform.tfvars` as `patch_agent_url`.
3. Run the same command as in [Building it](#building-it):

    ```bash
    uv run create-statements --tfvars terraform/demo/terraform.tfvars --with-solution
    ```

    It skips the platform's statements that are still there, starts the progress `INSERT`
    again and creates the solution's twenty statements again. The agents then replay up to 24 hours of the
    sources through the model, and the patch agent, before the dashboard catches up.

To empty the sources too, stop `data-gen`, run `uv run reset --all` instead of step 1, then steps
2 and 3, then start `data-gen --presenter` again.

A lab's changed SQL, or a new tunnel URL, needs no reset: change the file, or `patch_agent_url`
in `terraform.tfvars`, and run the same `create-statements` command again. It deletes and
recreates a changed `INSERT`, which writes its output topic's rows a second time (a decision
table's are overwritten, but the agent is called again for every one). A changed or failed
`CREATE AGENT`, `CREATE TOOL` or `CREATE CONNECTION` is rebuilt (D-126), since its object still
exists and `ALTER CONNECTION` can't change an endpoint: the statements after it that use the
object go first (for the connection: the tool, the security agent and the code-security
`INSERT`), then the objects are dropped, then the run creates them all again. Nothing else is
touched. So if you ran `create-statements` before the tunnel was up, start the tunnel, put its
URL in `terraform.tfvars` and run the command again.

## Tearing it down

```bash
terraform destroy
```

It deletes the pool, which stops the statements running on it, then the environment with what
is in it. Whether the stopped statements go with the environment is not checked live; Confluent
deletes terminal statements after 30 days.

Until then, the demo's statements keep running, and its agents call the model, and the
security agent the patch agent, while `data-gen` runs.

<details>
<summary>Reference</summary>

### Cost

A Standard Kafka cluster and Flink compute (CFUs on demand, up to `flink_max_cfu`), from the
apply to the destroy, with the labs' `INSERT`s and the progress `INSERT` running all the time.
The agents' model calls follow `data-gen`, at the rates in [Cost](../README.md#cost).

### Terraform state

Local, `terraform.tfstate` in this folder, apart from shared-env's. **It holds your
Global key's secret in plain text.** Protect it like the key ([Terraform state](../README.md#terraform-state)).

### Files

| File | Purpose |
|---|---|
| `versions.tf` / `providers.tf` | The shared-env root's version pins; the Confluent provider configured with your Global key |
| `variables.tf` | Key/secret, `environment_name`, `presenter_email`, `patch_agent_url` (read by `create-statements --with-solution`; no resource uses it) and their validations, `region`, `flink_max_cfu` |
| `main.tf` | The presenter's user lookup, the environment, the presenter's EnvironmentAdmin binding, and `../modules/workshop_stack` |
| `outputs.tf` | The `demo` block: the environment, the patch agent's endpoint, the `create-statements` command and the presenter's deploy command |
| `terraform.tfvars.example` | The inputs, to copy to `terraform.tfvars` (gitignored) |
| `tests/` | Offline `terraform test` checks (every provider mocked) |

The statements are the repository's `sql/` files, which `uv run create-statements`
(`scripts/create_statements.py`) sends.

</details>
