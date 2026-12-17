# Confluent Intelligence: Self-Healing IT

<img width="1428" height="582" alt="image" src="https://github.com/user-attachments/assets/ad1d03b8-dbf9-47a8-99fd-afc1c9beba00" />
<img width="1403" height="640" alt="image" src="https://github.com/user-attachments/assets/0dd5c3a5-e455-4ff6-951d-4886ebace910" />
<img width="1400" height="524" alt="image" src="https://github.com/user-attachments/assets/5fb3c48a-228c-4717-888b-230a92b36185" />

- [I am taking part in the hackathon](#taking-part-in-the-hackathon)
- [I am preparing the hackathon environment](#preparing-the-hackathon-environment)
- [I want to just run the demo](#running-the-demo)

## Taking part in the hackathon

Install

- [uv](https://docs.astral.sh/uv/getting-started/installation/)
- [Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html).

### First

```bash
confluent login
uv run deploy                     # mints your keys, writes credentials.env
```

### (Optional)

Run your own dashboard

```bash
uv run dashboard
```

### During

- Go to [confluent.cloud](https://confluent.cloud/home) and open a workspace in your team's pool, `<team>-pool`.
- Read the exercise: [team pages](https://dimi-vo.github.io/demo-real-time-agentic-operations-center/site/).
- Inspect your agent's decisions:

    ```bash
    uv run debug-agent --use-case <use-case>   # [web-gateway|payments|checkout|code-security]
    ```

  `--all`, `--correct`, `--wrong`, `--false-alarm`, `--limit`, `--minutes` filter it.
- To reset your progress, first stop your statements, then `uv run reset --use-case <use case>`.

## Preparing the hackathon environment

Needs uv, the Confluent CLI, Terraform ≥ 1.3, and a tunnel tool.

### Before

1. [Checks](#checks).

2. Configure:

    ```bash
    cd terraform/shared-env
    cp terraform.tfvars.example terraform.tfvars
    ```

   Fill in the Global key, `environment_name`, `presenter_email` and `patch_agent_url` (the
   tunnel URL, no trailing slash).
3. Apply:

    ```bash
    terraform init
    terraform plan -out=terraform.tfplan
    terraform apply terraform.tfplan
    ```

4. Create the statements

    ```bash
    uv run create-statements --tfvars terraform/shared-env/terraform.tfvars
    ```

5. Run it:

    ```bash
    uv run deploy
    uv run data-gen --presenter
    uv run dashboard
    ```

6. If the code-security team does not create their own LangGraph, start the patch agent behind a tunnel, and keep both running. Share the URL with the team

    ```bash
    cloudflared tunnel --url http://localhost:8001 --protocol http2
    uv run patch-agent --public-url <tunnel URL>
    ```

7. Optional: send the agents' logs to your local Langfuse. Create a key pair under the Langfuse
   project's Settings → API Keys and put it in `langfuse.env` (gitignored):

    ```bash
    LANGFUSE_PUBLIC_KEY=pk-lf-...
    LANGFUSE_SECRET_KEY=sk-lf-...
    ```

   Then keep the tunnel running:

    ```bash
    cloudflared tunnel --url http://localhost:3000 --protocol http2
    uv run langfuse --url <tunnel URL> --env-file langfuse.env
    ```

### Cleaning up

`uv run langfuse --off` if Langfuse is on, then `terraform destroy` in `terraform/shared-env`.

## Running the demo

Needs uv, the Confluent CLI, Terraform ≥ 1.3, and a tunnel tool.

### Build

1. [Checks](#checks).

2. Run the local LangGraph agent and expose it via a tunnel

    ```bash
    cloudflared tunnel --url http://localhost:8001 --protocol http2
    uv run patch-agent --public-url <tunnel URL>
    ```

3. Configure:

    ```bash
    cd terraform/demo
    cp terraform.tfvars.example terraform.tfvars
    ```

   Fill in the Global key, `environment_name`, `presenter_email` and `patch_agent_url` (the tunnel URL, no
   trailing slash).

4. Apply:

    ```bash
    terraform init
    terraform plan -out=terraform.tfplan
    terraform apply terraform.tfplan
    ```

5. Create the statements

    ```bash
    uv run create-statements --tfvars terraform/demo/terraform.tfvars --with-solution
    ```

6. Run the data generation and start the dashboard

```bash
uv run deploy
uv run data-gen --presenter # leave this running
uv run dashboard            # leave this running
```

7. Optional: send the agents' logs to your local Langfuse. Create a key pair under the Langfuse
   project's Settings → API Keys and put it in `langfuse.env` (gitignored):

    ```bash
    LANGFUSE_PUBLIC_KEY=pk-lf-...
    LANGFUSE_SECRET_KEY=sk-lf-...
    ```

   Then keep the tunnel running:

    ```bash
    cloudflared tunnel --url http://localhost:3000 --protocol http2
    uv run langfuse --url <tunnel URL> --env-file langfuse.env
    ```

### Start over

```bash
uv run reset --all --keep-source
uv run create-statements --tfvars terraform/demo/terraform.tfvars --with-solution
```

New tunnel URL? Update `patch_agent_url` first. Langfuse on? Run `uv run langfuse --url <tunnel URL> --env-file
langfuse.env` again: the reset deleted its INSERT.

### Tear down

1. Stop `data-gen`, the patch agent and the tunnels.
2. `uv run langfuse --off` if Langfuse is on: `uv run destroy` deletes the Kafka key its connector reads with.
3. `uv run destroy`.
4. `terraform destroy` in `terraform/demo`.

## Checks

Before either setup, as an OrganizationAdmin:

```bash
confluent login
confluent api-key create --resource global   # the Global key for terraform.tfvars
confluent iam user list                      # every email you'll use must be here
confluent flink region list --cloud aws      # your region must be listed
confluent rtce region list                   # here too
```
