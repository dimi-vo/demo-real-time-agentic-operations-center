# Streamhouse x Autonomous IT

**A Streamhouse implementation in the context of Autonomous IT.**

Service metrics are produced to Confluent Cloud. You do anomaly detection and remediation in **real-time**.

_**What** does this repo do? (high level)_
- Stream data to Confluent Cloud, Flink performs anomaly detection, Agents take action to correct those anomalies.
- One of the Streaming Agents acts as the orchestrator and communicates with agents deployed in LangGraph to patch code when CVEs are detected.
- Multiple Streaming Agents cooperate to handle incidents reported in Zendesk and ServiceNow.
- Monitor agents with LangFuse. Deploy an HTTP Connector to ingest system metrics to a locally running LangFuse deployment.

_**How** to use this?_
- Run it as a demo.
- Run it as a hackathon.
  - The format has been adjusted to accommodate 3-4 teams working on a use case independently.
  - Real-Time Monitoring of each team is done with Flink.
  - tools are provided to participants to reset their progress and debug their architecture.
  - See the exercises [here](https://dimi-vo.github.io/demo-real-time-agentic-operations-center/site/)

<img width="1428" height="582" alt="image" src="https://github.com/user-attachments/assets/ad1d03b8-dbf9-47a8-99fd-afc1c9beba00" />
<img width="1403" height="640" alt="image" src="https://github.com/user-attachments/assets/0dd5c3a5-e455-4ff6-951d-4886ebace910" />
<img width="1400" height="524" alt="image" src="https://github.com/user-attachments/assets/5fb3c48a-228c-4717-888b-230a92b36185" />

- [I am taking part in the hackathon](#taking-part-in-the-hackathon)
- [I am preparing the hackathon environment](#preparing-the-hackathon-environment)
- [I want to just run the demo](#running-the-demo)

## Architecture
<details>
<summary>Simplified</summary>
<img alt="Simplified data flow" src="docs/png/data-flow-simple-light.png" />
</details>

<details>
<summary>Detailed</summary>
<img alt="Detailed data flow" src="docs/png/data-flow-light.png" />
</details>

## Do you just want to run the dashboard with dummy data?

```shell
uv run dashboard --demo --dummy
```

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

7. Optional: send the agents' logs to Langfuse. With [Langfuse running locally](#running-langfuse-locally),
   start the tunnel and keep it running:

    ```bash
    cloudflared tunnel --url http://localhost:3000 --protocol http2
    uv run langfuse --url <tunnel URL> --env-file langfuse/keys.env
    ```

### Cleaning up

`uv run langfuse --off` if Langfuse is on, then `terraform destroy` in `terraform/shared-env`. `docker compose down` in
`langfuse/` stops Langfuse.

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

To try the dashboard without Confluent Cloud, `uv run dashboard --demo --dummy` feeds it
in-process dummy data in the production format (add `--seed <n>` to replay a run).

7. Optional: send the agents' logs to Langfuse. With [Langfuse running locally](#running-langfuse-locally),
   start the tunnel and keep it running:

    ```bash
    cloudflared tunnel --url http://localhost:3000 --protocol http2
    uv run langfuse --url <tunnel URL> --env-file langfuse/keys.env
    ```

### Start over

```bash
uv run reset --all --keep-source
uv run create-statements --tfvars terraform/demo/terraform.tfvars --with-solution
```

New tunnel URL? Update `patch_agent_url` first. Langfuse on? Run `uv run langfuse --url <tunnel URL> --env-file
langfuse/keys.env` again: the reset deleted its INSERT.

### Tear down

1. Stop `data-gen`, the patch agent and the tunnels.
2. `uv run langfuse --off` if Langfuse is on: `uv run destroy` deletes the Kafka key its connector reads with.
3. `uv run destroy`.
4. `terraform destroy` in `terraform/demo`.
5. `docker compose down` in `langfuse/`, if Langfuse ran.

## Running Langfuse locally

For `uv run langfuse` (D-132): Langfuse's own Docker Compose stack, version 4.99.0, in `langfuse/` (gitignored). Needs
Docker and openssl. From the repository root:

1. Download the compose file and write its secrets:

    ```bash
    mkdir -p langfuse && cd langfuse
    curl -fsSLO https://raw.githubusercontent.com/langfuse/langfuse/v4.99.0/docker-compose.yml
    sh -c 'PG=$(openssl rand -hex 16); MINIO=$(openssl rand -hex 16); cat > .env <<EOF
    COMPOSE_PROJECT_NAME=r-taco-langfuse
    LANGFUSE_IMAGE_TAG=4.99.0
    DATABASE_URL=postgresql://postgres:$PG@postgres:5432/postgres
    POSTGRES_PASSWORD=$PG
    SALT=$(openssl rand -hex 16)
    ENCRYPTION_KEY=$(openssl rand -hex 32)
    NEXTAUTH_SECRET=$(openssl rand -hex 32)
    CLICKHOUSE_PASSWORD=$(openssl rand -hex 16)
    REDIS_AUTH=$(openssl rand -hex 16)
    MINIO_ROOT_PASSWORD=$MINIO
    LANGFUSE_S3_EVENT_UPLOAD_SECRET_ACCESS_KEY=$MINIO
    LANGFUSE_S3_MEDIA_UPLOAD_SECRET_ACCESS_KEY=$MINIO
    LANGFUSE_S3_BATCH_EXPORT_SECRET_ACCESS_KEY=$MINIO
    EOF'
    ```

2. Start it, and wait until it answers (2 to 3 minutes the first time):

    ```bash
    docker compose up -d
    sh -c 'until curl -sf http://localhost:3000/api/public/health; do sleep 5; done'
    ```

3. Open http://localhost:3000 and sign up: there is no default login. Create an organization and a project, then a key
   pair under the project's Settings → API Keys, and save it as `langfuse/keys.env`:

    ```bash
    LANGFUSE_PUBLIC_KEY=pk-lf-...
    LANGFUSE_SECRET_KEY=sk-lf-...
    ```

4. Back in the repository root, start the tunnel and `uv run langfuse` (step 7 of either setup). New tunnel URL, after
   the laptop slept say? Run `uv run langfuse --url <new URL> --env-file langfuse/keys.env` again.

`docker compose down` in `langfuse/` stops it and keeps the traces; `docker compose down -v` deletes them too.

<img width="1847" height="955" alt="image" src="https://github.com/user-attachments/assets/b03fa50e-d761-43f5-a0a1-509934c094e6" />
<img width="1848" height="958" alt="image" src="https://github.com/user-attachments/assets/9f70ba17-0c33-4fb5-a64d-3bb12a3ee12c" />
<img width="1849" height="967" alt="image" src="https://github.com/user-attachments/assets/b2294c76-de71-4a17-87b9-cddbaa566131" />

## Checks

Before either setup, as an OrganizationAdmin:

```bash
confluent login
confluent api-key create --resource global   # the Global key for terraform.tfvars
confluent iam user list                      # every email you'll use must be here
confluent flink region list --cloud aws      # your region must be listed
confluent rtce region list                   # here too
```
