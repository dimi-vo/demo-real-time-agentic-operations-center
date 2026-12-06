# Confluent Intelligence: Self-Healing IT

<https://github.com/user-attachments/assets/44a9833c-cb96-472e-8362-e2ebcc6c6296>

## Before the hackathon

You need [uv](https://docs.astral.sh/uv/getting-started/installation/) and the
[Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html). Then, from this repository:

```bash
# 1. Sign in and check you can see the workshop environment
confluent login
confluent env list

# 2. Mint your API keys and write your credential card (credentials.env)
uv run deploy

# 3. Check your setup
uv run validate-setup
```

Step 3 should print:

```json
{"status":"OK","details":"If you can read this you are ready for the hackathon"}
```

```bash
# 4. Check the frontend works too
uv run ops-wall --validate-setup
```

## During the hackathon

Pick your use case and work through its exercises on the
[team pages](https://dimi-vo.github.io/demo-real-time-agentic-operations-center/site/).

```bash
# See your agent's wrong decisions: what it was given, what it answered, what was expected
uv run debug-agent --use-case web-gateway   # or payments, checkout, code-security
```

It lists the newest 10 problems of the last hour: wrong answers, false alarms and anomalies with
no decision. `--all` adds the right ones; `--correct`, `--wrong` and `--false-alarm` show only
those, and combine (`--correct --false-alarm`); `--limit` and `--minutes` change how many and how
far back.
