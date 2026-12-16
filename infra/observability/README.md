# CP6 observability

Load `compose.cp6.yaml` after `compose.cp5.yaml` with the `core`, `data`, `cp4`, `cp5`, and `cp6` profiles. The full stack uses the existing Langfuse database in Postgres and the existing `langfuse` bucket in MinIO.

Set the CP6 variables through the same Compose environment used for preceding checkpoints. The Langfuse project and initial user are seeded on first startup.

| Variable | Purpose |
| --- | --- |
| `CLICKHOUSE_PASSWORD` | Langfuse ClickHouse account |
| `LANGFUSE_REDIS_PASSWORD` | Redis authentication |
| `LANGFUSE_SALT`, `LANGFUSE_NEXTAUTH_SECRET` | Langfuse API-key hashing and UI sessions |
| `LANGFUSE_ENCRYPTION_KEY` | Langfuse encryption key, 64 hex characters |
| `LANGFUSE_PUBLIC_KEY`, `LANGFUSE_SECRET_KEY` | Project keys with `pk-lf-` and `sk-lf-` prefixes |
| `LANGFUSE_INIT_USER_PASSWORD` | Initial Langfuse UI password |
| `LANGFUSE_INIT_USER_EMAIL` | Optional initial Langfuse UI email, defaults to `admin@example.test` |
| `GRAFANA_ADMIN_PASSWORD` | Grafana password for user `admin` |

## Check CP6

1. Open [Prometheus targets](http://127.0.0.1:28106/targets) and confirm all ten targets are up. Open [rules](http://127.0.0.1:28106/rules) and confirm the CP6 recordings and alerts have loaded.
2. Run the CP5 chat, sandbox and viewer tool-denial cases. Give Prometheus at least two 10-second scrapes around the test traffic. Open the [Grafana dashboard](http://127.0.0.1:28105/d/day28-observability) and review target health, chat and proxy latency, spend, tokens, Gold publication, CDC lag, tools, sandbox outcomes, and alert state. Gold version and CDC lag are sampled at publication. A fresh stack needs a Gold publication for its age panel.
3. Open [Langfuse](http://127.0.0.1:28109), select Capstone, and look for an `agent-chat` trace in the `<user>:<thread>` session and child tool spans. Confirm LiteLLM emitted a separate `litellm-acompletion` trace. Trace events carry names, timing, status, and agent session identity.
4. Stop `pipeline` using the complete Compose project. On the [alerts page](http://127.0.0.1:28106/alerts), `ScrapeDown` fires after one minute of failed scrapes. `PipelineStalled` checks for a bronze success within 15 minutes and fires one minute after the heartbeat becomes stale. It gives a new target 15 minutes to record its first heartbeat. Restart `pipeline` and confirm both clear after successful scrapes and the next successful bronze run.
