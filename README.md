# kafka-ops-agent

[![CI](https://github.com/Aryan-Pillai7/kafka-ops-agent/actions/workflows/ci.yml/badge.svg)](https://github.com/Aryan-Pillai7/kafka-ops-agent/actions/workflows/ci.yml)

**A LangGraph agent that finds out why a Kafka cluster is unhealthy, cites the runbook step behind its answer, and changes nothing until you approve it.**

<a href="docs/brag.mp4"><img alt="A 21 second film. Kafka falls behind, the agent is asked why, it shows its evidence and the runbook steps, waits for Approve, and then adds the partitions. It found 18 of 20 root causes." src="docs/images/brag.gif" width="800"></a>

<sub>The real chat page with example data. [Watch it with sound](docs/brag.mp4).</sub>

## What it does

- Diagnoses consumer lag, under-replicated partitions and broker disk pressure on a real 3-broker cluster in Docker
- Reads metrics from Prometheus, settings from the Kafka admin API, and CPU, memory and disk of the Linux host
- Searches 40 runbook pages with pgvector, and may only cite steps that it found
- Proposes one of four fixes, and waits for a person. The model has no tool that writes
- Keeps every question, tool call, diagnosis and decision in PostgreSQL

## Quick start

You need Docker Desktop and Python 3.11 or newer. No account or key is needed.

**Windows:** run `start.bat`. The chat page opens at http://localhost:8000.

**Linux and macOS:**

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
docker compose up -d --wait
kafka-ops ready && kafka-ops index
kafka-ops serve
```

Then break something in a second terminal, and ask the agent what is wrong. On Windows, run `.venv\Scripts\activate` there first.

```bash
kafka-ops fault too_few_partitions   # or broker_down, stuck_partition, no_retention_limit, ...
kafka-ops reset                      # undo it
```

It needs about 2 GB of disk (1.4 GB of images) and 1 GB of memory. To remove everything, run `docker compose down -v --rmi all` and delete the folder.

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/chat-dark.png">
  <img alt="The chat page shows that a topic has too few partitions, with the evidence, four runbook steps and a proposed fix that waits for Approve or Reject" src="docs/images/chat-light.png" width="760">
</picture>

<sub>The chat page with example data.</sub>

```mermaid
flowchart LR
    You -->|question| Think
    Think <-->|read-only tools| Read
    Read --- Sources[Prometheus<br>Kafka admin API<br>Linux host<br>Runbooks]
    Think -->|diagnosis| Check
    Check -->|wrong citation or<br>impossible fix| Think
    Check -->|valid fix| Approve{You decide}
    Approve -->|yes| Fix
    Approve -->|no| End[Nothing changes]
```

| Part | Code |
|---|---|
| The graph | [`agent.py`](src/kafka_ops/agent.py) |
| Tools that read | [`tools.py`](src/kafka_ops/tools.py), [`cluster.py`](src/kafka_ops/cluster.py) |
| Runbook search | [`runbooks.py`](src/kafka_ops/runbooks.py) |
| Fixes | [`actions.py`](src/kafka_ops/actions.py) |
| Gemini and the offline model | [`models.py`](src/kafka_ops/models.py), [`offline.py`](src/kafka_ops/offline.py) |
| API, chat page and history | [`api.py`](src/kafka_ops/api.py), [`web/`](src/kafka_ops/web), [`history.py`](src/kafka_ops/history.py) |
| Fault injection and evaluation | [`lab/`](src/kafka_ops/lab) |

### Why a fix is safe

- **It is not a tool.** The model can only describe a fix. The code that applies it runs after an approval.
- **It is checked twice.** Once when it is proposed, and again when it is approved. If the cluster changed in between, nothing happens.
- **It runs once.** The first decision counts, even if two arrive at the same time.
- **It is limited.** Only add partitions, restart a listed consumer, limit retention or remove a throttle.
- **It survives a restart.** The graph is saved in PostgreSQL while it waits.

The API has no login. It only listens on your own computer, so do not expose it as it is.

## Results

`kafka-ops eval` injects 20 faults into the live cluster, asks the same neutral question each time and compares the answer with the real cause.

| Model | Root cause | Right runbook page | Average time to a diagnosis |
|---|---|---|---|
| `gemini-3.5-flash-lite` | 18 of 20 | 18 of 20 | 9.9 s |
| Offline rules | 20 of 20 | 20 of 20 | 0.1 s |

- **Gemini** is one complete run on the free tier, on 31 December 2026. Both mistakes were consumer lag: it called a hot partition and a stuck partition a slow consumer. Answers vary a little between runs. An earlier run stopped after 19 faults, because a broker did not start again, with 17 right.
- **The offline rules** were written for these same faults. Their score shows that the cluster, metrics, tools, search and checks work together. It says nothing about how well an AI model diagnoses.
- The time starts when the metrics already show the fault. For lag, the group or its topic counts as the right target.

Every answer is in [`evals/`](evals).

To use Gemini, set a key from Google AI Studio. The agent then picks it by itself:

```bash
pip install -e ".[gemini]"
export GEMINI_API_KEY=...            # Windows cmd: set GEMINI_API_KEY=...
kafka-ops serve                      # or: kafka-ops eval
```

A complete evaluation makes about 100 requests. On the free tier that is too many for `gemini-3.8-flash`, which allows 20 a day. GitHub Actions can also run it: add the key as the secret `GEMINI_API_KEY`, then start the CI workflow by hand.

## Tests

`python -m pytest` checks the approval and citation rules, and then the whole system: it breaks the cluster, asks through the API, approves the fix and waits until the cluster has recovered. GitHub Actions runs this and the 20 faults on every push. On Windows, `check.bat` does the same.

## API

| Request | What it does |
|---|---|
| `POST /api/incidents` | Ask a question and get the diagnosis |
| `GET /api/incidents` | The newest 50 incidents |
| `GET /api/incidents/{id}` | One incident with every tool call |
| `POST /api/incidents/{id}/decision` | Approve or reject the fix |
| `GET /api/runbooks/{page}` | A runbook page |
| `GET /api/cluster` | The state of the cluster now |

Interactive documentation is at `/docs`. The reasons behind the design are in the [plan](docs/PLAN.md).
