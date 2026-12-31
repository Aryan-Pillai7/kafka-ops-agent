<div align="center">

<img src="src/kafka_ops/web/icon.svg" width="72" alt="">

# kafka-ops-agent

**An AI agent that finds out why your Kafka cluster is unhealthy,<br>cites the runbook step, and changes nothing until you approve it.**

[![CI](https://img.shields.io/github/actions/workflow/status/Aryan-Pillai7/kafka-ops-agent/ci.yml?branch=main&event=push&style=flat-square&label=CI)](https://github.com/Aryan-Pillai7/kafka-ops-agent/actions/workflows/ci.yml)
![Python 3.11+](https://img.shields.io/badge/Python_3.11+-3776AB?style=flat-square&logo=python&logoColor=white)
![LangGraph](https://img.shields.io/badge/LangGraph-1C3C3C?style=flat-square&logo=langgraph&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![Prometheus](https://img.shields.io/badge/Prometheus-E6522C?style=flat-square&logo=prometheus&logoColor=white)
![pgvector](https://img.shields.io/badge/pgvector-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?style=flat-square&logo=fastapi&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat-square&logo=docker&logoColor=white)

[Quick start](#quick-start) · [How it works](#how-it-works) · [Results](#results) · [API](#api) · [Plan](docs/PLAN.md)

<a href="docs/brag.mp4"><img alt="A 21 second film. Kafka falls behind, the agent is asked why, it shows its evidence and the runbook steps, waits for Approve, and then adds the partitions. It found 18 of 20 root causes." src="docs/images/brag.gif" width="860"></a>

<sub>The real chat page with example data. [Watch it with sound](docs/brag.mp4).</sub>

</div>

## Why

When Kafka misbehaves, you jump between dashboards, settings and runbooks until something fits. This agent does that round for you, shows what it measured, and leaves the decision with you.

| | |
|---|---|
| 🔎 **Finds the cause** | Consumer lag, under-replicated partitions and full disks, traced to one of eight causes |
| 📖 **Shows its sources** | Cites steps from 40 runbook pages, and may only cite steps that it found |
| 🔒 **Safe by design** | The model has no tool that writes. A fix runs once, after a person approves it |
| 🧪 **Tested on real faults** | CI breaks a live 3-broker cluster in 20 ways and checks every answer |
| 🗂️ **Keeps a record** | Every question, tool call and decision is kept in PostgreSQL |
| 💸 **Free to run** | Works offline without a key, or with the free tier of Gemini |

## Quick start

You need Docker Desktop and Python 3.11 or newer.

**Windows:** run `start.bat`. The chat page opens at http://localhost:8000.

**Linux and macOS:**

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
docker compose up -d --wait
kafka-ops ready && kafka-ops index
kafka-ops serve
```

Now break something in a second terminal, and ask the agent what is wrong. On Windows, run `.venv\Scripts\activate` there first.

```bash
kafka-ops fault too_few_partitions   # or broker_down, stuck_partition, no_retention_limit, ...
kafka-ops reset                      # undo it
```

<details>
<summary><b>Use Gemini</b></summary>

Set a key from Google AI Studio, and the agent picks it by itself:

```bash
pip install -e ".[gemini]"
export GEMINI_API_KEY=...            # Windows cmd: set GEMINI_API_KEY=...
kafka-ops serve
```

</details>

<details>
<summary><b>Space, memory and removing it</b></summary>

It needs about 2 GB of disk (1.4 GB of images) and 1 GB of memory. The brokers keep their data in memory, so a disk fault never fills your own disk. To remove everything, run `docker compose down -v --rmi all` and delete the folder.

</details>

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/architecture-dark.svg">
  <img alt="You ask a question. The agent thinks with Gemini or offline rules, and reads Prometheus, the Kafka admin API and the runbooks. A check sends a bad diagnosis back. A valid fix waits for your decision, and only then changes the cluster. Every step is kept in SQL." src="docs/images/architecture-light.svg" width="1000">
</picture>

The agent is a [LangGraph](src/kafka_ops/agent.py) graph. It stops at your decision and is saved in PostgreSQL, so it can wait through a restart.

<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/chat-dark.png">
  <img alt="The chat page shows that a topic has too few partitions, with the evidence, four runbook steps and a proposed fix that waits for Approve or Reject" src="docs/images/chat-light.png" width="820">
</picture>

<sub>A diagnosis with example data: the evidence, the runbook steps, and a fix that waits.</sub>

</div>

**Why a fix is safe**

- **It is not a tool.** The model can only describe a fix. The code that applies it runs after an approval.
- **It is checked twice**, when it is proposed and again when it is approved. If the cluster changed in between, nothing happens.
- **It runs once**, even if two people decide at the same time.
- **It is limited** to adding partitions, restarting a listed consumer, limiting retention or removing a throttle.

> [!WARNING]
> The API has no login. It only listens on your own computer, so do not expose it as it is.

<details>
<summary><b>Where to find what in the code</b></summary>

| Part | Code |
|---|---|
| The graph | [`agent.py`](src/kafka_ops/agent.py) |
| Tools that read | [`tools.py`](src/kafka_ops/tools.py), [`cluster.py`](src/kafka_ops/cluster.py) |
| Runbook search | [`runbooks.py`](src/kafka_ops/runbooks.py) |
| Fixes | [`actions.py`](src/kafka_ops/actions.py) |
| Gemini and the offline model | [`models.py`](src/kafka_ops/models.py), [`offline.py`](src/kafka_ops/offline.py) |
| API, chat page and history | [`api.py`](src/kafka_ops/api.py), [`web/`](src/kafka_ops/web), [`history.py`](src/kafka_ops/history.py) |
| Fault injection and evaluation | [`lab/`](src/kafka_ops/lab) |

</details>

## Results

`kafka-ops eval` injects 20 faults into the live cluster, asks the same neutral question each time and compares the answer with the real cause.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/results-dark.svg">
  <img alt="Gemini found 18 of 20 root causes. It missed one of two hot partitions and one of two stuck partitions, and found all others." src="docs/images/results-light.svg" width="1000">
</picture>

- **Gemini** is one complete run on the free tier, on 31 December 2026. Both mistakes were consumer lag: it called a hot partition and a stuck partition a slow consumer. Answers vary a little between runs. An earlier run stopped after 19 faults, because a broker did not start again, with 17 right.
- **The offline rules** find 20 of 20, but they were written for these same faults. Their score shows that the cluster, metrics, tools, search and checks work together. It says nothing about how well an AI model diagnoses.
- The time starts when the metrics already show the fault. For lag, the group or its topic counts as the right target.

Every answer is in [`evals/`](evals).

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
