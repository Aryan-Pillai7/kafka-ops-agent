# Plan

An agent that diagnoses Kafka problems on a real 3-broker cluster and proposes a fix, but cannot apply one by itself.

## Flow

1. **Ask.** A question arrives through the chat page or the REST API.
2. **Investigate.** The agent reads Prometheus, the Kafka admin API and Linux host stats, and searches the runbooks.
3. **Diagnose.** It names a cause, a target, the evidence and the runbook steps. A diagnosis with a step it never read is sent back.
4. **Wait.** If there is a safe fix, the graph stops and saves its state. Nothing has changed yet.
5. **Fix.** After a yes, the fix is checked against the live cluster again and applied once.
6. **Remember.** The question, every tool call, the diagnosis and the decision are kept in SQL.

## Decisions

| Question | Choice | Why |
|---|---|---|
| Which Kafka image? | `apache/kafka-native`, one image for 3 brokers | About 60 MB to download and little memory, so it fits a laptop |
| Where do brokers store data? | A small volume in memory for each broker | Disk pressure is real, and the computer's own disk is never filled |
| Where do vectors and history go? | One PostgreSQL container with pgvector | One database for runbooks, incidents and graph checkpoints |
| Which embeddings? | `bge-small-en-v1.5` through ONNX | Runs on a CPU without PyTorch |
| Which model? | Gemini, or an offline model that follows fixed rules | Tests and the demo need no key or account |
| How is a write kept out? | Fixes are not tools. The model can only propose one | A prompt cannot unlock something the model was never given |
| How is it measured? | 20 faults injected into the live cluster | A made-up metric would only test the test |

## Faults

| Problem | Causes the agent tells apart |
|---|---|
| Consumer lag | consumer down, slow consumer, too few partitions, hot partition, stuck partition |
| Under-replicated partitions | broker down, replication throttle left behind |
| Broker disk pressure | topic without a retention limit |

## Steps

1. Plan, repo, README and the cluster
2. Tools, runbooks, search and the agent
3. Approval, API, chat page, fault lab, evaluation and system tests
