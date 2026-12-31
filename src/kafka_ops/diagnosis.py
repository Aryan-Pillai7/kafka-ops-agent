# What the agent has to hand in, and what it is checked against.

from typing import Literal

from pydantic import BaseModel, Field

CAUSES = {
    "consumer_down": "The consumer is not running",
    "slow_consumer": "The consumer is too slow",
    "too_few_partitions": "The topic has too few partitions for its consumers",
    "hot_partition": "One partition gets most of the messages",
    "stuck_partition": "One partition is stuck on a message",
    "broker_down": "A broker is down",
    "replication_throttled": "A replication throttle was left behind",
    "no_retention_limit": "A topic without a retention limit is filling the disk",
    "healthy": "No problem found",
    "unknown": "The cause is not clear",
}


class Fix(BaseModel):
    action: Literal["add_partitions", "restart_consumer", "set_retention", "remove_throttle"]
    target: str = Field(description="Topic name, or the consumer group for restart_consumer")
    value: int | None = Field(
        None,
        description="add_partitions: the new total. set_retention: the bytes to keep for each partition",
    )


class Diagnosis(BaseModel):
    """Hand in the result. Call this once, when the evidence is clear."""

    cause: Literal[tuple(CAUSES)]
    target: str = Field(description="The group, the topic, or 'broker N' that has the problem")
    summary: str = Field(description="What is wrong and why, in two or three plain sentences")
    evidence: list[str] = Field(description="The measured values that show it, one in each line")
    citations: list[str] = Field(description="IDs of runbook steps you found, such as RB-10.1")
    fix: Fix | None = Field(None, description="Only if one of the listed actions solves the cause")


def problems(diagnosis, seen):
    """Reasons to send a diagnosis back. `seen` holds the runbook steps that the search returned."""
    found = []
    if diagnosis.cause not in ("healthy", "unknown") and not diagnosis.citations:
        found.append("Cite at least one runbook step. Use search_runbooks to find it.")
    if missing := [step for step in diagnosis.citations if step not in seen]:
        found.append(f"These steps were not in your search results: {', '.join(missing)}.")
    if diagnosis.cause != "healthy" and not diagnosis.evidence:
        found.append("Give the measured values that show the cause.")
    if diagnosis.fix and diagnosis.cause in ("healthy", "unknown"):
        found.append("Do not propose a fix without a known cause.")
    return found
