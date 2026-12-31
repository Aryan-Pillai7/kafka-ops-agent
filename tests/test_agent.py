# The safety rules of the agent, checked without Docker or a database.

import json
from types import SimpleNamespace

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langgraph.checkpoint.memory import InMemorySaver

from kafka_ops import runbooks
from kafka_ops.actions import Actions
from kafka_ops.agent import Agent
from kafka_ops.lab.faults import FAULTS, PAGES
from kafka_ops.offline import OfflineModel


class Cluster:
    """One lagging group with 3 members on a topic with 1 partition."""

    partitions = 1

    def overview(self):
        return {
            "brokers_expected": [1, 2, 3],
            "brokers_up": [1, 2, 3],
            "under_replicated_partitions": {},
            "lag": [{"group": "payments-service", "topic": "payments", "messages": 900}],
            "disk_used_percent": {"broker 1": 5.0},
            "warnings": [],
        }

    def group_details(self, name):
        row = {"topic": "payments", "partition": 0, "lag": 900}
        row |= {"produced_per_second": 60.0, "consumed_per_second": 25.0}
        return {"group": name, "state": "STABLE", "members": 3, "members_with_work": 1, "partitions": [row]}

    def topic(self, name):
        return SimpleNamespace(partitions=dict.fromkeys(range(self.partitions)))


class Books:
    def search(self, problem):
        return [{"step": "RB-03.1", "title": "Too few partitions", "text": "Count the members."}]


class Fixes(Actions):
    """The real checks, but the change itself only counts."""

    done = 0

    def _do_add_partitions(self, topic, total):
        self.done += 1
        return f"{topic} now has {total} partitions"


class Script(BaseChatModel):
    """A model that makes the given calls, one in each turn."""

    calls: list

    @property
    def _llm_type(self):
        return "script"

    def bind_tools(self, tools, **_):
        return self

    def _generate(self, messages, **_):
        name, arguments = self.calls.pop(0)
        message = AIMessage("", tool_calls=[{"name": name, "args": arguments, "id": str(len(self.calls))}])
        return ChatResult(generations=[ChatGeneration(message=message)])


def make(model):
    cluster = Cluster()
    fixes = Fixes(cluster)
    return Agent(model, cluster, Books(), fixes, InMemorySaver()), fixes, cluster


def test_a_fix_needs_approval_and_an_unchanged_cluster():
    agent, fixes, _ = make(OfflineModel())
    for incident, approved, status, done in (("a", False, "rejected", 0), ("b", True, "fixed", 1)):
        state = agent.ask(incident, "Why is payments slow?")
        assert state["diagnosis"]["cause"] == "too_few_partitions"
        assert state["plan"]["title"] == "Raise payments from 1 to 3 partitions"
        assert state["status"] == "waiting"
        assert fixes.done == 0
        assert agent.decide(incident, approved, "Aryan")["status"] == status
        assert fixes.done == done

    agent, fixes, cluster = make(OfflineModel())
    agent.ask("c", "Why is payments slow?")
    cluster.partitions = 2  # Somebody else changed it in the meantime
    state = agent.decide("c", True, "Aryan")
    assert (state["status"], fixes.done) == ("failed", 0)


def test_a_model_cannot_invent_steps_tools_or_fixes():
    good = {
        "cause": "too_few_partitions",
        "target": "payments-service",
        "summary": "Two consumers are idle.",
        "evidence": ["Members: 3, partitions: 1"],
        "citations": ["RB-03.1"],
        "fix": {"action": "add_partitions", "target": "payments", "value": 3},
    }
    agent, fixes, _ = make(
        Script(
            calls=[
                ("delete_topic", {"topic": "payments"}),
                ("check_consumer_group", {}),
                ("submit_diagnosis", good),  # The step was not searched for yet
                ("search_runbooks", {"problem": "idle consumers"}),
                ("submit_diagnosis", good | {"fix": good["fix"] | {"value": 5000}}),
                ("submit_diagnosis", good | {"fix": {"action": "delete_topic", "target": "payments"}}),
                ("submit_diagnosis", good),
            ]
        )
    )
    state = agent.ask("a", "What is wrong?")
    answers = [json.loads(m.content) for m in state["messages"] if isinstance(m, ToolMessage)]
    assert "no tool delete_topic" in answers[0]["error"]
    assert "Wrong arguments" in answers[1]["error"]
    assert "RB-03.1" in answers[2]["problems"][0]
    assert "from 2 to 50" in answers[4]["problems"][0]
    assert answers[5]["problems"][0].startswith("fix.action")
    assert answers[6] == {"accepted": True, "problems": []}
    assert state["status"] == "waiting"
    assert fixes.done == 0


def test_the_runbooks_cover_every_fault():
    pages = {page.id: page for page in runbooks.load()}
    assert len(pages) == 40
    assert all(page.about and len(page.steps) >= 3 for page in pages.values())
    assert len(FAULTS) == 20
    assert {fault.cause for fault in FAULTS} == set(PAGES)
    assert set(PAGES.values()) <= set(pages)
