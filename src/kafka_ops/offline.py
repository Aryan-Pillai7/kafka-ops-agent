# A stand-in for Gemini that follows fixed rules. It uses the same tools and the same checks as a real model,
# so the whole system can be tested and shown without a key. It only knows the causes written here.

import json
import uuid

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult

from kafka_ops import config

KEEP = 16 * 1024 * 1024

SEARCHES = {
    "consumer_down": "consumer group has no members and nothing is committed while lag grows",
    "slow_consumer": "every member has work but messages arrive faster than the consumer handles them",
    "too_few_partitions": "more consumers than partitions, idle members, lag does not fall",
    "hot_partition": "one partition receives most of the messages because of a skewed key",
    "stuck_partition": "committed offset of one partition does not move, consumer fails on the same message",
    "broker_down": "a broker is missing from the cluster and partitions are under-replicated",
    "replication_throttled": "all brokers are up but replicas stay out of sync, throttle still set",
    "no_retention_limit": "broker disk fills because a topic has retention.ms and retention.bytes of -1",
    "unknown": "cause not known, what to check first in an incident",
}


class OfflineModel(BaseChatModel):
    @property
    def _llm_type(self):
        return "offline"

    def bind_tools(self, tools, **_):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **_):
        question = next(message.content for message in messages if isinstance(message, HumanMessage))
        calls = _next(question.lower(), _results(messages))
        message = AIMessage("", tool_calls=[{"name": n, "args": a, "id": uuid.uuid4().hex} for n, a in calls])
        return ChatResult(generations=[ChatGeneration(message=message)])


def _results(messages):
    """What each tool answered, by tool name and first argument."""
    asked = {call["id"]: call for m in messages if isinstance(m, AIMessage) for call in m.tool_calls}
    results = {}
    for message in messages:
        if isinstance(message, ToolMessage):
            call = asked[message.tool_call_id]
            key = (call["name"], next(iter(call["args"].values()), None))
            results[key] = json.loads(message.content)
    return results


def _next(question, results):
    overview = results.get(("check_cluster", None))
    if overview is None:
        return [("check_cluster", {})]
    if "error" in overview:
        found = ("unknown", "cluster", "The cluster could not be read.", [overview["error"]], None)
    else:
        found = _investigate(question, overview, results)
    if isinstance(found, list):
        return found

    cause, target, summary, evidence, fix = found
    if ("submit_diagnosis", cause) in results:
        fix = None  # It was sent back, because the fix is not possible here
    steps = []
    if cause in SEARCHES:
        steps = results.get(("search_runbooks", SEARCHES[cause]))
        if steps is None:
            return [("search_runbooks", {"problem": SEARCHES[cause]})]
    # The steps of the page that matched best
    page = steps[0]["step"].split(".")[0] if steps else ""
    cited = sorted(step["step"] for step in steps if step["step"].split(".")[0] == page)
    diagnosis = {
        "cause": cause,
        "target": target,
        "summary": summary,
        "evidence": evidence,
        "citations": cited,
        "fix": fix,
    }
    return [("submit_diagnosis", diagnosis)]


def _investigate(question, overview, results):
    """Either the next tool calls, or the finding. The order follows runbook RB-40."""
    missing = sorted(set(overview["brokers_expected"]) - set(overview["brokers_up"]))
    out_of_sync = overview["under_replicated_partitions"]
    disks = overview["disk_used_percent"]
    full = [name for name, used in disks.items() if used >= config.DISK_LIMIT]
    lagging = [row for row in overview["lag"] if row["messages"] > config.LAG_LIMIT]
    if missing:
        count = sum(out_of_sync.values())
        return (
            "broker_down",
            f"broker {missing[0]}",
            f"Broker {', '.join(map(str, missing))} is not part of the cluster any more. "
            "The partitions with a replica there have fewer copies until it is back.",
            [f"Brokers up: {overview['brokers_up']}", f"Under-replicated partitions: {count}"],
            None,
        )
    if out_of_sync or full:
        details = results.get(("check_brokers", None))
        if details is None:
            return [("check_brokers", {})]
        if "error" in details:
            return "unknown", "cluster", "The brokers could not be read.", [details["error"]], None
        if out_of_sync:
            return _replication(out_of_sync, details["brokers"])
        return _disk(full[0], disks[full[0]], details["brokers"], results)
    if lagging:
        # A group that the question names comes first
        lagging.sort(key=lambda row: not (row["group"].lower() in question or row["topic"].lower() in question))
        group = lagging[0]["group"]
        details = results.get(("check_consumer_group", group))
        return [("check_consumer_group", {"group": group})] if details is None else _lag(group, details)
    if overview["warnings"]:
        return "unknown", "cluster", "Some metrics are missing.", overview["warnings"], None
    return "healthy", "cluster", "Nothing is out of its normal range.", ["All brokers are up"], None


def _replication(out_of_sync, brokers):
    topic = max(out_of_sync, key=out_of_sync.get)
    limits = [f"Broker {b['broker']}: {b['replication_throttle']}" for b in brokers if b["replication_throttle"]]
    count = f"{topic}: {out_of_sync[topic]} under-replicated partitions, all brokers up"
    if not limits:
        text = "Replicas are out of sync although all brokers are up and no throttle is set. They may be catching up."
        return "unknown", topic, text, [count], None
    text = (
        f"The replicas of {topic} cannot catch up, because a limit on replication is still set on the brokers. "
        "It usually stays behind after partitions were moved."
    )
    return "replication_throttled", topic, text, [count, *limits], {"action": "remove_throttle", "target": topic}


def _disk(name, used, brokers, results):
    held = next(b["partitions_held"] for b in brokers if name == f"broker {b['broker']}")
    unread = [topic for topic in held if ("check_topic", topic) not in results]
    if unread:
        return [("check_topic", {"topic": topic}) for topic in unread]
    topics = [results[("check_topic", topic)] for topic in held]
    endless = [
        topic
        for topic in topics
        if topic.get("settings", {}).get("retention.ms") == "-1"
        and topic["settings"].get("retention.bytes") == "-1"
        and "compact" not in topic["settings"].get("cleanup.policy", "")
    ]
    if not endless:
        return "unknown", name, "The disk is filling, but every topic has a limit.", [f"{name}: {used}%"], None
    kept = {topic["topic"]: sum(p["messages_kept"] or 0 for p in topic["partitions"]) for topic in endless}
    topic = max(kept, key=kept.get)
    return (
        "no_retention_limit",
        topic,
        f"The disk of {name} is filling up. {topic} keeps every message forever, because neither its age nor "
        "its size has a limit.",
        [
            f"Disk of {name}: {used}% used",
            f"{topic}: retention.ms=-1, retention.bytes=-1",
            f"{topic}: {kept[topic]} messages kept",
        ],
        {"action": "set_retention", "target": topic, "value": KEEP},
    )


def _lag(group, details):
    if "error" in details:
        return "unknown", group, "The group could not be read.", [details["error"]], None
    rows = details["partitions"]
    total = sum(row["lag"] for row in rows)
    made, used = (sum(row[key] or 0 for row in rows) for key in ("produced_per_second", "consumed_per_second"))
    evidence = [
        f"Lag of {group}: {total} messages",
        f"Members: {details['members']}, with work: {details['members_with_work']}, partitions: {len(rows)}",
        f"Produced: {made:.0f}/s, consumed: {used:.0f}/s",
    ]
    if details["members"] == 0:
        text = f"No consumer of {group} is running, so its messages pile up."
        return "consumer_down", group, text, evidence, {"action": "restart_consumer", "target": group}

    worst = max(rows, key=lambda row: row["lag"])
    arriving, leaving = worst["produced_per_second"] or 0, worst["consumed_per_second"] or 0
    name = f"Partition {worst['partition']} of {worst['topic']}"
    if arriving >= 1 and leaving < 0.5 and used > leaving:
        evidence.append(f"{name}: lag {worst['lag']}, consumed {leaving}/s")
        text = f"{name} does not move although its consumer is alive. It most likely fails on the same message."
        return "stuck_partition", group, text, evidence, None
    if len(rows) > 1 and arriving > 0.6 * made and worst["lag"] > 0.7 * total:
        evidence.append(f"{name}: lag {worst['lag']}, produced {arriving}/s")
        text = f"{name} gets most of the messages, so one consumer does nearly all the work. The key is skewed."
        return "hot_partition", group, text, evidence, None
    if details["members"] > len(rows):
        idle = details["members"] - details["members_with_work"]
        partitions = "1 partition" if len(rows) == 1 else f"{len(rows)} partitions"
        text = (
            f"{worst['topic']} has {partitions} for the {details['members']} consumers of {group}, "
            f"so {idle} of them have nothing to do."
        )
        fix = {"action": "add_partitions", "target": worst["topic"], "value": details["members"]}
        return "too_few_partitions", group, text, evidence, fix
    text = f"All consumers of {group} are working, but messages arrive faster than they are handled."
    return "slow_consumer", group, text, evidence, None
