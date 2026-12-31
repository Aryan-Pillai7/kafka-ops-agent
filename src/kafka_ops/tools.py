# The tools the model may call. All of them only read.

import json

from langchain_core.tools import StructuredTool

from kafka_ops.cluster import ClusterError


def build(cluster, runbooks):
    def check_cluster() -> dict:
        """Start here. Brokers that are up, under-replicated partitions, consumer lag and broker disk use."""
        return cluster.overview()

    def check_consumer_group(group: str) -> dict:
        """Members of a consumer group, and the lag, produce rate and consume rate of each partition."""
        return cluster.group_details(group)

    def check_topic(topic: str) -> dict:
        """Partitions, replicas, in-sync replicas and settings of a topic, such as its retention."""
        return cluster.topic_details(topic)

    def check_brokers() -> dict:
        """For each broker: whether it is up, its disk use, its replication throttle and the topics it holds."""
        return cluster.broker_details()

    def check_host() -> dict:
        """CPU, memory and disk use of the Linux host that runs the brokers."""
        return cluster.host()

    def query_metrics(promql: str) -> list:
        """Run an instant PromQL query, for anything the other tools do not show."""
        return [{"labels": labels, "value": value} for labels, value in cluster.query(promql)[:50]]

    def search_runbooks(problem: str) -> list:
        """Find runbook steps for a problem described in plain words. Cite the steps you use by their ID."""
        return runbooks.search(problem)

    functions = (
        check_cluster,
        check_consumer_group,
        check_topic,
        check_brokers,
        check_host,
        query_metrics,
        search_runbooks,
    )
    return {function.__name__: StructuredTool.from_function(function) for function in functions}


def run(tools, call):
    """Run one tool call. An error becomes text that the model can react to."""
    tool = tools.get(call["name"])
    if tool is None:
        return json.dumps({"error": f"There is no tool {call['name']}. Use one of: {', '.join(tools)}"})
    try:
        return json.dumps(tool.invoke(call["args"]))
    except ClusterError as error:
        return json.dumps({"error": str(error)})
    except ValueError as error:  # Includes arguments that do not match the tool
        return json.dumps({"error": f"Wrong arguments: {error}"[:500]})
