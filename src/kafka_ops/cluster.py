# Reads the cluster: metrics from Prometheus, settings from the Kafka admin API. Nothing in this file changes it.

import re

import httpx
from confluent_kafka.admin import AdminClient, ConfigResource

from kafka_ops import config

NAME = re.compile(r"[A-Za-z0-9._-]{1,249}")
WINDOW = "30s"
THROTTLES = ("leader.replication.throttled.rate", "follower.replication.throttled.rate")
TOPIC_SETTINGS = (
    "retention.ms",
    "retention.bytes",
    "cleanup.policy",
    "segment.bytes",
    "min.insync.replicas",
    "follower.replication.throttled.replicas",
    "leader.replication.throttled.replicas",
)


class ClusterError(Exception):
    """A question about the cluster that has no answer. The text is shown to the model."""


def check_name(name):
    if not NAME.fullmatch(name or ""):
        raise ClusterError(f"{name!r} is not a valid Kafka name")
    return name


class Cluster:
    def __init__(self, kafka=config.KAFKA, prometheus=config.PROMETHEUS):
        self.kafka = kafka
        self.admin = AdminClient({"bootstrap.servers": kafka, "socket.timeout.ms": 10000, "log_level": 2})
        self.http = httpx.Client(base_url=prometheus, timeout=10, trust_env=False)

    # Prometheus

    def query(self, promql):
        try:
            response = self.http.get("/api/v1/query", params={"query": promql})
            body = response.json()
        except (httpx.HTTPError, ValueError) as error:
            raise ClusterError(f"Prometheus did not answer ({type(error).__name__})") from error
        if body.get("status") != "success":
            raise ClusterError(f"Prometheus refused the query: {body.get('error', response.status_code)}")
        if body["data"]["resultType"] != "vector":
            raise ClusterError("The query must return one value for each series")
        return [(row["metric"], float(row["value"][1])) for row in body["data"]["result"]]

    def _by(self, label, promql):
        return {labels.get(label, ""): value for labels, value in self.query(promql)}

    def overview(self):
        up = sorted(self.metadata().brokers)
        out_of_sync = self.query("kafka_topic_partition_under_replicated_partition > 0")
        lag = self.query("sum by (consumergroup, topic) (clamp_min(kafka_consumergroup_lag, 0))")
        disk = self.disk()
        warnings = []
        if not self.query("kafka_brokers"):
            warnings.append("Kafka metrics are missing, so lag and replication are unknown")
        if not disk:
            warnings.append("Host metrics are missing, so disk use is unknown")
        return {
            "brokers_expected": config.BROKERS,
            "brokers_up": up,
            "under_replicated_partitions": _count(labels["topic"] for labels, _ in out_of_sync),
            "lag": sorted(
                ({"group": m["consumergroup"], "topic": m["topic"], "messages": int(v)} for m, v in lag),
                key=lambda row: -row["messages"],
            )[:20],
            "disk_used_percent": disk,
            "warnings": warnings,
        }

    def disk(self):
        used = self._by(
            "mountpoint",
            '100 * (1 - node_filesystem_avail_bytes{mountpoint=~"/brokers/.+"} / node_filesystem_size_bytes)',
        )
        return {f"broker {path.rsplit('/', 1)[-1]}": round(value, 1) for path, value in sorted(used.items())}

    def host(self):
        def one(promql):
            rows = self.query(promql)
            return round(rows[0][1], 1) if rows else None

        return {
            "cpu_used_percent": one('100 * (1 - avg(rate(node_cpu_seconds_total{mode="idle"}[1m])))'),
            "cpu_waiting_for_disk_percent": one('100 * avg(rate(node_cpu_seconds_total{mode="iowait"}[1m]))'),
            "load_per_cpu": one('sum(node_load1) / count(node_cpu_seconds_total{mode="idle"})'),
            "memory_available_percent": one(
                "100 * node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes"
            ),
            "disk_used_percent": self.disk(),
        }

    # Kafka admin API

    def metadata(self):
        try:
            return self.admin.list_topics(timeout=10)
        except Exception as error:
            raise ClusterError("No Kafka broker answered") from error

    def topic(self, name):
        topic = self.metadata().topics.get(check_name(name))
        if topic is None or topic.error:
            raise ClusterError(f"There is no topic {name}")
        return topic

    def settings(self, kind, name):
        resource = ConfigResource(kind, str(name))
        try:
            return self.admin.describe_configs([resource], request_timeout=10)[resource].result()
        except Exception as error:
            raise ClusterError(f"The settings of {kind.name.lower()} {name} could not be read") from error

    def topic_details(self, name):
        topic = self.topic(name)
        settings = self.settings(ConfigResource.Type.TOPIC, name)
        kept = {
            int(labels["partition"]): int(value)
            for labels, value in self.query(
                f'kafka_topic_partition_current_offset{{topic="{name}"}}'
                f' - kafka_topic_partition_oldest_offset{{topic="{name}"}}'
            )
        }
        return {
            "topic": name,
            "partitions": [
                {
                    "partition": number,
                    "leader": part.leader,
                    "replicas": part.replicas,
                    "in_sync": part.isrs,
                    "messages_kept": kept.get(number),
                }
                for number, part in sorted(topic.partitions.items())
            ],
            "settings": {key: settings[key].value for key in TOPIC_SETTINGS if key in settings},
        }

    def group_details(self, name):
        check_name(name)
        try:
            group = self.admin.describe_consumer_groups([name], request_timeout=10)[name].result()
        except Exception as error:
            raise ClusterError(f"There is no consumer group {name}") from error
        where = f'consumergroup="{name}"'
        lag = self.query(f"clamp_min(kafka_consumergroup_lag{{{where}}}, 0)")
        if not lag:
            raise ClusterError(f"There are no metrics for consumer group {name}")
        consumed = _rates(self.query(f"delta(kafka_consumergroup_current_offset{{{where}}}[{WINDOW}]) / 30"))
        topics = "|".join(sorted({re.escape(labels["topic"]) for labels, _ in lag})).replace("\\", "\\\\")
        produced = _rates(
            self.query(f'delta(kafka_topic_partition_current_offset{{topic=~"{topics}"}}[{WINDOW}]) / 30')
        )
        rows = []
        for labels, value in lag:
            key = (labels["topic"], int(labels["partition"]))
            rows.append(
                {
                    "topic": key[0],
                    "partition": key[1],
                    "lag": int(value),
                    "produced_per_second": produced.get(key),
                    "consumed_per_second": consumed.get(key),
                }
            )
        return {
            "group": name,
            "state": group.state.name,
            "members": len(group.members),
            "members_with_work": sum(bool(_assigned(member)) for member in group.members),
            "partitions": sorted(rows, key=lambda row: (row["topic"], row["partition"])),
        }

    def broker_details(self):
        metadata = self.metadata()
        up = sorted(metadata.brokers)
        disk = self.disk()
        brokers = []
        for number in config.BROKERS:
            settings = self.settings(ConfigResource.Type.BROKER, number) if number in up else {}
            limits = {key: settings[key].value for key in THROTTLES if key in settings and _limited(settings[key])}
            held = {
                name: count
                for name, topic in metadata.topics.items()
                if not name.startswith("__")
                and (count := sum(number in part.replicas for part in topic.partitions.values()))
            }
            brokers.append(
                {
                    "broker": number,
                    "up": number in up,
                    "disk_used_percent": disk.get(f"broker {number}"),
                    "replication_throttle": limits,
                    "partitions_held": held,
                }
            )
        return {"brokers": brokers}


def _assigned(member):
    return member.assignment.topic_partitions if member.assignment else []


def _limited(entry):
    # Kafka reports an unset throttle as the largest number it knows.
    return bool(entry.value) and int(entry.value) < 2**62


def _rates(rows):
    return {(m["topic"], int(m["partition"])): round(max(value, 0), 1) for m, value in rows}


def _count(names):
    counts = {}
    for name in names:
        counts[name] = counts.get(name, 0) + 1
    return counts
