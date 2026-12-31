# The only code that changes the cluster. It runs after a person approves, and the model cannot call it.

from confluent_kafka.admin import AlterConfigOpType, ConfigEntry, ConfigResource, NewPartitions

from kafka_ops import config
from kafka_ops.cluster import THROTTLES, ClusterError
from kafka_ops.consumers import Workers

MOST_PARTITIONS = 50
LEAST_RETENTION = 1024 * 1024
THROTTLED = ("leader.replication.throttled.replicas", "follower.replication.throttled.replicas")


class Actions:
    def __init__(self, cluster, workers=None):
        self.cluster, self.workers = cluster, workers or Workers()

    def plan(self, fix):
        """Check a fix against the live cluster and describe it. Raises ClusterError if it makes no sense."""
        return getattr(self, f"_plan_{fix['action']}")(fix["target"], fix.get("value"))

    def apply(self, fix, approved):
        """Do what was approved. If the cluster changed since then, the plan differs and nothing happens."""
        if self.plan(fix) != approved:
            raise ClusterError("The cluster changed after the fix was proposed, so it was not applied. Ask again")
        return getattr(self, f"_do_{fix['action']}")(fix["target"], fix.get("value"))

    def _plan_add_partitions(self, topic, total):
        now = len(self.cluster.topic(topic).partitions)
        if topic.startswith("__"):
            raise ClusterError("Kafka's own topics are not changed")
        if not total or not now < total <= MOST_PARTITIONS:
            raise ClusterError(f"{topic} has {now} partitions. Give a total from {now + 1} to {MOST_PARTITIONS}")
        return {
            "title": f"Raise {topic} from {now} to {total} partitions",
            "warning": "This cannot be undone, and messages with a key may move to another partition.",
        }

    def _do_add_partitions(self, topic, total):
        _wait(self.cluster.admin.create_partitions([NewPartitions(topic, total)], request_timeout=20))
        return f"{topic} now has {total} partitions"

    def _plan_restart_consumer(self, group, _):
        if group not in self.workers.all():
            raise ClusterError(f"{group} is not on the list of consumers that may be restarted")
        return {
            "title": f"Restart the consumers of {group}",
            "warning": "Messages after the last committed offset are handled again.",
        }

    def _do_restart_consumer(self, group, _):
        self.workers.restart(group)
        return f"The consumers of {group} were restarted"

    def _plan_set_retention(self, topic, size):
        self.cluster.topic(topic)
        if topic.startswith("__"):
            raise ClusterError("Kafka's own topics are not changed")
        if not size or size < LEAST_RETENTION:
            raise ClusterError(f"Keep at least {LEAST_RETENTION} bytes for each partition")
        return {
            "title": f"Keep at most {size / 1024 / 1024:.0f} MB for each partition of {topic}",
            "warning": "Older messages are deleted for good.",
        }

    def _do_set_retention(self, topic, size):
        self._change(ConfigResource.Type.TOPIC, topic, {"retention.bytes": str(size)})
        return f"{topic} now keeps at most {size / 1024 / 1024:.0f} MB for each partition"

    def _plan_remove_throttle(self, topic, _):
        self.cluster.topic(topic)
        return {
            "title": f"Remove the replication throttle from {topic} and all brokers",
            "warning": "Replication uses more network until the replicas have caught up.",
        }

    def _do_remove_throttle(self, topic, _):
        for broker in config.BROKERS:
            self._change(ConfigResource.Type.BROKER, broker, dict.fromkeys(THROTTLES))
        self._change(ConfigResource.Type.TOPIC, topic, dict.fromkeys(THROTTLED))
        return f"The replication throttle was removed from {topic} and all brokers"

    def _change(self, kind, name, settings):
        entries = [
            ConfigEntry(
                key,
                value,
                incremental_operation=AlterConfigOpType.DELETE if value is None else AlterConfigOpType.SET,
            )
            for key, value in settings.items()
        ]
        resource = ConfigResource(kind, str(name), incremental_configs=entries)
        _wait(self.cluster.admin.incremental_alter_configs([resource], request_timeout=20))


def _wait(futures):
    for future in futures.values():
        try:
            future.result()
        except Exception as error:
            raise ClusterError(f"Kafka refused the change: {error}") from error
