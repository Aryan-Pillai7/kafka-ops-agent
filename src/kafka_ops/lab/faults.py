# Breaks the cluster on purpose, in the ways the agent should recognise. Only for the cluster in docker-compose.yml.

import os
import subprocess
import time
from dataclasses import dataclass, field

from confluent_kafka import Producer
from confluent_kafka.admin import AlterConfigOpType, ConfigEntry, ConfigResource, NewTopic

from kafka_ops import config
from kafka_ops.actions import THROTTLED
from kafka_ops.cluster import THROTTLES, ClusterError

# The runbook page that explains each cause
PAGES = {
    "consumer_down": "RB-01",
    "slow_consumer": "RB-02",
    "too_few_partitions": "RB-03",
    "hot_partition": "RB-04",
    "stuck_partition": "RB-05",
    "broker_down": "RB-10",
    "replication_throttled": "RB-11",
    "no_retention_limit": "RB-20",
}


@dataclass(frozen=True)
class Fault:
    cause: str
    topic: str
    options: dict = field(default_factory=dict)

    @property
    def group(self):
        return f"{self.topic}-service"

    @property
    def target(self):
        if self.cause == "broker_down":
            return f"broker {self.options['broker']}"
        return self.topic if self.cause in ("replication_throttled", "no_retention_limit") else self.group

    def matches(self, cause, target):
        """The cause has to be right, and so has the target. With lag, the group and its topic both name it."""
        accepted = {self.target, self.topic} if self.target == self.group else {self.target}
        return cause == self.cause and target.strip().lower() in accepted


def _fault(cause, topic, **options):
    return Fault(cause, topic, options)


FAULTS = [
    _fault("consumer_down", "orders", partitions=3, members=1, rate=60),
    _fault("slow_consumer", "invoices", partitions=3, members=3, rate=60, delay=100),
    _fault("too_few_partitions", "payments", partitions=1, members=3, rate=60, delay=20),
    _fault("hot_partition", "clicks", partitions=3, members=3, rate=60, delay=40),
    _fault("stuck_partition", "emails", partitions=3, members=3, rate=90, delay=2),
    _fault("broker_down", "sessions", broker=2),
    _fault("replication_throttled", "ledger", broker=3),
    _fault("no_retention_limit", "audit", broker=1),
    _fault("consumer_down", "shipments", partitions=6, members=2, rate=90),
    _fault("slow_consumer", "reports", partitions=4, members=2, rate=80, delay=60),
    _fault("too_few_partitions", "refunds", partitions=2, members=4, rate=90, delay=40),
    _fault("hot_partition", "searches", partitions=6, members=3, rate=80, delay=30),
    _fault("stuck_partition", "webhooks", partitions=2, members=2, rate=60, delay=2),
    _fault("broker_down", "carts", broker=1),
    _fault("replication_throttled", "balances", broker=1),
    _fault("no_retention_limit", "traces", broker=3),
    _fault("consumer_down", "returns", partitions=1, members=1, rate=50),
    _fault("slow_consumer", "prices", partitions=6, members=6, rate=120, delay=100),
    _fault("too_few_partitions", "alerts", partitions=1, members=2, rate=50, delay=50),
    _fault("broker_down", "profiles", broker=3),
]


def until(what, check, seconds=120, pause=1.5):
    """Wait until `check` returns something true, and return it."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            if value := check():
                return value
        except ClusterError:
            pass
        time.sleep(pause)
    raise TimeoutError(f"Waited {seconds} seconds for: {what}")


class Lab:
    def __init__(self, cluster, workers):
        self.cluster, self.workers = cluster, workers

    def ready(self, seconds=180):
        """Wait until all brokers and all metrics are there and nothing is wrong."""
        until("a healthy cluster", self._healthy, seconds)

    def _healthy(self):
        now = self.cluster.overview()
        return (
            now["brokers_up"] == config.BROKERS
            and not now["warnings"]
            and not now["under_replicated_partitions"]
            and len(now["disk_used_percent"]) == len(config.BROKERS)
            and max(now["disk_used_percent"].values()) < config.DISK_LIMIT
            and not any(row["messages"] > config.LAG_LIMIT for row in now["lag"])
        )

    def inject(self, fault):
        """Cause the fault, and return once the metrics show it."""
        steps = {
            "broker_down": self._stop_broker,
            "replication_throttled": self._throttle,
            "no_retention_limit": self._fill_disk,
        }
        steps.get(fault.cause, self._lag)(fault)

    def reset(self):
        """Undo every fault and delete the example topics. Kafka then drops their committed offsets too."""
        for name in self.workers.all():
            self.workers.forget(name)
        self._start_brokers()
        self._throttles(None)
        topics = [fault.topic for fault in FAULTS if fault.topic in self.cluster.metadata().topics]
        if topics:
            for future in self.cluster.admin.delete_topics(topics, operation_timeout=20).values():
                future.result()
        self.ready()

    # The faults

    def _lag(self, fault):
        options = fault.options
        self._create(fault.topic, options["partitions"])
        consume = ["consume", fault.topic, fault.group, options["members"], options.get("delay", 1)]
        self.workers.start(fault.group, consume)
        until("the consumers to join", lambda: self._joined(fault))
        produce = ["produce", fault.topic, options["rate"]]
        if fault.cause == "hot_partition":
            produce.append("--hot")
        if fault.cause == "stuck_partition":
            produce.append("--poison")
        self.workers.start(f"{fault.topic}-producer", produce)
        started = time.monotonic()
        if fault.cause == "consumer_down":
            until("a committed offset", lambda: self.cluster.group_details(fault.group))
            self.workers.stop(fault.group)
            until("the group to be empty", lambda: self.cluster.group_details(fault.group)["members"] == 0)
            started = time.monotonic()

        def shows():
            lag = {row["group"]: row["messages"] for row in self.cluster.overview()["lag"]}
            # The rates look back 30 seconds, so they need that long to describe the fault
            return lag.get(fault.group, 0) > config.LAG_LIMIT * 1.5 and time.monotonic() - started > 45

        until("consumer lag", shows, 180)

    def _joined(self, fault):
        group = self.cluster.admin.describe_consumer_groups([fault.group])[fault.group].result()
        return len(group.members) == fault.options["members"] and group.state.name == "STABLE"

    def _stop_broker(self, fault):
        self._create(fault.topic, 6)
        self._compose("stop", f"kafka-{fault.options['broker']}")

        def shows():
            now = self.cluster.overview()
            return len(now["brokers_up"]) == 2 and fault.topic in now["under_replicated_partitions"]

        until("under-replicated partitions", shows)

    def _throttle(self, fault):
        broker = fault.options["broker"]
        self._create(fault.topic, 3)
        self._throttles("1024")
        self._configure(ConfigResource.Type.TOPIC, fault.topic, dict.fromkeys(THROTTLED, "*"))
        self._compose("stop", f"kafka-{broker}")
        until("the broker to leave", lambda: broker not in self.cluster.metadata().brokers)
        self._send(fault.topic, 30 * 1024 * 1024)
        self._start_brokers()

        def shows():
            now = self.cluster.overview()
            return now["brokers_up"] == config.BROKERS and list(now["under_replicated_partitions"]) == [fault.topic]

        until("replicas that cannot catch up", shows)

    def _fill_disk(self, fault):
        broker = fault.options["broker"]
        settings = {"retention.ms": "-1", "retention.bytes": "-1"}
        self._create(fault.topic, 1, assignment=[[broker]], settings=settings)
        where = f'{{mountpoint="/brokers/{broker}"}}'
        # More than once, because data of deleted topics may still count the first time
        for _ in range(4):
            size = self.cluster.query(f"node_filesystem_size_bytes{where}")[0][1]
            free = self.cluster.query(f"node_filesystem_avail_bytes{where}")[0][1]
            if (size - free) / size * 100 >= config.DISK_LIMIT:
                return
            self._send(fault.topic, int(0.86 * size - (size - free)))
            time.sleep(12)  # Until the metrics show it
        raise TimeoutError(f"The disk of broker {broker} did not fill")

    # Helpers

    def _start_brokers(self):
        """Once in a while a broker of the native image hangs while it starts, and has to be started again."""
        self._compose("start", *(f"kafka-{number}" for number in config.BROKERS))
        for _ in range(3):
            try:
                until("all brokers", lambda: sorted(self.cluster.metadata().brokers) == config.BROKERS, 60)
                return
            except TimeoutError:
                missing = set(config.BROKERS) - set(self.cluster.metadata().brokers)
                print(f"Starting brokers again that did not come back: {sorted(missing)}", flush=True)
                self._compose("restart", *(f"kafka-{number}" for number in missing))
        until("all brokers", lambda: sorted(self.cluster.metadata().brokers) == config.BROKERS)

    def _create(self, topic, partitions, assignment=None, settings=None):
        new = (
            NewTopic(topic, partitions, replica_assignment=assignment, config=settings or {})
            if assignment
            else NewTopic(topic, partitions, 3, config=settings or {})
        )
        self.cluster.admin.create_topics([new], operation_timeout=20)[topic].result()
        until(f"the topic {topic}", lambda: len(self.cluster.topic(topic).partitions) == partitions)

    def _send(self, topic, size):
        """Send random bytes, which do not compress."""
        block = 512 * 1024
        failed = []
        producer = Producer({"bootstrap.servers": self.cluster.kafka, "queue.buffering.max.kbytes": 16384})
        partitions = len(self.cluster.topic(topic).partitions)
        for number in range(size // block):
            while True:
                try:
                    producer.produce(
                        topic,
                        os.urandom(block),
                        partition=number % partitions,
                        on_delivery=lambda error, _: failed.append(error) if error else None,
                    )
                    break
                except BufferError:
                    producer.poll(0.2)
            producer.poll(0)
        if producer.flush(60) or failed:
            raise RuntimeError(f"Not every message reached {topic}: {failed[:1]}")

    def _throttles(self, rate):
        for broker in config.BROKERS:
            self._configure(ConfigResource.Type.BROKER, broker, dict.fromkeys(THROTTLES, rate))

    def _configure(self, kind, name, settings):
        entries = [
            ConfigEntry(
                key,
                value,
                incremental_operation=AlterConfigOpType.DELETE if value is None else AlterConfigOpType.SET,
            )
            for key, value in settings.items()
        ]
        resource = ConfigResource(kind, str(name), incremental_configs=entries)
        for future in self.cluster.admin.incremental_alter_configs([resource]).values():
            future.result()

    def _compose(self, *arguments):
        command = ["docker", "compose", "-f", str(config.ROOT / "docker-compose.yml"), *arguments]
        done = subprocess.run(command, capture_output=True, text=True, timeout=120)
        if done.returncode:
            raise RuntimeError(f"docker compose {' '.join(arguments)} failed: {done.stderr.strip()}")
