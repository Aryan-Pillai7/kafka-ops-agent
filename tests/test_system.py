# The whole system on the live cluster: break it, ask through the REST API, approve, and see that it recovers.
# Needs `docker compose up -d` and `kafka-ops index`. It is skipped without them, unless REQUIRE_CLUSTER is set.

import os
import time

import pytest
from fastapi.testclient import TestClient

from kafka_ops import config
from kafka_ops.api import create
from kafka_ops.cluster import Cluster, ClusterError
from kafka_ops.consumers import Workers
from kafka_ops.lab.evaluate import QUESTION
from kafka_ops.lab.faults import FAULTS, PAGES, Lab, until
from kafka_ops.service import Service


@pytest.fixture(scope="module")
def cluster():
    cluster = Cluster()
    try:
        cluster.overview()
    except ClusterError:
        if os.environ.get("REQUIRE_CLUSTER"):
            raise
        pytest.skip("The cluster is not running")
    return cluster


@pytest.fixture
def lab(cluster):
    lab = Lab(cluster, Workers())
    lab.reset()
    yield lab
    lab.reset()


def fault(cause):
    return next(fault for fault in FAULTS if fault.cause == cause)


def lag(cluster, group):
    return {row["group"]: row["messages"] for row in cluster.overview()["lag"]}.get(group, 0)


def ask(web, broken):
    answer = web.post("/api/incidents", json={"question": QUESTION})
    assert answer.status_code == 201
    incident = answer.json()
    assert (incident["cause"], incident["target"]) == (broken.cause, broken.target), incident
    assert PAGES[broken.cause] in {step["step"].split(".")[0] for step in incident["citations"]}
    return incident


def test_a_stopped_consumer_is_found_and_restarted_after_approval(cluster, lab):
    broken = fault("consumer_down")
    lab.inject(broken)
    with TestClient(create(lambda: Service("offline"))) as web:
        rejected = ask(web, broken)
        path = f"/api/incidents/{rejected['id']}/decision"
        assert web.post(path, json={"approve": False, "by": "Aryan"}).json()["status"] == "rejected"
        waiting = ask(web, broken)
        assert waiting["status"] == "waiting"
    time.sleep(8)
    assert cluster.group_details(broken.group)["members"] == 0, "Something changed without approval"

    # A new process picks up the saved graph
    with TestClient(create(lambda: Service("offline"))) as web:
        path = f"/api/incidents/{waiting['id']}/decision"
        done = web.post(path, json={"approve": True, "by": "Aryan"}).json()
        assert (done["status"], done["decided_by"]) == ("fixed", "Aryan")
        assert web.post(path, json={"approve": True, "by": "Aryan"}).status_code == 409
        assert waiting["id"] in {row["id"] for row in web.get("/api/incidents").json()}
    until("the lag to be gone", lambda: lag(cluster, broken.group) < config.LAG_LIMIT)


@pytest.mark.parametrize("cause", ["too_few_partitions", "replication_throttled", "no_retention_limit"])
def test_an_approved_fix_repairs_the_cluster(cluster, lab, cause):
    broken = fault(cause)
    lab.inject(broken)
    with TestClient(create(lambda: Service("offline"))) as web:
        incident = ask(web, broken)
        path = f"/api/incidents/{incident['id']}/decision"
        assert web.post(path, json={"approve": True, "by": "Aryan"}).json()["status"] == "fixed"
    repaired = {
        "too_few_partitions": lambda: lag(cluster, broken.group) < config.LAG_LIMIT,
        "replication_throttled": lambda: not cluster.overview()["under_replicated_partitions"],
        "no_retention_limit": lambda: max(cluster.disk().values()) < config.DISK_LIMIT / 2,
    }
    until("the cluster to recover", repaired[cause], 180)
