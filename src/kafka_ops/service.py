# Connects the agent, the history and the database. The API, the command line and the evaluation all use this.

import logging
import time

from langgraph.checkpoint.postgres import PostgresSaver
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from kafka_ops import config, models
from kafka_ops.actions import Actions
from kafka_ops.agent import Agent, out_of_quota, seen, trail
from kafka_ops.cluster import Cluster
from kafka_ops.history import History
from kafka_ops.runbooks import Runbooks

log = logging.getLogger("kafka_ops")


class Service:
    def __init__(self, model="auto", cluster=None, runbooks=None, actions=None, database=config.DATABASE):
        self.pool = ConnectionPool(
            database,
            max_size=5,
            open=True,
            timeout=15,
            kwargs={"autocommit": True, "row_factory": dict_row, "prepare_threshold": 0},
        )
        self.history = History(self.pool)
        checkpointer = PostgresSaver(self.pool)
        checkpointer.setup()
        self.model, chat = models.choose(model)
        self.cluster = cluster or Cluster()
        self.agent = Agent(
            chat, self.cluster, runbooks or Runbooks(database), actions or Actions(self.cluster), checkpointer
        )

    def ask(self, question):
        incident = self.history.start(question, self.model)
        started = time.monotonic()
        try:
            state = self.agent.ask(incident, question)
        except Exception as error:
            log.exception("Incident %s failed", incident)
            text = f"The agent stopped ({type(error).__name__}). See the log"
            if out_of_quota(error):
                text = f"The daily quota of {self.model} is used up"
            self.history.finish(incident, "failed", text)
            return self.history.get(incident)
        diagnosis, messages = state.get("diagnosis"), state["messages"]
        found = seen(messages)
        self.history.diagnosed(
            incident,
            state["status"],
            diagnosis,
            [found[step] for step in diagnosis["citations"]] if diagnosis else [],
            state.get("plan"),
            trail(messages),
            state.get("outcome"),
            round(time.monotonic() - started, 2),
        )
        return self.history.get(incident)

    def decide(self, incident, approved, by):
        """Returns None if there is nothing to decide, or somebody already did."""
        if not self.history.claim(incident, approved, by):
            return None
        try:
            state = self.agent.decide(incident, approved, by)
            self.history.finish(incident, state["status"], state.get("outcome"))
        except Exception as error:
            log.exception("The decision on incident %s failed", incident)
            text = f"The fix stopped ({type(error).__name__}). Check the cluster"
            self.history.finish(incident, "failed", text)
        return self.history.get(incident)

    def close(self):
        self.pool.close()
