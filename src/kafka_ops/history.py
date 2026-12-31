# The incident history in PostgreSQL.

import uuid

from psycopg.types.json import Jsonb

TABLE = """
CREATE TABLE IF NOT EXISTS incidents (
    id          uuid PRIMARY KEY,
    question    text NOT NULL,
    model       text NOT NULL,
    status      text NOT NULL,
    cause       text,
    target      text,
    diagnosis   jsonb,
    citations   jsonb NOT NULL DEFAULT '[]',
    plan        jsonb,
    steps       jsonb NOT NULL DEFAULT '[]',
    outcome     text,
    seconds     double precision,
    decided_by  text,
    decided_at  timestamptz,
    created_at  timestamptz NOT NULL DEFAULT now()
)
"""
INDEX = "CREATE INDEX IF NOT EXISTS incidents_newest ON incidents (created_at DESC)"


class History:
    def __init__(self, pool):
        self.pool = pool
        with pool.connection() as db:
            db.execute(TABLE)
            db.execute(INDEX)
            # Nothing can still be running when the program starts
            db.execute("UPDATE incidents SET status = 'failed', outcome = 'Interrupted' WHERE status = 'running'")
            db.execute(
                "UPDATE incidents SET status = 'failed', outcome = 'Interrupted while fixing. Check the cluster'"
                " WHERE status = 'fixing'"
            )

    def start(self, question, model):
        incident = uuid.uuid4()
        with self.pool.connection() as db:
            db.execute(
                "INSERT INTO incidents (id, question, model, status) VALUES (%s, %s, %s, 'running')",
                (incident, question, model),
            )
        return incident

    def diagnosed(self, incident, status, diagnosis, citations, plan, steps, outcome, seconds):
        with self.pool.connection() as db:
            db.execute(
                "UPDATE incidents SET status = %s, cause = %s, target = %s, diagnosis = %s, citations = %s,"
                " plan = %s, steps = %s, outcome = %s, seconds = %s WHERE id = %s",
                (
                    status,
                    diagnosis and diagnosis["cause"],
                    diagnosis and diagnosis["target"],
                    Jsonb(diagnosis),
                    Jsonb(citations),
                    Jsonb(plan),
                    Jsonb(steps),
                    outcome,
                    seconds,
                    incident,
                ),
            )

    def claim(self, incident, approved, by):
        """Take the decision for an incident. Only the first one counts, even if two arrive together."""
        with self.pool.connection() as db:
            row = db.execute(
                "UPDATE incidents SET status = %s, decided_by = %s, decided_at = now()"
                " WHERE id = %s AND status = 'waiting' RETURNING id",
                ("fixing" if approved else "rejected", by, incident),
            ).fetchone()
        return row is not None

    def finish(self, incident, status, outcome):
        with self.pool.connection() as db:
            db.execute("UPDATE incidents SET status = %s, outcome = %s WHERE id = %s", (status, outcome, incident))

    def get(self, incident):
        with self.pool.connection() as db:
            return db.execute("SELECT * FROM incidents WHERE id = %s", (incident,)).fetchone()

    def newest(self, count=50):
        with self.pool.connection() as db:
            return db.execute(
                "SELECT id, question, status, cause, target, seconds, created_at FROM incidents"
                " ORDER BY created_at DESC LIMIT %s",
                (count,),
            ).fetchall()
