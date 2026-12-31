# The REST API and the chat page. It listens on this computer only, because anyone who can reach it can approve a fix.

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated
from uuid import UUID

from fastapi import FastAPI, HTTPException
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, StringConstraints
from starlette.middleware.trustedhost import TrustedHostMiddleware

from kafka_ops import runbooks
from kafka_ops.cluster import ClusterError
from kafka_ops.service import Service

WEB = Path(__file__).parent / "web"
Text = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=1000)]
Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=80)]


class Question(BaseModel):
    question: Text


class Decision(BaseModel):
    approve: bool
    by: Name


def create(make_service=Service):
    pages = {page.id: page for page in runbooks.load()}

    @asynccontextmanager
    async def life(app):
        app.state.service = make_service()
        yield
        app.state.service.close()

    app = FastAPI(title="Kafka Ops Agent", lifespan=life)
    # Stops a website from reaching this API through a name that points to this computer
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1", "testserver"])

    @app.middleware("http")
    async def headers(request, call_next):
        response = await call_next(request)
        if not request.url.path.startswith("/docs"):
            response.headers["Content-Security-Policy"] = "default-src 'self'; frame-ancestors 'none'"
        return response

    # These are plain functions, so FastAPI runs each one in a thread and a slow model blocks nobody.

    @app.post("/api/incidents", status_code=201)
    def ask(body: Question):
        return app.state.service.ask(body.question)

    @app.get("/api/incidents")
    def newest():
        return app.state.service.history.newest()

    @app.get("/api/incidents/{incident}")
    def one(incident: UUID):
        return app.state.service.history.get(incident) or _missing("incident")

    @app.post("/api/incidents/{incident}/decision")
    def decide(incident: UUID, body: Decision):
        service = app.state.service
        if service.history.get(incident) is None:
            _missing("incident")
        done = service.decide(incident, body.approve, body.by)
        if done is None:
            raise HTTPException(409, "There is no fix waiting for a decision")
        return done

    @app.get("/api/runbooks/{page}")
    def runbook(page: str):
        return pages.get(page) or _missing("runbook")

    @app.get("/api/cluster")
    def cluster():
        try:
            return app.state.service.cluster.overview() | {"model": app.state.service.model}
        except ClusterError as error:
            raise HTTPException(503, str(error)) from error

    app.mount("/", StaticFiles(directory=WEB, html=True), name="web")
    return app


def _missing(what):
    raise HTTPException(404, f"There is no such {what}")
