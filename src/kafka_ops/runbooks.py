# Splits the runbooks into steps, and finds the steps that match a problem with pgvector.

import re
import uuid
from dataclasses import dataclass

from langchain_core.documents import Document
from langchain_core.embeddings import Embeddings
from langchain_postgres import PGEngine, PGVectorStore

from kafka_ops import config

TABLE = "runbook_steps"
SIZE = 384
MODEL = "BAAI/bge-small-en-v1.5"


@dataclass(frozen=True)
class Page:
    id: str
    title: str
    about: str
    steps: tuple


def load(folder=config.RUNBOOKS):
    pages = []
    for path in sorted(folder.glob("rb-*.md")):
        text = path.read_text(encoding="utf-8")
        heading = re.match(r"# (RB-\d+) (.+)", text)
        about, _, steps = text[heading.end() :].partition("## Steps")
        steps = tuple(re.findall(r"^\d+\. (.+)$", steps, re.M))
        pages.append(Page(heading[1], heading[2], about.strip(), steps))
    return pages


class LocalEmbeddings(Embeddings):
    """Runs on the CPU. The model is downloaded once into the project folder."""

    def __init__(self):
        from fastembed import TextEmbedding

        self.model = TextEmbedding(MODEL, cache_dir=str(config.LOCAL / "models"))

    def embed_documents(self, texts):
        return [vector.tolist() for vector in self.model.embed(texts)]

    def embed_query(self, text):
        return next(iter(self.model.query_embed(text))).tolist()


class Runbooks:
    def __init__(self, database=config.DATABASE, embeddings=None):
        # asyncpg, because psycopg cannot run in the event loop that Windows uses.
        self.engine = PGEngine.from_connection_string(re.sub(r"^postgresql", "postgresql+asyncpg", database))
        self.embeddings = embeddings or LocalEmbeddings()
        self.store = None

    def index(self, pages=None):
        pages = pages or load()
        self.engine.init_vectorstore_table(TABLE, SIZE, overwrite_existing=True)
        documents = [
            Document(
                # The page's title and symptoms give a short step enough context to be found.
                page_content=f"{page.title}. {page.about}\n{step}",
                metadata={"step": f"{page.id}.{number}", "title": page.title, "text": step},
            )
            for page in pages
            for number, step in enumerate(page.steps, 1)
        ]
        self._open().add_documents(documents, ids=[str(uuid.uuid4()) for _ in documents])
        return len(pages), len(documents)

    def search(self, query, count=6):
        found = self._open().similarity_search(query, k=count)
        return [document.metadata for document in found]

    def _open(self):
        if self.store is None:
            self.store = PGVectorStore.create_sync(self.engine, self.embeddings, TABLE)
        return self.store
