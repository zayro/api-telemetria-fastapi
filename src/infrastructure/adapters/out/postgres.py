from __future__ import annotations

import logging
from contextlib import contextmanager, nullcontext

try:
    from opentelemetry import trace
except ImportError:
    trace = None

try:
    from psycopg_pool import AsyncConnectionPool
except ImportError:
    AsyncConnectionPool = None

from src.domain.model.models import Event, Item, ProtocolDocument

try:
    from src.infrastructure.config.telemetry import structured_log
except (ImportError, ModuleNotFoundError):
    def structured_log(*args, **kwargs):
        pass


@contextmanager
def logged_db_write(logger: logging.Logger, table: str, operation: str, **fields):
    """Registra db_write_ok / db_write_failed (con trace_id) para escrituras en Postgres."""
    span = trace.get_current_span()
    span.set_attribute("db.sql.table", table)
    span.set_attribute("db.operation", operation)
    try:
        yield
    except Exception as exc:
        structured_log(
            logger,
            "db_write_failed",
            level=logging.ERROR,
            table=table,
            operation=operation,
            error_type=type(exc).__name__,
            error=str(exc),
            **fields,
        )
        raise
    structured_log(logger, "db_write_ok", table=table, operation=operation, **fields)


async def ensure_item_and_event_schema(pool: AsyncConnectionPool) -> None:
    async with pool.connection() as conn:
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS test_items ("
            "id SERIAL PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "created_at TIMESTAMPTZ NOT NULL DEFAULT now())"
        )
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS test_events ("
            "event_id UUID PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "created_at TIMESTAMPTZ NOT NULL DEFAULT now(), "
            "updated_at TIMESTAMPTZ)"
        )


class PostgresItemsRepository:
    def __init__(self, pool: AsyncConnectionPool, tracer: trace.Tracer, logger: logging.Logger):
        self._pool = pool
        self._tracer = tracer
        self._logger = logger

    async def create(self, name: str) -> Item:
        with self._tracer.start_as_current_span("test.db_insert") as span:
            span.set_attribute("db.system", "postgresql")
            with logged_db_write(self._logger, "test_items", "INSERT"):
                async with self._pool.connection() as conn:
                    cursor = await conn.execute(
                        "INSERT INTO test_items (name) VALUES (%s) "
                        "RETURNING id, name, created_at",
                        (name,),
                    )
                    row = await cursor.fetchone()
        return Item(id=row[0], name=row[1], created_at=row[2])

    async def list_recent(self, limit: int) -> list[Item]:
        with self._tracer.start_as_current_span("test.db_select") as span:
            span.set_attribute("db.system", "postgresql")
            async with self._pool.connection() as conn:
                cursor = await conn.execute(
                    "SELECT id, name, created_at FROM test_items "
                    "ORDER BY id DESC LIMIT %s",
                    (limit,),
                )
                rows = await cursor.fetchall()
        return [Item(id=row[0], name=row[1], created_at=row[2]) for row in rows]


class PostgresEventsRepository:
    _COLUMNS = "event_id, name, created_at, updated_at"

    def __init__(self, pool: AsyncConnectionPool, tracer: trace.Tracer, logger: logging.Logger):
        self._pool = pool
        self._tracer = tracer
        self._logger = logger

    @staticmethod
    def _to_event(row) -> Event:
        return Event(
            event_id=str(row[0]), name=row[1], created_at=row[2], updated_at=row[3]
        )

    async def _fetch(self, span_name: str, query: str, params=(), write=None):
        """`write=(operation, event_id)` activa el log de escritura para INSERT/UPDATE/DELETE."""
        with self._tracer.start_as_current_span(span_name) as span:
            span.set_attribute("db.system", "postgresql")
            if write is None:
                return await self._execute(query, params)
            operation, event_id = write
            with logged_db_write(self._logger, "test_events", operation, event_id=event_id):
                return await self._execute(query, params)

    async def _execute(self, query: str, params):
        async with self._pool.connection() as conn:
            cursor = await conn.execute(query, params)
            return await cursor.fetchall()

    async def create(self, event: Event) -> Event:
        rows = await self._fetch(
            "test.db_insert_event",
            "INSERT INTO test_events (event_id, name) VALUES (%s, %s) "
            f"RETURNING {self._COLUMNS}",
            (event.event_id, event.name),
            write=("INSERT", event.event_id),
        )
        return self._to_event(rows[0])

    async def get(self, event_id: str) -> Event | None:
        rows = await self._fetch(
            "test.db_select_event",
            f"SELECT {self._COLUMNS} FROM test_events WHERE event_id = %s",
            (event_id,),
        )
        return self._to_event(rows[0]) if rows else None

    async def list_recent(self, limit: int) -> list[Event]:
        rows = await self._fetch(
            "test.db_select_events",
            f"SELECT {self._COLUMNS} FROM test_events "
            "ORDER BY created_at DESC LIMIT %s",
            (limit,),
        )
        return [self._to_event(row) for row in rows]

    async def update(self, event_id: str, name: str) -> Event | None:
        rows = await self._fetch(
            "test.db_update_event",
            "UPDATE test_events SET name = %s, updated_at = now() "
            f"WHERE event_id = %s RETURNING {self._COLUMNS}",
            (name, event_id),
            write=("UPDATE", event_id),
        )
        return self._to_event(rows[0]) if rows else None

    async def delete(self, event_id: str) -> bool:
        rows = await self._fetch(
            "test.db_delete_event",
            "DELETE FROM test_events WHERE event_id = %s RETURNING event_id",
            (event_id,),
            write=("DELETE", event_id),
        )
        return bool(rows)


class PostgresProtocolIndexRepository:
    """Persiste el índice RAG en PostgreSQL con embeddings JSONB.

    No requiere la extensión pgvector; la búsqueda se hace en memoria. Cuando
    el corpus crezca conviene migrar la columna ``embedding`` a ``vector`` y
    usar un índice ANN.
    """

    _COLUMNS = (
        "id, title, content, source_file, category, doc_type, metadata, embedding"
    )

    def __init__(
        self,
        pool: AsyncConnectionPool,
        tracer: trace.Tracer | None = None,
        logger: logging.Logger | None = None,
    ):
        self._pool = pool
        self._tracer = tracer
        self._logger = logger

    async def ensure_schema(self) -> None:
        async with self._pool.connection() as conn:
            await conn.execute(
                "CREATE TABLE IF NOT EXISTS protocol_chunks ("
                "id TEXT PRIMARY KEY, "
                "title TEXT NOT NULL, "
                "content TEXT NOT NULL, "
                "source_file TEXT NOT NULL, "
                "category TEXT NOT NULL DEFAULT 'general', "
                "doc_type TEXT NOT NULL DEFAULT 'text', "
                "metadata JSONB NOT NULL DEFAULT '{}'::jsonb, "
                "embedding JSONB, "
                "updated_at TIMESTAMPTZ NOT NULL DEFAULT now())"
            )
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS protocol_chunks_source_idx "
                "ON protocol_chunks (source_file)"
            )

    async def load_all(self) -> list[ProtocolDocument]:
        span_ctx = (
            self._tracer.start_as_current_span("test.protocol_index_load")
            if self._tracer
            else nullcontext()
        )
        with span_ctx as span:
            if span and hasattr(span, "set_attribute"):
                span.set_attribute("db.system", "postgresql")
                span.set_attribute("db.operation", "SELECT")
                span.set_attribute("db.sql.table", "protocol_chunks")
            async with self._pool.connection() as conn:
                cursor = await conn.execute(
                    f"SELECT {self._COLUMNS} FROM protocol_chunks ORDER BY id"
                )
                rows = await cursor.fetchall()

        documents = []
        for row in rows:
            embedding = row[7]
            documents.append(
                ProtocolDocument(
                    id=row[0],
                    title=row[1],
                    content=row[2],
                    source_file=row[3],
                    category=row[4],
                    doc_type=row[5],
                    metadata=row[6] or {},
                    embedding=tuple(embedding) if embedding else None,
                )
            )
        return documents

    async def save_documents(self, documents: list[ProtocolDocument]) -> None:
        if not documents:
            return
        async with self._pool.connection() as conn:
            await self._insert(conn, documents)

    async def replace_documents(
        self, source_file: str, documents: list[ProtocolDocument]
    ) -> None:
        async with self._pool.connection() as conn:
            await conn.execute(
                "DELETE FROM protocol_chunks WHERE source_file = %s",
                (source_file,),
            )
            await self._insert(conn, documents)

    async def _insert(self, conn, documents: list[ProtocolDocument]) -> None:
        rows = [
            (
                document.id,
                document.title,
                document.content,
                document.source_file,
                document.category,
                document.doc_type,
                self._jsonb(document.metadata),
                self._jsonb(list(document.embedding)) if document.embedding else None,
            )
            for document in documents
        ]
        async with conn.cursor() as cursor:
            await cursor.executemany(
                "INSERT INTO protocol_chunks "
                f"({self._COLUMNS}) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (id) DO UPDATE SET "
                "title = EXCLUDED.title, "
                "content = EXCLUDED.content, "
                "source_file = EXCLUDED.source_file, "
                "category = EXCLUDED.category, "
                "doc_type = EXCLUDED.doc_type, "
                "metadata = EXCLUDED.metadata, "
                "embedding = EXCLUDED.embedding, "
                "updated_at = now()",
                rows,
            )

    @staticmethod
    def _jsonb(value):
        from psycopg.types.json import Jsonb

        return Jsonb(value)
