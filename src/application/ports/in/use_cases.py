from dataclasses import dataclass
from typing import Protocol

from src.domain.model.models import (
    Event,
    IngestResult,
    Item,
    ItemsResult,
    ProtocolDocument,
    RAGAnswer,
)


class SimulateTest(Protocol):
    async def execute(self, delay_ms: int) -> None: ...


class CreateItem(Protocol):
    async def execute(self, name: str) -> Item: ...


class ListItems(Protocol):
    async def execute(self) -> ItemsResult: ...


class PublishEvent(Protocol):
    async def execute(self, name: str) -> str: ...


class ListEvents(Protocol):
    async def execute(self) -> list[Event]: ...


class GetEvent(Protocol):
    async def execute(self, event_id: str) -> Event: ...


class UpdateEvent(Protocol):
    async def execute(self, event_id: str, name: str) -> Event: ...


class DeleteEvent(Protocol):
    async def execute(self, event_id: str) -> None: ...


class QueryProtocolsRAG(Protocol):
    async def execute(
        self,
        query: str,
        top_k: int = 3,
        category: str | None = None,
        generate_answer: bool = True,
        temperature: float = 0.2,
    ) -> RAGAnswer: ...


class ListProtocols(Protocol):
    async def execute(self) -> list[ProtocolDocument]: ...


class GetProtocol(Protocol):
    async def execute(self, protocol_id: str) -> ProtocolDocument: ...


class IngestProtocolFile(Protocol):
    @property
    def max_file_bytes(self) -> int: ...

    async def execute(
        self,
        filename: str,
        content: bytes,
        category: str = "general",
        mime_type: str | None = None,
    ) -> IngestResult: ...


@dataclass
class ServiceContainer:
    simulate_test: SimulateTest
    create_item: CreateItem
    list_items: ListItems
    publish_event: PublishEvent
    list_events: ListEvents
    get_event: GetEvent
    update_event: UpdateEvent
    delete_event: DeleteEvent
    query_protocols_rag: QueryProtocolsRAG
    list_protocols: ListProtocols
    get_protocol: GetProtocol
    ingest_protocol_file: IngestProtocolFile
