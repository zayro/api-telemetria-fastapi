from __future__ import annotations

import json

try:
    from opentelemetry import propagate, trace
except ImportError:
    propagate = None
    trace = None

from src.domain.model.models import Event


class KafkaEventPublisher:
    def __init__(
        self,
        producer,
        topic: str,
        tracer: trace.Tracer,
    ):
        self._producer = producer
        self._topic = topic
        self._tracer = tracer

    async def publish(self, event: Event) -> None:
        from src.infrastructure.config.metrics import PUBLISHED, PUBLISH_DURATION

        payload = json.dumps(
            {"event_id": event.event_id, "name": event.name},
            separators=(",", ":"),
        ).encode()
        with self._tracer.start_as_current_span(
            "test.kafka_publish", kind=trace.SpanKind.PRODUCER
        ) as span:
            span.set_attribute("messaging.system", "kafka")
            span.set_attribute("messaging.destination.name", self._topic)
            span.set_attribute("messaging.operation.type", "send")
            span.set_attribute("messaging.message.id", event.event_id)
            headers = {}
            propagate.inject(headers)
            with PUBLISH_DURATION.labels(self._topic).time():
                try:
                    await self._producer.send_and_wait(
                        self._topic,
                        value=payload,
                        key=event.event_id.encode(),
                        headers=[(key, value.encode()) for key, value in headers.items()],
                    )
                    PUBLISHED.labels(self._topic, "success").inc()
                except Exception:
                    PUBLISHED.labels(self._topic, "error").inc()
                    raise
