import asyncio
import logging

from aiokafka import AIOKafkaConsumer

from src.infrastructure.config.telemetry import structured_log


async def consume_kafka_messages(
    consumer: AIOKafkaConsumer,
    logger: logging.Logger,
    topics: list[str],
    group_id: str,
) -> None:
    """Registra los mensajes recibidos cuando se habilita el consumidor."""
    structured_log(
        logger,
        "kafka_consumer_started",
        topics=topics,
        group_id=group_id,
    )
    try:
        async for message in consumer:
            structured_log(
                logger,
                "kafka_message_received",
                topic=message.topic,
                partition=message.partition,
                offset=message.offset,
            )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        structured_log(
            logger,
            "kafka_consumer_failed",
            error=str(exc),
        )
        raise
    finally:
        structured_log(logger, "kafka_consumer_stopped")
