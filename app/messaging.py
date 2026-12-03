import asyncio
from typing import Any
from uuid import UUID, uuid4

from aio_pika.exceptions import CONNECTION_EXCEPTIONS
from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange
from pamqp.commands import Basic

VISIT_COMPLETED_ROUTING_KEY = "visits.completed.v1"
VISITS_EXCHANGE = RabbitExchange("visits.events", type=ExchangeType.DIRECT, durable=True)
PUBLISH_TIMEOUT_SECONDS = 5


class PublishFailed(Exception):
    """The broker did not confirm a routed publish."""


async def publish_confirmed(
    broker: RabbitBroker,
    payload: dict[str, Any] | bytes,
    *,
    event_id: UUID,
    routing_key: str,
    exchange: RabbitExchange | None = None,
) -> None:
    try:
        # Include channel recovery in the deadline, as well as the publisher confirm.
        async with asyncio.timeout(PUBLISH_TIMEOUT_SECONDS):
            confirmation = await broker.publish(
                payload,
                exchange=exchange,
                routing_key=routing_key,
                mandatory=True,
                persist=True,
                timeout=PUBLISH_TIMEOUT_SECONDS,
                # AMQP Basic.Return uses message_id to identify this individual send.
                message_id=str(uuid4()),
                correlation_id=str(event_id),
                content_type="application/json",
            )
    except CONNECTION_EXCEPTIONS as error:
        raise PublishFailed(type(error).__name__) from error

    if not isinstance(confirmation, Basic.Ack):
        raise PublishFailed("positive publisher confirmation missing")
