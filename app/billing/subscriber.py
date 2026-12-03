import asyncio
import logging

from faststream import AckPolicy
from faststream.rabbit import RabbitBroker, RabbitQueue
from faststream.rabbit.annotations import RabbitMessage
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncEngine

from app.billing.service import store_bill
from app.contracts import VisitCompletedV1
from app.messaging import (
    VISIT_COMPLETED_ROUTING_KEY,
    VISITS_EXCHANGE,
    PublishFailed,
    publish_confirmed,
)

logger = logging.getLogger(__name__)
REDELIVERY_DELAY_SECONDS = 2
BILLING_QUEUE = RabbitQueue(
    "billing.visit-completed",
    routing_key=VISIT_COMPLETED_ROUTING_KEY,
    durable=True,
    arguments={"x-queue-type": "classic"},
)


async def raw_body(message: RabbitMessage) -> bytes:
    return message.body


def register_billing_subscriber(broker: RabbitBroker, engine: AsyncEngine) -> None:
    @broker.subscriber(
        BILLING_QUEUE,
        exchange=VISITS_EXCHANGE,
        ack_policy=AckPolicy.MANUAL,
        decoder=raw_body,
        no_reply=True,
    )
    async def consume_visit_completed(body: bytes, message: RabbitMessage) -> None:
        try:
            event = VisitCompletedV1.model_validate_json(body)
        except ValidationError:
            logger.warning("billing_event_rejected reason=invalid_visit_completed_v1")
            await message.reject(requeue=False)
            return

        try:
            created = await store_bill(engine, event)
        except Exception as error:
            logger.error(
                "billing_persistence_failed event_id=%s error_type=%s",
                event.event_id,
                type(error).__name__,
            )
            await asyncio.sleep(REDELIVERY_DELAY_SECONDS)
            try:
                # Publish to this queue's default-exchange route so other visits can progress.
                await publish_confirmed(
                    broker, body, event_id=event.event_id, routing_key=BILLING_QUEUE.name
                )
            except PublishFailed as publish_error:
                logger.warning(
                    "billing_retry_publish_failed event_id=%s reason=%s",
                    event.event_id,
                    publish_error,
                )
                await message.nack(requeue=True)
            else:
                await message.ack()
            return

        await message.ack()
        logger.info("billing_event_applied event_id=%s created=%s", event.event_id, created)
