import asyncio
import logging
from datetime import timedelta

from faststream.rabbit import RabbitBroker
from sqlalchemy import func, select, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncEngine

from app.messaging import (
    VISIT_COMPLETED_ROUTING_KEY,
    VISITS_EXCHANGE,
    PublishFailed,
    publish_confirmed,
)
from app.visits.models import outbox

logger = logging.getLogger(__name__)
POLL_INTERVAL_SECONDS = 1
MAX_BACKOFF_SECONDS = 30


async def publish_one(engine: AsyncEngine, broker: RabbitBroker) -> bool:
    async with engine.begin() as connection:
        result = await connection.execute(
            select(outbox.c.event_id, outbox.c.payload, outbox.c.attempt_count)
            .where(
                outbox.c.published_at.is_(None),
                outbox.c.next_attempt_at <= func.now(),
            )
            .order_by(outbox.c.next_attempt_at, outbox.c.created_at, outbox.c.event_id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        event = result.one_or_none()
        if event is None:
            return False

        statement = update(outbox).where(outbox.c.event_id == event.event_id)
        try:
            await publish_confirmed(
                broker,
                event.payload,
                event_id=event.event_id,
                routing_key=VISIT_COMPLETED_ROUTING_KEY,
                exchange=VISITS_EXCHANGE,
            )
        except PublishFailed as error:
            delay = min(2 ** min(event.attempt_count, 5), MAX_BACKOFF_SECONDS)
            await connection.execute(
                statement.values(
                    attempt_count=event.attempt_count + 1,
                    next_attempt_at=func.clock_timestamp() + timedelta(seconds=delay),
                )
            )
            logger.warning(
                "outbox_publish_failed event_id=%s retry_in_seconds=%s reason=%s",
                event.event_id,
                delay,
                error,
            )
            return True

        # A crash before this commit can publish the same event again.
        await connection.execute(statement.values(published_at=func.clock_timestamp()))

    logger.info("outbox_published event_id=%s", event.event_id)
    return True


async def run_relay(engine: AsyncEngine, broker: RabbitBroker) -> None:
    while True:
        try:
            if await broker.ping(timeout=POLL_INTERVAL_SECONDS):
                if await publish_one(engine, broker):
                    continue
        except (DBAPIError, PoolTimeoutError, OSError) as error:
            logger.warning("outbox_processing_failed error_type=%s", type(error).__name__)
        await asyncio.sleep(POLL_INTERVAL_SECONDS)
