import asyncio
import logging
import signal
from contextlib import suppress

from aio_pika import RobustConnection, connect_robust
from faststream.rabbit import Channel, RabbitBroker

from app.billing.subscriber import register_billing_subscriber
from app.config import Settings
from app.db import make_engine
from app.visits.relay import run_relay

logger = logging.getLogger(__name__)
BROKER_RETRY_SECONDS = 2
CONNECT_TIMEOUT_SECONDS = 5
DATABASE_TIMEOUT_SECONDS = 5


class WorkerRabbitBroker(RabbitBroker):
    async def _connect(self) -> RobustConnection:
        # FastStream 0.7.9 takes ownership only after the first channel is ready.
        deadline = asyncio.get_running_loop().time() + CONNECT_TIMEOUT_SECONDS
        connection = await connect_robust(**self._connection_kwargs)
        try:
            for callback in self._on_close:
                connection.close_callbacks.add(callback)
            for callback in self._on_reconnected:
                connection.reconnect_callbacks.add(callback)
            self.config.connect(connection)
            async with asyncio.timeout_at(deadline):
                self._channel = await self.config.channel_manager.get_channel()
        except BaseException:
            self.config.disconnect()
            await connection.close()
            raise
        return connection


async def connect_broker(broker: RabbitBroker) -> None:
    while True:
        attempt = asyncio.create_task(broker.connect())
        try:
            # Let the bounded attempt hand its connection to FastStream before cleanup.
            await asyncio.shield(attempt)
            return
        except asyncio.CancelledError:
            await asyncio.gather(attempt, return_exceptions=True)
            raise
        except OSError as error:
            logger.warning("rabbitmq_startup_unavailable error_type=%s", type(error).__name__)
            await asyncio.sleep(BROKER_RETRY_SECONDS)


async def run_worker(settings: Settings) -> None:
    engine = make_engine(settings.database_url, operation_timeout=DATABASE_TIMEOUT_SECONDS)
    broker = WorkerRabbitBroker(
        settings.rabbitmq_url,
        fail_fast=True,
        reconnect_interval=BROKER_RETRY_SECONDS,
        timeout=CONNECT_TIMEOUT_SECONDS,
        default_channel=Channel(
            prefetch_count=1,
            publisher_confirms=True,
            on_return_raises=True,
        ),
    )
    register_billing_subscriber(broker, engine)
    try:
        await connect_broker(broker)
        # FastStream declares the exchange, queue, and binding before starting the relay.
        await broker.start()
        await run_relay(engine, broker)
    finally:
        try:
            await broker.stop()
        finally:
            await engine.dispose()


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    loop = asyncio.get_running_loop()
    worker = asyncio.create_task(run_worker(Settings.from_env()))
    loop.add_signal_handler(signal.SIGTERM, worker.cancel)
    try:
        await worker
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


if __name__ == "__main__":
    with suppress(KeyboardInterrupt, asyncio.CancelledError):
        asyncio.run(main())
