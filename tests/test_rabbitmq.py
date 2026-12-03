import asyncio
import json
import os
import subprocess
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path

import aio_pika
import httpx
import pytest
import pytest_asyncio

pytestmark = pytest.mark.asyncio
VISITS_EXCHANGE = "visits.events"
VISIT_COMPLETED_ROUTING_KEY = "visits.completed.v1"
BILLING_QUEUE = "billing.visit-completed"


@pytest_asyncio.fixture
async def external_client():
    api_url = os.getenv("TEST_API_URL")
    if not api_url:
        pytest.skip("Set TEST_API_URL to the running API of an isolated test stack")
    async with httpx.AsyncClient(base_url=api_url, timeout=10) as client:
        yield client


@pytest.fixture
def isolated_broker_url():
    url = os.getenv("TEST_RABBITMQ_URL")
    if not url:
        pytest.skip("Set TEST_RABBITMQ_URL to the isolated test broker")
    return url


async def complete_visit(client, visit_id):
    response = await client.post(f"/api/visits/{visit_id}/complete")
    assert response.status_code == 200, response.text
    assert response.json() == {"id": str(visit_id), "status": "completed"}


@asynccontextmanager
async def temporary_check(database, table, visit_id, predicate):
    name = f"e2e_guard_{visit_id.hex}"
    async with database.begin() as connection:
        await connection.exec_driver_sql(
            f"ALTER TABLE {table} ADD CONSTRAINT {name} CHECK ({predicate}) NOT VALID"
        )
    try:
        yield
    finally:
        async with database.begin() as connection:
            await connection.exec_driver_sql(f"ALTER TABLE {table} DROP CONSTRAINT {name}")


async def wait_for_state(read_visit_state, visit_id, predicate, *, expected, timeout=45):
    state = None
    try:
        async with asyncio.timeout(timeout):
            while True:
                state = await read_visit_state(visit_id)
                if predicate(state):
                    return state
                await asyncio.sleep(0.15)
    except TimeoutError:
        pytest.fail(f"Timed out waiting for {expected} for visit {visit_id}. Last state: {state!r}")


async def wait_for_bill(read_visit_state, visit_id, *, timeout=45):
    state = await wait_for_state(
        read_visit_state,
        visit_id,
        lambda state: state.events and state.events[0].published_at is not None and state.bills,
        expected="a published event and its bill",
        timeout=timeout,
    )
    assert state.status == "completed"
    assert len(state.events) == len(state.bills) == 1
    assert state.bills[0].status == "created"
    assert state.bills[0].amount == Decimal("60.00")
    return state


async def test_concurrent_http_completion_bills_once_through_rabbitmq(
    external_client, seed_visit, read_visit_state
):
    visit_id = await seed_visit()
    await asyncio.gather(
        complete_visit(external_client, visit_id), complete_visit(external_client, visit_id)
    )
    await wait_for_bill(read_visit_state, visit_id)


async def test_replaying_broker_message_preserves_the_original_bill(
    external_client, isolated_broker_url, seed_visit, read_visit_state
):
    visit_id = await seed_visit()
    await complete_visit(external_client, visit_id)
    original = await wait_for_bill(read_visit_state, visit_id)
    event = original.events[0]

    connection = await aio_pika.connect(isolated_broker_url, timeout=5)
    async with connection:
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        exchange = await channel.get_exchange(VISITS_EXCHANGE)
        for _ in range(2):
            await exchange.publish(
                aio_pika.Message(
                    json.dumps(event.payload).encode("utf-8"),
                    message_id=str(event.event_id),
                    content_type="application/json",
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key=VISIT_COMPLETED_ROUTING_KEY,
                mandatory=True,
                timeout=5,
            )

    # A single worker with prefetch 1 handles the two replays before this later visit.
    later_visit_id = await seed_visit()
    await complete_visit(external_client, later_visit_id)
    await wait_for_bill(read_visit_state, later_visit_id)
    state = await read_visit_state(visit_id)
    assert len(state.bills) == 1
    assert state.bills[0].id == original.bills[0].id
    assert state.bills[0].amount == original.bills[0].amount


async def test_unroutable_event_stays_pending_and_retries_when_binding_returns(
    external_client, isolated_broker_url, seed_visit, read_visit_state
):
    baseline_visit_id = await seed_visit()
    await complete_visit(external_client, baseline_visit_id)
    await wait_for_bill(read_visit_state, baseline_visit_id)

    visit_id = await seed_visit()
    connection = await aio_pika.connect(isolated_broker_url, timeout=5)
    async with connection:
        channel = await connection.channel()
        exchange = await channel.get_exchange(VISITS_EXCHANGE)
        queue = await channel.get_queue(BILLING_QUEUE)
        try:
            await queue.unbind(exchange, routing_key=VISIT_COMPLETED_ROUTING_KEY, timeout=5)
            await complete_visit(external_client, visit_id)
            pending = await wait_for_state(
                read_visit_state,
                visit_id,
                lambda state: state.events and state.events[0].attempt_count > 0,
                expected="a failed publish attempt",
                timeout=15,
            )
            assert pending.status == "completed"
            assert len(pending.events) == 1
            assert pending.events[0].published_at is None
            assert pending.bills == []
        finally:
            await queue.bind(exchange, routing_key=VISIT_COMPLETED_ROUTING_KEY, timeout=5)

    recovered = await wait_for_bill(read_visit_state, visit_id)
    assert recovered.events[0].event_id == pending.events[0].event_id


async def test_billing_retry_leaves_room_for_a_healthy_visit(
    external_client, database, seed_visit, read_visit_state
):
    blocked_id = await seed_visit()
    healthy_id = await seed_visit()
    async with temporary_check(
        database, "billing.billing_record", blocked_id, f"visit_id <> '{blocked_id}'"
    ):
        await complete_visit(external_client, blocked_id)
        blocked = await wait_for_state(
            read_visit_state,
            blocked_id,
            lambda state: state.events and state.events[0].published_at is not None,
            expected="a published event for the blocked visit",
        )
        assert blocked.status == "completed"
        assert len(blocked.events) == 1
        assert blocked.bills == []

        await complete_visit(external_client, healthy_id)
        await wait_for_bill(read_visit_state, healthy_id, timeout=12)
        assert (await read_visit_state(blocked_id)).bills == []

    recovered = await wait_for_bill(read_visit_state, blocked_id)
    assert recovered.events[0].event_id == blocked.events[0].event_id


async def test_confirmed_publish_retries_when_outbox_cannot_be_marked(
    external_client, database, seed_visit, read_visit_state
):
    visit_id = await seed_visit()
    async with temporary_check(
        database,
        "visits.outbox",
        visit_id,
        f"(payload ->> 'visit_id') <> '{visit_id}' OR published_at IS NULL",
    ):
        await complete_visit(external_client, visit_id)
        delivered = await wait_for_state(
            read_visit_state,
            visit_id,
            lambda state: state.events and state.bills,
            expected="a bill before the outbox publication can commit",
        )
        assert delivered.status == "completed"
        assert len(delivered.events) == len(delivered.bills) == 1
        assert delivered.events[0].published_at is None
        assert delivered.bills[0].status == "created"
        assert delivered.bills[0].amount == Decimal("60.00")

    recovered = await wait_for_bill(read_visit_state, visit_id)
    assert recovered.events[0].event_id == delivered.events[0].event_id
    assert recovered.bills[0].id == delivered.bills[0].id


async def test_broker_outage_recovers_without_restarting_application(
    external_client, seed_visit, read_visit_state
):
    if os.getenv("TEST_BROKER_OUTAGE") != "1":
        pytest.skip(
            "Set TEST_BROKER_OUTAGE=1 to stop and start RabbitMQ in an isolated Compose project"
        )
    project = os.getenv("TEST_COMPOSE_PROJECT")
    rabbitmq_url = os.getenv("TEST_RABBITMQ_URL")
    if not project or not rabbitmq_url:
        pytest.fail(
            "Set TEST_COMPOSE_PROJECT and TEST_RABBITMQ_URL to the isolated Compose test stack"
        )

    async def docker(*args: str) -> str:
        result = await asyncio.to_thread(
            subprocess.run,
            ["docker", *args],
            cwd=Path(__file__).resolve().parents[1],
            check=True,
            stdout=subprocess.PIPE,
            text=True,
            timeout=60,
        )
        return result.stdout

    async def app_containers() -> dict[str, tuple[str, str]]:
        ids = (await docker("compose", "-p", project, "ps", "-q", "api", "worker")).split()
        assert len(ids) == 2, "Expected one API container and one worker container"
        states = {}
        for container in json.loads(await docker("inspect", "--type", "container", *ids)):
            service = container["Config"]["Labels"]["com.docker.compose.service"]
            state = container["State"]
            assert state["Running"] and not state["Restarting"], f"{service} is not running"
            states[service] = (container["Id"], state["StartedAt"])
        assert states.keys() == {"api", "worker"}
        return states

    async def wait_for_broker(*, reachable: bool, timeout: int) -> None:
        try:
            async with asyncio.timeout(timeout):
                while True:
                    try:
                        connection = await aio_pika.connect(rabbitmq_url, timeout=1)
                    except OSError:
                        if not reachable:
                            return
                    else:
                        await connection.close()
                        if reachable:
                            return
                    await asyncio.sleep(0.15)
        except TimeoutError:
            expected = "reachable" if reachable else "unreachable"
            pytest.fail(f"Expected TEST_RABBITMQ_URL to be {expected}")

    before = await app_containers()
    await wait_for_broker(reachable=True, timeout=30)
    visit_id = await seed_visit()
    try:
        await docker("compose", "-p", project, "stop", "rabbitmq")
        await wait_for_broker(reachable=False, timeout=5)
        await complete_visit(external_client, visit_id)
        pending = await read_visit_state(visit_id)
        assert pending.status == "completed"
        assert len(pending.events) == 1
        assert pending.events[0].published_at is None
        assert pending.bills == []
    finally:
        await docker("compose", "-p", project, "start", "rabbitmq")

    await wait_for_broker(reachable=True, timeout=30)
    recovered = await wait_for_bill(read_visit_state, visit_id)
    assert recovered.events[0].event_id == pending.events[0].event_id
    assert await app_containers() == before
