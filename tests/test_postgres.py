import asyncio
from datetime import datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import update
from sqlalchemy.exc import IntegrityError

from app.billing.models import billing_records
from app.billing.service import store_bill
from app.contracts import VisitCompletedV1
from app.visits.models import outbox

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize("status", ["scheduled", "canceled", "missed"])
async def test_invalid_transition_keeps_original_state(
    client, seed_visit, read_visit_state, status
):
    visit_id = await seed_visit(status)
    response = await client.post(f"/api/visits/{visit_id}/complete")

    assert response.status_code == 409
    state = await read_visit_state(visit_id)
    assert state.status == status
    assert state.events == []
    assert state.bills == []


async def test_unknown_visit_returns_404(client, read_visit_state):
    visit_id = uuid4()
    response = await client.post(f"/api/visits/{visit_id}/complete")

    assert response.status_code == 404
    state = await read_visit_state(visit_id)
    assert state.status is None
    assert state.events == []
    assert state.bills == []


async def test_completed_visit_replay_keeps_one_event(client, seed_visit, read_visit_state):
    visit_id = await seed_visit(
        start=datetime.fromisoformat("2025-03-09T01:30:00-05:00"),
        end=datetime.fromisoformat("2025-03-09T03:30:00-04:00"),
    )
    path = f"/api/visits/{visit_id}/complete"
    first = await client.post(path)
    before_replay = await read_visit_state(visit_id)
    second = await client.post(path)
    after_replay = await read_visit_state(visit_id)

    assert first.status_code == second.status_code == 200
    assert first.json() == second.json() == {"id": str(visit_id), "status": "completed"}
    assert before_replay.status == after_replay.status == "completed"
    assert len(before_replay.events) == len(after_replay.events) == 1
    event = after_replay.events[0]
    assert event.event_id == before_replay.events[0].event_id
    assert event.payload == {
        "event_id": str(event.event_id),
        "type": "VisitCompleted",
        "version": 1,
        "visit_id": str(visit_id),
        "hourly_rate": "40.00",
        "duration_microseconds": 3_600_000_000,
    }


async def test_two_concurrent_requests_create_one_event(client, seed_visit, read_visit_state):
    visit_id = await seed_visit()
    barrier = asyncio.Barrier(2)

    async def complete():
        await barrier.wait()
        return await client.post(f"/api/visits/{visit_id}/complete")

    first, second = await asyncio.wait_for(asyncio.gather(complete(), complete()), timeout=10)

    assert first.status_code == second.status_code == 200
    assert first.json() == second.json() == {"id": str(visit_id), "status": "completed"}
    state = await read_visit_state(visit_id)
    assert state.status == "completed"
    assert len(state.events) == 1


async def test_outbox_insert_failure_rolls_back_visit(
    database, client, seed_visit, read_visit_state
):
    visit_id = await seed_visit()
    path = f"/api/visits/{visit_id}/complete"
    table = database.dialect.identifier_preparer.format_table(outbox)
    constraint = f"test_reject_{visit_id.hex}"
    # The database rejects only this test's outbox insert while the HTTP request runs on another session.
    async with database.begin() as connection:
        await connection.exec_driver_sql(
            f"ALTER TABLE {table} ADD CONSTRAINT {constraint} "
            f"CHECK ((payload ->> 'visit_id') <> '{visit_id}') NOT VALID"
        )
    try:
        with pytest.raises(IntegrityError, match=constraint):
            await client.post(path)
        state = await read_visit_state(visit_id)
        assert state.status == "in_progress"
        assert state.events == []
        assert state.bills == []
    finally:
        async with database.begin() as connection:
            await connection.exec_driver_sql(f"ALTER TABLE {table} DROP CONSTRAINT {constraint}")

    response = await client.post(path)
    assert response.status_code == 200
    recovered = await read_visit_state(visit_id)
    assert recovered.status == "completed"
    assert len(recovered.events) == 1


async def test_billing_dedupes_concurrent_events_and_preserves_reversed_record(
    database, seed_visit, read_visit_state
):
    visit_id = await seed_visit()
    event = VisitCompletedV1(
        event_id=uuid4(),
        type="VisitCompleted",
        version=1,
        visit_id=visit_id,
        hourly_rate=Decimal("40.00"),
        duration_microseconds=5_400_000_000,
    )

    results = await asyncio.gather(store_bill(database, event), store_bill(database, event))
    assert sorted(results) == [False, True]
    initial = await read_visit_state(visit_id)
    assert len(initial.bills) == 1
    assert initial.bills[0].status == "created"
    assert initial.bills[0].amount == Decimal("60.00")

    async with database.begin() as connection:
        await connection.execute(
            update(billing_records)
            .where(billing_records.c.visit_id == visit_id)
            .values(status="reversed")
        )

    distinct_event = event.model_copy(update={"event_id": uuid4(), "hourly_rate": Decimal("10.00")})
    assert await store_bill(database, distinct_event) is False
    state = await read_visit_state(visit_id)
    assert len(state.bills) == 1
    assert state.bills[0].id == initial.bills[0].id
    assert state.bills[0].status == "reversed"
    assert state.bills[0].amount == Decimal("60.00")
