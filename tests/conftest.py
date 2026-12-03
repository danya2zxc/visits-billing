import os
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import insert, select
from sqlalchemy.engine import Row

from app.billing.models import billing_records
from app.db import make_engine
from app.main import create_app
from app.visits.models import outbox, visits


@dataclass
class VisitState:
    status: str | None
    events: list[Row]
    bills: list[Row]


@pytest.fixture
def database_url() -> str:
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set TEST_DATABASE_URL to an isolated, migrated PostgreSQL database")
    return url


@pytest_asyncio.fixture
async def database(database_url):
    engine = make_engine(database_url)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture
def seed_visit(database):
    async def seed(
        status: str = "in_progress",
        *,
        start: datetime = datetime(2025, 1, 15, 9, tzinfo=UTC),
        end: datetime | None = None,
    ) -> UUID:
        visit_id = uuid4()
        async with database.begin() as connection:
            await connection.execute(
                insert(visits).values(
                    id=visit_id,
                    status=status,
                    start_date_time=start,
                    end_date_time=end or start + timedelta(minutes=90),
                    rate=Decimal("40.00"),
                    description="Synthetic visit description excluded from billing events",
                )
            )
        return visit_id

    return seed


@pytest.fixture
def read_visit_state(database):
    async def read(visit_id: UUID) -> VisitState:
        async with database.connect() as connection:
            status = await connection.scalar(select(visits.c.status).where(visits.c.id == visit_id))
            event_rows = await connection.execute(
                select(outbox).where(outbox.c.payload["visit_id"].as_string() == str(visit_id))
            )
            bill_rows = await connection.execute(
                select(billing_records).where(billing_records.c.visit_id == visit_id)
            )
            return VisitState(status, list(event_rows), list(bill_rows))

    return read


@pytest_asyncio.fixture
async def client(database_url):
    app = create_app(database_url=database_url)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            yield client
