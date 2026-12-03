import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import uuid4

from sqlalchemy import insert

from app.config import Settings
from app.db import make_engine
from app.visits.models import VisitStatus, visits


async def seed() -> None:
    engine = make_engine(Settings.from_env().database_url)
    visit_id = uuid4()
    end = datetime.now(timezone.utc)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                insert(visits).values(
                    id=visit_id,
                    start_date_time=end - timedelta(minutes=90),
                    end_date_time=end,
                    description="Synthetic visit for local testing",
                    rate=Decimal("40.00"),
                    status=VisitStatus.IN_PROGRESS,
                )
            )
        print(visit_id)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(seed())
