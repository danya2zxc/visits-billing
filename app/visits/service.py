from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

from sqlalchemy import insert, select, update
from sqlalchemy.ext.asyncio import AsyncEngine

from app.contracts import VisitCompletedV1
from app.visits.models import VisitStatus, outbox, visits


class VisitNotFound(Exception):
    pass


class InvalidVisitTransition(Exception):
    def __init__(self, status: VisitStatus) -> None:
        self.status = status


def elapsed_microseconds(start: datetime, end: datetime) -> int:
    elapsed = end.astimezone(timezone.utc) - start.astimezone(timezone.utc)
    return elapsed // timedelta(microseconds=1)


async def complete_visit(engine: AsyncEngine, visit_id: UUID) -> None:
    async with engine.begin() as connection:
        # Evaluate the status under the same lock that protects the state change.
        result = await connection.execute(
            select(visits.c.status, visits.c.rate, visits.c.start_date_time, visits.c.end_date_time)
            .where(visits.c.id == visit_id)
            .with_for_update()
        )
        visit = result.one_or_none()
        if visit is None:
            raise VisitNotFound

        status = VisitStatus(visit.status)
        if status == VisitStatus.COMPLETED:
            return
        if status != VisitStatus.IN_PROGRESS:
            raise InvalidVisitTransition(status)

        event = VisitCompletedV1(
            event_id=uuid4(),
            type="VisitCompleted",
            version=1,
            visit_id=visit_id,
            hourly_rate=visit.rate,
            duration_microseconds=elapsed_microseconds(visit.start_date_time, visit.end_date_time),
        )
        await connection.execute(
            update(visits).where(visits.c.id == visit_id).values(status=VisitStatus.COMPLETED)
        )
        await connection.execute(
            insert(outbox).values(event_id=event.event_id, payload=event.model_dump(mode="json"))
        )
