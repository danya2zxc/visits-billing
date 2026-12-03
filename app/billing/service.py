from decimal import ROUND_HALF_UP, Decimal, localcontext
from uuid import uuid4

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine

from app.billing.models import BillingStatus, billing_records
from app.contracts import VisitCompletedV1

MICROSECONDS_PER_HOUR = 3_600_000_000
CENT = Decimal("0.01")


def calculate_amount(hourly_rate: Decimal, duration_microseconds: int) -> Decimal:
    # The contract allows 12 rate digits and up to 18 duration digits.
    with localcontext(prec=40):
        amount = hourly_rate * duration_microseconds / MICROSECONDS_PER_HOUR
        return amount.quantize(CENT, rounding=ROUND_HALF_UP)


async def store_bill(engine: AsyncEngine, event: VisitCompletedV1) -> bool:
    amount = calculate_amount(event.hourly_rate, event.duration_microseconds)
    statement = (
        insert(billing_records)
        .values(id=uuid4(), visit_id=event.visit_id, amount=amount, status=BillingStatus.CREATED)
        .on_conflict_do_nothing(index_elements=[billing_records.c.visit_id])
        .returning(billing_records.c.id)
    )
    async with engine.begin() as connection:
        inserted_id = (await connection.execute(statement)).scalar_one_or_none()
    return inserted_id is not None
