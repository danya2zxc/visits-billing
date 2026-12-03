import json
from datetime import datetime
from decimal import Decimal
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest
from pydantic import ValidationError

from app.billing.service import calculate_amount
from app.contracts import VisitCompletedV1
from app.visits.service import elapsed_microseconds


@pytest.mark.parametrize(
    ("hourly_rate", "duration_microseconds", "amount"),
    [
        ("40.00", 5_400_000_000, "60.00"),
        ("12.34", 3_600_000_000, "12.34"),
        ("0.30", 60_000_000, "0.01"),
        ("0.00", 3_600_000_000, "0.00"),
    ],
    ids=["ninety-minutes", "one-hour", "half-cent", "zero-rate"],
)
def test_amount_uses_decimal_and_rounds_to_cents(hourly_rate, duration_microseconds, amount):
    result = calculate_amount(Decimal(hourly_rate), duration_microseconds)
    assert result == Decimal(amount)
    assert result.as_tuple().exponent == -2


def new_event() -> VisitCompletedV1:
    return VisitCompletedV1(
        event_id=uuid4(),
        type="VisitCompleted",
        version=1,
        visit_id=uuid4(),
        hourly_rate=Decimal("40.25"),
        duration_microseconds=5_400_000_000,
    )


def test_event_round_trip_contains_only_the_billing_contract():
    event = new_event()
    wire = event.model_dump_json()
    assert json.loads(wire) == {
        "event_id": str(event.event_id),
        "type": "VisitCompleted",
        "version": 1,
        "visit_id": str(event.visit_id),
        "hourly_rate": "40.25",
        "duration_microseconds": 5_400_000_000,
    }
    assert VisitCompletedV1.model_validate_json(wire) == event


@pytest.mark.parametrize(
    "invalid_fields",
    [
        {"version": 2},
        {"version": True},
        {"version": 1.0},
        {"type": "VisitCanceled"},
        {"duration_microseconds": 0},
        {"hourly_rate": "-0.01"},
    ],
    ids=[
        "future-version",
        "boolean-version",
        "float-version",
        "wrong-event",
        "zero-duration",
        "negative-rate",
    ],
)
def test_event_rejects_invalid_values(invalid_fields):
    payload = new_event().model_dump(mode="json")
    with pytest.raises(ValidationError):
        VisitCompletedV1.model_validate_json(json.dumps({**payload, **invalid_fields}))


@pytest.mark.parametrize("missing", ["type", "version"])
def test_event_requires_its_discriminator_and_version(missing):
    payload = new_event().model_dump(mode="json")
    del payload[missing]
    with pytest.raises(ValidationError):
        VisitCompletedV1.model_validate(payload)


def test_duration_counts_elapsed_time_across_a_repeated_local_hour():
    paris = ZoneInfo("Europe/Paris")
    start = datetime(2025, 10, 26, 2, 30, tzinfo=paris, fold=0)
    end = datetime(2025, 10, 26, 2, 30, tzinfo=paris, fold=1)

    assert elapsed_microseconds(start, end) == 3_600_000_000
