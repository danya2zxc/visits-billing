from datetime import datetime, timedelta
from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

MAX_DURATION_MICROSECONDS = (datetime.max - datetime.min) // timedelta(microseconds=1)


class VisitCompletedV1(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: UUID
    type: Literal["VisitCompleted"]
    version: Annotated[int, Field(strict=True, ge=1, le=1)]
    visit_id: UUID
    hourly_rate: Annotated[
        Decimal, Field(ge=0, max_digits=12, decimal_places=2, allow_inf_nan=False)
    ]
    duration_microseconds: Annotated[int, Field(strict=True, gt=0, le=MAX_DURATION_MICROSECONDS)]
