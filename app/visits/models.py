from enum import StrEnum

from sqlalchemy import (
    CheckConstraint,
    Column,
    DateTime,
    Index,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    Text,
    Uuid,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB


class VisitStatus(StrEnum):
    SCHEDULED = "scheduled"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    CANCELED = "canceled"
    MISSED = "missed"


metadata = MetaData(schema="visits")

visits = Table(
    "visit",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("start_date_time", DateTime(timezone=True), nullable=False),
    Column("end_date_time", DateTime(timezone=True), nullable=False),
    Column("description", Text, nullable=False),
    Column("rate", Numeric(12, 2), nullable=False),
    Column("status", String(16), nullable=False),
    CheckConstraint("end_date_time > start_date_time", name="ck_visit_positive_duration"),
    CheckConstraint(
        "start_date_time >= TIMESTAMPTZ '0001-01-01 00:00:00+00' AND "
        "end_date_time <= TIMESTAMPTZ '9999-12-31 23:59:59.999999+00'",
        name="ck_visit_supported_times",
    ),
    CheckConstraint("rate >= 0 AND rate <> 'NaN'::numeric", name="ck_visit_valid_rate"),
    CheckConstraint(
        "status IN ('scheduled', 'in_progress', 'completed', 'canceled', 'missed')",
        name="ck_visit_status",
    ),
)

outbox = Table(
    "outbox",
    metadata,
    Column("event_id", Uuid, primary_key=True),
    Column("payload", JSONB, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("published_at", DateTime(timezone=True)),
    Column("attempt_count", Integer, nullable=False, server_default="0"),
    Column("next_attempt_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)

Index(
    "ix_outbox_pending_due",
    outbox.c.next_attempt_at,
    outbox.c.created_at,
    outbox.c.event_id,
    postgresql_where=outbox.c.published_at.is_(None),
)
