from enum import StrEnum

from sqlalchemy import (
    CheckConstraint,
    Column,
    MetaData,
    Numeric,
    String,
    Table,
    UniqueConstraint,
    Uuid,
)


class BillingStatus(StrEnum):
    CREATED = "created"
    REVERSED = "reversed"


metadata = MetaData(schema="billing")

billing_records = Table(
    "billing_record",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("visit_id", Uuid, nullable=False),
    Column("amount", Numeric(24, 2), nullable=False),
    Column("status", String(16), nullable=False),
    UniqueConstraint("visit_id", name="uq_billing_record_visit_id"),
    CheckConstraint("amount >= 0 AND amount <> 'NaN'::numeric", name="ck_billing_record_amount"),
    CheckConstraint("status IN ('created', 'reversed')", name="ck_billing_record_status"),
)
