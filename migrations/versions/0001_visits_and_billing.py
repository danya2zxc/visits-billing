"""Create the Visits and Billing schemas and their tables."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(sa.schema.CreateSchema("visits"))
    op.execute(sa.schema.CreateSchema("billing"))

    op.create_table(
        "visit",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("start_date_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("end_date_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("rate", sa.Numeric(12, 2), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.CheckConstraint("end_date_time > start_date_time", name="ck_visit_positive_duration"),
        sa.CheckConstraint(
            "start_date_time >= TIMESTAMPTZ '0001-01-01 00:00:00+00' AND "
            "end_date_time <= TIMESTAMPTZ '9999-12-31 23:59:59.999999+00'",
            name="ck_visit_supported_times",
        ),
        sa.CheckConstraint("rate >= 0 AND rate <> 'NaN'::numeric", name="ck_visit_valid_rate"),
        sa.CheckConstraint(
            "status IN ('scheduled', 'in_progress', 'completed', 'canceled', 'missed')",
            name="ck_visit_status",
        ),
        schema="visits",
    )

    op.create_table(
        "outbox",
        sa.Column("event_id", sa.Uuid(), primary_key=True),
        sa.Column("payload", JSONB(), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column("published_at", sa.DateTime(timezone=True)),
        sa.Column("attempt_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        schema="visits",
    )
    op.create_index(
        "ix_outbox_pending_due",
        "outbox",
        ["next_attempt_at", "created_at", "event_id"],
        postgresql_where=sa.text("published_at IS NULL"),
        schema="visits",
    )

    op.create_table(
        "billing_record",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("visit_id", sa.Uuid(), nullable=False),
        sa.Column("amount", sa.Numeric(24, 2), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.UniqueConstraint("visit_id", name="uq_billing_record_visit_id"),
        sa.CheckConstraint(
            "amount >= 0 AND amount <> 'NaN'::numeric", name="ck_billing_record_amount"
        ),
        sa.CheckConstraint("status IN ('created', 'reversed')", name="ck_billing_record_status"),
        schema="billing",
    )


def downgrade() -> None:
    op.drop_table("billing_record", schema="billing")
    op.drop_table("outbox", schema="visits")
    op.drop_table("visit", schema="visits")
    op.execute(sa.schema.DropSchema("billing"))
    op.execute(sa.schema.DropSchema("visits"))
