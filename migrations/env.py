import asyncio
from logging import INFO, basicConfig

from alembic import context
from sqlalchemy.engine import Connection

from app.billing.models import metadata as billing_metadata
from app.config import Settings
from app.db import make_engine
from app.visits.models import metadata as visits_metadata

basicConfig(level=INFO)
target_metadata = (visits_metadata, billing_metadata)
database_url = Settings.from_env().database_url


def include_name(name: str | None, type_: str, _parent_names: dict) -> bool:
    return type_ != "schema" or name in {"visits", "billing"}


def run_migrations(connection: Connection) -> None:
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        include_schemas=True,
        include_name=include_name,
    )
    with context.begin_transaction():
        context.run_migrations()


async def run_online() -> None:
    engine = make_engine(database_url)
    try:
        async with engine.connect() as connection:
            await connection.run_sync(run_migrations)
    finally:
        await engine.dispose()


if context.is_offline_mode():
    context.configure(url=database_url, target_metadata=target_metadata, literal_binds=True)
    with context.begin_transaction():
        context.run_migrations()
else:
    asyncio.run(run_online())
