from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine


def make_engine(database_url: str, *, operation_timeout: float | None = None) -> AsyncEngine:
    # Keep PostgreSQL's default $user entry from shadowing our schema names.
    connect_args: dict[str, object] = {
        "server_settings": {"timezone": "UTC", "search_path": "public"},
    }
    if operation_timeout is not None:
        connect_args.update(timeout=operation_timeout, command_timeout=operation_timeout)
    return create_async_engine(
        database_url,
        isolation_level="READ COMMITTED",
        pool_pre_ping=True,
        hide_parameters=True,
        connect_args=connect_args,
    )
