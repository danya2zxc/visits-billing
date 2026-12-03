from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.config import Settings
from app.db import make_engine
from app.visits.router import build_router


def create_app(database_url: str | None = None) -> FastAPI:
    engine = make_engine(database_url or Settings.from_env().database_url)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await engine.dispose()

    app = FastAPI(title="Visits and Billing", version="1.0.0", lifespan=lifespan)
    app.include_router(build_router(engine))
    return app


app = create_app()
