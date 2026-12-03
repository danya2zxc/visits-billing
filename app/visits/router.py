from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncEngine

from app.visits.models import VisitStatus
from app.visits.service import InvalidVisitTransition, VisitNotFound, complete_visit


class CompletedVisit(BaseModel):
    id: UUID
    status: VisitStatus


def build_router(engine: AsyncEngine) -> APIRouter:
    router = APIRouter(prefix="/api/visits", tags=["Visits"])

    @router.post(
        "/{id}/complete",
        responses={404: {"description": "Visit not found"}, 409: {"description": "Invalid status"}},
    )
    async def complete(id: UUID) -> CompletedVisit:
        try:
            await complete_visit(engine, id)
        except VisitNotFound as exc:
            raise HTTPException(status_code=404, detail="Visit not found") from exc
        except InvalidVisitTransition as exc:
            raise HTTPException(
                status_code=409,
                detail=f"Cannot complete a visit with status '{exc.status.value}'",
            ) from exc
        return CompletedVisit(id=id, status=VisitStatus.COMPLETED)

    return router
