from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from bank_auth.database import get_db
from bank_auth.dependencies import verify_internal_token
from bank_auth.services import get_user_status_internal

internal_router = APIRouter(
    prefix="/internal",
    tags=["Internal"]
)

@internal_router.get(
    "/users/{user_id}",
    dependencies=[Depends(verify_internal_token)]
)
async def get_user_internal_status_endpoint(
    user_id: int,
    db: AsyncSession = Depends(get_db)
):
    return await get_user_status_internal(user_id, db)