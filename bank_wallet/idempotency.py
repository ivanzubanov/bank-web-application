import json
import logging
from typing import Any, Callable, Optional, Tuple
from fastapi import HTTPException, status
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from bank_wallet import clients
from bank_wallet.exceptions import (
    WalletBusinessException,
    AccessDeniedError,
    ResourceNotFoundError
)

logger = logging.getLogger(__name__)

class IdempotencyManager:

    def __init__(self):
        self.redis = clients.redis_client
        self.ttl = 86400

    async def try_start_operation(self, key: str) -> Tuple[bool, Optional[str]]:
        redis_key = f"idempotency:{key}"
        success = await self.redis.set(
            redis_key, "PROCESSING", ex=self.ttl, nx=True
        )
        if success:
            return True, None

        current_status = await self.redis.get(redis_key)
        status_str = (
            current_status.decode("utf-8")
            if isinstance(current_status, bytes)
            else current_status
        )
        return False, status_str

    async def complete_operation(self, key: str, response_payload: str) -> None:
        redis_key = f"idempotency:{key}"
        await self.redis.set(redis_key, response_payload, ex=self.ttl)

    async def unlock_operation(self, key: str) -> None:
        redis_key = f"idempotency:{key}"
        await self.redis.delete(redis_key)


async def handle_idempotent_operation(
    key: str,
    db_session: AsyncSession,
    action: Callable[[], Any],
    response_schema: type[BaseModel],
) -> Any:
    if not key:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="X-Idempotency-Key header is required",
        )

    manager = IdempotencyManager()
    is_new, saved_status = await manager.try_start_operation(key)

    if not is_new:
        if saved_status == "PROCESSING":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Transaction is already being processed",
            )
        if saved_status is None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Transaction lock released. Please retry your request.",
            )
        return json.loads(saved_status)

    try:
        result = await action()
        response_data = (
            response_schema.model_validate(result).model_dump(mode="json")
        )
        await db_session.commit()

    except WalletBusinessException as wbe:
        await db_session.rollback()
        await manager.unlock_operation(key)
        if isinstance(wbe, AccessDeniedError):
            http_status = status.HTTP_403_FORBIDDEN
        elif isinstance(wbe, ResourceNotFoundError):
            http_status = status.HTTP_404_NOT_FOUND
        else:
            http_status = status.HTTP_400_BAD_REQUEST
        raise HTTPException(status_code=http_status, detail=wbe.message)

    except HTTPException as he:
        await db_session.rollback()
        await manager.unlock_operation(key)
        raise he

    except Exception as e:
        await db_session.rollback()
        await manager.unlock_operation(key)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e)
        )
    try:
        await manager.complete_operation(key, json.dumps(response_data))
    except Exception as redis_err:
        logger.exception(
            f"Idempotency Redis error: failed to save response payload for key '{key}'. "
            f"Database state is consistent, returning success to client.",
            exc_info=redis_err
        )
    return result