from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from bank_wallet.database import get_db
from bank_wallet.dependencies import RoleChecker
from bank_wallet.models import UserRole
from bank_wallet.services import WalletService
from bank_wallet.schemas import (
    CommissionUpdateRequest,
    CommissionResponse,
    AccountResponse,
    TransactionResponse,
    ExchangeRateUpdateRequest,
    ExchangeRateResponse
)

admin_router = APIRouter(
    prefix="/admin",
    tags=["Admin Operations"],
    dependencies=[Depends(RoleChecker([UserRole.ADMIN]))]
)


@admin_router.put("/commissions", response_model=CommissionResponse)
async def update_commission(
    body: CommissionUpdateRequest,
    db: AsyncSession = Depends(get_db),
):
    service = WalletService(db)
    return await service.update_commission(
        operation_type=body.operation_type,
        rate=body.rate
    )


@admin_router.get("/accounts", response_model=list[AccountResponse])
async def get_all_accounts(
    limit: int = Query(default=100, ge=1, le=1000, description="Количество выводимых строк"),
    offset: int = Query(default=0, ge=0, description="Смещение выборки"),
    db: AsyncSession = Depends(get_db),
):
    service = WalletService(db)
    return await service.get_all_accounts(limit=limit, offset=offset)


@admin_router.get("/transactions", response_model=list[TransactionResponse])
async def get_all_transactions(
    limit: int = Query(default=100, ge=1, le=1000, description="Количество выводимых строк"),
    offset: int = Query(default=0, ge=0, description="Смещение выборки"),
    db: AsyncSession = Depends(get_db),
):
    service = WalletService(db)
    return await service.get_all_transactions(limit=limit, offset=offset)


@admin_router.get("/users", response_model=list[int])
async def get_all_users_with_accounts(
    db: AsyncSession = Depends(get_db),
):
    service = WalletService(db)
    return await service.get_all_users_with_accounts()

@admin_router.put("/rates", response_model=ExchangeRateResponse)
async def update_exchange_rate(
    body: ExchangeRateUpdateRequest,
    db: AsyncSession = Depends(get_db),
):
    service = WalletService(db)
    return await service.update_exchange_rate(
        from_currency=body.from_currency,
        to_currency=body.to_currency,
        rate=body.rate
    )