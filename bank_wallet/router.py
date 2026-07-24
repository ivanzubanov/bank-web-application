from fastapi import APIRouter, Depends, Header
from sqlalchemy.ext.asyncio import AsyncSession
from pydantic import UUID4

from bank_wallet.database import get_db
from bank_wallet.idempotency import handle_idempotent_operation
from bank_wallet.services import WalletService
from bank_wallet.schemas import (
    DepositRequest,
    TransferRequest,
    ExchangeRequest,
    TransactionResponse,
    AccountResponse
)
from bank_wallet.dependencies import get_current_user_payload

wallet_router = APIRouter(
    prefix="/wallet",
    tags=["Wallet Operations"]
)

@wallet_router.post("/deposit", response_model=TransactionResponse)
async def deposit(
    body: DepositRequest,
    x_idempotency_key: UUID4 = Header(..., alias="X-Idempotency-Key"),
    db: AsyncSession = Depends(get_db),
):
    service = WalletService(db)
    return await handle_idempotent_operation(
        key=x_idempotency_key,
        db_session=db,
        action=lambda: service.deposit(
            account_id=body.account_id,
            amount=body.amount,
            idempotency_key=x_idempotency_key,
        ),
        response_schema=TransactionResponse,
    )


@wallet_router.post("/transfer", response_model=TransactionResponse)
async def transfer(
    body: TransferRequest,
    x_idempotency_key: UUID4 = Header(..., alias="X-Idempotency-Key"),
    user_payload: dict = Depends(get_current_user_payload),
    db: AsyncSession = Depends(get_db),
):
    user_id = int(user_payload.get("sub"))
    service = WalletService(db)
    return await handle_idempotent_operation(
        key=x_idempotency_key,
        db_session=db,
        action=lambda: service.transfer(
            user_id=user_id,
            sender_account_id=body.sender_account_id,
            receiver_account_id=body.receiver_account_id,
            amount=body.amount,
            idempotency_key=x_idempotency_key,
        ),
        response_schema=TransactionResponse,
    )


@wallet_router.post("/exchange", response_model=TransactionResponse)
async def exchange(
    body: ExchangeRequest,
    x_idempotency_key: UUID4 = Header(..., alias="X-Idempotency-Key"),
    user_payload: dict = Depends(get_current_user_payload),
    db: AsyncSession = Depends(get_db),
):
    user_id = int(user_payload.get("sub"))
    service = WalletService(db)
    return await handle_idempotent_operation(
        key=x_idempotency_key,
        db_session=db,
        action=lambda: service.exchange(
            user_id=user_id,
            from_account_id=body.from_account_id,
            to_account_id=body.to_account_id,
            amount=body.amount,
            idempotency_key=x_idempotency_key,
        ),
        response_schema=TransactionResponse,
    )

@wallet_router.get("/accounts", response_model=list[AccountResponse])
async def get_my_accounts(
    user_payload: dict = Depends(get_current_user_payload),
    db: AsyncSession = Depends(get_db),
):
    user_id = int(user_payload.get("sub"))
    service = WalletService(db)
    return await service.get_user_accounts(user_id)