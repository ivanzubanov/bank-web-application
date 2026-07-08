import httpx
import decimal
from typing import Sequence
from sqlalchemy import select, insert
from pydantic import UUID4
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.dialects.postgresql import insert
from fastapi import HTTPException, status

from bank_wallet.config import settings
from bank_wallet.exceptions import (
    InsufficientFundsError,
    CurrencyMismatchError,
    AccessDeniedError,
    ResourceNotFoundError
)
from bank_wallet.models import (
    AccountTable,
    TransactionTable,
    CommissionsTable,
    OutboxTable,
    TransactionTypeEnum,
    CurrencyEnum,
    ExchangeRateTable
)


class DatabaseRatesProvider:

    def __init__(self, db_session: AsyncSession):
        self.db = db_session

    async def get_live_rate(self, from_currency: CurrencyEnum, to_currency: CurrencyEnum) -> decimal.Decimal:
        if from_currency == to_currency:
            return decimal.Decimal("1.0000")

        stmt = select(ExchangeRateTable.rate).where(
            ExchangeRateTable.from_currency == from_currency,
            ExchangeRateTable.to_currency == to_currency
        )
        result = await self.db.execute(stmt)
        rate = result.scalar_one_or_none()

        if not rate:
            raise ResourceNotFoundError(f"Exchange rate from {from_currency} to {to_currency} is not configured in DB.")

        return rate

class WalletService:
    def __init__(self, db_session: AsyncSession):
        self.db = db_session
        self.rates_provider = DatabaseRatesProvider(db_session)

    async def _verify_user_status_http(self, user_id: int) -> None:
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(2.0, connect=1.0)) as client:
                response = await client.get(
                    f"{settings.AUTH_SERVICE_URL}/internal/users/{user_id}",
                    headers={"X-Internal-Token": settings.INTERNAL_SECRET_TOKEN}
                )

                if response.status_code == 404:
                    raise HTTPException(
                        status_code=status.HTTP_404_NOT_FOUND,
                        detail=f"User {user_id} not found in authentication system"
                    )

                response.raise_for_status()
                auth_data = response.json()

                if not auth_data.get("is_active") or auth_data.get("is_banned"):
                    raise HTTPException(
                        status_code=status.HTTP_403_FORBIDDEN,
                        detail=f"Access denied: User {user_id} is inactive or banned"
                    )

        except httpx.HTTPError as e:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Authentication service is temporarily unavailable. Transaction aborted."
            )

    async def get_commission_rate(self, operation_type: TransactionTypeEnum) -> decimal.Decimal:
        query = select(CommissionsTable.rate).where(CommissionsTable.operation_type == operation_type)
        result = await self.db.execute(query)
        rate = result.scalar_one_or_none()
        return rate if rate is not None else decimal.Decimal("0.0000")

    async def deposit(
            self,
            account_id: int,
            amount: decimal.Decimal,
            idempotency_key: UUID4
    ) -> TransactionTable:
        query = select(AccountTable).where(AccountTable.id == account_id).with_for_update()
        result = await self.db.execute(query)
        account = result.scalar_one_or_none()
        if not account:
            raise ResourceNotFoundError(f"Account {account_id} not found")

        account.balance += amount

        transaction = TransactionTable(
            idempotency_key=idempotency_key,
            sender_account_id=None,
            receiver_account_id=account.id,
            amount=amount,
            currency=account.currency,
            commission=decimal.Decimal("0.00"),
            type=TransactionTypeEnum.DEPOSIT,
        )
        self.db.add(transaction)
        await self.db.flush()

        outbox_event = OutboxTable(
            topic="transaction_receipts",
            payload={
                "transaction_id": transaction.id,
                "type": transaction.type.value,
                "amount": str(transaction.amount),
                "currency": transaction.currency,
                "receiver_account_id": transaction.receiver_account_id,
            },
        )
        self.db.add(outbox_event)
        return transaction

    async def transfer(
            self,
            user_id: int,
            sender_account_id: int,
            receiver_account_id: int,
            amount: decimal.Decimal,
            idempotency_key: UUID4
    ) -> TransactionTable:
        await self._verify_user_status_http(user_id)

        rate = await self.get_commission_rate(TransactionTypeEnum.TRANSFER)
        commission = (amount * rate).quantize(decimal.Decimal("0.01"), rounding=decimal.ROUND_HALF_UP)
        total_deduction = amount + commission

        stmt = (
            select(AccountTable)
            .where(AccountTable.id.in_([sender_account_id, receiver_account_id]))
            .order_by(AccountTable.id)
            .with_for_update()
        )
        result = await self.db.execute(stmt)
        accounts = result.scalars().all()

        accounts_map = {a.id: a for a in accounts}
        sender = accounts_map.get(sender_account_id)
        receiver = accounts_map.get(receiver_account_id)

        if not sender:
            raise ResourceNotFoundError(f"Sender account {sender_account_id} not found")
        if not receiver:
            raise ResourceNotFoundError(f"Receiver account {receiver_account_id} not found")

        if sender.user_id != user_id:
            raise AccessDeniedError("Access denied: You do not own the sender account")

        await self._verify_user_status_http(receiver.user_id)

        if not sender.is_user_active or sender.is_user_banned:
            raise AccessDeniedError("Access denied: Sender account is inactive or banned")

        if not receiver.is_user_active or receiver.is_user_banned:
            raise AccessDeniedError("Access denied: Receiver account is inactive or banned")

        if sender.balance < total_deduction:
            raise InsufficientFundsError("Insufficient funds on sender account")

        if sender.currency != receiver.currency:
            raise CurrencyMismatchError("Currency mismatch for P2P transfer")

        sender.balance -= total_deduction
        receiver.balance += amount

        transaction = TransactionTable(
            idempotency_key=idempotency_key,
            sender_account_id=sender.id,
            receiver_account_id=receiver.id,
            amount=amount,
            currency=sender.currency,
            commission=commission,
            type=TransactionTypeEnum.TRANSFER,
        )
        self.db.add(transaction)
        await self.db.flush()

        outbox_event = OutboxTable(
            topic="transaction_receipts",
            payload={
                "transaction_id": transaction.id,
                "type": transaction.type.value,
                "amount": str(transaction.amount),
                "currency": transaction.currency,
                "commission": str(transaction.commission),
                "sender_account_id": transaction.sender_account_id,
                "receiver_account_id": transaction.receiver_account_id,
            },
        )
        self.db.add(outbox_event)
        return transaction

    async def exchange(
            self,
            user_id: int,
            from_account_id: int,
            to_account_id: int,
            amount: decimal.Decimal,
            idempotency_key: UUID4
    ) -> TransactionTable:

        stmt = (
            select(AccountTable)
            .where(AccountTable.id.in_([from_account_id, to_account_id]))
            .order_by(AccountTable.id)
            .with_for_update()
        )
        result = await self.db.execute(stmt)
        accounts = result.scalars().all()

        account_map = {a.id: a for a in accounts}
        from_account = account_map.get(from_account_id)
        to_account = account_map.get(to_account_id)

        if not from_account or not to_account:
            raise ResourceNotFoundError("One or both accounts not found")

        if from_account.user_id != user_id or to_account.user_id != user_id:
            raise AccessDeniedError("You do not own these accounts")

        if not from_account.is_user_active or from_account.is_user_banned:
            raise AccessDeniedError("Access denied: Account is inactive or banned")

        commission_rate = await self.get_commission_rate(TransactionTypeEnum.EXCHANGE)
        commission = (amount * commission_rate).quantize(decimal.Decimal("0.01"), rounding=decimal.ROUND_HALF_UP)
        total_deduction = amount + commission

        if from_account.balance < total_deduction:
            raise InsufficientFundsError("Insufficient funds on the source account")

        rate = await self.rates_provider.get_live_rate(from_account.currency, to_account.currency)

        target_amount = (amount * rate).quantize(decimal.Decimal("0.01"), rounding=decimal.ROUND_HALF_UP)

        from_account.balance -= total_deduction
        to_account.balance += target_amount

        transaction = TransactionTable(
            idempotency_key=idempotency_key,
            sender_account_id=from_account_id,
            receiver_account_id=to_account_id,
            amount=amount,
            currency=from_account.currency,
            commission=commission,
            type=TransactionTypeEnum.EXCHANGE
        )

        self.db.add(transaction)
        await self.db.flush()

        outbox_event = OutboxTable(
            topic="transaction_receipts",
            payload={
                "transaction_id": transaction.id,
                "type": transaction.type.value,
                "amount": str(transaction.amount),
                "currency": transaction.currency,
                "commission": str(transaction.commission),
                "sender_account_id": transaction.sender_account_id,
                "receiver_account_id": transaction.receiver_account_id,
            },
        )
        self.db.add(outbox_event)

        return transaction

    async def update_commission(
            self,
            operation_type: TransactionTypeEnum,
            rate: decimal.Decimal
    ) -> CommissionsTable:
        stmt = (
            insert(CommissionsTable)
            .values(operation_type=operation_type, rate=rate)
            .on_conflict_do_update(
                index_elements=[CommissionsTable.operation_type],
                set_={"rate": rate}
            )
            .returning(CommissionsTable)
        )

        result = await self.db.execute(stmt)
        await self.db.commit()
        return result.scalar_one()

    async def get_all_accounts(
            self,
            limit: int = 100,
            offset: int = 0
    ) -> Sequence[AccountTable]:
        stmt = select(AccountTable).limit(limit).offset(offset)
        result = await self.db.execute(stmt)
        return result.scalars().all()

    async def get_all_transactions(
            self,
            limit: int = 100,
            offset: int = 0
    ) -> Sequence[TransactionTable]:
        stmt = (
            select(TransactionTable)
            .order_by(TransactionTable.created_at.desc())
            .limit(limit)
            .offset(offset)
        )
        result = await self.db.execute(stmt)
        return result.scalars().all()

    async def get_all_users_with_accounts(self) -> Sequence[int]:
        stmt = select(AccountTable.user_id).distinct()
        result = await self.db.execute(stmt)
        return result.scalars().all()

    async def get_user_accounts(self, user_id: int) -> Sequence[AccountTable]:
        stmt = select(AccountTable).where(AccountTable.user_id == user_id)
        result = await self.db.execute(stmt)
        return result.scalars().all()

    async def update_exchange_rate(
            self,
            from_currency: CurrencyEnum,
            to_currency: CurrencyEnum,
            rate: decimal.Decimal
    ) -> ExchangeRateTable:
        stmt = (
            insert(ExchangeRateTable)
            .values(from_currency=from_currency, to_currency=to_currency, rate=rate)
            .on_conflict_do_update(
                constraint="uq_from_to_currency",
                set_={"rate": rate}
            )
            .returning(ExchangeRateTable)
        )

        result = await self.db.execute(stmt)
        await self.db.commit()
        return result.scalar_one()