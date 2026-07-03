import decimal
import json
from importlib.resources import Resource
from typing import List, Optional
from sqlalchemy import select
from pydantic import UUID4
from sqlalchemy.ext.asyncio import AsyncSession
from fastapi import HTTPException, status

from bank_wallet.exceptions import (
    InsufficientFundsError,
    CurrencyMismatchError,
    AccessDeniedError,
    WalletBusinessException, ResourceNotFoundError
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
            sender_account_id: int,
            receiver_account_id: int,
            amount: decimal.Decimal,
            idempotency_key: UUID4
    ) -> TransactionTable:
        rate = await self.get_commission_rate(TransactionTypeEnum.TRANSFER)
        commission = (amount * rate).quantize(decimal.Decimal("0.01"), rounding=decimal.ROUND_HALF_UP)
        total_deduction = amount + commission

        first_id, second_id = sorted([sender_account_id, receiver_account_id])

        query_first = select(AccountTable).where(AccountTable.id == first_id).with_for_update()
        query_second = select(AccountTable).where(AccountTable.id == second_id).with_for_update()

        res_first = await self.db.execute(query_first)
        acc_first = res_first.scalar_one_or_none()
        if not acc_first:
            raise WalletBusinessException(f"Account {first_id} not found")

        res_second = await self.db.execute(query_second)
        acc_second = res_second.scalar_one_or_none()
        if not acc_second:
            raise WalletBusinessException(f"Account {second_id} not found")

        accounts_map = {acc_first.id: acc_first, acc_second.id: acc_second}
        sender = accounts_map[sender_account_id]
        receiver = accounts_map[receiver_account_id]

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

        if from_account.balance < amount:
            raise InsufficientFundsError("Insufficient funds on the source account")

        rate = await self.rates_provider.get_live_rate(from_account.currency, to_account.currency)

        target_amount = (amount * rate).quantize(decimal.Decimal("0.01"), rounding=decimal.ROUND_HALF_UP)

        from_account.balance -= amount
        to_account.balance += target_amount

        transaction = TransactionTable(
            idempotency_key=idempotency_key,
            sender_account_id=from_account_id,
            receiver_account_id=to_account_id,
            amount=amount,
            currency=from_account.currency,
            commission=decimal.Decimal("0.00"),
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
