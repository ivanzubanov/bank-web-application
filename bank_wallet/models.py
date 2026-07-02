import uuid
import decimal
import datetime
from enum import Enum
from typing import Optional
from sqlalchemy import String, Numeric, ForeignKey, func, JSON
from sqlalchemy.orm import Mapped, mapped_column

from bank_wallet.database import Base

class CurrencyEnum(str, Enum):
    USD = "USD"
    EUR = "EUR"
    BYN = "BYN"
    RUB = "RUB"

class TransactionTypeEnum(str, Enum):
    DEPOSIT = "DEPOSIT"
    TRANSFER = "TRANSFER"
    EXCHANGE = "EXCHANGE"

class AccountTable(Base):
    __tablename__ = "accounts"

    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[int] = mapped_column(index=True)
    currency: Mapped[CurrencyEnum] = mapped_column(String(10))
    balance: Mapped[decimal.Decimal] = mapped_column(
        Numeric(precision=12, scale=2), default=decimal.Decimal
    )

class TransactionTable(Base):
    __tablename__ = "transactions"

    id: Mapped[int] = mapped_column(primary_key=True)
    idempotency_key: Mapped[uuid.UUID] = mapped_column(unique=True, index=True)
    sender_account_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("accounts.id", ondelete="SET NULL")
    )
    receiver_account_id: Mapped[int] = mapped_column(ForeignKey("accounts.id"))
    amount: Mapped[decimal.Decimal] = mapped_column(
        Numeric(precision=12, scale=2)
    )
    currency: Mapped[CurrencyEnum] = mapped_column(String(10))
    commission: Mapped[decimal.Decimal] = mapped_column(
        Numeric(precision=12, scale=2), default=decimal.Decimal("0.00")
    )
    type: Mapped[TransactionTypeEnum] = mapped_column(String(20))
    created_at: Mapped[datetime.datetime] = mapped_column(
        server_default=func.now()
    )

class CommissionsTable(Base):
    __tablename__ = "commissions"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    operation_type: Mapped[TransactionTypeEnum] = mapped_column(
        String(20), unique=True
    )
    rate: Mapped[decimal.Decimal] = mapped_column(
        Numeric(precision=5, scale=4), default=decimal.Decimal("0.0000")
    )

class OutBoxTable(Base):
    __tablename__ = "outbox"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    topic: Mapped[str] = mapped_column(String(255))
    payload: Mapped[dict] = mapped_column(JSON)
    created_at: Mapped[datetime.datetime] = mapped_column(
        server_default=func.now()
    )