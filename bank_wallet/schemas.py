import decimal
import datetime
from pydantic import BaseModel, Field, field_validator, ConfigDict
from bank_wallet.models import TransactionTypeEnum, CurrencyEnum

class ExchangeRateUpdateRequest(BaseModel):
    from_currency: CurrencyEnum
    to_currency: CurrencyEnum
    rate: decimal.Decimal = Field(gt=0, max_digits=12, decimal_places=4)

class ExchangeRateResponse(BaseModel):
    id: int
    from_currency: CurrencyEnum
    to_currency: CurrencyEnum
    rate: decimal.Decimal
    updated_at: datetime.datetime

    model_config = ConfigDict(from_attributes=True)

class DepositRequest(BaseModel):
    account_id: int
    amount: decimal.Decimal = Field(gt=0, max_digits=12, decimal_places=2)

class TransferRequest(BaseModel):
    sender_account_id: int
    receiver_account_id: int
    amount: decimal.Decimal = Field(gt=0, max_digits=12, decimal_places=2)

    @field_validator("receiver_account_id")
    @classmethod
    def check_different_accounts(cls, v: int, info) -> int:
        if "sender_account_id" in info.data and v == info.data["sender_account_id"]:
            raise ValueError("Sender and receiver accounts must be different")
        return v

class ExchangeRequest(BaseModel):
    from_account_id: int
    to_account_id: int
    amount: decimal.Decimal = Field(gt=0, max_digits=12, decimal_places=2)

    @field_validator("to_account_id")
    @classmethod
    def check_different_wallets(cls, v: int, info) -> int:
        if "from_account_id" in info.data and v == info.data["from_account_id"]:
            raise ValueError("Source and destination accounts must be different")
        return v

class CommissionUpdateRequest(BaseModel):
    operation_type: TransactionTypeEnum
    rate: decimal.Decimal = Field(ge=0, le=1, max_digits=5, decimal_places=4)

class TransactionResponse(BaseModel):
    id: int
    sender_account_id: int | None
    receiver_account_id: int
    amount: decimal.Decimal
    currency: str
    commission: decimal.Decimal
    type: TransactionTypeEnum

    model_config = ConfigDict(from_attributes=True)

class AccountResponse(BaseModel):
    id: int
    user_id: int
    currency: CurrencyEnum
    balance: decimal.Decimal

    model_config = ConfigDict(from_attributes=True)


class CommissionResponse(BaseModel):
    id: int
    operation_type: TransactionTypeEnum
    rate: decimal.Decimal

    model_config = ConfigDict(from_attributes=True)