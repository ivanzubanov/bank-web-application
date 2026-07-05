import asyncio
import json
import logging
from decimal import Decimal
from pydantic import BaseModel
from aiokafka import AIOKafkaConsumer
from sqlalchemy import update, select

from bank_wallet.config import settings
from bank_wallet.database import AsyncSessionLocal
from bank_wallet.models import AccountTable

logger = logging.getLogger("bank_wallet_worker")


class UserActivatedPayload(BaseModel):
    user_id: int


class UserStatusChangedPayload(BaseModel):
    user_id: int
    is_banned: bool


async def listen_user_events():
    consumer = AIOKafkaConsumer(
        "user_activated",
        "user_status_events",
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        group_id="wallet-status-sync-group",
        enable_auto_commit=False,
        auto_offset_reset="earliest"
    )

    await consumer.start()

    try:
        async for msg in consumer:
            try:
                payload = json.loads(msg.value.decode("utf-8"))

                async with AsyncSessionLocal() as session:
                    if msg.topic == "user_activated":
                        event = UserActivatedPayload(**payload)

                        existing_stmt = select(AccountTable.currency).where(AccountTable.user_id == event.user_id)
                        existing_result = await session.execute(existing_stmt)
                        existing_currencies = set(existing_result.scalars().all())

                        target_currencies = ["USD", "EUR", "BYN", "RUB"]
                        new_accounts = []

                        for curr in target_currencies:
                            if curr not in existing_currencies:
                                new_accounts.append(
                                    AccountTable(
                                        user_id=event.user_id,
                                        currency=curr,
                                        balance=Decimal("0.00"),
                                        is_user_active=True
                                    )
                                )

                        if new_accounts:
                            session.add_all(new_accounts)
                            logger.info(f"Created {len(new_accounts)} accounts for user {event.user_id}")
                        else:
                            logger.info(f"Accounts for user {event.user_id} already exist. Skipping creation.")

                    elif msg.topic == "user_status_events":
                        event = UserStatusChangedPayload(**payload)
                        stmt = (
                            update(AccountTable)
                            .where(AccountTable.user_id == event.user_id)
                            .values(is_user_banned=event.is_banned)
                        )
                        await session.execute(stmt)

                    await session.commit()

                await consumer.commit()

            except Exception as e:
                logger.error(f"Error processing status event: {e}")

    except asyncio.CancelledError:
        raise
    finally:
        await consumer.stop()