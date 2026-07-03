import asyncio
import json
import logging
from pydantic import BaseModel
from aiokafka import AIOKafkaConsumer
from sqlalchemy import update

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
        "user_status_changes",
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
                        stmt = (
                            update(AccountTable)
                            .where(AccountTable.user_id == event.user_id)
                            .values(is_user_active=True)
                        )
                        await session.execute(stmt)

                    elif msg.topic == "user_status_changes":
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