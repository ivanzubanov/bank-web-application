import sys
import logging
import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI
from redis.asyncio import from_url
from aiokafka import AIOKafkaProducer

from bank_wallet import clients
from bank_wallet.config import settings
from bank_wallet.worker import listen_user_events, run_outbox_relay
from bank_wallet.router import wallet_router
from bank_wallet.admin_router import admin_router

logging.basicConfig(
    level=logging.INFO,
    stream=sys.stdout,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S"
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    clients.redis_client = from_url(
        settings.REDIS_URL,
        decode_responses=True
    )
    await clients.redis_client.ping()

    clients.kafka_producer = AIOKafkaProducer(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS
    )
    await clients.kafka_producer.start()

    worker_task = asyncio.create_task(listen_user_events())
    relay_task = asyncio.create_task(run_outbox_relay())

    yield

    worker_task.cancel()
    relay_task.cancel()
    await asyncio.gather(worker_task, relay_task, return_exceptions=True)

    if clients.redis_client:
        await clients.redis_client.close()
    if clients.kafka_producer:
        await clients.kafka_producer.stop()


app = FastAPI(title="Bank Wallet Service", lifespan=lifespan)
app.include_router(wallet_router)
app.include_router(admin_router)