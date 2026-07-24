import sys
import logging
import asyncio
from bank_notify.worker import run_worker_loop

logging.basicConfig(
    level=logging.INFO,
    stream=sys.stdout,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S"
)

async def start_worker():
    logging.info("Background notification worker starting directly...")
    await run_worker_loop()

if __name__ == "__main__":
    try:
        asyncio.run(start_worker())
    except (KeyboardInterrupt, SystemExit):
        logging.info("Background notification worker stopped gracefully.")
    except Exception as e:
        logging.critical(f"Worker crashed with unexpected error: {e}")