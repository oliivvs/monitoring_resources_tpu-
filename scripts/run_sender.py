
"""Запуск фоновой отправки событий мониторинга ТПУ."""

import asyncio
import logging
import signal

from app.config import AppSettings
from app.database import get_engine
from services.sender_worker import OutboxSenderWorker


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=level.upper(),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    # У HTTPX в INFO есть URL, у транспорта httpcore в DEBUG — адреса и заголовки.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


async def main():
    settings = AppSettings()

    settings.sender_destination()

    configure_logging(settings.app_log_level)

    worker = OutboxSenderWorker(
        engine=get_engine(),
        settings=settings,
        poll_seconds=1.0,
    )

    loop = asyncio.get_running_loop()

    # SIGINT (Ctrl+C) и SIGTERM останавливают обработчик
    # после завершения текущей отправки.
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, worker.stop)

    try:
        await worker.run()
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)


if __name__ == "__main__":
    asyncio.run(main())
