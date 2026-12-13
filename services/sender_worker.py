
"""Фоновая обработка очереди HTTP-событий."""

import asyncio
import logging
from datetime import datetime, timezone
from time import monotonic
from uuid import uuid4

import httpx
from sqlalchemy import text
from sqlalchemy.engine import Engine

from app.config import AppSettings
from db.session import read_transaction
from services.sender import send_one_event
from shared.schemas import from_utc_iso


logger = logging.getLogger(__name__)

REPORT_INTERVAL_SECONDS = 60
NO_SUCCESS_WARNING_SECONDS = 300


def log_outbox_status(engine: Engine, *, now: datetime | None = None) -> None:
    """Сводка по сохранённой очереди, в том числе после перезапуска Sender."""
    with read_transaction(engine) as conn:
        row = conn.execute(text("""
            SELECT
                COUNT(*) FILTER (WHERE delivery_status = 'PENDING') AS pending,
                COUNT(*) FILTER (WHERE delivery_status = 'FAILED') AS failed,
                COUNT(*) FILTER (WHERE delivery_status = 'SENT') AS sent,
                MIN(created_at) FILTER (WHERE delivery_status = 'PENDING') AS oldest_pending,
                MIN(created_at) FILTER (WHERE delivery_status != 'SENT') AS oldest_unsent,
                MAX(delivered_at) FILTER (WHERE delivery_status = 'SENT') AS last_success
            FROM outbox_events
        """)).mappings().one()

    now = now or datetime.now(timezone.utc)
    oldest = row["oldest_pending"]
    age = max(0, int((now - from_utc_iso(oldest)).total_seconds())) if oldest else None
    logger.info(
        "Outbox PENDING=%d FAILED=%d SENT=%d oldest_pending_seconds=%s",
        row["pending"], row["failed"], row["sent"], age if age is not None else "-",
    )

    # Время простоя пустой очереди не является сбоем. При постоянном отказе
    # (например, 401) в очереди могут оставаться только FAILED.
    if row["oldest_unsent"] is None:
        return
    since = from_utc_iso(row["oldest_unsent"])
    if row["last_success"]:
        since = max(since, from_utc_iso(row["last_success"]))
    elapsed = int((now - since).total_seconds())
    if elapsed >= NO_SUCCESS_WARNING_SECONDS:
        logger.warning("Outbox нет успешных доставок no_success_seconds=%d", elapsed)


class OutboxSenderWorker:
    """Периодически отправляет события из Outbox."""

    def __init__(
        self,
        engine: Engine,
        settings: AppSettings,
        *,
        poll_seconds: float = 1.0,
        worker_id: str | None = None,
    ):
        if not 0.05 <= poll_seconds <= 60:
            raise ValueError(
                "poll_seconds должен быть от 0.05 до 60"
            )

        self._engine = engine
        self._settings = settings
        self._poll_seconds = poll_seconds
        self._worker_id = worker_id or f"sender-{uuid4().hex}"

        self._stop = asyncio.Event()
        self._started = False

    def stop(self):
        """Запрашивает штатную остановку."""
        self._stop.set()

    async def _run_loop(self, client: httpx.Client):
        next_report = monotonic()
        while not self._stop.is_set():
            # Не сканируем всю очередь при каждом событии или пустом опросе.
            if monotonic() >= next_report:
                try:
                    await asyncio.to_thread(log_outbox_status, self._engine)
                except Exception as exc:
                    logger.warning("Ошибка диагностики Outbox: %s", type(exc).__name__)
                next_report = monotonic() + REPORT_INTERVAL_SECONDS
                if self._stop.is_set():
                    break

            result = None

            try:
                # Синхронная отправка выполняется в отдельном
                # потоке и не блокирует asyncio-планировщик.
                result = await asyncio.to_thread(
                    send_one_event,
                    self._engine,
                    self._settings,
                    worker_id=self._worker_id,
                    client=client,
                )

            except Exception as exc:
                # Не записываем текст ошибки: там могут
                # оказаться адреса и секретные данные.
                logger.error(
                    "Ошибка отправителя событий: %s",
                    type(exc).__name__,
                )

            if self._stop.is_set():
                break

            # Если событие отправлено или обработано,
            # проверяем очередь снова без задержки.
            if result is not None:
                continue

            # Если очередь пуста или произошла ошибка,
            # ждём следующего опроса.
            try:
                await asyncio.wait_for(
                    self._stop.wait(),
                    timeout=self._poll_seconds,
                )
            except TimeoutError:
                pass

    async def run(
        self,
        *,
        client: httpx.Client | None = None,
    ):
        """Запускает обработку до вызова stop()."""

        if self._started:
            raise RuntimeError(
                "Повторный запуск worker запрещён"
            )

        if self._settings.event_post_url is None:
            raise ValueError(
                "Не задан MONITORING_EVENT_POST_URL"
            )

        token = self._settings.event_token
        if token is None or not token.get_secret_value().strip():
            raise ValueError(
                "Не задан MONITORING_EVENT_TOKEN"
            )

        self._started = True

        logger.info("Обработчик Outbox запущен")

        try:
            if client is None:
                with httpx.Client() as own_client:
                    await self._run_loop(own_client)
            else:
                await self._run_loop(client)
        finally:
            logger.info("Обработчик Outbox остановлен")
