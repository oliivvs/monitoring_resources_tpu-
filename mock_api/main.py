
"""Тестовый HTTP-получатель событий мониторинга ТПУ."""

from collections import deque
from datetime import datetime, timezone
from hmac import compare_digest
import os
from threading import Lock
from typing import Literal
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Response, status

from app.config import AppSettings
from shared.schemas import StatusEventPayload, to_utc_iso


def create_mock_app(settings: AppSettings | None = None) -> FastAPI:
    settings = settings if settings is not None else AppSettings()

    app = FastAPI(
        title="ТПУ — Mock Events API",
        version="0.1.0",
    )

    # Для локальной демонстрации храним события в памяти.
    received: dict[UUID, StatusEventPayload] = {}
    lock = Lock()
    controllable = (
        settings.tpu_environment == "dev"
        and os.getenv("MONITORING_MOCK_CONTROL_ENABLED", "").lower() == "true"
    )
    mode = "accept"
    history = deque(maxlen=1000)

    @app.get("/health")
    def health():
        return {"status": "ok"}

    def authorize(authorization: str | None = Header(default=None)):
        # Токен берётся из конфигурации, а не из исходного кода.
        configured = settings.event_token

        if configured is None or not configured.get_secret_value().strip():
            raise HTTPException(
                status_code=503,
                detail="Mock API token is not configured",
            )

        scheme, _, token = (authorization or "").partition(" ")

        if (
            scheme.lower() != "bearer"
            or not token.isascii()
            or not configured.get_secret_value().isascii()
            or not compare_digest(
                token,
                configured.get_secret_value(),
            )
        ):
            raise HTTPException(
                status_code=401,
                detail="Unauthorized",
                headers={"WWW-Authenticate": "Bearer"},
            )

    if controllable:
        @app.post("/control/{action}", dependencies=[Depends(authorize)])
        def set_mode(action: Literal["fail", "accept"]):
            nonlocal mode
            with lock:
                mode = action
                return {"mode": mode}

        @app.get("/control/history", dependencies=[Depends(authorize)])
        def get_history():
            with lock:
                return {"mode": mode, "events": list(history)}

    @app.post(
        "/api/v1/status/events",
        status_code=status.HTTP_202_ACCEPTED,
        dependencies=[Depends(authorize)],
    )
    def receive_event(event: StatusEventPayload, response: Response):
        def record(code: int):
            if controllable:
                history.append({
                    "received_at": to_utc_iso(datetime.now(timezone.utc)),
                    "event_id": str(event.event_id),
                    "event_type": event.event_type,
                    "check_type": event.check_type,
                    "status": event.status,
                    "checked_at": to_utc_iso(event.checked_at),
                    "field_count": len(event.model_fields_set),
                    "http_status_code": code,
                })

        with lock:
            if mode == "fail":
                record(503)
                raise HTTPException(status_code=503, detail="Mock receiver temporarily unavailable")
            previous = received.get(event.event_id)

            if previous is not None:
                if previous != event:
                    record(409)
                    raise HTTPException(
                        status_code=409,
                        detail="event_id already used",
                    )

                # Точное повторение не создаёт новое событие.
                record(200)
                response.status_code = 200
                return {
                    "event_id": str(event.event_id),
                    "result": "duplicate",
                }

            received[event.event_id] = event
            record(202)

        return {
            "event_id": str(event.event_id),
            "result": "accepted",
        }

    return app


app = create_mock_app()
