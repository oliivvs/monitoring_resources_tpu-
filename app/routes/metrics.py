"""Внутренняя выдача Prometheus, отдельно от API ОКО и Oracle Sync."""
import asyncio
from contextlib import asynccontextmanager
from time import monotonic

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from prometheus_client import CONTENT_TYPE_LATEST
from pydantic import SecretStr

from app.config import AppSettings
from app.database import get_engine
from app.security_tokens import _require_token
from services.metrics_export import MetricsExporter

REFRESH_SECONDS = 30
router = APIRouter()
_bearer = HTTPBearer(auto_error=False, scheme_name="MetricsBearer")


async def _refresh_loop(exporter: MetricsExporter, stop: asyncio.Event, started: float):
    while not stop.is_set():
        delay = max(0, started + REFRESH_SECONDS - monotonic())
        try:
            await asyncio.wait_for(stop.wait(), timeout=delay)
            return
        except asyncio.TimeoutError:
            pass
        # Следующий сбор начинается только после окончания предыдущего.
        started = monotonic()
        await asyncio.to_thread(exporter.refresh)


@asynccontextmanager
async def metrics_lifespan(app: FastAPI):
    settings = AppSettings()
    if not settings.metrics_enabled:
        yield
        return

    exporter = MetricsExporter(get_engine, settings.observability_file)
    started = monotonic()
    await asyncio.to_thread(exporter.refresh)
    stop = asyncio.Event()
    worker = asyncio.create_task(_refresh_loop(exporter, stop, started))
    app.state.metrics = exporter
    app.state.metrics_settings = settings
    try:
        yield
    finally:
        stop.set()
        await worker
        del app.state.metrics
        del app.state.metrics_settings


def _metrics_secret(settings: AppSettings) -> str | None:
    # Файл можно сменить без перезапуска API, хранимый секрет не логируем.
    path = settings.metrics_token_file
    if path is None:
        return None
    try:
        if not path.is_file():
            return None
        with path.open("rb") as source:
            raw = source.read(4097)
        token = raw.decode("ascii").rstrip("\r\n")
    except (OSError, ValueError):
        return None
    if len(raw) > 4096 or not token or not token.isprintable() or " " in token:
        return None
    if SecretStr(token) in (settings.event_token, settings.read_token, settings.tpu_sync_token):
        return None
    return token


@router.get("/metrics", include_in_schema=False)
def get_metrics(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
) -> Response:
    exporter = getattr(request.app.state, "metrics", None)
    if exporter is None:
        raise HTTPException(status_code=404, detail="Not Found")
    _require_token(credentials, _metrics_secret(request.app.state.metrics_settings))
    return Response(
        content=exporter.body,
        headers={"Content-Type": CONTENT_TYPE_LATEST, "Cache-Control": "no-store"},
    )
