"""Сбор снимка Н3, связей и очереди. HTTP получает только готовые байты."""
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
import logging
from pathlib import Path
from time import monotonic

from prometheus_client import CollectorRegistry, Gauge, generate_latest
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from db.session import read_transaction
from services.metrics_snapshot import GaugeSample, build_snapshot
from services.observability import mapping_samples
from shared.schemas import DeliveryStatus, from_utc_iso

# Uvicorn по умолчанию не направляет INFO корневого логгера в журнал API.
logger = logging.getLogger("uvicorn.error.metrics")


def _outbox(engine: Engine, now: datetime) -> list[GaugeSample]:
    with read_transaction(engine) as conn:
        counts = dict(conn.execute(text("""
            SELECT delivery_status, count(*) FROM outbox_events GROUP BY delivery_status
        """)).all())
        oldest = conn.scalar(text("""
            SELECT min(created_at) FROM outbox_events WHERE delivery_status='PENDING'
        """))
    age = (now - from_utc_iso(oldest)).total_seconds() if oldest else 0
    samples = [
        GaugeSample("tpu_outbox_events", (("delivery_status", status.value),), counts.get(status, 0))
        for status in DeliveryStatus
    ]
    samples.append(GaugeSample("tpu_outbox_oldest_pending_seconds", (), max(0, age)))
    return samples


def _diagnostics(success: bool, last_success: float, duration: float) -> tuple[GaugeSample, ...]:
    return (
        GaugeSample("tpu_snapshot_success", (), int(success)),
        GaugeSample("tpu_snapshot_timestamp_seconds", (), last_success),
        GaugeSample("tpu_snapshot_read_seconds", (), duration),
    )


def _render(samples: Iterable[GaugeSample]) -> bytes:
    # Новый реестр исключает служебные метрики Python и старые ряды.
    registry = CollectorRegistry()
    gauges: dict[str, Gauge] = {}
    for sample in samples:
        labels = dict(sample.labels)
        if sample.name not in gauges:
            gauges[sample.name] = Gauge(
                sample.name, sample.name, labelnames=tuple(labels), registry=registry,
            )
        gauge = gauges[sample.name]
        if labels:
            gauge = gauge.labels(**labels)
        gauge.set(sample.value)
    return generate_latest(registry)


class MetricsExporter:
    """Один фоновый писатель. Замена ссылки на готовый снимок целиком."""

    def __init__(self, get_engine: Callable[[], Engine], registry_file: Path):
        self.get_engine = get_engine
        self.registry_file = registry_file
        self.last_success = 0.0
        self.body = _render(_diagnostics(False, 0, 0))

    def refresh(self) -> None:
        now = datetime.now(timezone.utc)
        started = monotonic()
        resource_count = 0
        duration = None
        try:
            engine = self.get_engine()
            samples = build_snapshot(engine, now)
            outbox = _outbox(engine, now)
            duration = monotonic() - started
            resources = {
                dict(s.labels)["resource_id"] for s in samples if s.name == "tpu_resource_active"
            }
            resource_count = len(resources)
            links = mapping_samples(self.registry_file, resources)
            diagnostics = _diagnostics(True, now.timestamp(), duration)
            body = _render((*samples, *links, *outbox, *diagnostics))
        except Exception as exc:
            # Исключение может содержать URL БД или строки из конфигурации.
            if duration is None:
                duration = monotonic() - started
            self.body = _render(_diagnostics(False, self.last_success, duration))
            logger.warning(
                "metrics duration=%.6f resources=%d error=%s",
                duration, resource_count, "sqlite" if isinstance(exc, SQLAlchemyError) else type(exc).__name__,
            )
            return

        self.last_success = now.timestamp()
        self.body = body
        logger.info("metrics duration=%.6f resources=%d error=none", duration, resource_count)
