"""Журнал зафиксированных попыток и восстановление Sender после остановки."""

import asyncio
import json
import logging
import os
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import text

from app.config import AppSettings
from db.session import initialize, make_engine, read_transaction, write_transaction
from scripts.run_sender import configure_logging
from services import sender, sender_worker
from services.events import enqueue_heartbeat_if_due
from services.resources import upsert_configuration
from services.sender_worker import OutboxSenderWorker
from services.status import apply_check_result
from shared.schemas import CheckResultIn, ResourceConfig

BASE = datetime(2020, 12, 1, tzinfo=timezone.utc)


@pytest.fixture
def settings(monkeypatch, caplog):
    for key in list(os.environ):
        if key.upper().startswith("MONITORING_"):
            monkeypatch.delenv(key)
    caplog.set_level(logging.INFO, logger="services.sender")
    caplog.set_level(logging.INFO, logger="services.sender_worker")
    return AppSettings(
        _env_file=None,
        event_post_url="https://private-oko.example/api/v1/status/events",
        event_token="private-test-token",
    )


@pytest.fixture
def engine(tmp_path):
    db = make_engine(tmp_path / "outbox.sqlite")
    initialize(db)
    yield db
    db.dispose()


def enqueue(engine, now=None):
    now = now or datetime.now(timezone.utc)
    resource = ResourceConfig(
        id="web", name="private-name", check_type="HTTP", down_after=1,
        target="https://private-resource.example/health",
    )
    with write_transaction(engine) as conn:
        version = upsert_configuration(conn, resource, now=now - timedelta(seconds=1))
        check = CheckResultIn(
            resource_id=resource.id, config_version_id=version, checked_at=now,
            success=False, error_message="private-check-error",
        )
        result = apply_check_result(conn, result=check)
    return result["event_id"]


def sender_messages(caplog):
    formatter = logging.Formatter()  # Включает и traceback, если был передан exc_info.
    return [
        formatter.format(record) for record in caplog.records
        if record.name in {"services.sender", "services.sender_worker"}
    ]


@pytest.mark.parametrize("code,outcome", [
    (202, "SENT"), (401, "FAILED"), (503, "PENDING"), (None, "PENDING"),
])
def test_log_only_delivery_metadata(engine, settings, caplog, code, outcome):
    enqueue(engine)

    def respond(request):
        if code is None:
            raise httpx.ReadTimeout("private-network-error", request=request)
        return httpx.Response(code, text="private-reply")

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        assert sender.send_one_event(
            engine, settings, worker_id="worker", client=client,
        ) == outcome

    messages = sender_messages(caplog)
    attempts = [message for message in messages if "outcome=" in message]
    assert len(attempts) == 1
    assert f"outcome={outcome}" in attempts[0]
    assert f"http_status={code or '-'}" in attempts[0]
    assert f"network_error={'-' if code else 'ReadTimeout'}" in attempts[0]
    log = "\n".join(messages).lower()
    for marker in ("authorization", "bearer", "private-", "resource_name"):
        assert marker not in log


def test_sender_debug_keeps_http_logs_and_invalid_urls_private(engine, settings, caplog):
    with pytest.raises(ValueError) as error:
        AppSettings(_env_file=None, event_post_url="private-malformed-url")
    assert "private-" not in str(error.value)

    enqueue(engine)
    for name in ("httpx", "httpcore"):
        caplog.set_level(logging.DEBUG, logger=name)
    configure_logging("debug")

    def respond(request):
        logging.getLogger("httpcore.connection").debug("connecting to %s", request.url)
        return httpx.Response(200)

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        sender.send_one_event(engine, settings, worker_id="worker", client=client)
    assert "outcome=SENT" in caplog.text
    assert "private-" not in caplog.text


def test_no_attempt_log_for_empty_queue_or_rollback(engine, settings, caplog, monkeypatch):
    @contextmanager
    def rollback_result(db):
        with write_transaction(db) as conn:
            yield conn
            raise RuntimeError("rollback")

    def respond(request):
        # Резервирование уже завершено. Откатываем только запись результата.
        monkeypatch.setattr(sender, "write_transaction", rollback_result)
        return httpx.Response(202)

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        assert sender.send_one_event(engine, settings, worker_id="w", client=client) is None
        enqueue(engine)
        with pytest.raises(RuntimeError, match="rollback"):
            sender.send_one_event(engine, settings, worker_id="w", client=client)
    with read_transaction(engine) as conn:
        assert conn.scalar(text("SELECT COUNT(*) FROM delivery_attempts")) == 0
    assert not any("outcome=" in message for message in sender_messages(caplog))


@pytest.mark.asyncio
async def test_worker_restart_preserves_outbox_and_attempts(engine, settings, caplog):
    event_id = enqueue(engine)
    loop = asyncio.get_running_loop()
    payloads = []

    async def run_once(code):
        worker = OutboxSenderWorker(engine, settings)

        def respond(request):
            payloads.append(request.content)
            loop.call_soon_threadsafe(worker.stop)
            return httpx.Response(code, headers={"Retry-After": "0"})

        with httpx.Client(transport=httpx.MockTransport(respond)) as client:
            await asyncio.wait_for(worker.run(client=client), timeout=5)

    await run_once(429)
    engine.dispose()  # Следующий worker читает файл SQLite через новое соединение.
    with read_transaction(engine) as conn:
        assert conn.scalar(text("SELECT delivery_status FROM outbox_events")) == "PENDING"
    await run_once(202)

    assert len(payloads) == 2
    assert payloads[0] == payloads[1]
    assert json.loads(payloads[0])["event_id"] == event_id
    with read_transaction(engine) as conn:
        rows = conn.execute(text("""
            SELECT event_id, outcome FROM delivery_attempts ORDER BY attempt_number
        """)).all()
        assert rows == [(event_id, "RETRY"), (event_id, "SENT")]
        assert conn.scalar(text("SELECT delivery_status FROM outbox_events")) == "SENT"
    messages = sender_messages(caplog)
    assert messages.count("Обработчик Outbox запущен") == 2
    assert messages.count("Обработчик Outbox остановлен") == 2


def enqueue_heartbeat(engine, seconds):
    with write_transaction(engine) as conn:
        assert enqueue_heartbeat_if_due(
            conn, resource_id="web", now=BASE + timedelta(seconds=seconds),
        )


def report(engine, caplog, seconds):
    caplog.clear()
    caplog.set_level(logging.INFO, logger="services.sender_worker")
    sender_worker.log_outbox_status(engine, now=BASE + timedelta(seconds=seconds))
    return sender_messages(caplog)


def test_silence_requires_undelivered_events(engine, settings, caplog):
    assert report(engine, caplog, 600) == [
        "Outbox PENDING=0 FAILED=0 SENT=0 oldest_pending_seconds=-"
    ]
    enqueue(engine, BASE)
    assert len(report(engine, caplog, 299)) == 1
    assert "no_success_seconds=300" in report(engine, caplog, 300)[1]
    with httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200))) as client:
        sender.send_one_event(
            engine, settings, worker_id="worker", client=client,
            now=BASE + timedelta(seconds=301),
        )
    assert report(engine, caplog, 3600) == [
        "Outbox PENDING=0 FAILED=0 SENT=1 oldest_pending_seconds=-"
    ]


def test_report_uses_enqueue_time_and_last_delivery_across_restart(engine, settings, caplog):
    enqueue(engine, BASE)
    enqueue_heartbeat(engine, 300)
    enqueue_heartbeat(engine, 600)
    codes = iter([401, 202, 401])
    with httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(next(codes)))) as client:
        def deliver(seconds):
            return sender.send_one_event(
                engine, settings, worker_id="worker", client=client,
                now=BASE + timedelta(seconds=seconds),
            )

        assert deliver(601) == "FAILED"
        assert deliver(602) == "SENT"
        engine.dispose()
        # У всех событий общий checked_at, у последнего HEARTBEAT created_at на 600 с позже.
        assert report(engine, caplog, 610) == [
            "Outbox PENDING=1 FAILED=1 SENT=1 oldest_pending_seconds=10"
        ]
        assert deliver(611) == "FAILED"

    assert len(report(engine, caplog, 901)) == 1
    summary, warning = report(engine, caplog, 902)
    assert "PENDING=0 FAILED=2 SENT=1 oldest_pending_seconds=-" in summary
    assert "no_success_seconds=300" in warning


@pytest.mark.asyncio
async def test_report_failure_does_not_block_delivery_or_spam_logs(
    engine, settings, caplog, monkeypatch,
):
    enqueue(engine, BASE)
    enqueue_heartbeat(engine, 300)
    enqueue_heartbeat(engine, 600)
    worker = OutboxSenderWorker(engine, settings)
    loop = asyncio.get_running_loop()
    calls = []
    sent = []

    def broken_report(db):
        calls.append(len(sent))
        raise RuntimeError("private-database-path")

    def deliver(request):
        sent.append(request.content)
        if len(sent) == 3:
            loop.call_soon_threadsafe(worker.stop)
        return httpx.Response(202)

    # Прокручиваем минуту за три попытки без реального ожидания.
    monkeypatch.setattr(sender_worker, "monotonic", lambda: (0, 59, 60, 61)[len(sent)])
    monkeypatch.setattr(sender_worker, "log_outbox_status", broken_report)
    with httpx.Client(transport=httpx.MockTransport(deliver)) as client:
        await asyncio.wait_for(worker.run(client=client), timeout=5)

    assert calls == [0, 2]
    messages = sender_messages(caplog)
    assert sum("outcome=SENT" in line for line in messages) == 3
    assert sum("RuntimeError" in line for line in messages) == 2
    assert all("private-" not in line for line in messages)
