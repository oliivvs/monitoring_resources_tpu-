"""Тесты HTTP-отправки событий из Outbox."""

import asyncio
import json
import os
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

import httpx
import pytest
from sqlalchemy import text

from app.config import AppSettings
from scripts import run_sender
from db.session import (
    initialize,
    make_engine,
    read_transaction,
    write_transaction,
)
from services.events import enqueue_heartbeat_if_due
from services.resources import upsert_configuration
from services.sender import send_one_event
from services.sender_worker import OutboxSenderWorker
from services.status import apply_check_result
from shared.schemas import CheckResultIn, ResourceConfig, to_utc_iso


BASE = datetime(2026, 11, 2, 8, 0, tzinfo=timezone.utc)
EVENT_URL = "https://mock.example/api/v1/status/events"
LOCAL_URL = "http://mock-api:8001/api/v1/status/events"


@pytest.fixture(autouse=True)
def isolated_sender_settings(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    for key in list(os.environ):
        if key.upper().startswith("MONITORING_"):
            monkeypatch.delenv(key)


@pytest.mark.parametrize(
    "mode,url",
    [
        ("oko", EVENT_URL),
        ("oko", "https://oko.example:443/api/v1/status/events"),
        ("mock", LOCAL_URL),
    ],
)
def test_sender_reads_explicit_destination(monkeypatch, mode, url):
    monkeypatch.setenv("MONITORING_EVENT_MODE", mode)
    monkeypatch.setenv("MONITORING_EVENT_POST_URL", url)
    monkeypatch.setenv("MONITORING_EVENT_TOKEN", "test-token")
    monkeypatch.setenv("MONITORING_EVENT_TIMEOUT_SECONDS", "7.5")
    settings = AppSettings()
    destination, token = settings.sender_destination()
    assert destination == url.replace(":443/", "/")
    assert token.get_secret_value() == "test-token"
    assert settings.event_timeout_seconds == 7.5


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode,url",
    [
        ("oko", LOCAL_URL),
        ("oko", "http://oko.example/api/v1/status/events"),
        ("oko", "https://mock-api/api/v1/status/events"),
        ("oko", "https://oko.example:8443/api/v1/status/events"),
        ("oko", "https://oko.example/events"),
        ("oko", "https://user:private-marker@oko.example/api/v1/status/events"),
        ("oko", EVENT_URL + "?key=private-marker"),
        ("oko", EVENT_URL + "#private-marker"),
        ("oko", "private-marker"),
        ("mock", EVENT_URL),
        ("mock", LOCAL_URL.replace("mock-api", "other")),
        ("mock", LOCAL_URL + "?key=private-marker"),
    ],
)
async def test_sender_rejects_bad_destination_before_database(monkeypatch, mode, url):
    monkeypatch.setenv("MONITORING_EVENT_POST_URL", url)
    monkeypatch.setenv("MONITORING_EVENT_TOKEN", "private-marker")
    if mode == "mock":
        monkeypatch.setenv("MONITORING_EVENT_MODE", mode)
    monkeypatch.setattr(run_sender, "get_engine", lambda: pytest.fail("БД уже открыта"))
    with pytest.raises(ValueError) as error:
        await run_sender.main()
    assert "private-marker" not in str(error.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout", ["0", "-1", "61", "nan"])
async def test_sender_rejects_invalid_timeout_before_database(monkeypatch, timeout):
    monkeypatch.setenv("MONITORING_EVENT_POST_URL", EVENT_URL)
    monkeypatch.setenv("MONITORING_EVENT_TOKEN", "test-token")
    monkeypatch.setenv("MONITORING_EVENT_TIMEOUT_SECONDS", timeout)
    monkeypatch.setattr(run_sender, "get_engine", lambda: pytest.fail("БД уже открыта"))
    with pytest.raises(ValueError, match="event_timeout_seconds"):
        await run_sender.main()


@pytest.fixture
def engine(tmp_path):
    # Создаём отдельную тестовую базу данных
    db = make_engine(tmp_path / "sender_test.sqlite")
    initialize(db)

    yield db

    db.dispose()


def create_test_event(engine):
    # Регистрируем тестовый ресурс
    with write_transaction(engine) as conn:
        version = upsert_configuration(
            conn,
            ResourceConfig(
                id="server-001",
                name="Test Server",
                target="https://example.org/health",
                check_type="HTTP",
            ),
            now=BASE,
        )

    # Две успешные проверки переводят ресурс в UP
    for seconds in (1, 2):
        with write_transaction(engine) as conn:
            apply_check_result(
                conn,
                result=CheckResultIn(
                    resource_id="server-001",
                    config_version_id=version,
                    checked_at=BASE + timedelta(seconds=seconds),
                    success=True,
                    response_time_ms=12.5,
                    http_status_code=200,
                ),
            )


@pytest.mark.parametrize("status_code", [200, 202])
def test_successful_delivery(engine, status_code):
    create_test_event(engine)

    captured_requests = []

    # Имитируем сервер, принимающий события
    def handle_request(request):
        captured_requests.append(request)
        return httpx.Response(status_code=status_code)

    transport = httpx.MockTransport(handle_request)

    settings = AppSettings(
        _env_file=None,
        event_post_url=EVENT_URL,
        event_token="test-secret-token",
        event_timeout_seconds=7.5,
    )

    with httpx.Client(transport=transport) as client:
        result = send_one_event(
            engine,
            settings,
            worker_id="test-worker",
            client=client,
            now=BASE + timedelta(seconds=5),
        )

    # Проверяем результат отправки
    assert result == "SENT"
    assert len(captured_requests) == 1

    request = captured_requests[0]

    assert request.method == "POST"
    assert str(request.url) == EVENT_URL
    assert request.extensions["timeout"] == {
        "connect": 7.5, "read": 7.5, "write": 7.5, "pool": 7.5,
    }
    assert request.headers["Authorization"] == (
        "Bearer test-secret-token"
    )
    assert request.headers["Content-Type"] == "application/json"

    # Проверяем отправленный JSON
    payload = json.loads(request.content)

    assert payload["resource_id"] == "server-001"
    assert payload["status"] == "UP"
    assert payload["event_type"] == "STATUS_CHANGED"
    assert payload["event_id"]

    # Проверяем, что SQLite сохранила результат
    with read_transaction(engine) as conn:
        event = conn.execute(text("""
            SELECT delivery_status, attempts
            FROM outbox_events
        """)).mappings().one()

        attempt = conn.execute(text("""
            SELECT http_status_code, outcome
            FROM delivery_attempts
        """)).mappings().one()

    assert event["delivery_status"] == "SENT"
    assert event["attempts"] == 1

    assert attempt["http_status_code"] == status_code
    assert attempt["outcome"] == "SENT"


@pytest.mark.parametrize(
    ("status_code", "retry_after", "expected_delay"),
    [
        (307, None, None),
        (400, None, None),
        (401, None, None),
        (404, None, None),
        (409, None, None),
        (429, "10", 10),
        (429, format_datetime(BASE + timedelta(seconds=15), usegmt=True), 10),
        (429, "not-a-delay", 2),
        pytest.param(429, "9" * 4301, 2, id="retry-after-too-many-digits"),
        pytest.param(429, "999999999999999999", 2, id="retry-after-delta-overflow"),
        pytest.param(429, "300000000000", 2, id="retry-after-date-overflow"),
        pytest.param(429, "Fri, 31 Dec 9999 23:59:59 -0100", 2, id="retry-after-timezone-overflow"),
        (500, None, 2),
        (503, None, 2),
    ],
)
def test_http_error_delivery(engine, status_code, retry_after, expected_delay):
    create_test_event(engine)
    expected_status = "FAILED" if expected_delay is None else "PENDING"
    expected_outcome = "FAILED" if expected_delay is None else "RETRY"

    # Имитируем ответ внешнего сервера
    def handle_request(request):
        assert str(request.url) == EVENT_URL, "Sender перешёл по редиректу"
        headers = {}

        if status_code == 307:
            headers["Location"] = "https://redirect.example/other"
        elif retry_after is not None:
            headers["Retry-After"] = retry_after

        return httpx.Response(
            status_code=status_code,
            headers=headers,
        )

    transport = httpx.MockTransport(handle_request)

    settings = AppSettings(
        _env_file=None,
        event_post_url=EVENT_URL,
        event_token="test-secret-token",
    )

    # Даже если клиент разрешает редиректы, Sender должен запретить их для POST.
    with httpx.Client(transport=transport, follow_redirects=True) as client:
        result = send_one_event(
            engine,
            settings,
            worker_id="test-worker",
            client=client,
            now=BASE + timedelta(seconds=5),
        )

    assert result == expected_status

    # Проверяем сохранённое состояние Outbox
    with read_transaction(engine) as conn:
        event = conn.execute(text("""
            SELECT delivery_status, attempts, next_attempt_at, lease_owner
            FROM outbox_events
        """)).mappings().one()

        attempt = conn.execute(text("""
            SELECT http_status_code, outcome
            FROM delivery_attempts
        """)).mappings().one()

    assert event["delivery_status"] == expected_status
    assert event["attempts"] == 1
    assert event["lease_owner"] is None
    assert attempt["http_status_code"] == status_code
    assert attempt["outcome"] == expected_outcome

    if expected_delay is None:
        # Постоянная ошибка: повторять не нужно
        assert event["next_attempt_at"] is None
    else:
        # Временная ошибка: назначена повторная попытка
        expected_time = to_utc_iso(
            BASE + timedelta(seconds=5 + expected_delay)
        )
        assert event["next_attempt_at"] == expected_time


@pytest.mark.parametrize("error", [httpx.ReadTimeout, httpx.ConnectError])
def test_network_error_retries(engine, error):
    create_test_event(engine)

    def handle_request(request):
        raise error("details excluded from delivery history", request=request)

    transport = httpx.MockTransport(handle_request)

    settings = AppSettings(
        _env_file=None,
        event_post_url=EVENT_URL,
        event_token="test-secret-token",
    )

    with httpx.Client(transport=transport) as client:
        result = send_one_event(
            engine,
            settings,
            worker_id="test-worker",
            client=client,
            now=BASE + timedelta(seconds=5),
        )

    assert result == "PENDING"

    with read_transaction(engine) as conn:
        event = conn.execute(text("""
            SELECT delivery_status, attempts, last_error, next_attempt_at
            FROM outbox_events
        """)).mappings().one()

        attempt = conn.execute(text("""
            SELECT http_status_code, outcome, error_message
            FROM delivery_attempts
        """)).mappings().one()

    assert event["delivery_status"] == "PENDING"
    assert event["attempts"] == 1
    assert event["last_error"] == error.__name__
    assert event["next_attempt_at"] == to_utc_iso(BASE + timedelta(seconds=7))

    assert attempt["http_status_code"] is None
    assert attempt["outcome"] == "RETRY"
    assert attempt["error_message"] == error.__name__


def test_retry_after_server_recovery(engine):
    create_test_event(engine)
    with read_transaction(engine) as conn:
        event_id, payload_json = conn.execute(
            text("SELECT event_id, payload_json FROM outbox_events")
        ).one()

    requests = []
    responses = [500, 200]

    # Сначала сервер возвращает ошибку, затем успех
    def handle_request(request):
        requests.append(request)
        return httpx.Response(
            status_code=responses.pop(0)
        )

    transport = httpx.MockTransport(handle_request)

    settings = AppSettings(
        _env_file=None,
        event_post_url=EVENT_URL,
        event_token="test-secret-token",
    )

    with httpx.Client(transport=transport) as client:
        # Первая попытка: HTTP 500
        first = send_one_event(
            engine,
            settings,
            worker_id="test-worker",
            client=client,
            now=BASE + timedelta(seconds=5),
        )

        assert first == "PENDING"
        assert len(requests) == 1

        # До окончания задержки событие недоступно
        too_early = send_one_event(
            engine,
            settings,
            worker_id="test-worker",
            client=client,
            now=BASE + timedelta(seconds=6),
        )

        assert too_early is None
        assert len(requests) == 1

        # Через 2 секунды повторяем отправку
        second = send_one_event(
            engine,
            settings,
            worker_id="test-worker",
            client=client,
            now=BASE + timedelta(seconds=7),
        )

        assert second == "SENT"
        assert len(requests) == 2

    # Повтор сохраняет исходные байты, включая форматирование JSON.
    for request in requests:
        assert request.content == payload_json.encode("utf-8")
        assert json.loads(request.content)["event_id"] == event_id

    # Проверяем итоговое состояние в SQLite
    with read_transaction(engine) as conn:
        event = conn.execute(text("""
            SELECT delivery_status, attempts
            FROM outbox_events
        """)).mappings().one()

        attempts = conn.execute(text("""
            SELECT attempt_number, http_status_code, outcome
            FROM delivery_attempts
            ORDER BY attempt_number
        """)).mappings().all()

    assert event["delivery_status"] == "SENT"
    assert event["attempts"] == 2

    assert len(attempts) == 2

    assert attempts[0]["http_status_code"] == 500
    assert attempts[0]["outcome"] == "RETRY"

    assert attempts[1]["http_status_code"] == 200
    assert attempts[1]["outcome"] == "SENT"


@pytest.mark.asyncio
async def test_worker_sends_events_and_stops(engine):
    # Создаём первое событие STATUS_CHANGED
    create_test_event(engine)

    # Добавляем второе событие HEARTBEAT
    with write_transaction(engine) as conn:
        heartbeat_id = enqueue_heartbeat_if_due(
            conn,
            resource_id="server-001",
            now=BASE + timedelta(seconds=302),
        )

    assert heartbeat_id is not None

    received = []

    # Имитируем внешний сервер
    def handle_request(request):
        received.append(json.loads(request.content))
        return httpx.Response(status_code=200)

    transport = httpx.MockTransport(handle_request)

    settings = AppSettings(
        _env_file=None,
        event_post_url=EVENT_URL,
        event_token="test-secret-token",
    )

    worker = OutboxSenderWorker(
        engine,
        settings,
        poll_seconds=0.05,
        worker_id="test-background-worker",
    )

    with httpx.Client(transport=transport) as client:
        # Запускаем обработчик в фоне
        task = asyncio.create_task(
            worker.run(client=client)
        )

        try:
            # Ждём, пока оба события станут SENT
            async def wait_for_delivery():
                while True:
                    with read_transaction(engine) as conn:
                        sent_count = conn.execute(text("""
                            SELECT COUNT(*)
                            FROM outbox_events
                            WHERE delivery_status = 'SENT'
                        """)).scalar_one()

                    if sent_count == 2:
                        return

                    await asyncio.sleep(0.02)

            await asyncio.wait_for(
                wait_for_delivery(),
                timeout=3,
            )

        finally:
            # Останавливаем обработчик даже при ошибке
            worker.stop()
            await asyncio.wait_for(task, timeout=3)

    # Получатель должен принять два события
    assert len(received) == 2

    event_types = {event["event_type"] for event in received}

    assert event_types == {
        "STATUS_CHANGED",
        "HEARTBEAT",
    }

    # Проверяем историю доставок
    with read_transaction(engine) as conn:
        statuses = conn.execute(text("""
            SELECT delivery_status, attempts
            FROM outbox_events
        """)).mappings().all()

        attempts_count = conn.execute(text("""
            SELECT COUNT(*)
            FROM delivery_attempts
        """)).scalar_one()

    assert len(statuses) == 2
    assert all(row["delivery_status"] == "SENT" for row in statuses)
    assert all(row["attempts"] == 1 for row in statuses)
    assert attempts_count == 2

    # После stop() фоновая задача завершилась
    assert task.done()


@pytest.mark.parametrize(
    ("url", "token", "error"),
    [
        (None, "secret", "MONITORING_EVENT_POST_URL"),
        (LOCAL_URL, "secret", "MONITORING_EVENT_POST_URL"),
        (EVENT_URL, None, "MONITORING_EVENT_TOKEN"),
        (EVENT_URL, "   ", "MONITORING_EVENT_TOKEN"),
        (EVENT_URL, "bad\ntoken", "MONITORING_EVENT_TOKEN"),
    ],
)
def test_invalid_settings_do_not_claim_event(
    engine, url, token, error
):
    create_test_event(engine)

    settings = AppSettings(
        _env_file=None,
        event_post_url=url,
        event_token=token,
    )

    with pytest.raises(ValueError, match=error):
        send_one_event(
            engine,
            settings,
            worker_id="test-worker",
            now=BASE + timedelta(seconds=5),
        )

    # Событие не должно потеряться или заблокироваться
    with read_transaction(engine) as conn:
        event = conn.execute(text("""
            SELECT delivery_status, attempts, lease_owner
            FROM outbox_events
        """)).mappings().one()

    assert event["delivery_status"] == "PENDING"
    assert event["attempts"] == 0
    assert event["lease_owner"] is None


def test_http_request_does_not_lock_sqlite(engine):
    create_test_event(engine)

    def handle_request(request):
        # Во время HTTP-запроса SQLite должна быть доступна
        # для отдельной операции записи
        with write_transaction(engine) as conn:
            conn.execute(text("""
                UPDATE resources
                SET name = 'Updated Server'
                WHERE id = 'server-001'
            """))

        return httpx.Response(status_code=200)

    settings = AppSettings(
        _env_file=None,
        event_post_url=EVENT_URL,
        event_token="test-secret-token",
    )

    transport = httpx.MockTransport(handle_request)

    with httpx.Client(transport=transport) as client:
        result = send_one_event(
            engine,
            settings,
            worker_id="test-worker",
            client=client,
            now=BASE + timedelta(seconds=5),
        )

    assert result == "SENT"

    with read_transaction(engine) as conn:
        name = conn.execute(text("""
            SELECT name FROM resources
            WHERE id = 'server-001'
        """)).scalar_one()

    assert name == "Updated Server"


@pytest.mark.asyncio
async def test_worker_stops_with_empty_queue(engine):
    settings = AppSettings(
        _env_file=None,
        event_post_url=EVENT_URL,
        event_token="test-secret-token",
    )

    worker = OutboxSenderWorker(
        engine,
        settings,
        poll_seconds=60,
    )

    requests = []

    def handle_request(request):
        requests.append(request)
        return httpx.Response(status_code=200)

    transport = httpx.MockTransport(handle_request)

    with httpx.Client(transport=transport) as client:
        task = asyncio.create_task(worker.run(client=client))

        await asyncio.sleep(0.05)

        worker.stop()
        await asyncio.wait_for(task, timeout=3)

    assert task.done()
    assert requests == []
