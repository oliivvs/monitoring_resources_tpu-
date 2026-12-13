
"""Локальная приёмка Push ОКО через Sender, SQLite и Mock API (§ 9, № 2–6, 14)."""

import json
import os
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app.config import AppSettings
from checks.config_loader import load_config_data, load_resources
from db.session import (
    initialize,
    make_engine,
    read_transaction,
    write_transaction,
)
from integrations.oko.resource_mapping import OkoRegistry
from services.resources import upsert_configuration
from services.sender import send_one_event
from services.status import apply_check_result
from shared.schemas import CheckResultIn, ResourceConfig, to_utc_iso


BASE = datetime(2026, 11, 2, 8, 0, tzinfo=timezone.utc)
PATH = "/api/v1/status/events"
TOKEN = "integration-test-token"
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def engine(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for key in list(os.environ):
        if key.upper().startswith("MONITORING_"):
            monkeypatch.delenv(key)

    engine = make_engine(tmp_path / "integration.sqlite")
    initialize(engine)

    yield engine

    engine.dispose()


def create_event(engine, resource=None):
    # Регистрируем ресурс
    resource = resource or ResourceConfig(
        id="server-001",
        name="Test Server",
        target="https://example.org/health",
        check_type="HTTP",
    )
    with write_transaction(engine) as conn:
        version = upsert_configuration(conn, resource, now=BASE)

    # Две успешные проверки создают STATUS_CHANGED
    for seconds in (1, 2):
        with write_transaction(engine) as conn:
            apply_check_result(
                conn,
                result=CheckResultIn(
                    resource_id=resource.id,
                    config_version_id=version,
                    checked_at=BASE + timedelta(seconds=seconds),
                    success=True,
                    response_time_ms=12.5,
                    http_status_code=200 if resource.check_type == "HTTP" else None,
                ),
            )


@contextmanager
def mock_api(token=TOKEN):
    # Модуль при импорте создаёт приложение, поэтому импортируем после изоляции .env.
    from mock_api.main import create_mock_app

    settings = AppSettings(_env_file=None, event_token=token)
    with TestClient(create_mock_app(settings)) as receiver:
        yield receiver


def deliver(
    engine, receiver, exchanges, seconds, *,
    token=TOKEN, worker_id="integration-worker", lose_ack=False,
):
    sender_settings = AppSettings(
        _env_file=None,
        event_post_url="https://mock.example" + PATH,
        event_token=token,
    )

    def forward_request(request):
        reply = receiver.request(
            request.method,
            request.url.path,
            content=request.content,
            headers=dict(request.headers),
            follow_redirects=False,
        )
        exchanges.append((request.content, reply))
        if lose_ack:
            # Получатель уже сохранил событие. Только Sender не получил ответ.
            assert reply.status_code == 202
            raise httpx.ReadTimeout("Lost acknowledgement", request=request)
        return httpx.Response(
            reply.status_code, content=reply.content, headers=dict(reply.headers),
        )

    with httpx.Client(transport=httpx.MockTransport(forward_request)) as client:
        return send_one_event(
            engine,
            sender_settings,
            worker_id=worker_id,
            client=client,
            now=BASE + timedelta(seconds=seconds),
        )


def snapshot(engine):
    with read_transaction(engine) as conn:
        assert conn.scalar(text("SELECT COUNT(*) FROM status_transitions")) == 1
        event = conn.execute(text("SELECT * FROM outbox_events")).mappings().one()
        attempts = conn.execute(text("""
            SELECT event_id, attempt_number, http_status_code, outcome
            FROM delivery_attempts ORDER BY attempt_number
        """)).all()
    return event, attempts


def test_sender_delivers_event_to_mock_api(engine):
    create_event(engine)
    exchanges = []
    with mock_api() as receiver:
        assert deliver(engine, receiver, exchanges, 5) == "SENT"
        assert len(exchanges) == 1
        content, accepted = exchanges[0]
        assert accepted.status_code == 202
        payload = json.loads(content)
        event_id = payload["event_id"]
        assert accepted.json() == {"event_id": event_id, "result": "accepted"}

        assert payload["resource_id"] == "server-001"
        assert payload["status"] == "UP"
        assert payload["event_type"] == "STATUS_CHANGED"

        before = snapshot(engine)
        # № 4 выполняем отдельным запросом с изменённой копией, без правки Outbox.
        headers = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}
        conflict = receiver.post(PATH, json={**payload, "status": "DOWN"}, headers=headers)
        assert conflict.status_code == 409

        duplicate = receiver.post(PATH, content=content, headers=headers)
        assert duplicate.status_code == 200
        assert duplicate.json() == {"event_id": event_id, "result": "duplicate"}

    event, attempts = snapshot(engine)
    assert (event, attempts) == before
    assert event["delivery_status"] == "SENT"
    assert event["attempts"] == 1
    assert attempts == [(event_id, 1, 202, "SENT")]


@pytest.mark.parametrize("check_type", ["HTTP", "TCP"])
def test_lost_ack_reopens_sqlite_and_delivers_duplicate(engine, check_type):
    resources = load_resources(ROOT / "examples/oko_resources.yaml")
    registry = OkoRegistry.model_validate(
        load_config_data(ROOT / "config/oko_resource_mapping.yaml")
    )
    resource = next(r for r in resources.resources if r.check_type == check_type)
    service = next(s for s in registry.resources if s.resource_id == resource.id)
    create_event(engine, resource.model_copy(update={"active": True}))
    original, _ = snapshot(engine)
    event_id = original["event_id"]
    content = original["payload_json"].encode()
    exchanges = []

    with mock_api() as receiver:
        assert deliver(engine, receiver, exchanges, 5, lose_ack=True) == "PENDING"
        engine.dispose()
        reopened = make_engine(engine.url.database)
        try:
            pending, history = snapshot(reopened)
            assert pending["delivery_status"] == "PENDING"
            assert pending["last_error"] == "ReadTimeout"
            assert pending["next_attempt_at"] == to_utc_iso(BASE + timedelta(seconds=7))
            assert history == [(event_id, 1, None, "RETRY")]

            assert deliver(reopened, receiver, exchanges, 6, worker_id="new") is None
            assert len(exchanges) == 1
            assert deliver(reopened, receiver, exchanges, 7, worker_id="new") == "SENT"
            delivered, attempts = snapshot(reopened)
        finally:
            reopened.dispose()

    assert [body for body, _ in exchanges] == [content, content]
    payload = json.loads(content)
    assert payload["resource_id"] == service.monitoring_ref
    assert payload["check_type"] == service.check_type == check_type
    assert [reply.status_code for _, reply in exchanges] == [202, 200]
    assert [reply.json() for _, reply in exchanges] == [
        {"event_id": event_id, "result": "accepted"},
        {"event_id": event_id, "result": "duplicate"},
    ]
    assert delivered["payload_json"] == original["payload_json"]
    assert delivered["delivery_status"] == "SENT"
    assert delivered["attempts"] == 2
    assert delivered["next_attempt_at"] is None
    assert attempts == [*history, (event_id, 2, 200, "SENT")]


def test_sender_rejects_conflict_without_rewriting_event(engine):
    create_event(engine)
    original, _ = snapshot(engine)
    payload = json.loads(original["payload_json"])
    exchanges = []
    with mock_api() as receiver:
        # Занимаем ID у получателя отдельным запросом с другим содержимым.
        reply = receiver.post(
            PATH, json={**payload, "status": "DOWN"},
            headers={"Authorization": f"Bearer {TOKEN}"},
        )
        assert reply.status_code == 202
        assert deliver(engine, receiver, exchanges, 5) == "FAILED"
        assert deliver(engine, receiver, exchanges, 3600) is None

    assert [reply.status_code for _, reply in exchanges] == [409]
    event, history = snapshot(engine)
    assert event["payload_json"] == original["payload_json"]
    assert event["delivery_status"] == "FAILED"
    assert event["delivered_at"] is None
    assert history == [(original["event_id"], 1, 409, "FAILED")]


def test_wrong_sender_token_is_not_retried(engine):
    create_event(engine)
    exchanges = []
    with mock_api() as receiver:
        assert deliver(engine, receiver, exchanges, 5, token="wrong") == "FAILED"
        # Даже после исправления токена FAILED не отправляется автоматически.
        assert deliver(engine, receiver, exchanges, 3600) is None

    assert [reply.status_code for _, reply in exchanges] == [401]
    event, attempts = snapshot(engine)
    assert event["delivery_status"] == "FAILED"
    assert event["next_attempt_at"] is None
    assert attempts == [(event["event_id"], 1, 401, "FAILED")]


def test_missing_receiver_token_retries_after_recovery(engine):
    create_event(engine)
    exchanges = []
    with mock_api(token=None) as receiver:
        assert deliver(engine, receiver, exchanges, 5) == "PENDING"

    pending, history = snapshot(engine)
    event_id = pending["event_id"]
    assert pending["delivery_status"] == "PENDING"
    assert pending["next_attempt_at"] == to_utc_iso(BASE + timedelta(seconds=7))
    assert history == [(event_id, 1, 503, "RETRY")]
    with mock_api() as receiver:
        assert deliver(engine, receiver, exchanges, 6) is None
        assert deliver(engine, receiver, exchanges, 7) == "SENT"

    assert [reply.status_code for _, reply in exchanges] == [503, 202]
    assert [body for body, _ in exchanges] == [pending["payload_json"].encode()] * 2
    delivered, attempts = snapshot(engine)
    assert delivered["delivery_status"] == "SENT"
    assert attempts == [*history, (event_id, 2, 202, "SENT")]
