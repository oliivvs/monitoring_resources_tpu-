"""Контракт Pull ОКО на временной SQLite с настоящими состояниями ресурсов."""

import os
from datetime import datetime, timedelta, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.database import get_read_connection
from app.routes.statuses import router
from db.session import initialize, make_engine, read_transaction, write_transaction
from services.resources import upsert_configuration
from services.status import apply_check_result
from shared.schemas import CheckResultIn, ResourceConfig

URL = "/api/v1/statuses"
AUTH = {"Authorization": "Bearer test-read"}


@pytest.fixture
def api(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for key in list(os.environ):
        if key.upper().startswith("MONITORING_"):
            monkeypatch.delenv(key)
    monkeypatch.setenv("MONITORING_READ_TOKEN", "test-read")
    monkeypatch.setenv("MONITORING_EVENT_TOKEN", "test-push")
    monkeypatch.setenv("MONITORING_TPU_SYNC_TOKEN", "test-sync")
    engine = make_engine(tmp_path / "pull.sqlite")
    initialize(engine)

    def read():
        with read_transaction(engine) as conn:
            yield conn

    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_read_connection] = read
    try:
        with TestClient(app) as client:
            yield client, engine
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    "value", [b"Bearer test-push", b"Basic test-read", b"Bearer test-\xe9"]
)
def test_wrong_credentials_do_not_access_database(api, value):
    client, _ = api
    client.app.dependency_overrides[get_read_connection] = lambda: pytest.fail(
        "Запрос к БД"
    )
    response = client.get(URL, headers={b"Authorization": value})
    assert response.status_code == 401
    assert response.headers["WWW-Authenticate"] == "Bearer"
    assert "test-" not in response.text


@pytest.mark.parametrize("token", ["  ", "test-проверка", "test-push", "test-sync"])
def test_invalid_or_shared_read_token_disables_pull(api, monkeypatch, token):
    client, _ = api
    monkeypatch.setenv("MONITORING_READ_TOKEN", token)
    auth = (
        {"Authorization": f"Bearer {token}"}
        if token.isascii() and token.strip()
        else AUTH
    )
    response = client.get(URL, headers=auth)
    assert response.status_code == 503
    assert "test-" not in response.text


def test_pull_limits_offset_to_sqlite_integer(api):
    client, _ = api
    last = 2**63 - 1
    response = client.get(URL, headers=AUTH, params={"offset": last, "limit": 100})
    assert response.status_code == 200
    assert response.json() == {
        "items": [],
        "offset": last,
        "limit": 100,
        "has_more": False,
    }
    assert client.get(URL, headers=AUTH, params={"offset": last + 1}).status_code == 422


def test_exact_last_page_exposes_only_tcp_status_and_real_check_times(api):
    client, engine = api
    start = datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
    tcp = ResourceConfig(
        id="portal-tcp",
        name="Portal TCP",
        check_type="TCP",
        target="192.0.2.1",
        port=443,
        expected_http_codes=[],
        down_after=1,
    )
    with write_transaction(engine) as conn:
        version = upsert_configuration(conn, tcp, now=start)
        for minute in (1, 2):
            apply_check_result(
                conn,
                result=CheckResultIn(
                    resource_id=tcp.id,
                    config_version_id=version,
                    success=False,
                    checked_at=start + timedelta(minutes=minute),
                    error_message="private-diagnostic 192.0.2.1",
                ),
            )
        upsert_configuration(
            conn,
            tcp.model_copy(update={"active": False}),
            now=start + timedelta(minutes=3),
        )
        upsert_configuration(
            conn,
            ResourceConfig(
                id="portal-http",
                name="Portal HTTP",
                check_type="HTTP",
                target="https://internal.example/health",
            ),
            now=start,
        )

    response = client.get(URL, headers=AUTH, params={"limit": 1, "offset": 1})
    assert response.status_code == 200
    assert response.json() == {
        "items": [
            {
                "resource_id": "portal-tcp",
                "resource_name": "Portal TCP",
                "check_type": "TCP",
                "status": "DOWN",
                "active": False,
                "checked_at": "2026-12-01T10:02:00Z",
                "status_changed_at": "2026-12-01T10:01:00Z",
            }
        ],
        "limit": 1,
        "offset": 1,
        "has_more": False,
    }
