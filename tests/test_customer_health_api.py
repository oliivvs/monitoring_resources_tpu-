"""Проверки контракта API заказчика на изолированной SQLite."""
from datetime import datetime, timedelta, timezone
import json

import pytest
from fastapi.testclient import TestClient

from app.config import AppSettings
from app.database import get_engine, get_read_connection
from app.main import app
from app.security_tokens import get_settings
from db.session import initialize, make_engine, read_transaction, write_transaction
from services.resources import upsert_configuration
from services.status import apply_check_result
from shared.schemas import CheckResultIn, ResourceConfig


ROOT = "/api/v1/service-health/services"
TOKEN = {"Authorization": "Bearer customer-test-only"}
NOW = datetime.now(timezone.utc)


@pytest.fixture
def api(tmp_path):
    engine = make_engine(tmp_path / "customer.sqlite")
    initialize(engine)
    settings = AppSettings(
        customer_read_token="customer-test-only", read_token="pull-test-only",
        event_token="oko-test-only", tpu_sync_token="sync-test-only",
        customer_services=json.dumps({"portal": "portal-http", "mail": "mail-http"}),
    )
    def test_connection():
        with read_transaction(engine) as conn:
            yield conn

    old_overrides = app.dependency_overrides.copy()
    app.dependency_overrides.update({
        get_engine: lambda: engine, get_read_connection: test_connection,
        get_settings: lambda: settings,
    })
    try:
        with TestClient(app) as client:
            yield client, engine, settings
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(old_overrides)
        engine.dispose()


def add_resource(engine, rid, *, since=NOW - timedelta(days=2), interval=60, active=True):
    config = ResourceConfig(
        id=rid, name=rid, target="https://private.example.invalid/", check_type="HTTP",
        interval_seconds=interval, active=active,
    )
    with write_transaction(engine) as conn:
        return upsert_configuration(conn, config, now=since)


def probe(engine, rid, version, at, *, success=True, ms=430.0, code=200, error_kind=None):
    with write_transaction(engine) as conn:
        return apply_check_result(conn, result=CheckResultIn(
            resource_id=rid, config_version_id=version, checked_at=at,
            success=success, response_time_ms=ms, http_status_code=code,
            error_message=None if success else "Причина с private.example.invalid",
            error_kind=error_kind, headers_ms=ms - 5 if code is not None else None,
        ))


def test_separate_token_and_allowed_resources(api):
    client, engine, settings = api
    for rid in ("private-http", "mail-http", "portal-http"):
        add_resource(engine, rid)
    for wrong in ("", "pull-test-only", "oko-test-only", "sync-test-only"):
        res = client.get(ROOT, headers={"Authorization": f"Bearer {wrong}"} if wrong else {})
        assert res.status_code == 401
        assert res.headers["WWW-Authenticate"] == "Bearer"
        assert res.headers["Cache-Control"] == "no-store"
        assert res.json()["error"] == "unauthorized"
    assert client.get("/api/v1/statuses", headers=TOKEN).status_code == 401

    res = client.get(ROOT, headers=TOKEN)
    assert res.status_code == 200 and res.headers["Cache-Control"] == "no-store"
    assert [(r["service_id"], r["resource_id"]) for r in res.json()["items"]] == [
        ("portal", "portal-http"), ("mail", "mail-http"),
    ]
    assert "private" not in res.text
    for key in ("private-http", "portal-http", "missing"):
        res = client.get(f"{ROOT}/{key}", headers=TOKEN)
        assert res.status_code == 404 and res.json()["error"] == "not_found"

    settings.customer_services = "{}"
    assert client.get(ROOT, headers=TOKEN).status_code == 403
    settings.customer_services = "{"
    assert client.get(ROOT, headers=TOKEN).status_code == 503
    settings.customer_read_token = settings.read_token
    assert client.get(ROOT, headers=TOKEN).status_code == 503


def test_last_check_and_statistics_without_extra_metrics(api):
    client, engine, _ = api
    vid = add_resource(engine, "portal-http")
    probe(engine, "portal-http", vid, NOW - timedelta(hours=2), ms=3000)
    for i in range(20):
        probe(engine, "portal-http", vid, NOW - timedelta(seconds=90 - i), ms=(i + 1) * 100)
    for i in range(3):
        probe(engine, "portal-http", vid, NOW - timedelta(seconds=10-i),
              success=False, code=None, error_kind="dns")
    probe(engine, "portal-http", vid, NOW - timedelta(seconds=1), ms=2100)
    with read_transaction(engine) as conn:
        before = conn.exec_driver_sql("SELECT count(*) FROM check_results").scalar_one()
    res = client.get(f"{ROOT}/portal?window=24h", headers=TOKEN)
    data = res.json()
    assert res.status_code == 200 and res.headers["Cache-Control"] == "no-store"
    assert "private.example.invalid" not in res.text
    assert data["service"]["status"] == "DOWN" and data["last_check"]["success"] is True
    assert data["service"]["freshness"] == "fresh" and data["service"]["checked_at"].endswith("Z")
    assert data["last_check"]["headers_ms"] == 2095
    assert data["probe_statistics"]["ok"] == 22 and data["probe_statistics"]["errors"] == 3
    assert data["probe_statistics"]["success_pct"] == 88
    assert data["probe_statistics"]["errors_by_kind"] == {"dns": 3}
    assert data["probe_statistics"]["to"] == data["as_of"]
    assert data["probe_latency_1h"] == {"sample_count": 21, "p50_ms": 1100, "p95_ms": 2000}
    assert data["traffic"] == data["infrastructure"] == {"state": "not_configured", "observed_at": None}
    with read_transaction(engine) as conn:
        assert conn.exec_driver_sql("SELECT count(*) FROM check_results").scalar_one() == before

    bad = client.get(f"{ROOT}/portal?window=bad", headers=TOKEN)
    assert bad.status_code == 400 and bad.json()["error"] == "invalid_request"


def test_stale_data_and_change_of_configuration(api):
    client, engine, _ = api
    vid = add_resource(engine, "portal-http")
    probe(engine, "portal-http", vid, NOW - timedelta(minutes=6),
          success=False, code=None, error_kind=None)
    data = client.get(f"{ROOT}/portal", headers=TOKEN).json()
    assert data["service"]["freshness"] == "stale"
    assert data["last_check"]["error_kind"] == "other"
    assert data["last_check"]["http_status_code"] is None

    add_resource(engine, "portal-http", since=NOW - timedelta(seconds=2), interval=61)
    data = client.get(f"{ROOT}/portal", headers=TOKEN).json()
    assert data["service"]["freshness"] == "no_data"
    assert data["service"]["checked_at"] is None and data["last_check"] is None
    assert data["probe_statistics"]["errors"] == 0
    assert data["probe_statistics"]["success_pct"] is None
    assert data["probe_latency_1h"] == {"sample_count": 0, "p50_ms": None, "p95_ms": None}


def test_missing_customer_token_disables_only_customer_api(api):
    client, _, settings = api
    settings.customer_read_token = None
    assert client.get(ROOT, headers=TOKEN).status_code == 503
    assert client.get("/health").status_code == 200
    assert client.get("/api/v1/statuses", headers={"Authorization": "Bearer pull-test-only"}).status_code == 200
