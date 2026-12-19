"""А2. Изолированные проверки фоновой выдачи Prometheus и прежнего REST API."""
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event, get_ident

from fastapi.testclient import TestClient
from prometheus_client.parser import text_string_to_metric_families
import pytest
from sqlalchemy import text

import app.database
from app.main import app as api
from app.routes import metrics
from db.session import initialize, make_engine, write_transaction
from services import metrics_export
from services.observability import mapping_samples
from services.resources import upsert_configuration
from services.status import apply_check_result
from shared.schemas import CheckResultIn, ResourceConfig

AUTH = {"Authorization": "Bearer test-metrics"}
DEMO = Path(__file__).resolve().parents[1] / "config" / "observability.yaml"


@pytest.fixture
def setup(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for key in os.environ.copy():
        if key.upper().startswith("MONITORING_"):
            monkeypatch.delenv(key)
    token = tmp_path / "token"
    token.write_text("test-metrics\n")
    monkeypatch.setenv("MONITORING_METRICS_ENABLED", "true")
    monkeypatch.setenv("MONITORING_METRICS_TOKEN_FILE", str(token))
    monkeypatch.setenv("MONITORING_READ_TOKEN", "test-read")
    monkeypatch.setenv("MONITORING_EVENT_TOKEN", "test-push")
    monkeypatch.setenv("MONITORING_TPU_SYNC_TOKEN", "test-sync")
    engine = make_engine(tmp_path / "observability.db")
    initialize(engine)
    monkeypatch.setattr(metrics, "get_engine", lambda: engine)
    monkeypatch.setattr(app.database, "get_engine", lambda: engine)
    yield engine, token
    engine.dispose()


def samples(response):
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    families = list(text_string_to_metric_families(response.text))
    assert all(f.type == "gauge" and f.name.startswith("tpu_") for f in families)
    return {(s.name, frozenset(s.labels.items())): s.value for f in families for s in f.samples}


def value(data, name, **labels):
    return data[name, frozenset(labels.items())]


def test_default_disabled_no_collection(setup, monkeypatch):
    monkeypatch.delenv("MONITORING_METRICS_ENABLED")
    monkeypatch.setattr(metrics, "get_engine", lambda: pytest.fail("Обращение к SQLite"))
    with TestClient(api) as client:
        assert client.get("/metrics", headers=AUTH).status_code == 404
        assert "/metrics" not in client.get("/openapi.json").json()["paths"]
        assert client.get("/health").status_code == 200


def test_metrics_secret_is_separate_and_rotatable(setup, monkeypatch):
    _, token = setup
    with TestClient(api) as client:
        for credentials in (None, "Basic test-metrics", "Bearer test-read", "Bearer test-push",
                            "Bearer test-sync", "Bearer bad"):
            response = client.get("/metrics", headers={"Authorization": credentials} if credentials else {})
            assert response.status_code == 401
            assert response.headers["www-authenticate"] == "Bearer"
            assert "test-" not in response.text
        assert client.get("/api/v1/statuses", headers=AUTH).status_code == 401
        for secret in ("", " ", "a b", "a\nb", "тест", "test-push", "test-read", "test-sync"):
            token.write_text(secret, encoding="utf-8")
            assert client.get("/metrics", headers=AUTH).status_code == 503
        token.unlink()
        assert client.get("/metrics", headers=AUTH).status_code == 503
        token.write_text("test-metrics\r\n")
        data = samples(client.get("/metrics", headers=AUTH))
        assert value(data, "tpu_outbox_oldest_pending_seconds") == 0
        assert value(data, "tpu_snapshot_success") == 1
    monkeypatch.delenv("MONITORING_METRICS_TOKEN_FILE")
    with TestClient(api) as client:
        assert client.get("/metrics", headers=AUTH).status_code == 503


def _seed(engine):
    start = datetime.now(timezone.utc) - timedelta(minutes=12)
    config = ResourceConfig(
        id="portal-http", name="Portal", target="https://private.invalid",
        check_type="HTTP", down_after=1, required_text="private-marker",
    )
    with write_transaction(engine) as conn:
        version = upsert_configuration(conn, config, now=start)
        apply_check_result(conn, result=CheckResultIn(
            resource_id=config.id, config_version_id=version, checked_at=start + timedelta(minutes=1),
            success=False, response_time_ms=300, http_status_code=200, headers_ms=187,
            error_kind="content", error_message="content mismatch",
        ))
        upsert_configuration(conn, ResourceConfig(
            id="portal-tcp", name="Portal", target="192.0.2.1",
            check_type="TCP", expected_http_codes=[], port=443,
        ), now=start)
        return conn.scalar(text("SELECT event_id FROM outbox_events"))


def test_precomputed_snapshot_with_oko_and_rest_contract(setup, monkeypatch, caplog):
    engine, _ = setup
    event_id = _seed(engine)
    monkeypatch.setenv("MONITORING_OBSERVABILITY_FILE", str(DEMO))
    caplog.set_level("INFO", logger=metrics_export.logger.name)
    with TestClient(api) as client:
        monkeypatch.setattr(metrics_export, "build_snapshot", lambda *_: pytest.fail("Повторный сбор"))
        response = client.get("/metrics", headers=AUTH)
        assert response.content == client.get("/metrics", headers=AUTH).content
        data = samples(response)
        assert value(data, "tpu_snapshot_success") == 1
        assert value(data, "tpu_snapshot_read_seconds") >= 0
        assert value(data, "tpu_outbox_oldest_pending_seconds") >= 660
        assert value(data, "tpu_outbox_events", delivery_status="PENDING") == 1
        for status in ("FAILED", "SENT"):
            assert value(data, "tpu_outbox_events", delivery_status=status) == 0
        labels = {"resource_id": "portal-http", "check_type": "HTTP"}
        assert value(data, "tpu_last_check_error", **labels, reason="content") == 1
        assert value(data, "tpu_http_headers_seconds", **labels) == pytest.approx(.187)
        assert value(data, "tpu_service_host_info", service_id="portal", host_id="web-01") == 1
        for rid in ("portal-http", "portal-tcp"):
            assert value(data, "tpu_service_resource_info", service_id="portal", resource_id=rid) == 1
        assert "resources=2 error=none" in caplog.text
        for private in (event_id, "test-metrics", "private-marker", "content mismatch",
                        "private.invalid", "192.0.2.1"):
            assert private not in response.text + caplog.text

        resources = client.get("/api/v1/resources").json()
        checks = client.get("/api/v1/resources/portal-http/checks").json()
        assert all(not {"required_text", "forbidden_text"} & row.keys() for row in resources)
        assert not {"headers_ms", "connect_ms", "error_kind"} & checks[0].keys()
        assert "private-marker" not in str(resources) + str(checks)
        statuses = client.get("/api/v1/statuses", headers={"Authorization": "Bearer test-read"})
        assert len(statuses.json()["items"][0]) == 7


def test_failure_removes_series_then_allows_recovery(setup, monkeypatch, caplog):
    _seed(setup[0])
    original = metrics_export.build_snapshot
    with TestClient(api) as client:
        healthy = samples(client.get("/metrics", headers=AUTH))
        assert value(healthy, "tpu_service_resource_info",
                     service_id="Без группы", resource_id="portal-http") == 1

        def fail(*args):
            raise RuntimeError("private message sqlite:///secret.db")

        monkeypatch.setattr(metrics_export, "build_snapshot", fail)
        api.state.metrics.refresh()
        failed = samples(client.get("/metrics", headers=AUTH))
        assert {name for name, _ in failed} == {
            "tpu_snapshot_timestamp_seconds", "tpu_snapshot_success", "tpu_snapshot_read_seconds",
        }
        assert value(failed, "tpu_snapshot_success") == 0
        assert value(failed, "tpu_snapshot_timestamp_seconds") == value(healthy, "tpu_snapshot_timestamp_seconds")
        assert "secret.db" not in caplog.text
        assert client.get("/health").status_code == 200
        assert client.get("/api/v1/resources").status_code == 200
        monkeypatch.setattr(metrics_export, "build_snapshot", original)
        api.state.metrics.refresh()
        recovered = samples(client.get("/metrics", headers=AUTH))
        assert value(recovered, "tpu_snapshot_success") == 1
        assert set(recovered) == set(healthy)


def test_background_refresh_sequential_and_nonblocking(setup, monkeypatch):
    assert metrics.REFRESH_SECONDS == 30
    monkeypatch.setattr(metrics, "REFRESH_SECONDS", .03)
    started, release = Event(), Event()
    threads = []

    def collect(*args):
        threads.append(get_ident())
        if len(threads) == 2:
            started.set()
            assert release.wait(4)
        return ()

    monkeypatch.setattr(metrics_export, "build_snapshot", collect)
    with TestClient(api) as client:
        try:
            assert started.wait(2)
            assert client.get("/health").status_code == 200
            old = client.get("/metrics", headers=AUTH)
            assert value(samples(old), "tpu_snapshot_success") == 1
            assert not release.wait(.08)
            assert len(threads) == 2
        finally:
            release.set()
    assert not hasattr(api.state, "metrics")


def test_group_links_shared_machine_and_ungrouped(tmp_path):
    path = tmp_path / "mapping.yaml"
    path.write_text("""
hosts: [web]
services:
  - {service_id: portal, resources: [a, b], hosts: [web]}
  - {service_id: mail, resources: [c], hosts: [web]}
  - {service_id: isolated, resources: [d], hosts: []}
""")
    result = mapping_samples(path, set("abcde"))
    links = [dict(s.labels) for s in result if s.name == "tpu_service_host_info"]
    assert links == [{"service_id": group, "host_id": "web"} for group in ("portal", "mail")]
    assert len(result) == 7
    assert any(dict(s.labels) == {"resource_id": "e", "service_id": "Без группы"} for s in result)


@pytest.mark.parametrize("change", [
    {"resources": ["a", "a"]}, {"hosts": ["web", "web"]},
    {"resources": ["B"]}, {"hosts": ["unknown"]}, {"service_id": "192.0.2.8"},
    {"service_id": "http://internal.invalid/page"}, {"extra": 1},
    {"service_id": "second"}, {"resources": ["b"]},
])
def test_invalid_mapping_rejected(tmp_path, change):
    path = tmp_path / "mapping.json"
    path.write_text(json.dumps({"hosts": ["web"], "services": [
        {"service_id": "first", "resources": ["a"], "hosts": ["web"], **change},
        {"service_id": "second", "resources": ["b"]},
    ]}))
    with pytest.raises(ValueError):
        mapping_samples(path, {"a", "b"})
