"""П5–П6 на временной БД и имитаторах без обращения к внешним службам."""
import asyncio
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from types import SimpleNamespace

from fastapi.testclient import TestClient
import httpx
import pytest
from sqlalchemy.exc import OperationalError

from app.config import AppSettings
from checks import runner
from checks.config_loader import load_resources
from checks.security import NetworkPolicy
from db.session import initialize, make_engine, write_transaction
from mock_api.main import create_mock_app
from scripts import demo_stand, observe_demo
from services.resources import upsert_configuration
from services.sender import send_one_event
from services.status import apply_check_result
from shared.schemas import CheckResultIn, ResourceConfig

AUTH = {"Authorization": "Bearer mock-secret"}
LOAD = Path(__file__).parent / "fixtures" / "monitoring" / "load_20.yaml"


@pytest.fixture
def settings(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for name in os.environ.copy():
        if name.startswith("MONITORING_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("MONITORING_MOCK_CONTROL_ENABLED", "true")
    return AppSettings(
        _env_file=None, event_token="mock-secret", event_mode="mock",
        event_post_url="http://mock-api:8001/api/v1/status/events",
    )


@pytest.fixture
def database(tmp_path):
    path = tmp_path / "monitoring.db"
    engine = make_engine(path)
    initialize(engine)
    yield engine, path
    engine.dispose()


@pytest.mark.parametrize(("flag", "env"), [("", "dev"), ("false", "dev"), ("true", "prod")])
def test_control_is_dev_opt_in(settings, monkeypatch, flag, env):
    monkeypatch.setenv("MONITORING_MOCK_CONTROL_ENABLED", flag)
    with TestClient(create_mock_app(settings.model_copy(update={"tpu_environment": env}))) as client:
        assert client.get("/control/history", headers=AUTH).status_code == 404
        assert client.post("/control/fail", headers=AUTH).status_code == 404


def test_503_retry_and_redacted_delivery_history(settings, database):
    engine, path = database
    now = datetime.now(timezone.utc)
    with write_transaction(engine) as conn:
        version = upsert_configuration(conn, ResourceConfig(
            id="portal-http", name="private marker", target="http://example.invalid",
            check_type="HTTP", down_after=1,
        ), now=now - timedelta(minutes=1))
        apply_check_result(conn, result=CheckResultIn(
            resource_id="portal-http", config_version_id=version, checked_at=now,
            success=False, http_status_code=200, error_kind="content", error_message="private error",
        ))
    with TestClient(create_mock_app(settings)) as receiver:
        def forward(request):
            reply = receiver.post(request.url.path, content=request.content, headers=request.headers)
            return httpx.Response(reply.status_code)

        assert receiver.get("/control/history").status_code == 401
        assert receiver.post("/control/accept", headers={"Authorization": "Bearer wrong"}).status_code == 401
        with httpx.Client(transport=httpx.MockTransport(forward)) as client:
            assert receiver.post("/control/fail", headers=AUTH).json() == {"mode": "fail"}
            assert receiver.get("/health").status_code == 200
            assert send_one_event(engine, settings, worker_id="s", client=client, now=now) == "PENDING"
            assert observe_demo.outbox(path)["counts"]["PENDING"] == 1
            assert receiver.post("/control/accept", headers=AUTH).json() == {"mode": "accept"}
            assert send_one_event(engine, settings, worker_id="s", client=client,
                                  now=now + timedelta(seconds=30)) == "SENT"

        history = receiver.get("/control/history", headers=AUTH).json()["events"]
        assert [item["http_status_code"] for item in history] == [503, 202]
        assert all(item["event_type"] == "STATUS_CHANGED" and item["field_count"] == 9 for item in history)
        assert all(item["status"] == "DOWN" and item["check_type"] == "HTTP" for item in history)
        saved = observe_demo.outbox(path)
        assert saved["counts"] == {"SENT": 1, "PENDING": 0, "FAILED": 0}
        assert [item["outcome"] for item in saved["attempts"]] == ["SENT", "RETRY"]
        assert len({r["event_id"] for r in history + saved["events"] + saved["attempts"]}) == 1
        output = json.dumps([history, saved])
        assert not any(s in output for s in ("private", "mock-secret", "payload_json", "example.invalid"))


def test_measure_lock_and_persistence_with_real_runner(settings, database, monkeypatch):
    engine, path = database
    with write_transaction(engine) as conn:
        for config in load_resources(LOAD).resources:
            upsert_configuration(conn, config)

    async def success(snapshot, policy):
        return CheckResultIn(
            resource_id=snapshot.resource_id,
            config_version_id=snapshot.config_version_id, checked_at=datetime.now(timezone.utc),
            success=True, http_status_code=200,
        )

    def one_round(seconds):
        assert seconds == 1800
        for rid in sorted(observe_demo.LOAD_IDS):
            asyncio.run(runner.check_and_store(engine, rid, NetworkPolicy()))
        # Удерживаем блокировку записи для отдельного подключения.
        with write_transaction(engine), engine.connect() as other:
            other.exec_driver_sql("PRAGMA busy_timeout=0")
            with pytest.raises(OperationalError):
                other.exec_driver_sql("UPDATE resources SET active=0")

    report = {}
    monkeypatch.setattr(runner, "probe", success)
    monkeypatch.setattr(observe_demo, "time", SimpleNamespace(sleep=one_round))
    monkeypatch.setattr(demo_stand, "main", lambda: report.update(
        observe_demo.load(path, 1800, no_metrics=True, settings=settings)
    ))
    observe_demo.serve(path)
    assert not path.with_suffix(".p6.jsonl").exists()
    assert report["accepted"] == report["persisted"] == 20
    assert report["missing"] == 0
    assert report["sqlite_errors"] == report["sqlite_locks"] == 1
    assert report["scrapes"] == 0 and report["p95_ms"] is None


def test_p6_uses_loopback_and_nearest_rank(settings, database, tmp_path, monkeypatch):
    engine, path = database
    with write_transaction(engine) as conn:
        for config in load_resources(LOAD).resources:
            upsert_configuration(conn, config)
    token = tmp_path / "token"
    token.write_text("test-p6")
    settings = settings.model_copy(update={"metrics_enabled": True, "metrics_token_file": token})
    clock = SimpleNamespace(now=0.0)
    clock.monotonic = lambda: clock.now
    clock.sleep = lambda seconds: setattr(clock, "now", clock.now + seconds)
    monkeypatch.setattr(observe_demo, "time", clock)
    durations = iter(range(1, 61))

    def api(request):
        assert str(request.url) == "http://127.0.0.1:8000/metrics"
        assert request.headers["Authorization"] == "Bearer test-p6"
        clock.now += next(durations) / 1000
        return httpx.Response(200, content=b"# TYPE tpu_snapshot_success gauge\ntpu_snapshot_success 1.0\n")

    client = httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda **kw: client(transport=httpx.MockTransport(api), **kw))
    report = observe_demo.load(path, 1800, no_metrics=False, settings=settings)
    assert report["scrapes"] == 60 and report["scrape_errors"] == 0
    assert report["p95_ms"] == pytest.approx(57)
    assert clock.now == pytest.approx(1800)
