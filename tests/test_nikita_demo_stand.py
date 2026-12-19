import asyncio
import json
import socket
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest
import uvicorn

from checks.config_loader import load_config_data, load_resources
from db.session import initialize, make_engine, read_transaction, write_transaction
from scripts import demo_stand
from services.resources import upsert_configuration
from shared.schemas import CheckResultIn, ResourceConfig
from services.status import apply_check_result


FIXTURES = Path("tests/fixtures/monitoring")
NOW = datetime(2026, 12, 18, 12, tzinfo=timezone.utc)


@pytest.fixture
def engine(tmp_path):
    db = make_engine(tmp_path / "demo.sqlite")
    initialize(db)
    yield db
    db.dispose()


def test_fixtures_match_demo_and_load_contract():
    demo = load_config_data("config/demo.yaml")["resources"]
    fast = load_config_data(FIXTURES / "demo_fast.yaml")["resources"]
    base = load_resources(FIXTURES / "demo_base.yaml").resources
    load = load_resources(FIXTURES / "load_20.yaml").resources
    assert [item.id for item in base] == ["portal-http", "portal-tcp"]
    assert base[0].target == "http://127.0.0.1:8085/login"
    assert (base[1].target, base[1].port, base[1].expected_http_codes) == ("127.0.0.1", 8085, [])
    assert len(load) == len({item.id for item in load}) == 20
    for item in base + load:
        assert (item.interval_seconds, item.timeout_seconds, item.heartbeat_interval_seconds) == (60, 5, 60)
        assert (item.down_after, item.up_after) == (3, 2)
    assert demo[0]["required_text"] == demo_stand.NORMAL_TEXT
    assert demo[0]["forbidden_text"] == [demo_stand.FORBIDDEN_TEXT]
    assert fast == [demo[0] | {"interval_seconds": 10}, demo[1]]


async def wait_until(callback, timeout=15):
    async with asyncio.timeout(timeout):
        while True:
            result = await callback()
            if result:
                return result
            await asyncio.sleep(0.05)


@pytest.mark.asyncio
async def test_live_demo_down_recovery_and_pause(engine, monkeypatch):
    # Один локальный сокет для сервера и TCP-пробы. Порт выбирает ОС.
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    port = listener.getsockname()[1]
    monkeypatch.setattr(demo_stand, "PORT", port)
    server = uvicorn.Server(uvicorn.Config(
        demo_stand.create_app(engine), lifespan="on", access_log=False, log_level="error",
    ))
    task = asyncio.create_task(server.serve(sockets=[listener]))
    supports_rules = "required_text" in ResourceConfig.model_fields

    def add_configs():
        if supports_rules:
            with write_transaction(engine) as conn:
                conn.exec_driver_sql("ALTER TABLE resource_config_versions ADD COLUMN required_text TEXT")
                conn.exec_driver_sql("ALTER TABLE resource_config_versions ADD COLUMN forbidden_text_json TEXT")
                conn.exec_driver_sql("ALTER TABLE check_results ADD COLUMN headers_ms REAL")
                conn.exec_driver_sql("ALTER TABLE check_results ADD COLUMN connect_ms REAL")
                conn.exec_driver_sql("ALTER TABLE check_results ADD COLUMN error_kind TEXT")
        path = "config/demo.yaml" if supports_rules else FIXTURES / "demo_base.yaml"
        http, tcp = load_resources(path).resources
        http.target = f"http://127.0.0.1:{port}/login"
        tcp.port = port
        http.interval_seconds = tcp.interval_seconds = 1
        with write_transaction(engine) as conn:
            upsert_configuration(conn, http)
            upsert_configuration(conn, tcp)

    def history(resource_id):
        with read_transaction(engine) as conn:
            return conn.exec_driver_sql(
                "SELECT success, resulting_status FROM check_results WHERE resource_id=? ORDER BY id",
                (resource_id,),
            ).all()

    async def has_status(expected):
        rows = history("portal-http")
        return rows and rows[-1][1] == expected

    try:
        async def started():
            return server.started

        await wait_until(started)
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", trust_env=False) as client:
            response = await client.post("/control/mode", json={"mode": "unavailable", "count": 2})
            assert response.json()["remaining"] == 2
            assert [(await client.get("/login")).status_code for _ in range(3)] == [503, 503, 200]
            await client.post("/control/mode", json={"mode": "content", "count": 1})
            assert demo_stand.FORBIDDEN_TEXT in (await client.get("/login")).text
            await client.post("/control/mode", json={"mode": "slow", "delay_seconds": 0.3, "count": 1})
            slow_request = asyncio.create_task(client.get("/login"))

            async def seen_in_flight():
                return (await client.get("/control/status")).json()["in_flight"] > 0

            await wait_until(seen_in_flight)
            assert not slow_request.done()
            assert (await slow_request).status_code == 200
            assert (await client.get("/control/status")).json()["mode"] == "ok"

            add_configs()
            await wait_until(lambda: has_status("UP"))
            mode = "content" if supports_rules else "unavailable"
            await client.post("/control/mode", json={"mode": mode, "count": 3})
            await wait_until(lambda: has_status("DOWN"))
            await wait_until(lambda: has_status("UP"))
            assert [(bool(ok), status) for ok, status in history("portal-http")[-5:]] == [
                (False, "UP"), (False, "UP"), (False, "DOWN"), (True, "DOWN"), (True, "UP")
            ]
            assert all(ok for ok, _ in history("portal-tcp"))

            assert (await client.post("/control/pause")).json()["scheduler_running"] is False
            paused_history = history("portal-http")
            await asyncio.sleep(1.15)
            assert history("portal-http") == paused_history
            assert (await client.get("/login")).status_code == 200
            assert (await client.post("/control/resume")).json()["scheduler_running"] is True

            async def new_check():
                return len(history("portal-http")) > len(paused_history)

            await wait_until(new_check)
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, timeout=10)
        listener.close()


def test_combined_snapshot_after_version_change(engine):
    snapshot_service = pytest.importorskip("services.metrics_snapshot", reason="Сценарий совместной сборки с Н3")
    fixture = json.loads((FIXTURES / "metrics_control.json").read_text(encoding="utf-8"))
    config = load_resources(FIXTURES / "demo_base.yaml").resources[0]
    with write_transaction(engine) as conn:
        conn.exec_driver_sql("ALTER TABLE check_results ADD COLUMN error_kind TEXT")
        version = upsert_configuration(conn, config, now=NOW - timedelta(hours=1))
        durations = fixture["successful_durations_ms"]
        errors = fixture["errors"]
        for index, ms in enumerate(durations + [100, 100]):
            error = errors[index - len(durations)] if index >= len(durations) else None
            apply_check_result(conn, result=CheckResultIn(
                resource_id=config.id, config_version_id=version,
                checked_at=NOW - timedelta(minutes=30 - index),
                success=error is None, response_time_ms=ms,
                http_status_code=error["http_status_code"] if error else 200,
                error_message="Недопустимый HTTP-код: 503" if error else None,
            ))
        # При проверке на ветке без Н1 подставляем поля, которые появятся после А1.
        conn.exec_driver_sql("UPDATE check_results SET error_kind='http_status' WHERE success=0")

    snapshot = snapshot_service.build_snapshot(engine, NOW)
    for expected in fixture["expected"]["samples"]:
        labels = {"resource_id": config.id, "check_type": "HTTP"} | expected["labels"]
        assert any(
            row.name == expected["name"] and dict(row.labels) == labels and row.value == expected["value"]
            for row in snapshot
        )
    with write_transaction(engine) as conn:
        upsert_configuration(conn, config.model_copy(update={"interval_seconds": 10}), now=NOW)
    new_snapshot = snapshot_service.build_snapshot(engine, NOW)
    assert not any(row.name == "tpu_last_check_timestamp_seconds" for row in new_snapshot)
    assert all(row.value == 0 for row in new_snapshot if row.name == "tpu_checks")
