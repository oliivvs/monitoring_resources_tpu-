
"""N32: совместная работа Scheduler, HEARTBEAT, Inbox и Sender.

Проверяем изменение конфигурации и отключение ресурса
во время выполняющейся сетевой проверки.

Все компоненты используют общую временную SQLite.
"""

from __future__ import annotations

import asyncio
import json

from datetime import datetime, timedelta, timezone
from importlib import import_module
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from alembic.migration import MigrationContext
from alembic.operations import Operations
from fastapi.testclient import TestClient
from sqlalchemy import text

import checks.runner as runner

from app.config import AppSettings
from app.database import get_engine
from app.main import app
from app.security_tokens import get_settings

from checks.heartbeat_worker import (
    HeartbeatWorker,
    enqueue_due_heartbeats,
)

from checks.scheduler import ResourceScheduler
from checks.security import NetworkPolicy

from db.session import (
    initialize,
    make_engine,
    read_transaction,
)

from integrations.oko.event_contract import (
    validate_oko_payload,
)

from integrations.tpu.entity_mapper import (
    EntityMapper,
    load_mapping,
)

from integrations.tpu.oracle_inbox_handler import (
    OracleInboxHandler,
)

from mock_api.main import create_mock_app

from services.inbox_loop import InboxLoop
from services.sender_worker import OutboxSenderWorker

from shared.schemas import CheckResultIn


ROOT = Path(__file__).resolve().parents[1]

SOURCE_ID = "n32-server"
RESOURCE_ID = "tpu-oracle-" + SOURCE_ID

SYNC_TOKEN = "n32-test-sync-token"
EVENT_TOKEN = "n32-test-event-token"

API_PATH = "/api/v1/integrations/tpu/resource-events"
EVENT_PATH = "/api/v1/status/events"

TARGET = "http://127.0.0.1:18080/health"


@pytest.fixture
def engine(tmp_path):

    database = tmp_path / "n32.sqlite"

    engine = make_engine(database)

    try:
        initialize(engine)

        # Добавляем таблицы и ограничения Oracle Inbox.
        for name in (
            "003_tpu_inbox",
            "004_inbox_worker",
            "005_source_sequence",
        ):

            migration = import_module(
                f"migrations.versions.{name}"
            )

            with engine.begin() as conn:

                context = MigrationContext.configure(
                    conn
                )

                with Operations.context(context):
                    migration.upgrade()

        yield engine

    finally:
        engine.dispose()


def query_rows(engine, sql, params=None):

    with read_transaction(engine) as conn:

        rows = conn.execute(
            text(sql),
            params or {},
        ).mappings().all()

    return [dict(row) for row in rows]


def resource_state(engine):

    rows = query_rows(
        engine,
        """
        SELECT
            r.name,
            r.active,
            s.current_status,
            s.config_version_id,
            s.last_checked_at,
            c.version_number,
            c.interval_seconds
        FROM resources AS r
        JOIN resource_states AS s
          ON s.resource_id = r.id
        JOIN resource_config_versions AS c
          ON c.id = s.config_version_id
        WHERE r.id = :rid
        """,
        {"rid": RESOURCE_ID},
    )

    return rows[0] if rows else None


def inbox_state(engine, event_id):

    rows = query_rows(
        engine,
        """
        SELECT
            processing_status,
            attempts,
            last_error
        FROM inbox_events
        WHERE event_id = :eid
        """,
        {"eid": event_id},
    )

    return rows[0] if rows else None


def read_checks(engine):

    return query_rows(
        engine,
        """
        SELECT
            id,
            config_version_id,
            checked_at,
            success,
            resulting_status
        FROM check_results
        WHERE resource_id = :rid
        ORDER BY checked_at, id
        """,
        {"rid": RESOURCE_ID},
    )


def read_events(engine):

    return query_rows(
        engine,
        """
        SELECT
            event_id,
            event_type,
            status,
            checked_at,
            payload_json,
            delivery_status,
            attempts
        FROM outbox_events
        WHERE resource_id = :rid
        ORDER BY created_at, event_id
        """,
        {"rid": RESOURCE_ID},
    )


def full_data(**changes):

    data = {
        "name": "N32 test resource",
        "target": TARGET,
        "check_type": "HTTP",
        "active": True,
        "port": None,
        "interval_seconds": 1,
        "timeout_seconds": 5.0,
        "expected_http_codes": [
            {"start": 200, "end": 299}
        ],
        "up_after": 1,
        "down_after": 1,
        "heartbeat_interval_seconds": 1,
    }

    data.update(changes)

    return data


def post_oracle_event(
    client,
    sequence,
    operation,
    data,
):

    payload = {
        "event_id": str(uuid4()),
        "source": "tpu-oracle-sync",
        "entity": "servers",
        "record_id": SOURCE_ID,
        "operation_code": operation,
        "source_sequence": sequence,
        "occurred_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "data": data,
    }

    response = client.post(
        API_PATH,
        json=payload,
        headers={
            "Authorization": f"Bearer {SYNC_TOKEN}",
        },
    )

    assert response.status_code == 202, response.text

    return payload["event_id"]


async def wait_until(
    predicate,
    description,
    timeout=15,
):

    async def poll():

        while True:

            result = await asyncio.to_thread(
                predicate
            )

            if result:
                return result

            await asyncio.sleep(0.02)

    try:
        return await asyncio.wait_for(
            poll(),
            timeout=timeout,
        )

    except TimeoutError:

        pytest.fail(
            f"Истёк таймаут: {description}"
        )


async def wait_processed(engine, event_id):

    def processed():

        row = inbox_state(engine, event_id)

        if row is None:
            return False

        assert row["processing_status"] != "FAILED", row

        return (
            row["processing_status"] == "PROCESSED"
        )

    await wait_until(
        processed,
        f"Inbox event {event_id}",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "operation",
    ["update", "delete"],
)
async def test_workers_share_sqlite_safely(
    engine,
    monkeypatch,
    operation,
):

    settings = AppSettings(
        _env_file=None,
        event_post_url=(
            "https://oko.example" + EVENT_PATH
        ),
        event_token=EVENT_TOKEN,
        tpu_sync_token=SYNC_TOKEN,
    )

    policy = NetworkPolicy(
        allowed_hosts=frozenset({"127.0.0.1"}),
        allowed_ports=frozenset({18080}),
        permit_loopback_for_tests=True,
    )

    mapper = EntityMapper(
        load_mapping(
            ROOT / "config" / "tpu_oracle_mapping.yaml"
        ),
        policy,
    )

    bridge = OracleInboxHandler(mapper)

    # Входящий API должен использовать
    # нашу временную тестовую SQLite.
    monkeypatch.setitem(
        app.dependency_overrides,
        get_engine,
        lambda: engine,
    )

    monkeypatch.setitem(
        app.dependency_overrides,
        get_settings,
        lambda: settings,
    )

    second_probe_started = asyncio.Event()
    release_second_probe = asyncio.Event()

    probe_calls = []
    outcomes = []

    # Здесь заменяем только сетевой ответ.
    # Снимок конфигурации, Scheduler и сохранение
    # результата остаются настоящими.
    async def controlled_probe(snapshot, policy):

        probe_calls.append(
            snapshot.config_version_id
        )

        number = len(probe_calls)

        if number == 2:

            # Вторая проверка запущена по v1.
            # Не завершаем её до UPDATE или DELETE.
            second_probe_started.set()

            await release_second_probe.wait()

        success = number != 2

        return CheckResultIn(
            resource_id=snapshot.resource_id,
            config_version_id=(
                snapshot.config_version_id
            ),
            checked_at=datetime.now(timezone.utc),
            success=success,
            http_status_code=200 if success else 503,
            response_time_ms=12.5,
            error_message=(
                None if success else "HTTP 503"
            ),
        )

    monkeypatch.setattr(
        runner,
        "probe",
        controlled_probe,
    )

    async def observed_checker(
        engine,
        resource_id,
        policy,
    ):

        result = await runner.check_and_store(
            engine,
            resource_id,
            policy,
        )

        outcomes.append(result)

        return result

    scheduler = ResourceScheduler(
        engine,
        policy,
        refresh_seconds=0.02,
        max_concurrent_checks=1,
        shutdown_timeout_seconds=10,
        checker=observed_checker,
    )

    heartbeat = HeartbeatWorker(
        engine,
        poll_seconds=0.05,
    )

    inbox = InboxLoop(
        engine,
        prepare=bridge.prepare,
        apply=bridge.apply,
        poll_seconds=0.02,
    )

    sender = OutboxSenderWorker(
        engine,
        settings,
        poll_seconds=0.05,
        worker_id="n32-sender",
    )

    received = []

    with TestClient(app) as api_client:

        with TestClient(
            create_mock_app(settings)
        ) as mock_receiver:

            def receive(request):

                assert request.url.path == EVENT_PATH

                assert (
                    request.headers["Authorization"]
                    == f"Bearer {EVENT_TOKEN}"
                )

                raw = validate_oko_payload(
                    request.content
                )

                payload = json.loads(raw)

                response = mock_receiver.post(
                    EVENT_PATH,
                    content=raw,
                    headers={
                        "Authorization": (
                            f"Bearer {EVENT_TOKEN}"
                        ),
                        "Content-Type": "application/json",
                    },
                )

                received.append(
                    (
                        payload["event_id"],
                        raw,
                        response.status_code,
                    )
                )

                return httpx.Response(
                    response.status_code,
                    content=response.content,
                )

            with httpx.Client(
                transport=httpx.MockTransport(
                    receive
                )
            ) as http_client:

                scheduler_task = asyncio.create_task(
                    scheduler.run()
                )

                heartbeat_task = asyncio.create_task(
                    heartbeat.run()
                )

                inbox_task = asyncio.create_task(
                    inbox.run()
                )

                sender_task = asyncio.create_task(
                    sender.run(client=http_client)
                )

                tasks = [
                    scheduler_task,
                    heartbeat_task,
                    inbox_task,
                    sender_task,
                ]

                try:

                    # 1. Создаём ресурс через Oracle API.
                    insert_id = await asyncio.to_thread(
                        post_oracle_event,
                        api_client,
                        1,
                        1,
                        full_data(),
                    )

                    await wait_processed(
                        engine,
                        insert_id,
                    )

                    # Scheduler автоматически
                    # обнаруживает новый ресурс.
                    await asyncio.wait_for(
                        second_probe_started.wait(),
                        timeout=15,
                    )

                    before = resource_state(engine)

                    assert before["active"] == 1

                    assert before["version_number"] == 1

                    assert before["current_status"] == "UP"

                    old_version = (
                        before["config_version_id"]
                    )

                    assert probe_calls == [
                        old_version,
                        old_version,
                    ]

                    # 2. Пока вторая проверка выполняется,
                    # HEARTBEAT и Sender продолжают работу.
                    await wait_until(
                        lambda: any(
                            row["event_type"] == "HEARTBEAT"
                            and row["delivery_status"] == "SENT"
                            for row in read_events(engine)
                        ),
                        "доставка HEARTBEAT",
                    )

                    assert not release_second_probe.is_set()

                    assert len(read_checks(engine)) == 1

                    # 3. Изменяем ресурс через Oracle.
                    if operation == "update":

                        event_id = await asyncio.to_thread(
                            post_oracle_event,
                            api_client,
                            2,
                            3,
                            full_data(
                                name="N32 updated resource",
                                interval_seconds=3600,
                                heartbeat_interval_seconds=3600,
                            ),
                        )

                    else:

                        event_id = await asyncio.to_thread(
                            post_oracle_event,
                            api_client,
                            2,
                            2,
                            {},
                        )

                    await wait_processed(
                        engine,
                        event_id,
                    )

                    changed = resource_state(engine)

                    new_version = (
                        changed["config_version_id"]
                    )

                    assert new_version != old_version

                    assert changed["version_number"] == 2

                    if operation == "update":

                        assert changed["active"] == 1

                        assert (
                            changed["name"]
                            == "N32 updated resource"
                        )

                        assert (
                            changed["interval_seconds"]
                            == 3600
                        )

                    else:

                        assert changed["active"] == 0

                    # 4. Старая проверка возвращает 503,
                    # но её конфигурация уже устарела.
                    release_second_probe.set()

                    await wait_until(
                        lambda: any(
                            item.disposition == "STALE"
                            for item in outcomes
                        ),
                        "отклонение старой проверки",
                    )

                    stale = [
                        item
                        for item in outcomes
                        if item.disposition == "STALE"
                    ]

                    assert len(stale) == 1

                    assert (
                        stale[0].config_version_id
                        == old_version
                    )

                    if operation == "update":

                        # Scheduler должен автоматически
                        # запустить проверку новой версии.
                        await wait_until(
                            lambda: any(
                                item.disposition == "APPLIED"
                                and item.config_version_id
                                == new_version
                                for item in outcomes
                            ),
                            "проверка конфигурации v2",
                        )

                    # 5. Останавливаем создание новых
                    # проверок и событий.
                    scheduler.stop()
                    heartbeat.stop()
                    inbox.stop()

                    await asyncio.wait_for(
                        asyncio.gather(
                            scheduler_task,
                            heartbeat_task,
                            inbox_task,
                        ),
                        timeout=15,
                    )

                    # Sender должен доставить всю
                    # уже сформированную очередь.
                    def all_delivered():

                        events = read_events(engine)

                        return bool(events) and all(
                            row["delivery_status"] == "SENT"
                            for row in events
                        )

                    await wait_until(
                        all_delivered,
                        "доставка всей очереди Outbox",
                    )

                finally:

                    release_second_probe.set()

                    scheduler.stop()
                    heartbeat.stop()
                    inbox.stop()
                    sender.stop()

                    await asyncio.wait_for(
                        asyncio.gather(*tasks),
                        timeout=15,
                    )

    # 6. Проверяем итоговое состояние SQLite.
    state = resource_state(engine)

    checks = read_checks(engine)

    events = read_events(engine)

    assert state["current_status"] == "UP"

    assert all(
        row["success"] == 1
        for row in checks
    )

    assert all(
        row["resulting_status"] == "UP"
        for row in checks
    )

    if operation == "update":

        assert state["active"] == 1

        assert probe_calls == [
            old_version,
            old_version,
            new_version,
        ]

        assert [
            row["config_version_id"]
            for row in checks
        ] == [
            old_version,
            new_version,
        ]

    else:

        assert state["active"] == 0

        assert probe_calls == [
            old_version,
            old_version,
        ]

        assert len(checks) == 1

        # Даже далеко в будущем выключенный ресурс
        # не должен формировать новый HEARTBEAT.
        batch = enqueue_due_heartbeats(
            engine,
            now=datetime.now(timezone.utc)
            + timedelta(days=1),
        )

        assert batch.queued == 0

        assert read_events(engine) == events

    # 7. Не допускаем ложного DOWN и потери событий.
    assert sum(
        row["event_type"] == "STATUS_CHANGED"
        for row in events
    ) == 1

    assert any(
        row["event_type"] == "HEARTBEAT"
        for row in events
    )

    assert all(
        row["status"] == "UP"
        for row in events
    )

    assert all(
        row["delivery_status"] == "SENT"
        for row in events
    )

    assert all(
        row["attempts"] == 1
        for row in events
    )

    assert len(received) == len(events)

    assert len({
        event_id
        for event_id, _, _ in received
    }) == len(events)

    delivered_payloads = {
        event_id: body
        for event_id, body, _ in received
    }

    assert all(
        code == 202
        for _, _, code in received
    )

    assert set(delivered_payloads) == {
        row["event_id"]
        for row in events
    }

    checked_timestamps = {
        row["checked_at"]
        for row in checks
    }

    for event in events:

        assert (
            delivered_payloads[event["event_id"]]
            == event["payload_json"].encode("utf-8")
        )

        assert event["checked_at"] in checked_timestamps

    # 8. Проверяем Oracle sequence и историю доставки.
    with read_transaction(engine) as conn:

        sequence = conn.execute(
            text("""
                SELECT last_sequence
                FROM resource_source_sequences
                WHERE source_system = 'tpu-oracle-sync'
                  AND source_entity = 'servers'
                  AND source_record_id = :source_id
            """),
            {"source_id": SOURCE_ID},
        ).scalar_one()

        attempts = conn.execute(
            text("""
                SELECT
                    d.http_status_code,
                    d.outcome
                FROM delivery_attempts AS d
                JOIN outbox_events AS e
                  ON e.event_id = d.event_id
                WHERE e.resource_id = :rid
            """),
            {"rid": RESOURCE_ID},
        ).mappings().all()

        transitions = conn.execute(
            text("""
                SELECT new_status
                FROM status_transitions
                WHERE resource_id = :rid
            """),
            {"rid": RESOURCE_ID},
        ).scalars().all()

        integrity = conn.exec_driver_sql(
            "PRAGMA integrity_check"
        ).scalar_one()

        foreign_keys = conn.exec_driver_sql(
            "PRAGMA foreign_key_check"
        ).fetchall()

    assert sequence == 2

    assert len(attempts) == len(events)

    assert all(
        row["http_status_code"] == 202
        and row["outcome"] == "SENT"
        for row in attempts
    )

    assert transitions == ["UP"]

    assert integrity == "ok"

    assert not foreign_keys
