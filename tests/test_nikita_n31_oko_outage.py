
"""N31: восстановление Outbox после длительной недоступности ОКО.

Проверяем 15 минут недоступности с управляемым временем,
накопление HEARTBEAT и восстановление доставки.

Внешняя сеть и рабочая SQLite не используются.
"""

from __future__ import annotations

import json

from collections import defaultdict
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from fastapi.testclient import TestClient
from sqlalchemy import text

from app.config import AppSettings
from checks.heartbeat_worker import enqueue_due_heartbeats

from db.session import (
    initialize,
    make_engine,
    read_transaction,
    write_transaction,
)

from integrations.oko.event_contract import (
    validate_oko_payload,
)

from mock_api.main import create_mock_app
from services.resources import upsert_configuration
from services.sender import send_one_event
from services.status import apply_check_result

from shared.schemas import (
    CheckResultIn,
    ResourceConfig,
    from_utc_iso,
    to_utc_iso,
)


BASE = datetime(
    2026,
    11,
    29,
    10,
    0,
    tzinfo=timezone.utc,
)

RESOURCE_ID = "n31-outage-service"

TOKEN = "n31-local-test-token"

POST_PATH = "/api/v1/status/events"

POST_URL = "https://oko.example" + POST_PATH

OUTAGE_SECONDS = 900

HEARTBEAT_SECONDS = 60


def read_events(engine) -> list[dict]:
    """Читаем все события тестового ресурса."""

    with read_transaction(engine) as conn:

        rows = conn.execute(
            text("""
                SELECT *
                FROM outbox_events
                WHERE resource_id = :rid
                ORDER BY created_at, event_id
            """),
            {"rid": RESOURCE_ID},
        ).mappings().all()

    return [dict(row) for row in rows]


def read_attempts(engine) -> list[dict]:
    """Читаем историю попыток доставки."""

    with read_transaction(engine) as conn:

        rows = conn.execute(
            text("""
                SELECT d.*
                FROM delivery_attempts AS d
                JOIN outbox_events AS e
                  ON e.event_id = d.event_id
                WHERE e.resource_id = :rid
                ORDER BY
                    d.event_id,
                    d.attempt_number
            """),
            {"rid": RESOURCE_ID},
        ).mappings().all()

    return [dict(row) for row in rows]


def next_delivery_at(engine) -> datetime | None:
    """Находим ближайшую запланированную доставку."""

    with read_transaction(engine) as conn:

        value = conn.execute(
            text("""
                SELECT MIN(next_attempt_at)
                FROM outbox_events
                WHERE resource_id = :rid
                  AND delivery_status = 'PENDING'
            """),
            {"rid": RESOURCE_ID},
        ).scalar_one()

    if value is None:
        return None

    return from_utc_iso(value)


def create_resource(engine) -> datetime:
    """Создаём ресурс и сохраняем успешную проверку."""

    checked_at = BASE + timedelta(seconds=1)

    with write_transaction(engine) as conn:

        version = upsert_configuration(
            conn,
            ResourceConfig(
                id=RESOURCE_ID,
                name="N31 test service",
                target="https://example.org/health",
                check_type="HTTP",
                up_after=1,
                down_after=1,
                heartbeat_interval_seconds=(
                    HEARTBEAT_SECONDS
                ),
            ),
            now=BASE,
        )

        result = apply_check_result(
            conn,
            result=CheckResultIn(
                resource_id=RESOURCE_ID,
                config_version_id=version,
                checked_at=checked_at,
                success=True,
                http_status_code=200,
                response_time_ms=12.5,
            ),
        )

    assert result["current_status"] == "UP"
    assert result["status_changed"] is True

    return checked_at


def drain_due_events(
    engine,
    settings,
    client,
    now,
    worker_id,
    expected_result,
) -> int:
    """Обрабатываем все события, доступные в данный момент."""

    processed = 0

    # Защита от бесконечного цикла,
    # если механизм планирования повторов сломается.
    for _ in range(1000):

        result = send_one_event(
            engine,
            settings,
            worker_id=worker_id,
            client=client,
            now=now,
        )

        if result is None:
            return processed

        assert result == expected_result, (
            f"Ожидался результат {expected_result}, "
            f"получен {result}"
        )

        processed += 1

    raise AssertionError(
        "Очередь не завершила текущий проход"
    )


@pytest.mark.parametrize(
    "failure_mode",
    [
        "http_503",
        "connection_error",
    ],
)
def test_long_oko_outage_and_recovery(
    tmp_path,
    failure_mode,
):

    database = tmp_path / "n31.sqlite"

    engine = make_engine(database)

    initialize(engine)

    settings = AppSettings(
        _env_file=None,
        event_post_url=POST_URL,
        event_token=TOKEN,
    )

    receiver_online = False

    accepted_ids = set()

    sent_payloads = defaultdict(list)

    headers = {
        "Authorization": f"Bearer {TOKEN}",
        "Content-Type": "application/json",
    }

    client = None

    try:

        checked_at = create_resource(engine)

        outage_end = checked_at + timedelta(
            seconds=OUTAGE_SECONDS
        )

        restart_at = checked_at + timedelta(
            seconds=450
        )

        next_heartbeat = checked_at + timedelta(
            seconds=HEARTBEAT_SECONDS
        )

        restarted = False

        worker_id = "n31-sender-before-restart"

        with TestClient(
            create_mock_app(settings)
        ) as mock_receiver:

            def receiver(
                request: httpx.Request,
            ) -> httpx.Response:

                assert request.url.path == POST_PATH

                assert (
                    request.headers["Authorization"]
                    == f"Bearer {TOKEN}"
                )

                raw = validate_oko_payload(
                    request.content
                )

                payload = json.loads(raw)

                event_id = payload["event_id"]

                sent_payloads[event_id].append(raw)

                if not receiver_online:

                    if failure_mode == "http_503":

                        return httpx.Response(503)

                    raise httpx.ConnectError(
                        "Test connection failure",
                        request=request,
                    )

                response = mock_receiver.post(
                    POST_PATH,
                    content=raw,
                    headers=headers,
                )

                assert response.status_code == 202, (
                    f"Получатель вернул "
                    f"HTTP {response.status_code}"
                )

                assert (
                    response.json()["result"]
                    == "accepted"
                )

                assert event_id not in accepted_ids

                accepted_ids.add(event_id)

                return httpx.Response(
                    response.status_code,
                    content=response.content,
                )

            transport = httpx.MockTransport(receiver)

            client = httpx.Client(
                transport=transport
            )

            # ЭТАП 1.
            # Моделируем 15 минут недоступности ОКО.
            now = checked_at

            while now < outage_end:

                # HEARTBEAT продолжает работать,
                # даже когда ОКО недоступно.
                if now == next_heartbeat:

                    batch = enqueue_due_heartbeats(
                        engine,
                        now=now,
                    )

                    assert batch.queued == 1

                    # Повторный опрос в то же время
                    # не должен создавать дубль.
                    repeated = enqueue_due_heartbeats(
                        engine,
                        now=now,
                    )

                    assert repeated.queued == 0

                    next_heartbeat += timedelta(
                        seconds=HEARTBEAT_SECONDS
                    )

                # ЭТАП 2.
                # Имитируем перезапуск отправителя
                # посреди недоступности ОКО.
                if not restarted and now == restart_at:

                    before_restart = read_events(
                        engine
                    )

                    attempts_before = read_attempts(
                        engine
                    )

                    client.close()

                    engine.dispose()

                    # Открываем ту же SQLite новым Engine.
                    engine = make_engine(database)

                    client = httpx.Client(
                        transport=httpx.MockTransport(
                            receiver
                        )
                    )

                    worker_id = (
                        "n31-sender-after-restart"
                    )

                    assert read_events(engine) == (
                        before_restart
                    )

                    assert read_attempts(engine) == (
                        attempts_before
                    )

                    restarted = True

                # Все доступные события должны
                # остаться в PENDING.
                drain_due_events(
                    engine,
                    settings,
                    client,
                    now,
                    worker_id,
                    expected_result="PENDING",
                )

                # Переходим сразу к ближайшему
                # событию по виртуальному времени.
                candidates = [
                    outage_end,
                    next_heartbeat,
                ]

                delivery_at = next_delivery_at(
                    engine
                )

                if delivery_at is not None:

                    assert delivery_at > now

                    candidates.append(delivery_at)

                if not restarted:

                    candidates.append(restart_at)

                next_time = min(candidates)

                assert next_time > now

                now = next_time

            assert restarted is True

            assert not accepted_ids

            backlog = read_events(engine)

            # 1 STATUS_CHANGED + 14 HEARTBEAT.
            # Последний HEARTBEAT перед восстановлением
            # создаётся на 840-й секунде.
            assert len(backlog) == 15

            assert sum(
                row["event_type"] == "STATUS_CHANGED"
                for row in backlog
            ) == 1

            assert sum(
                row["event_type"] == "HEARTBEAT"
                for row in backlog
            ) == 14

            assert all(
                row["delivery_status"] == "PENDING"
                for row in backlog
            )

            assert all(
                row["attempts"] >= 1
                for row in backlog
            )

            original_payloads = {
                row["event_id"]: (
                    row["payload_json"].encode("utf-8")
                )
                for row in backlog
            }

            # ЭТАП 3.
            # ОКО снова становится доступно.
            receiver_online = True

            now = outage_end

            # Новые HEARTBEAT на этом этапе
            # не формируем: проверяем доставку
            # уже накопленной очереди.
            for _ in range(len(backlog) + 1):

                drain_due_events(
                    engine,
                    settings,
                    client,
                    now,
                    worker_id,
                    expected_result="SENT",
                )

                delivery_at = next_delivery_at(
                    engine
                )

                if delivery_at is None:
                    break

                assert delivery_at > now

                now = delivery_at

            else:

                raise AssertionError(
                    "Очередь не доставлена после "
                    "восстановления ОКО"
                )

            # ЭТАП 4.
            # Проверяем итоговое состояние Outbox.
            delivered = read_events(engine)

            assert len(delivered) == len(backlog)

            assert {
                row["event_id"]
                for row in delivered
            } == set(original_payloads)

            assert accepted_ids == set(
                original_payloads
            )

            for event in delivered:

                event_id = event["event_id"]

                assert event["delivery_status"] == (
                    "SENT"
                )

                assert event["next_attempt_at"] is None

                assert event["delivered_at"] is not None

                assert event["lease_owner"] is None

                assert event["lease_until"] is None

                assert event["last_error"] is None

                assert (
                    event["payload_json"].encode("utf-8")
                    == original_payloads[event_id]
                )

                assert event["checked_at"] == (
                    to_utc_iso(checked_at)
                )

                # Во всех HTTP-попытках передавались
                # исходные байты одного события.
                assert all(
                    body == original_payloads[event_id]
                    for body in sent_payloads[event_id]
                )

            # ЭТАП 5.
            # Проверяем историю повторов и backoff.
            history = defaultdict(list)

            for attempt in read_attempts(engine):

                history[attempt["event_id"]].append(
                    attempt
                )

            assert set(history) == set(
                original_payloads
            )

            for event in delivered:

                event_id = event["event_id"]

                attempts = history[event_id]

                assert len(attempts) == (
                    event["attempts"]
                )

                assert len(attempts) == len(
                    sent_payloads[event_id]
                )

                assert [
                    row["attempt_number"]
                    for row in attempts
                ] == list(
                    range(1, len(attempts) + 1)
                )

                # Последняя попытка успешна.
                assert attempts[-1]["outcome"] == "SENT"

                assert (
                    attempts[-1]["http_status_code"]
                    == 202
                )

                # Все предыдущие попытки временные.
                for failed in attempts[:-1]:

                    assert failed["outcome"] == (
                        "RETRY"
                    )

                    if failure_mode == "http_503":

                        assert (
                            failed["http_status_code"]
                            == 503
                        )

                    else:

                        assert (
                            failed["http_status_code"]
                            is None
                        )

                # Проверяем отсутствие слишком ранних
                # повторов и правильную задержку.
                for previous, following in zip(
                    attempts,
                    attempts[1:],
                ):

                    expected_delay = min(
                        2 ** min(
                            previous["attempt_number"],
                            8,
                        ),
                        300,
                    )

                    actual_delay = (
                        from_utc_iso(
                            following["attempted_at"]
                        )
                        - from_utc_iso(
                            previous["attempted_at"]
                        )
                    ).total_seconds()

                    assert actual_delay == (
                        expected_delay
                    )

            # Первое событие должно пройти
            # достаточно повторов, чтобы достигнуть
            # максимальной задержки в 256 секунд.
            status_event = next(
                row
                for row in delivered
                if row["event_type"] == "STATUS_CHANGED"
            )

            assert status_event["attempts"] >= 10

            # Дополнительная проверка идемпотентности.
            duplicate = mock_receiver.post(
                POST_PATH,
                content=original_payloads[
                    status_event["event_id"]
                ],
                headers=headers,
            )

            assert duplicate.status_code == 200

            assert duplicate.json()["result"] == (
                "duplicate"
            )

        # ЭТАП 6.
        # Недоступность ОКО не меняет состояние ресурса.
        with read_transaction(engine) as conn:

            state = conn.execute(
                text("""
                    SELECT
                        current_status,
                        last_checked_at
                    FROM resource_states
                    WHERE resource_id = :rid
                """),
                {"rid": RESOURCE_ID},
            ).mappings().one()

            checks_count = conn.execute(
                text("""
                    SELECT COUNT(*)
                    FROM check_results
                    WHERE resource_id = :rid
                """),
                {"rid": RESOURCE_ID},
            ).scalar_one()

            integrity = conn.exec_driver_sql(
                "PRAGMA integrity_check"
            ).scalar_one()

            foreign_keys = conn.exec_driver_sql(
                "PRAGMA foreign_key_check"
            ).fetchall()

        assert state["current_status"] == "UP"

        assert state["last_checked_at"] == (
            to_utc_iso(checked_at)
        )

        assert checks_count == 1

        assert integrity == "ok"

        assert not foreign_keys

    finally:

        if client is not None:
            client.close()

        engine.dispose()
