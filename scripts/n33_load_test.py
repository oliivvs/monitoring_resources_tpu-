
"""N33: нагрузочное тестирование мониторинга ТПУ.

Примеры запуска:
    python -m scripts.n33_load_test --resources 50
    python -m scripts.n33_load_test --resources 500 --concurrency 10

Используются временная SQLite и локальный HTTP-сервер.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import tempfile
import time

from collections import Counter
from pathlib import Path

import httpx

from fastapi.testclient import TestClient
from sqlalchemy import text

from app.config import AppSettings

from checks.heartbeat_worker import HeartbeatWorker
from checks.runner import check_and_store
from checks.scheduler import ResourceScheduler
from checks.security import NetworkPolicy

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
from services.sender_worker import OutboxSenderWorker

from shared.schemas import ResourceConfig


TOKEN = "n33-local-test-token"

EVENT_PATH = "/api/v1/status/events"


async def handle_http(reader, writer):
    """Локальный сервер для нагрузочных проверок."""

    try:
        request = await reader.readuntil(
            b"\r\n\r\n"
        )

        first_line = request.split(
            b"\r\n",
            1,
        )[0]

        path = first_line.split()[1]

        number = int(
            path.rsplit(b"/", 1)[-1]
        )

        # Небольшая искусственная задержка.
        # Нужна для проверки параллельности.
        await asyncio.sleep(0.02)

        # Каждый пятый ресурс недоступен.
        if number % 5 == 0:

            status = b"503 Service Unavailable"

        else:

            status = b"200 OK"

        writer.write(
            b"HTTP/1.1 "
            + status
            + b"\r\n"
            + b"Content-Length: 0\r\n"
            + b"Connection: close\r\n"
            + b"\r\n"
        )

        await writer.drain()

    finally:

        writer.close()

        await writer.wait_closed()


def create_resources(engine, count, port):
    """Создаёт заданное количество ресурсов."""

    with write_transaction(engine) as conn:

        for number in range(1, count + 1):

            config = ResourceConfig(
                id=f"n33-{number}",
                name=f"N33 resource {number}",
                target=(
                    f"http://127.0.0.1:{port}"
                    f"/health/{number}"
                ),
                check_type="HTTP",
                interval_seconds=86400,
                timeout_seconds=10.0,
                heartbeat_interval_seconds=1,
                up_after=1,
                down_after=1,
            )

            upsert_configuration(
                conn,
                config,
            )


def percentile(values, fraction):
    """Вычисляет процентиль методом ближайшего ранга."""

    if not values:

        raise ValueError("Нет измерений")

    ordered = sorted(values)

    index = math.ceil(
        len(ordered) * fraction
    ) - 1

    return ordered[index]


def count_sent(engine):

    with read_transaction(engine) as conn:

        return conn.execute(
            text("""
                SELECT COUNT(*)
                FROM outbox_events
                WHERE delivery_status = 'SENT'
            """)
        ).scalar_one()


async def wait_until(
    predicate,
    description,
    timeout,
    tasks=(),
):

    async def poll():

        while True:

            for task in tasks:

                if task.done():

                    await task

                    raise RuntimeError(
                        "Фоновый обработчик "
                        "неожиданно остановился"
                    )

            if await predicate():
                return

            await asyncio.sleep(0.05)

    try:

        await asyncio.wait_for(
            poll(),
            timeout=timeout,
        )

    except TimeoutError:

        raise RuntimeError(
            f"Истёк таймаут: {description}"
        ) from None


def verify_database(
    engine,
    count,
    received,
):
    """Проверяет корректность данных после нагрузки."""

    with read_transaction(engine) as conn:

        states = conn.execute(
            text("""
                SELECT
                    resource_id,
                    current_status,
                    last_checked_at
                FROM resource_states
                ORDER BY resource_id
            """)
        ).mappings().all()

        checks = conn.execute(
            text("""
                SELECT
                    resource_id,
                    checked_at,
                    success,
                    resulting_status,
                    response_time_ms,
                    http_status_code
                FROM check_results
            """)
        ).mappings().all()

        events = conn.execute(
            text("""
                SELECT
                    event_id,
                    resource_id,
                    event_type,
                    status,
                    checked_at,
                    payload_json,
                    delivery_status,
                    attempts
                FROM outbox_events
            """)
        ).mappings().all()

        attempts = conn.execute(
            text("""
                SELECT
                    event_id,
                    http_status_code,
                    outcome
                FROM delivery_attempts
            """)
        ).mappings().all()

        transitions_count = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM status_transitions
            """)
        ).scalar_one()

        integrity = conn.exec_driver_sql(
            "PRAGMA integrity_check"
        ).scalar_one()

        foreign_keys = conn.exec_driver_sql(
            "PRAGMA foreign_key_check"
        ).fetchall()

    assert len(states) == count
    assert len(checks) == count

    assert len(events) == count * 2
    assert len(attempts) == count * 2

    assert transitions_count == count

    expected_down = count // 5
    expected_up = count - expected_down

    statuses = Counter(
        row["current_status"]
        for row in states
    )

    assert statuses["UP"] == expected_up
    assert statuses["DOWN"] == expected_down
    assert statuses["UNKNOWN"] == 0

    expected_ids = {
        f"n33-{number}"
        for number in range(1, count + 1)
    }

    assert {
        row["resource_id"]
        for row in states
    } == expected_ids

    assert {
        row["resource_id"]
        for row in checks
    } == expected_ids

    states_by_id = {
        row["resource_id"]: row
        for row in states
    }

    checks_by_id = {
        row["resource_id"]: row
        for row in checks
    }

    for resource_id in expected_ids:

        number = int(
            resource_id.rsplit("-", 1)[-1]
        )

        expected_success = number % 5 != 0

        expected_status = (
            "UP" if expected_success else "DOWN"
        )

        state = states_by_id[resource_id]

        check = checks_by_id[resource_id]

        assert state["current_status"] == (
            expected_status
        )

        assert bool(check["success"]) == (
            expected_success
        )

        assert check["resulting_status"] == (
            expected_status
        )

        assert check["http_status_code"] == (
            200 if expected_success else 503
        )

        assert state["last_checked_at"] == (
            check["checked_at"]
        )

    kinds = Counter(
        row["event_type"]
        for row in events
    )

    assert kinds["STATUS_CHANGED"] == count
    assert kinds["HEARTBEAT"] == count

    resource_events = Counter(
        (
            row["resource_id"],
            row["event_type"],
        )
        for row in events
    )

    for resource_id in expected_ids:

        assert resource_events[
            (resource_id, "STATUS_CHANGED")
        ] == 1

        assert resource_events[
            (resource_id, "HEARTBEAT")
        ] == 1

    for event in events:

        event_id = event["event_id"]

        resource_id = event["resource_id"]

        assert event["delivery_status"] == "SENT"
        assert event["attempts"] == 1

        assert event["status"] == (
            states_by_id[resource_id][
                "current_status"
            ]
        )

        assert event["checked_at"] == (
            checks_by_id[resource_id][
                "checked_at"
            ]
        )

        assert received[event_id] == (
            event["payload_json"].encode("utf-8")
        )

    assert set(received) == {
        event["event_id"]
        for event in events
    }

    attempt_counts = Counter(
        row["event_id"]
        for row in attempts
    )

    assert all(
        number == 1
        for number in attempt_counts.values()
    )

    assert set(attempt_counts) == set(received)

    assert all(
        row["http_status_code"] == 202
        and row["outcome"] == "SENT"
        for row in attempts
    )

    assert integrity == "ok"

    assert not foreign_keys

    response_times = [
        row["response_time_ms"]
        for row in checks
    ]

    assert all(
        value is not None
        for value in response_times
    )

    return {
        "resources": count,
        "checks": len(checks),
        "up": statuses["UP"],
        "down": statuses["DOWN"],
        "events": len(events),
        "delivered": len(received),
        "lost_events": 0,
        "duplicate_deliveries": 0,
        "http_avg_ms": round(
            sum(response_times)
            / len(response_times),
            3,
        ),
        "http_p95_ms": percentile(
            response_times,
            0.95,
        ),
        "sqlite_integrity": integrity,
    }


async def run_load(
    resources=100,
    concurrency=5,
    timeout=120.0,
):
    """Выполняет нагрузочный сценарий."""

    if not 1 <= resources <= 1000:

        raise ValueError(
            "Количество ресурсов: от 1 до 1000"
        )

    if not 1 <= concurrency <= 128:

        raise ValueError(
            "Параллельность: от 1 до 128"
        )

    if not math.isfinite(timeout) or timeout <= 0:

        raise ValueError(
            "Таймаут должен быть положительным"
        )

    server = await asyncio.start_server(
        handle_http,
        "127.0.0.1",
        0,
    )

    port = server.sockets[0].getsockname()[1]

    try:

        with tempfile.TemporaryDirectory(
            prefix="tpu-n33-"
        ) as directory:

            engine = make_engine(
                Path(directory) / "load.sqlite"
            )

            try:

                initialize(engine)

                create_resources(
                    engine,
                    resources,
                    port,
                )

                policy = NetworkPolicy(
                    allowed_hosts=frozenset(
                        {"127.0.0.1"}
                    ),
                    allowed_ports=frozenset(
                        {port}
                    ),
                    permit_loopback_for_tests=True,
                )

                settings = AppSettings(
                    _env_file=None,
                    event_post_url=(
                        "https://oko.example"
                        + EVENT_PATH
                    ),
                    event_token=TOKEN,
                )

                active_checks = 0

                peak_concurrency = 0

                outcomes = []

                received = {}

                async def observed_checker(
                    engine,
                    resource_id,
                    policy,
                ):

                    nonlocal active_checks

                    nonlocal peak_concurrency

                    active_checks += 1

                    peak_concurrency = max(
                        peak_concurrency,
                        active_checks,
                    )

                    try:

                        outcome = await check_and_store(
                            engine,
                            resource_id,
                            policy,
                        )

                        outcomes.append(outcome)

                        return outcome

                    finally:

                        active_checks -= 1

                scheduler = ResourceScheduler(
                    engine,
                    policy,
                    refresh_seconds=0.02,
                    max_concurrent_checks=(
                        concurrency
                    ),
                    shutdown_timeout_seconds=15,
                    checker=observed_checker,
                )

                heartbeat = HeartbeatWorker(
                    engine,
                    poll_seconds=0.05,
                )

                sender = OutboxSenderWorker(
                    engine,
                    settings,
                    poll_seconds=0.05,
                    worker_id="n33-sender",
                )

                with TestClient(
                    create_mock_app(settings)
                ) as mock_receiver:

                    def receive(request):

                        assert (
                            request.url.path
                            == EVENT_PATH
                        )

                        assert (
                            request.headers[
                                "Authorization"
                            ]
                            == f"Bearer {TOKEN}"
                        )

                        raw = validate_oko_payload(
                            request.content
                        )

                        payload = json.loads(raw)

                        event_id = payload["event_id"]

                        response = mock_receiver.post(
                            EVENT_PATH,
                            content=raw,
                            headers={
                                "Authorization": (
                                    f"Bearer {TOKEN}"
                                ),
                                "Content-Type": (
                                    "application/json"
                                ),
                            },
                        )

                        assert response.status_code == 202

                        assert (
                            response.json()["result"]
                            == "accepted"
                        )

                        assert event_id not in received

                        received[event_id] = raw

                        return httpx.Response(
                            response.status_code,
                            content=response.content,
                        )

                    transport = httpx.MockTransport(
                        receive
                    )

                    with httpx.Client(
                        transport=transport
                    ) as client:

                        started = time.perf_counter()

                        scheduler_task = (
                            asyncio.create_task(
                                scheduler.run()
                            )
                        )

                        sender_task = (
                            asyncio.create_task(
                                sender.run(
                                    client=client
                                )
                            )
                        )

                        try:

                            async def checks_finished():

                                return (
                                    len(outcomes)
                                    >= resources
                                )

                            # Этап 1.
                            # Scheduler выполняет все
                            # HTTP-проверки ресурсов.
                            await wait_until(
                                checks_finished,
                                "завершение HTTP-проверок",
                                timeout,
                                tasks=(
                                    scheduler_task,
                                    sender_task,
                                ),
                            )

                            scheduler.stop()

                            await asyncio.wait_for(
                                scheduler_task,
                                timeout=30,
                            )

                            checks_seconds = (
                                time.perf_counter()
                                - started
                            )

                            assert len(outcomes) == resources

                            assert all(
                                item.disposition
                                == "APPLIED"
                                for item in outcomes
                            )

                            assert peak_concurrency <= (
                                concurrency
                            )

                            assert peak_concurrency >= 1

                            # Этап 2.
                            # Ждём наступления интервала
                            # HEARTBEAT для всех ресурсов.
                            await asyncio.sleep(1.1)

                            heartbeat_started = (
                                time.perf_counter()
                            )

                            batch = (
                                await heartbeat.run_once()
                            )

                            heartbeat_seconds = (
                                time.perf_counter()
                                - heartbeat_started
                            )

                            assert batch.scanned == resources

                            assert batch.queued == resources

                            # Этап 3.
                            # Ожидаем доставки всех событий.
                            delivery_started = (
                                time.perf_counter()
                            )

                            async def delivery_finished():

                                count = (
                                    await asyncio.to_thread(
                                        count_sent,
                                        engine,
                                    )
                                )

                                return count >= resources * 2

                            await wait_until(
                                delivery_finished,
                                "доставка всех событий",
                                timeout,
                                tasks=(sender_task,),
                            )

                            drain_seconds = (
                                time.perf_counter()
                                - delivery_started
                            )

                            total_seconds = (
                                time.perf_counter()
                                - started
                            )

                        finally:

                            scheduler.stop()

                            sender.stop()

                            heartbeat.stop()

                            await asyncio.wait_for(
                                asyncio.gather(
                                    scheduler_task,
                                    sender_task,
                                ),
                                timeout=40,
                            )

                report = verify_database(
                    engine,
                    resources,
                    received,
                )

                report.update({
                    "concurrency_limit": concurrency,
                    "peak_concurrency": peak_concurrency,
                    "checks_seconds": round(
                        checks_seconds,
                        3,
                    ),
                    "checks_per_second": round(
                        resources / checks_seconds,
                        2,
                    ),
                    "heartbeat_enqueue_seconds": round(
                        heartbeat_seconds,
                        3,
                    ),
                    "outbox_drain_seconds": round(
                        drain_seconds,
                        3,
                    ),
                    "total_seconds": round(
                        total_seconds,
                        3,
                    ),
                })

                return report

            finally:

                engine.dispose()

    finally:

        server.close()

        await server.wait_closed()


def main():

    parser = argparse.ArgumentParser(
        description="N33 TPU monitoring load test"
    )

    parser.add_argument(
        "--resources",
        type=int,
        default=100,
    )

    parser.add_argument(
        "--concurrency",
        type=int,
        default=5,
    )

    parser.add_argument(
        "--timeout",
        type=float,
        default=120.0,
    )

    args = parser.parse_args()

    report = asyncio.run(
        run_load(
            resources=args.resources,
            concurrency=args.concurrency,
            timeout=args.timeout,
        )
    )

    print(
        json.dumps(
            report,
            indent=4,
            ensure_ascii=False,
        )
    )

    print("N33: SUCCESS")

    return 0


if __name__ == "__main__":

    raise SystemExit(main())
