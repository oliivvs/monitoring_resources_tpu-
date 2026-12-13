
"""N30: тесты сохранности SQLite и сравнения снимков."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from sqlalchemy import text

from app.config import AppSettings
from checks.heartbeat_worker import enqueue_due_heartbeats

from db.session import (
    initialize,
    make_engine,
    write_transaction,
)

from scripts.n30_docker_persistence import (
    RESOURCE_ID,
    read_snapshot,
    verify_preserved,
)

from services.resources import upsert_configuration
from services.sender import send_one_event
from services.status import apply_check_result

from shared.schemas import (
    CheckResultIn,
    ResourceConfig,
)


BASE = datetime(
    2026,
    11,
    28,
    10,
    0,
    tzinfo=timezone.utc,
)


@pytest.fixture
def database(tmp_path):

    path = tmp_path / "n30.sqlite"

    engine = make_engine(path)

    initialize(engine)

    # initialize создаёт предметную схему.
    # Добавляем служебную таблицу версии Alembic,
    # которую использует Docker-снимок.
    with write_transaction(engine) as conn:

        conn.execute(
            text("""
                CREATE TABLE IF NOT EXISTS
                alembic_version (
                    version_num VARCHAR(32)
                    NOT NULL PRIMARY KEY
                )
            """)
        )

        conn.execute(
            text("""
                INSERT INTO alembic_version (version_num)
                VALUES ('005_source_sequence')
            """)
        )

        version = upsert_configuration(
            conn,
            ResourceConfig(
                id=RESOURCE_ID,
                name="N30 test resource",
                target="https://example.org/health",
                check_type="HTTP",
                up_after=1,
                down_after=1,
                heartbeat_interval_seconds=60,
            ),
            now=BASE,
        )

        apply_check_result(
            conn,
            result=CheckResultIn(
                resource_id=RESOURCE_ID,
                config_version_id=version,
                checked_at=BASE + timedelta(seconds=1),
                success=True,
                response_time_ms=12.5,
                http_status_code=200,
            ),
        )

    batch = enqueue_due_heartbeats(
        engine,
        now=BASE + timedelta(seconds=61),
    )

    assert batch.queued == 1

    settings = AppSettings(
        _env_file=None,
        event_post_url="https://oko.example/api/v1/status/events",
        event_token="n30-test-token",
    )

    def receiver(request):
        return httpx.Response(202)

    with httpx.Client(
        transport=httpx.MockTransport(receiver)
    ) as client:

        for _ in range(2):

            result = send_one_event(
                engine,
                settings,
                worker_id="n30-test-sender",
                client=client,
                now=BASE + timedelta(seconds=65),
            )

            assert result == "SENT"

    try:
        yield path, engine

    finally:
        engine.dispose()


def test_snapshot_contains_expected_data(database):

    path, _ = database

    snapshot = read_snapshot(path)

    assert snapshot["state"]["current_status"] == "UP"

    assert set(snapshot["events"]) == {
        "STATUS_CHANGED",
        "HEARTBEAT",
    }

    assert len(snapshot["checks"]) == 1

    assert snapshot["revision"] == "005_source_sequence"

    verify_preserved(
        snapshot,
        deepcopy(snapshot),
    )


def test_new_heartbeat_does_not_change_snapshot(database):

    path, engine = database

    before = read_snapshot(path)

    batch = enqueue_due_heartbeats(
        engine,
        now=BASE + timedelta(seconds=121),
    )

    assert batch.queued == 1

    after = read_snapshot(path)

    # Дополнительный периодический HEARTBEAT
    # не является потерей ранее сохранённых данных.
    verify_preserved(before, after)


def test_detects_changed_resource(database):

    path, engine = database

    before = read_snapshot(path)

    with write_transaction(engine) as conn:

        conn.execute(
            text("""
                UPDATE resources
                SET name = 'Changed resource'
                WHERE id = :rid
            """),
            {"rid": RESOURCE_ID},
        )

    after = read_snapshot(path)

    with pytest.raises(
        AssertionError,
        match="resource",
    ):
        verify_preserved(before, after)


def test_missing_database_is_not_created(tmp_path):

    path = tmp_path / "missing.sqlite"

    with pytest.raises(FileNotFoundError):
        read_snapshot(path)

    assert not path.exists()
