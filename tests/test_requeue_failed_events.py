"""Проверки ручного возврата в очередь на временной SQLite без внешней сети."""

import json
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from app.config import AppSettings
from db.session import initialize, make_engine, read_transaction, write_transaction
from scripts.requeue_failed_events import main
from services.events import FailedEventFilter, requeue_failed_events
from services.resources import upsert_configuration
from services.sender import send_one_event
from services.status import apply_check_result
from shared.schemas import CheckResultIn, ResourceConfig, to_utc_iso


START = datetime(2026, 12, 13, 10, tzinfo=timezone.utc)
END = START + timedelta(hours=1)
PERIOD = [
    "--resource-id", "portal-http",
    "--from-utc", "2026-12-13T10:00:00Z",
    "--to-utc", "2026-12-13T11:00:00Z",
]


@pytest.fixture
def engine(tmp_path):
    db = make_engine(tmp_path / "outbox.sqlite")
    initialize(db)
    with write_transaction(db) as conn:
        for rid in ("portal-http", "other"):
            upsert_configuration(
                conn,
                ResourceConfig(
                    id=rid, name="Служебное имя", check_type="HTTP",
                    target="https://example.invalid", up_after=1,
                ),
                now=START - timedelta(days=1),
            )
    yield db
    db.dispose()


def cli(engine, *args):
    return main(["--database", engine.url.database, *args])


def add_event(engine, at=START, status="FAILED", resource="portal-http"):
    # У HEARTBEAT время проверки отличается от времени создания.
    event_id = str(uuid4())
    checked = to_utc_iso(at - timedelta(minutes=5))
    payload = json.dumps({
        "event_id": event_id, "resource_id": resource, "checked_at": checked,
        "event_type": "HEARTBEAT", "status": "DOWN", "check_type": "HTTP",
        "resource_name": "Служебное имя", "response_time_ms": None, "error": None,
    })
    with write_transaction(engine) as conn:
        conn.execute(text("""
            INSERT INTO outbox_events (
                event_id, resource_id, checked_at, created_at, event_type, status,
                delivery_status, delivered_at, payload_json
            ) VALUES (
                :id, :rid, :checked, :created, 'HEARTBEAT', 'DOWN', :state, :sent, :body
            )
        """), {
            "id": event_id, "rid": resource, "checked": checked,
            "created": to_utc_iso(at), "state": status, "body": payload,
            "sent": to_utc_iso(at) if status == "SENT" else None,
        })
    return event_id


def events(engine):
    with read_transaction(engine) as conn:
        rows = conn.execute(text("SELECT * FROM outbox_events")).mappings()
        return {r["event_id"]: dict(r) for r in rows}


def test_batch_preview_and_confirm_only_failed_inside_creation_window(engine, capsys):
    add_event(engine, START - timedelta(microseconds=1))
    first = add_event(engine, START)
    last = add_event(engine, END - timedelta(microseconds=1))
    add_event(engine, END)
    add_event(engine, resource="other")
    add_event(engine, status="SENT")
    add_event(engine, status="PENDING")
    before = events(engine)

    assert cli(engine, *PERIOD) == 0
    assert "Выбрано FAILED: 2" in capsys.readouterr().out
    assert events(engine) == before
    assert cli(engine, *PERIOD, "--confirm") == 0
    output = capsys.readouterr().out
    assert "Выбрано FAILED: 2" in output
    assert "Возвращено в PENDING: 2" in output
    for event_id in (first, last):
        before[event_id]["delivery_status"] = "PENDING"
    assert events(engine) == before
    assert cli(engine, *PERIOD, "--confirm") == 0
    assert "Выбрано FAILED: 0" in capsys.readouterr().out


@pytest.mark.parametrize("status", ["PENDING", "SENT"])
def test_single_never_changes_other_states(engine, status):
    event_id = add_event(engine, status=status)
    add_event(engine)
    before = events(engine)
    assert cli(engine, "--event-id", event_id) == 0
    assert cli(engine, "--event-id", str(uuid4())) == 0
    assert events(engine) == before


@pytest.mark.parametrize("args", [
    [],
    ["--confirm"],
    ["--event-id", "bad"],
    ["--event-id", str(uuid4()), "--from-utc", to_utc_iso(START)],
    ["--event-id", str(uuid4()), *PERIOD],
    ["--resource-id", "portal-http", "--confirm"],
    [*PERIOD[:4], "--confirm"],
    ["--resource-id", " ", *PERIOD[2:], "--confirm"],
    [*PERIOD[:3], "2026-12-13T10:00:00", *PERIOD[4:]],
    [*PERIOD[:3], "2026-12-13T10:00:00+07:00", *PERIOD[4:]],
    [*PERIOD[:3], "not-a-date", *PERIOD[4:]],
    [*PERIOD[:5], to_utc_iso(START)],
    [*PERIOD[:5], to_utc_iso(START - timedelta(seconds=1))],
    [*PERIOD, "--conf"],
])
def test_unsafe_cli_selection_is_rejected(engine, args):
    add_event(engine)
    before = events(engine)
    with pytest.raises(SystemExit) as exc:
        cli(engine, *args)
    assert exc.value.code == 2
    assert events(engine) == before


def test_failed_retry_keeps_request_bytes_and_delivery_history(engine, capsys):
    with write_transaction(engine) as conn:
        version = conn.scalar(text(
            "SELECT config_version_id FROM resource_states WHERE resource_id='portal-http'"
        ))
        apply_check_result(conn, result=CheckResultIn(
            resource_id="portal-http", config_version_id=version,
            checked_at=START, success=True, http_status_code=200,
        ))

    sent = []

    def receiver(request):
        sent.append(request.content)
        code = 202 if request.headers["Authorization"] == "Bearer fixed-test" else 401
        return httpx.Response(code)

    settings = AppSettings(
        _env_file=None, event_token="wrong-test",
        event_post_url="https://oko.invalid/api/v1/status/events?private=hidden",
    )
    with httpx.Client(transport=httpx.MockTransport(receiver)) as client:
        assert send_one_event(engine, settings, worker_id="sender", client=client, now=START) == "FAILED"
        event_id = json.loads(sent[0])["event_id"]
        settings = AppSettings(_env_file=None, event_token="fixed-test", event_post_url=settings.event_post_url)
        assert cli(engine, "--event-id", event_id) == 0
        queued = events(engine)[event_id]
        assert queued["delivery_status"] == "PENDING" and queued["attempts"] == 1
        assert queued["last_error"] is None and queued["next_attempt_at"] is None
        assert send_one_event(engine, settings, worker_id="sender", client=client, now=END) == "SENT"

    assert sent[0] == sent[1] == queued["payload_json"].encode()
    with read_transaction(engine) as conn:
        attempts = conn.execute(text("""
            SELECT attempt_number, http_status_code, outcome FROM delivery_attempts
            WHERE event_id=:id ORDER BY attempt_number
        """), {"id": event_id}).all()
    assert attempts == [(1, 401, "FAILED"), (2, 202, "SENT")]
    output = capsys.readouterr()
    for secret in ("fixed-test", "wrong-test", "private=hidden", "resource_name", "Служебное имя"):
        assert secret not in output.out + output.err


def test_service_rejects_unconfirmed_batch_and_read_transaction(engine):
    event_id = add_event(engine)
    batch = FailedEventFilter(resource_id="portal-http", from_utc=START, to_utc=END)
    with write_transaction(engine) as conn:
        with pytest.raises(ValueError):
            requeue_failed_events(conn, batch)
    with read_transaction(engine) as conn:
        with pytest.raises(RuntimeError):
            requeue_failed_events(conn, FailedEventFilter(event_id=UUID(event_id)))


def test_failed_update_rolls_back_whole_group(engine, capsys):
    add_event(engine)
    add_event(engine)
    with write_transaction(engine) as conn:
        conn.exec_driver_sql("""
            CREATE TRIGGER reject_second BEFORE UPDATE ON outbox_events
            WHEN EXISTS(SELECT 1 FROM outbox_events WHERE delivery_status='PENDING')
            BEGIN SELECT RAISE(ABORT, 'sensitive SQL detail'); END
        """)
    before = events(engine)
    with pytest.raises(SystemExit) as exc:
        cli(engine, *PERIOD, "--confirm")
    assert exc.value.code == 1
    assert events(engine) == before
    assert "sensitive SQL detail" not in capsys.readouterr().err


def test_missing_database_is_not_created(tmp_path):
    path = tmp_path / "absent.sqlite"
    with pytest.raises(SystemExit):
        main(["--database", str(path), "--event-id", str(uuid4())])
    assert not path.exists()


@pytest.mark.parametrize("args", [
    ["--event-id", "https://example.invalid/?access=secret-value"],
    [*PERIOD, "--token", "secret-value"],
])
def test_invalid_arguments_do_not_echo_sensitive_input(engine, capsys, args):
    with pytest.raises(SystemExit):
        cli(engine, *args)
    assert "secret-value" not in capsys.readouterr().err


def test_cli_uses_configured_database(engine, monkeypatch):
    from app.database import get_engine

    event_id = add_event(engine)
    monkeypatch.setenv("MONITORING_DATABASE_URL", str(engine.url))
    get_engine.cache_clear()
    try:
        assert main(["--event-id", event_id]) == 0
        assert events(engine)[event_id]["delivery_status"] == "PENDING"
    finally:
        get_engine.cache_clear()
