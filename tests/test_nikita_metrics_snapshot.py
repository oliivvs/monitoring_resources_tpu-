from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from db.session import initialize, make_engine, read_transaction, write_transaction
from services.metrics_snapshot import _queries, build_snapshot
from services.resources import upsert_configuration
from shared.schemas import ResourceConfig, to_utc_iso


NOW = datetime(2026, 12, 18, 12, tzinfo=timezone.utc)
DAY = timedelta(days=1)
HOUR = timedelta(hours=1)


@pytest.fixture
def engine(tmp_path):
    db = make_engine(tmp_path / "snapshot.sqlite")
    initialize(db)
    yield db
    db.dispose()


def add_resource(engine, *, since=NOW - 2 * DAY, resource_id="portal-http", **changes):
    config = ResourceConfig(
        **({"id": resource_id, "name": resource_id, "target": "http://example.invalid",
            "check_type": "HTTP"} | changes)
    )
    with write_transaction(engine) as conn:
        return upsert_configuration(conn, config, now=since)


def add_check(conn, version, checked_at, *, ok=True, ms=300, resource_id="portal-http", code=200):
    return conn.execute(text("""
        INSERT INTO check_results (
            resource_id, config_version_id, checked_at, success,
            response_time_ms, http_status_code, resulting_status
        ) VALUES (:id, :version, :at, :ok, :ms, :code, :status)
        RETURNING id
    """), {
        "id": resource_id, "version": version, "at": to_utc_iso(checked_at),
        "ok": ok, "ms": ms, "code": code, "status": "UP",
    }).scalar_one()


def sample_map(snapshot, resource_id="portal-http"):
    return {
        (sample.name, frozenset(sample.labels[2:])): sample.value
        for sample in snapshot if dict(sample.labels)["resource_id"] == resource_id
    }


def value(samples, name, **labels):
    return samples[name, frozenset(labels.items())]


def test_control_set_and_stable_counts(engine):
    version = add_resource(engine)
    with write_transaction(engine) as conn:
        for i in range(1, 21):
            add_check(conn, version, NOW - timedelta(minutes=i), ms=100 * i)
        add_check(conn, version, NOW - timedelta(seconds=1), ok=False, ms=900, code=503)
        add_check(conn, version, NOW, ok=False, ms=5_000, code=None)
    first = build_snapshot(engine, NOW)
    assert first == build_snapshot(engine, NOW)
    assert build_snapshot(engine, NOW + timedelta(seconds=30)) == first

    reopened = make_engine(engine.url.database)
    try:
        assert build_snapshot(reopened, NOW) == first
    finally:
        reopened.dispose()

    samples = sample_map(first)
    for window in ("1h", "24h"):
        ok = value(samples, "tpu_checks", window=window, result="ok")
        error = value(samples, "tpu_checks", window=window, result="error")
        assert (ok, error, round(100 * ok / (ok + error), 2)) == (20, 2, 90.91)
        assert value(samples, "tpu_check_errors", window=window, reason="other") == 2
        assert value(samples, "tpu_check_errors", window=window, reason="dns") == 0
    assert value(samples, "tpu_latency_seconds", quantile="0.50") == 1
    assert value(samples, "tpu_latency_seconds", quantile="0.95") == 1.9
    assert value(samples, "tpu_resource_status", status="UP") == 1
    assert value(samples, "tpu_resource_status", status="DOWN") == 0
    assert value(samples, "tpu_resource_status", status="UNKNOWN") == 0
    assert value(samples, "tpu_last_check_success") == 0
    assert value(samples, "tpu_check_duration_seconds") == 5
    assert value(samples, "tpu_estimated_missed_checks", window="1h") == 38
    assert ("tpu_http_status_code", frozenset()) not in samples


def test_window_boundaries_and_small_sample(engine):
    version = add_resource(engine)
    with write_transaction(engine) as conn:
        for at in (NOW - DAY, NOW - HOUR, NOW, NOW + timedelta(seconds=1)):
            add_check(conn, version, at)
    samples = sample_map(build_snapshot(engine, NOW))
    assert value(samples, "tpu_checks", window="24h", result="ok") == 2
    assert value(samples, "tpu_checks", window="1h", result="ok") == 1
    assert value(samples, "tpu_latency_seconds", quantile="0.50") == 0.3
    assert ("tpu_latency_seconds", frozenset({"quantile": "0.95"}.items())) not in samples


def test_new_version_without_checks_hides_old_measurement(engine):
    old_version = add_resource(engine, since=NOW - HOUR)
    with write_transaction(engine) as conn:
        add_check(conn, old_version, NOW - timedelta(minutes=5))
    add_resource(engine, since=NOW - timedelta(seconds=125), interval_seconds=60, down_after=4)
    with write_transaction(engine) as conn:
        conn.execute(text("""
            UPDATE resource_states SET last_checked_at=:at, current_status='UP'
        """), {"at": to_utc_iso(NOW - timedelta(minutes=5))})

    samples = sample_map(build_snapshot(engine, NOW))
    assert value(samples, "tpu_checks", window="24h", result="ok") == 0
    assert value(samples, "tpu_estimated_missed_checks", window="24h") == 2
    assert value(samples, "tpu_resource_status", status="UNKNOWN") == 1
    assert ("tpu_last_check_timestamp_seconds", frozenset()) not in samples
    assert ("tpu_last_check_success", frozenset()) not in samples
    assert ("tpu_check_duration_seconds", frozenset()) not in samples


def test_a1_fields_and_disabled_resource(engine):
    http_version = add_resource(engine)
    tcp_version = add_resource(engine, resource_id="portal-tcp", target="example.invalid",
                               check_type="TCP", port=8085, expected_http_codes=[])
    add_resource(engine, resource_id="paused", active=False)
    with write_transaction(engine) as conn:
        conn.exec_driver_sql("ALTER TABLE check_results ADD COLUMN headers_ms REAL")
        conn.exec_driver_sql("ALTER TABLE check_results ADD COLUMN connect_ms REAL")
        conn.exec_driver_sql("ALTER TABLE check_results ADD COLUMN error_kind TEXT")
        http_id = add_check(conn, http_version, NOW - timedelta(seconds=1), ok=False)
        tcp_id = add_check(conn, tcp_version, NOW, resource_id="portal-tcp", code=None)
        conn.execute(text("UPDATE check_results SET headers_ms=45, error_kind='content' WHERE id=:id"),
                     {"id": http_id})
        conn.execute(text("UPDATE check_results SET connect_ms=30 WHERE id=:id"), {"id": tcp_id})

    snapshot = build_snapshot(engine, NOW)
    http = sample_map(snapshot)
    tcp = sample_map(snapshot, "portal-tcp")
    paused = sample_map(snapshot, "paused")
    assert value(http, "tpu_http_status_code") == 200
    assert value(http, "tpu_http_headers_seconds") == 0.045
    assert value(http, "tpu_last_check_error", reason="content") == 1
    assert value(http, "tpu_check_errors", reason="content", window="1h") == 1
    assert value(tcp, "tpu_tcp_connect_seconds") == 0.03
    assert ("tpu_http_status_code", frozenset()) not in tcp
    assert value(paused, "tpu_resource_active") == 0
    assert all(name != "tpu_estimated_missed_checks" for name, _ in paused)

    with write_transaction(engine) as conn:
        add_check(conn, http_version, NOW)
    assert all(name != "tpu_last_check_error" for name, _ in sample_map(build_snapshot(engine, NOW)))


def test_history_queries_use_version_and_time_index(engine):
    params = {"now": to_utc_iso(NOW), "start_1h": to_utc_iso(NOW - HOUR), "start_24h": to_utc_iso(NOW - DAY)}
    with read_transaction(engine) as conn:
        for query in _queries(set()):
            plan = conn.execute(text("EXPLAIN QUERY PLAN " + query), params).all()
            assert any(
                "SEARCH" in row.detail and "check_results" in row.detail
                and "config_version_id=?" in row.detail and "checked_at" in row.detail
                for row in plan
            ), plan
