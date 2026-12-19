"""Контроль обновления действующей БД и новой установки."""
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy.exc import IntegrityError

from db.session import initialize, make_engine, read_transaction, write_transaction
from services.metrics_snapshot import build_snapshot
from services.resources import get_active_check_snapshot
from shared.schemas import CheckErrorKind


BASE = "006_resource_external_ids"
NOW = "2026-12-19T10:00:00.000000Z"


@pytest.fixture
def database(tmp_path, monkeypatch):
    path = tmp_path / "upgrade.sqlite"
    monkeypatch.setenv("MONITORING_DATABASE_URL", f"sqlite:///{path}")
    cfg = Config()
    cfg.set_main_option("script_location", str(Path(__file__).parents[1] / "migrations"))
    engine = make_engine(path)
    try:
        yield engine, cfg
    finally:
        engine.dispose()


def seed(conn):
    payload = json.dumps(dict(event_id="evt", resource_id="r", status="DOWN",
                              event_type="STATUS_CHANGED", checked_at=NOW))
    conn.exec_driver_sql("INSERT INTO resources (id,name,created_at,updated_at) VALUES ('r','portal',?,?)",
                         (NOW, NOW))
    conn.exec_driver_sql("""INSERT INTO resource_config_versions
        (id,resource_id,version_number,target,check_type,effective_at)
        VALUES (1,'r',1,'http://example.invalid','HTTP',?)""", (NOW,))
    conn.exec_driver_sql("""INSERT INTO resource_states
        (resource_id,config_version_id,current_status,last_checked_at,updated_at)
        VALUES ('r',1,'DOWN',?,?)""", (NOW, NOW))
    conn.exec_driver_sql("""INSERT INTO check_results
        (id,resource_id,config_version_id,checked_at,success,resulting_status)
        VALUES (1,'r',1,?,0,'DOWN')""", (NOW,))
    conn.exec_driver_sql("""INSERT INTO status_transitions
        (id,resource_id,check_result_id,previous_status,new_status,changed_at)
        VALUES (1,'r',1,'UP','DOWN',?)""", (NOW,))
    conn.exec_driver_sql("""INSERT INTO outbox_events
        (event_id,resource_id,status_transition_id,event_type,status,checked_at,payload_json,created_at)
        VALUES ('evt','r',1,'STATUS_CHANGED','DOWN',?,?,?)""", (NOW, payload, NOW))


def copy_rows(conn):
    return {t: conn.exec_driver_sql(f"SELECT * FROM {t}").mappings().all()
            for t in ("resource_config_versions", "resource_states", "check_results",
                      "status_transitions", "outbox_events")}


def test_upgrade_preserves_versions_history_and_outbox(database):
    engine, cfg = database
    command.upgrade(cfg, BASE)
    with write_transaction(engine) as conn:
        seed(conn)
        before = copy_rows(conn)
    command.upgrade(cfg, "head")
    with read_transaction(engine) as conn:
        after = copy_rows(conn)
        for table, rows in before.items():
            assert len(after[table]) == len(rows) == 1
            assert dict(rows[0]) == {k: after[table][0][k] for k in rows[0]}
        for field in ("headers_ms", "connect_ms", "error_kind"):
            assert after["check_results"][0][field] is None
        for field in ("required_text", "forbidden_text_json"):
            assert after["resource_config_versions"][0][field] is None
        assert not conn.exec_driver_sql("PRAGMA foreign_key_check").all()
        assert conn.exec_driver_sql("PRAGMA integrity_check").scalar_one() == "ok"
    values = build_snapshot(engine, datetime(2026, 12, 19, 10, 1, tzinfo=timezone.utc))
    assert any(s.name == "tpu_last_check_error" and dict(s.labels)["reason"] == "other" for s in values)
    command.downgrade(cfg, BASE)
    with read_transaction(engine) as conn:
        assert copy_rows(conn) == before


@pytest.mark.parametrize("alembic", [True, False])
def test_both_schemas_enforce_measurements(database, alembic):
    engine, cfg = database
    if alembic:
        command.upgrade(cfg, "head")
    else:
        initialize(engine)
    with write_transaction(engine) as conn:
        seed(conn)
        for kind in CheckErrorKind:
            conn.exec_driver_sql("UPDATE check_results SET error_kind=?, headers_ms=0", (kind.value,))
        for clause in ("headers_ms=-0.1", "connect_ms=-1", "error_kind='bad'",
                       "success=1, error_kind='tls'", "connect_ms='none'"):
            with pytest.raises(IntegrityError):
                conn.exec_driver_sql("UPDATE check_results SET " + clause)
        for raw in ('"text"', '{}', '[42]'):
            with pytest.raises((ValueError, IntegrityError)):
                conn.exec_driver_sql("UPDATE resource_config_versions SET forbidden_text_json=?", (raw,))
                get_active_check_snapshot(conn, resource_id="r")
