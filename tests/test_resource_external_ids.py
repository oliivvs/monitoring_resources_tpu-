from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import inspect, text
from sqlalchemy.exc import IntegrityError

from db.session import make_engine, read_transaction, write_transaction
from integrations.tpu.guid_models import GuidSchema
from scripts.run_inbox_worker import verify_database
from services.external_ids import (
    ExternalIdConflict,
    ExternalIdEnvironmentMismatch,
    ExternalIdNotFound,
    ExternalIdResourceNotFound,
    add_external_id,
    delete_external_id,
    get_resource_by_external_id,
    set_primary_external_id,
)


@pytest.fixture
def database(tmp_path, monkeypatch):
    path = tmp_path / "resources.sqlite"
    monkeypatch.setenv("MONITORING_DATABASE_URL", f"sqlite:///{path}")
    config = Config()
    config.set_main_option("script_location", str(Path(__file__).parents[1] / "migrations"))
    command.upgrade(config, "005_source_sequence")
    engine = make_engine(path)
    try:
        with write_transaction(engine) as conn:
            conn.execute(text("""
                INSERT INTO resources (id, name, created_at, updated_at)
                VALUES ('r1', 'Первый', '2026-01-01', '2026-01-01'),
                       ('r2', 'Второй', '2026-01-01', '2026-01-01')
            """))
        yield engine, config
    finally:
        engine.dispose()


@pytest.fixture
def engine(database):
    db, config = database
    command.upgrade(config, "head")
    return db.execution_options(tpu_environment="dev")


def test_migration_preserves_resources_and_inbox_compatibility(database):
    db, config = database
    verify_database(db)
    command.upgrade(config, "006_resource_external_ids")
    verify_database(db)
    assert inspect(db).has_table("resource_external_ids")
    with read_transaction(db) as conn:
        revision = conn.scalar(text("SELECT version_num FROM alembic_version"))
        assert revision == "006_resource_external_ids"
        assert conn.scalar(text("SELECT name FROM resources WHERE id='r1'")) == "Первый"
        assert conn.scalar(text("PRAGMA integrity_check")) == "ok"
        assert not conn.execute(text("PRAGMA foreign_key_check")).all()

    command.downgrade(config, "005_source_sequence")
    assert not inspect(db).has_table("resource_external_ids")
    verify_database(db)
    with read_transaction(db) as conn:
        assert conn.scalar(text("SELECT count(*) FROM resources")) == 2


@pytest.mark.parametrize(
    "values",
    [
        ("missing", "new", 1, 0, "dev"),
        ("r1", "  ", 1, 0, "dev"),
        ("r1", "x" * 256, 1, 0, "dev"),
        ("r1", "new", 0, 0, "dev"),
        ("r1", "new", "abc", 0, "dev"),
        ("r1", "new", 1.5, 0, "dev"),
        ("r1", "new", 1, 2, "dev"),
        ("r1", "new", 1, 0, "test"),
        ("r2", "old", 1, 0, "dev"),
        ("r1", "new", 1, 1, "dev"),
    ],
)
def test_database_constraints(engine, values):
    insert = """
        INSERT INTO resource_external_ids
            (resource_id, guid, source_type_id, is_primary, kontur, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
    """
    with write_transaction(engine) as conn:
        conn.exec_driver_sql(insert, ("r1", "old", 1, 1, "dev"))
        with pytest.raises(IntegrityError):
            conn.exec_driver_sql(insert, values)


def external(guid, *, primary=0, source=1, kontur="dev"):
    return GuidSchema(
        guid=guid, tip_istochnika_id=source, is_primary=primary, kontur=kontur
    )


def test_add_find_change_primary_and_delete(engine):
    with write_transaction(engine) as conn:
        add_external_id(conn, "r1", external("first", primary=1))
        add_external_id(conn, "r1", external("second"))
        second = conn.scalar(text("SELECT id FROM resource_external_ids WHERE guid='second'"))

    with write_transaction(engine) as conn:
        assert get_resource_by_external_id(conn, "second", 1, "dev") == "r1"
        set_primary_external_id(conn, second)
        set_primary_external_id(conn, second)
        flags = conn.execute(text("SELECT guid, is_primary FROM resource_external_ids"))
        assert dict(flags.all()) == {"first": 0, "second": 1}
        delete_external_id(conn, second)

    with read_transaction(engine) as conn:
        assert get_resource_by_external_id(conn, "second", 1, "dev") is None
        assert get_resource_by_external_id(conn, "first", 1, "dev") == "r1"


def test_new_primary_only_replaces_same_resource_source_and_environment(engine):
    prod = engine.execution_options(tpu_environment="prod")
    with write_transaction(prod) as conn:
        add_external_id(conn, "r1", external("old", primary=1, kontur="prod"))
    with write_transaction(engine) as conn:
        add_external_id(conn, "r1", external("old", primary=1))
        add_external_id(conn, "r1", external("old", primary=1, source=2))
        add_external_id(conn, "r2", external("other", primary=1))
        add_external_id(conn, "r1", external("new", primary=1))
        rows = conn.execute(text("""
            SELECT guid, source_type_id, kontur FROM resource_external_ids
            WHERE is_primary = 1
        """))
        assert set(rows) == {
            ("new", 1, "dev"), ("old", 2, "dev"),
            ("other", 1, "dev"), ("old", 1, "prod"),
        }


def test_duplicate_guid_rejected_and_batch_rolled_back(engine):
    with pytest.raises(ExternalIdConflict):
        with write_transaction(engine) as conn:
            add_external_id(conn, "r1", external("same"))
            add_external_id(conn, "r2", external("same"))
    with read_transaction(engine) as conn:
        assert get_resource_by_external_id(conn, "same", 1, "dev") is None


def test_guid_can_identify_different_resources_in_different_environments(engine):
    prod = engine.execution_options(tpu_environment="prod")
    with write_transaction(engine) as conn:
        add_external_id(conn, "r1", external("same"))
    with write_transaction(prod) as conn:
        add_external_id(conn, "r2", external("same", kontur="prod"))
        assert get_resource_by_external_id(conn, "same", 1, "prod") == "r2"
    with read_transaction(engine) as conn:
        assert get_resource_by_external_id(conn, "same", 1, "dev") == "r1"


@pytest.mark.parametrize("current, other", [("dev", "prod"), ("prod", "dev")])
def test_foreign_environment_cannot_be_read_or_changed(engine, current, other):
    with write_transaction(engine.execution_options(tpu_environment=other)) as conn:
        add_external_id(conn, "r1", external("other", kontur=other))
        foreign_id = conn.scalar(text("SELECT id FROM resource_external_ids"))
    with write_transaction(engine.execution_options(tpu_environment=current)) as conn:
        with pytest.raises(ExternalIdEnvironmentMismatch):
            add_external_id(conn, "r1", external("new", kontur=other))
        with pytest.raises(ExternalIdEnvironmentMismatch):
            get_resource_by_external_id(conn, "other", 1, other)
        with pytest.raises(ExternalIdEnvironmentMismatch):
            set_primary_external_id(conn, foreign_id)
        with pytest.raises(ExternalIdEnvironmentMismatch):
            delete_external_id(conn, foreign_id)
        rows = conn.execute(text("SELECT guid, is_primary FROM resource_external_ids"))
        assert rows.all() == [("other", 0)]


def test_unknown_resource_and_missing_identifier(engine):
    with write_transaction(engine) as conn:
        with pytest.raises(ExternalIdResourceNotFound):
            add_external_id(conn, "missing", external("new"))
        with pytest.raises(ExternalIdNotFound):
            set_primary_external_id(conn, 100)
        with pytest.raises(ExternalIdNotFound):
            delete_external_id(conn, 100)


def test_write_requires_write_transaction(engine):
    with read_transaction(engine) as conn:
        with pytest.raises(RuntimeError, match="write_transaction"):
            add_external_id(conn, "r1", external("new"))


def test_missing_environment_never_defaults_to_incoming_kontur(engine):
    with write_transaction(engine.execution_options(tpu_environment=None)) as conn:
        with pytest.raises(RuntimeError, match="tpu_environment"):
            add_external_id(conn, "r1", external("new"))


def test_failed_insert_restores_previous_primary_even_if_caller_catches_error(engine):
    with write_transaction(engine) as conn:
        add_external_id(conn, "r1", external("old", primary=1))
        conn.exec_driver_sql("""
            CREATE TEMP TRIGGER fail_insert BEFORE INSERT ON resource_external_ids
            BEGIN SELECT RAISE(ABORT, 'test failure'); END
        """)
        with pytest.raises(IntegrityError, match="test failure"):
            add_external_id(conn, "r1", external("new", primary=1))

    with read_transaction(engine) as conn:
        rows = conn.execute(text("SELECT guid, is_primary FROM resource_external_ids"))
        assert rows.all() == [("old", 1)]


def test_outer_rollback_cancels_primary_change_and_delete(engine):
    with write_transaction(engine) as conn:
        add_external_id(conn, "r1", external("first", primary=1))
        add_external_id(conn, "r1", external("second"))
        ids = dict(conn.execute(text("SELECT guid, id FROM resource_external_ids")).all())

    with pytest.raises(ExternalIdConflict):
        with write_transaction(engine) as conn:
            set_primary_external_id(conn, ids["second"])
            delete_external_id(conn, ids["first"])
            add_external_id(conn, "r1", external("second"))

    with read_transaction(engine) as conn:
        rows = conn.execute(text("SELECT guid, is_primary FROM resource_external_ids"))
        assert dict(rows.all()) == {"first": 1, "second": 0}
