from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import inspect, text
from sqlalchemy.exc import IntegrityError

from db.session import make_engine, read_transaction, write_transaction
from scripts.run_inbox_worker import verify_database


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
    return db


def test_migration_preserves_resources_and_inbox_compatibility(database):
    db, config = database
    verify_database(db)
    command.upgrade(config, "head")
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
