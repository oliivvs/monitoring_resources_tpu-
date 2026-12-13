"""Проверка ErpQueue и сервиса GUID на синтетических сообщениях и временной SQLite."""

import base64
import json
import os
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from pydantic import ValidationError
from sqlalchemy import event, text

from app.config import AppSettings
from db.session import make_engine, read_transaction, write_transaction
from integrations.tpu.environment import TpuEnvironmentMismatch
from integrations.tpu.erp_queue_adapter import ErpQueueAdapter
from integrations.tpu.guid_models import GuidSchema
from services.external_ids import (
    ExternalIdEnvironmentMismatch,
    add_external_id,
    get_resource_by_external_id,
)


@pytest.fixture(params=["dev", "prod"])
def settings(request, monkeypatch):
    for key in list(os.environ):
        if key.upper().startswith("MONITORING_"):
            monkeypatch.delenv(key)
    monkeypatch.setenv("MONITORING_TPU_ENVIRONMENT", request.param)
    config = AppSettings(_env_file=None)
    assert config.tpu_environment == request.param
    return config


@pytest.fixture
def connection(settings, tmp_path, monkeypatch):
    path = tmp_path / "test.db"
    monkeypatch.setenv("MONITORING_DATABASE_URL", f"sqlite:///{path}")
    config = Config()
    migrations = Path(__file__).resolve().parents[1] / "migrations"
    config.set_main_option("script_location", str(migrations))
    command.upgrade(config, "head")
    db = make_engine(path)
    try:
        for kontur in ("dev", "prod"):
            scoped = db.execution_options(tpu_environment=kontur)
            with write_transaction(scoped) as conn:
                for source in (1, 2):
                    resource_id = f"{kontur}-{source}"
                    conn.execute(
                        text("""
                            INSERT INTO resources (id, name, created_at, updated_at)
                            VALUES (:id, :id, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                        """),
                        {"id": resource_id},
                    )
                    identifier = GuidSchema(
                        guid="shared",
                        tip_istochnika_id=source,
                        is_primary=1,
                        kontur=kontur,
                    )
                    add_external_id(conn, resource_id, identifier)
                local_only = GuidSchema(
                    guid=f"only-{kontur}",
                    tip_istochnika_id=1,
                    is_primary=0,
                    kontur=kontur,
                )
                add_external_id(conn, f"{kontur}-1", local_only)

        # Контур подключения выбирает приложение до чтения сообщения.
        scoped = db.execution_options(tpu_environment=settings.tpu_environment)
        with read_transaction(scoped) as conn:
            sqlite = conn.connection.driver_connection
            before = sqlite.total_changes
            yield conn
            assert sqlite.total_changes == before
    finally:
        db.dispose()


def message(envelope_kontur, **fields):
    # Только в этой проверке payload целиком представляет один GuidSchema.
    identifier = {
        "guid": "shared",
        "tip_istochnika_id": 1,
        "is_primary": 1,
        "kontur": envelope_kontur,
        **fields,
    }
    envelope = {
        "queueName": "resources",
        "type": "test",
        "kontur": envelope_kontur,
        "action": 3,
        "payloadType": "application/json",
        "payload": base64.b64encode(json.dumps(identifier).encode()).decode("ascii"),
    }
    return json.dumps(envelope).encode()


def resolve_resource(settings, conn, raw):
    decoded = ErpQueueAdapter(settings.tpu_environment).decode_message(raw)
    identifier = GuidSchema.model_validate(dict(decoded.payload))
    return get_resource_by_external_id(
        conn, identifier.guid, identifier.source_type_id, identifier.kontur
    )


@pytest.mark.parametrize("source", [1, 2])
def test_same_guid_resolves_by_environment_and_source(settings, connection, source):
    kontur = settings.tpu_environment
    raw = message(kontur, tip_istochnika_id=source)
    assert resolve_resource(settings, connection, raw) == f"{kontur}-{source}"


@pytest.mark.parametrize("fields", [{"guid": "unknown"}, {"tip_istochnika_id": 3}])
def test_missing_binding_has_no_fallback(settings, connection, fields):
    raw = message(settings.tpu_environment, **fields)
    assert resolve_resource(settings, connection, raw) is None


def test_guid_bound_only_in_another_environment_is_not_found(settings, connection):
    local = settings.tpu_environment
    other = "prod" if local == "dev" else "dev"
    own = message(local, guid=f"only-{local}")
    assert resolve_resource(settings, connection, own) == f"{local}-1"
    raw = message(local, guid=f"only-{other}")
    assert resolve_resource(settings, connection, raw) is None


@pytest.fixture
def no_lookup(connection):
    @event.listens_for(connection, "before_cursor_execute")
    def reject_sql(*_):
        pytest.fail("Запрос к БД до завершения проверки сообщения")

    return connection


def test_foreign_envelope_rejected_even_with_local_guid(settings, no_lookup):
    local = settings.tpu_environment
    other = "prod" if local == "dev" else "dev"
    raw = message(other, kontur=local)
    with pytest.raises(TpuEnvironmentMismatch) as error:
        resolve_resource(settings, no_lookup, raw)
    assert type(error.value) is TpuEnvironmentMismatch


def test_foreign_guid_rejected_even_with_local_envelope(settings, no_lookup):
    local = settings.tpu_environment
    other = "prod" if local == "dev" else "dev"
    raw = message(local, kontur=other)
    with pytest.raises(ExternalIdEnvironmentMismatch):
        resolve_resource(settings, no_lookup, raw)


@pytest.mark.parametrize("field, value", [("guid", " "), ("tip_istochnika_id", 0)])
def test_invalid_guid_rejected_before_lookup(settings, no_lookup, field, value):
    raw = message(settings.tpu_environment, **{field: value})
    with pytest.raises(ValidationError) as error:
        resolve_resource(settings, no_lookup, raw)
    assert error.value.errors()[0]["loc"] == (field,)
