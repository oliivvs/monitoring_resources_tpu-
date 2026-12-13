"""Связи GUID с ресурсами. Окружение задаёт приложение на уровне Engine."""

from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.engine import Connection, Row

from integrations.tpu.environment import TpuEnvironmentMismatch, validate_environment
from integrations.tpu.guid_models import GuidSchema
from shared.schemas import to_utc_iso


class ExternalIdNotFound(LookupError):
    """Запись внешнего идентификатора не найдена."""


class ExternalIdConflict(ValueError):
    """GUID уже занят в этом источнике и окружении."""


class ExternalIdResourceNotFound(LookupError):
    """Внутренний ресурс не найден."""


class ExternalIdEnvironmentMismatch(TpuEnvironmentMismatch):
    """Операция затрагивает другое окружение."""


def _check_environment(conn: Connection, kontur: str) -> None:
    # Берём окружение из настроек подключения, никогда из входящего GUID.
    environment = conn.get_execution_options().get("tpu_environment")
    if environment is None:
        raise RuntimeError("Для подключения не задано tpu_environment")
    try:
        validate_environment(kontur, environment)
    except TpuEnvironmentMismatch as exc:
        raise ExternalIdEnvironmentMismatch(str(exc)) from exc


def _require_write_transaction(conn: Connection) -> None:
    if not conn.in_transaction() or not conn.info.get("write_mode"):
        raise RuntimeError("Для изменения GUID нужна write_transaction")


def get_resource_by_external_id(
    conn: Connection, guid: str, source_type_id: int, kontur: str
) -> str | None:
    _check_environment(conn, kontur)
    return conn.scalar(
        text("""
            SELECT resource_id FROM resource_external_ids
            WHERE guid = :guid AND source_type_id = :source_type_id AND kontur = :kontur
        """),
        {"guid": guid, "source_type_id": source_type_id, "kontur": kontur},
    )


def _clear_primary(
    conn: Connection, resource_id: str, source_type_id: int, kontur: str, now: str
) -> None:
    conn.execute(
        text("""
            UPDATE resource_external_ids SET is_primary = 0, updated_at = :now
            WHERE resource_id = :resource_id AND source_type_id = :source_type_id
              AND kontur = :kontur AND is_primary = 1
        """),
        {
            "resource_id": resource_id,
            "source_type_id": source_type_id,
            "kontur": kontur,
            "now": now,
        },
    )


def add_external_id(conn: Connection, resource_id: str, external_id: GuidSchema) -> None:
    _require_write_transaction(conn)
    # BEGIN IMMEDIATE в write_transaction исключает конкурирующую запись
    # между поиском занятого GUID и вставкой.
    owner = get_resource_by_external_id(
        conn, external_id.guid, external_id.source_type_id, external_id.kontur
    )
    if owner is not None:
        raise ExternalIdConflict("Внешний GUID уже зарегистрирован")
    resource = conn.scalar(
        text("SELECT id FROM resources WHERE id = :id"), {"id": resource_id}
    )
    if resource is None:
        raise ExternalIdResourceNotFound("Ресурс не найден")

    now = to_utc_iso(datetime.now(timezone.utc))
    # Точка сохранения вернёт старый флаг, даже если вызывающий код
    # перехватит ошибку вставки внутри write_transaction.
    with conn.begin_nested():
        if external_id.is_primary:
            _clear_primary(
                conn, resource_id, external_id.source_type_id, external_id.kontur, now
            )
        conn.execute(
            text("""
                INSERT INTO resource_external_ids
                    (resource_id, guid, source_type_id, is_primary, kontur, created_at, updated_at)
                VALUES
                    (:resource_id, :guid, :source_type_id, :is_primary, :kontur, :now, :now)
            """),
            {**external_id.model_dump(), "resource_id": resource_id, "now": now},
        )


def _get_external_id(conn: Connection, external_id_id: int) -> Row:
    row = conn.execute(
        text("""
            SELECT resource_id, source_type_id, kontur, is_primary
            FROM resource_external_ids WHERE id = :id
        """),
        {"id": external_id_id},
    ).one_or_none()
    if row is None:
        raise ExternalIdNotFound("Внешний идентификатор не найден")
    _check_environment(conn, row.kontur)
    return row


def set_primary_external_id(conn: Connection, external_id_id: int) -> None:
    _require_write_transaction(conn)
    row = _get_external_id(conn, external_id_id)
    if row.is_primary:
        return

    now = to_utc_iso(datetime.now(timezone.utc))
    with conn.begin_nested():
        _clear_primary(conn, row.resource_id, row.source_type_id, row.kontur, now)
        conn.execute(
            text("""
                UPDATE resource_external_ids SET is_primary = 1, updated_at = :now
                WHERE id = :id
            """),
            {"id": external_id_id, "now": now},
        )


def delete_external_id(conn: Connection, external_id_id: int) -> None:
    _require_write_transaction(conn)
    _get_external_id(conn, external_id_id)
    conn.execute(
        text("DELETE FROM resource_external_ids WHERE id = :id"),
        {"id": external_id_id},
    )
