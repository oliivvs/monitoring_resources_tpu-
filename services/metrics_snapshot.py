"""Снимок показателей по принятым проверкам текущих версий."""
from dataclasses import dataclass
from datetime import datetime, timedelta
from math import ceil

from sqlalchemy import bindparam, text
from sqlalchemy.engine import Connection, Engine

from db.session import read_transaction
from shared.schemas import from_utc_iso, to_utc_iso


ERROR_REASONS = (
    "dns", "connect", "tls", "timeout", "http_status",
    "content", "body_format", "network", "other",
)
STATUSES = ("UP", "DOWN", "UNKNOWN")
WINDOWS = (("1h", timedelta(hours=1)), ("24h", timedelta(days=1)))


@dataclass(frozen=True)
class GaugeSample:
    name: str
    labels: tuple[tuple[str, str], ...]
    value: int | float


# Все запросы используют текущую версию из resource_states.
# SQLite выбирает пробы по ключу (resource_id, config_version_id, checked_at).
CURRENT_CONFIG = """
    FROM resources AS r
    JOIN resource_states AS s ON s.resource_id = r.id
    JOIN resource_config_versions AS v ON v.id = s.config_version_id
    AND v.resource_id = r.id AND v.retired_at IS NULL
"""

LATEST_SQL = """
    SELECT r.id AS resource_id, r.name AS resource_name, r.active, v.check_type, v.effective_at,
           v.interval_seconds, c.checked_at, c.success, c.resulting_status,
           c.response_time_ms, c.http_status_code,
           {headers}, {connect}, {reason} AS error_kind
    {current_config}
    LEFT JOIN check_results AS c ON c.id = (
        SELECT p.id
        FROM check_results AS p
        WHERE p.resource_id = r.id AND p.config_version_id = v.id
          AND p.checked_at >= v.effective_at AND p.checked_at <= :now
        ORDER BY p.checked_at DESC LIMIT 1
    )
    WHERE v.effective_at <= :now {restriction}
    ORDER BY r.id
"""

# CROSS JOIN фиксирует порядок: SQLite ищет пробы для каждой версии.
# Нижняя граница окна открыта, а effective_at включаем в выборку.
COUNTS_SQL = """
    SELECT r.id AS resource_id, c.success, {reason} AS error_kind,
           COUNT(*) AS count_24h,
           SUM(CASE WHEN c.checked_at > :start_1h THEN 1 ELSE 0 END) AS count_1h
    {current_config}
    CROSS JOIN check_results AS c ON c.resource_id = r.id AND c.config_version_id = v.id
      AND c.checked_at >= max(v.effective_at, :start_24h)
      AND c.checked_at != :start_24h AND c.checked_at <= :now
    WHERE 1=1 {restriction}
    GROUP BY r.id, c.success, error_kind
"""

DURATIONS_SQL = """
    SELECT r.id AS resource_id, c.response_time_ms
    {current_config}
    CROSS JOIN check_results AS c ON c.resource_id = r.id AND c.config_version_id = v.id
      AND c.checked_at >= max(v.effective_at, :start_1h)
      AND c.checked_at != :start_1h AND c.checked_at <= :now
    WHERE c.success = 1 AND c.response_time_ms IS NOT NULL {restriction}
"""


def _queries(columns: set[str], *, scoped: bool = False) -> tuple[str, str, str]:
    # До миграции А1 старые ошибки учитываются как other, замеров фаз нет.
    reason = "c.error_kind" if "error_kind" in columns else "NULL"
    restriction = "AND r.id IN :resource_ids" if scoped else ""
    return (
        LATEST_SQL.format(
            restriction=restriction,
            current_config=CURRENT_CONFIG,
            headers="c.headers_ms" if "headers_ms" in columns else "NULL AS headers_ms",
            connect="c.connect_ms" if "connect_ms" in columns else "NULL AS connect_ms",
            reason=reason,
        ),
        COUNTS_SQL.format(current_config=CURRENT_CONFIG, reason=reason, restriction=restriction),
        DURATIONS_SQL.format(current_config=CURRENT_CONFIG, restriction=restriction),
    )


def _latest_samples(row, emit) -> None:
    emit("tpu_resource_active", row.active)
    status = row.resulting_status or "UNKNOWN"
    for value in STATUSES:
        emit("tpu_resource_status", int(value == status), status=value)
    emit("tpu_config_since_seconds", from_utc_iso(row.effective_at).timestamp())
    emit("tpu_check_interval_seconds", row.interval_seconds)

    if row.checked_at is None:
        return
    emit("tpu_last_check_timestamp_seconds", from_utc_iso(row.checked_at).timestamp())
    emit("tpu_last_check_success", row.success)
    if row.response_time_ms is not None:
        emit("tpu_check_duration_seconds", row.response_time_ms / 1000)
    if row.check_type == "HTTP":
        if row.headers_ms is not None:
            emit("tpu_http_headers_seconds", row.headers_ms / 1000)
        if row.http_status_code is not None:
            emit("tpu_http_status_code", row.http_status_code)
    elif row.connect_ms is not None:
        emit("tpu_tcp_connect_seconds", row.connect_ms / 1000)
    if not row.success:
        emit("tpu_last_check_error", 1, reason=error_reason(row.error_kind))


def error_reason(value: str | None) -> str:
    return value if value in ERROR_REASONS else "other"


def window_counts(counts, window: str) -> tuple[int, dict[str, int]]:
    """Сводка по принятым проверкам. Нулевые причины сохраняются."""
    column = "count_" + window
    reasons = dict.fromkeys(ERROR_REASONS, 0)
    ok = 0
    for count in counts:
        value = getattr(count, column)
        if count.success:
            ok += value
        else:
            reasons[error_reason(count.error_kind)] += value
    return ok, reasons


def estimated_missed(row, span: timedelta, now_utc: datetime, completed: int) -> int | None:
    if not row.active:
        return None
    config_since = from_utc_iso(row.effective_at)
    elapsed = now_utc - max(now_utc - span, config_since)
    return max(0, elapsed // timedelta(seconds=row.interval_seconds) - completed)


def latency_percentiles(values) -> tuple[float | None, float | None]:
    """Перцентили полных длительностей в миллисекундах."""
    ordered = sorted(values)
    n = len(ordered)
    return (
        ordered[ceil(0.50 * n) - 1] if n else None,
        ordered[ceil(0.95 * n) - 1] if n >= 20 else None,
    )


def _window_samples(row, counts, now_utc: datetime, emit) -> None:
    for window, span in WINDOWS:
        ok, reasons = window_counts(counts, window)
        errors = sum(reasons.values())
        emit("tpu_checks", ok, window=window, result="ok")
        emit("tpu_checks", errors, window=window, result="error")
        for reason, value in reasons.items():
            emit("tpu_check_errors", value, window=window, reason=reason)
        missed = estimated_missed(row, span, now_utc, ok + errors)
        if missed is not None:
            emit("tpu_estimated_missed_checks", missed, window=window)


def read_snapshot_rows(
    conn: Connection,
    now_utc: datetime,
    *,
    resource_ids: tuple[str, ...] | None = None,
    include_statistics: bool = True,
):
    """Читает данные текущих версий в одной read-транзакции."""
    params = {"now": to_utc_iso(now_utc)}
    for window, span in WINDOWS:
        params[f"start_{window}"] = to_utc_iso(now_utc - span)

    scoped = resource_ids is not None
    if scoped:
        params["resource_ids"] = resource_ids

    def execute(query):
        statement = text(query)
        if scoped:
            statement = statement.bindparams(bindparam("resource_ids", expanding=True))
        return conn.execute(statement, params).all()

    columns = {row.name for row in conn.exec_driver_sql("PRAGMA table_info(check_results)")}
    latest_query, counts_query, durations_query = _queries(columns, scoped=scoped)
    latest = execute(latest_query)
    if not include_statistics:
        return latest, [], []
    return latest, execute(counts_query), execute(durations_query)


def build_snapshot(engine: Engine, now_utc: datetime) -> tuple[GaugeSample, ...]:
    """Возвращает готовые Gauge-ряды. Метку env добавляет Prometheus."""
    with read_transaction(engine) as conn:
        latest, counts, durations = read_snapshot_rows(conn, now_utc)

    counts_by_resource = {}
    for count in counts:
        counts_by_resource.setdefault(count.resource_id, []).append(count)
    durations_by_resource = {}
    for duration in durations:
        durations_by_resource.setdefault(duration.resource_id, []).append(duration.response_time_ms)

    samples = []
    for row in latest:
        labels = (("resource_id", row.resource_id), ("check_type", row.check_type))

        def emit(name, value, **extra_labels):
            samples.append(GaugeSample(name, labels + tuple(extra_labels.items()), value))

        _latest_samples(row, emit)
        _window_samples(row, counts_by_resource.get(row.resource_id, ()), now_utc, emit)

        p50, p95 = latency_percentiles(durations_by_resource.get(row.resource_id, ()))
        if p50 is not None:
            emit("tpu_latency_seconds", p50 / 1000, quantile="0.50")
        if p95 is not None:
            emit("tpu_latency_seconds", p95 / 1000, quantile="0.95")

    return tuple(samples)
