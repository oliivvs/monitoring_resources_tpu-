"""API только для чтения данных мониторинга заказчиком."""
from datetime import datetime, timedelta, timezone
import json
import re
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import AwareDatetime, BaseModel, Field
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from app.config import AppSettings
from app.database import get_engine
from app.security_tokens import _require_token, get_settings
from db.session import read_transaction
from services.metrics_snapshot import (
    WINDOWS,
    error_reason,
    estimated_missed,
    latency_percentiles,
    read_snapshot_rows,
    window_counts,
)
from shared.schemas import CheckErrorKind, CheckType, ResourceStatus, from_utc_iso


ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}")
STALE_AFTER = timedelta(minutes=5)
WINDOW_SPANS = dict(WINDOWS)
NO_STORE = {"Cache-Control": "no-store"}
CUSTOMER_BEARER = HTTPBearer(auto_error=False, scheme_name="CustomerBearer")


class ErrorResponse(BaseModel):
    error: str
    message: str


ERRORS = {
    400: ("invalid_request", "Неверные параметры запроса."),
    401: ("unauthorized", "Токен отсутствует или недействителен."),
    403: ("forbidden", "Доступ к API запрещён для этого клиента."),
    404: ("not_found", "Сервис не найден или не входит в разрешённый список."),
    503: ("snapshot_unavailable", "Снимок основных данных временно недоступен."),
}


class CustomerRoute(APIRoute):
    """Единый формат ошибок только у маршрутов заказчика."""

    def get_route_handler(self):
        handler = super().get_route_handler()

        async def route(request: Request) -> Response:
            try:
                response = await handler(request)
            except HTTPException as error:
                if error.status_code not in ERRORS:
                    raise
                code, message = ERRORS[error.status_code]
                return JSONResponse(
                    {"error": code, "message": message},
                    status_code=error.status_code,
                    headers=NO_STORE | (error.headers or {}),
                )
            except SQLAlchemyError:
                code, message = ERRORS[503]
                return JSONResponse({"error": code, "message": message}, status_code=503, headers=NO_STORE)

            response.headers.update(NO_STORE)
            return response

        return route


class ServiceSummary(BaseModel):
    service_id: str
    service_name: str
    resource_id: str
    check_type: CheckType
    active: bool
    status: ResourceStatus
    freshness: Literal["fresh", "stale", "no_data"]
    checked_at: AwareDatetime | None


class ServiceList(BaseModel):
    schema_version: Literal["1.0"] = "1.0"
    as_of: AwareDatetime
    items: list[ServiceSummary]


class LastCheck(BaseModel):
    success: bool
    response_time_ms: float | None
    headers_ms: float | None
    connect_ms: float | None
    http_status_code: int | None
    error_kind: CheckErrorKind | None


class ProbeStatistics(BaseModel):
    window: Literal["1h", "24h"]
    from_: AwareDatetime = Field(serialization_alias="from")
    to: AwareDatetime
    ok: int
    errors: int
    success_pct: float | None
    errors_by_kind: dict[CheckErrorKind, int]
    estimated_missed_checks: int | None


class ProbeLatency1h(BaseModel):
    sample_count: int
    p50_ms: float | None
    p95_ms: float | None


class UnconfiguredSource(BaseModel):
    state: Literal["not_configured"] = "not_configured"
    observed_at: None = None


class ServiceDetails(BaseModel):
    schema_version: Literal["1.0"] = "1.0"
    as_of: AwareDatetime
    service: ServiceSummary
    last_check: LastCheck | None
    probe_statistics: ProbeStatistics
    probe_latency_1h: ProbeLatency1h
    traffic: UnconfiguredSource = UnconfiguredSource()
    infrastructure: UnconfiguredSource = UnconfiguredSource()


def customer_registry(
    credentials: HTTPAuthorizationCredentials | None = Depends(CUSTOMER_BEARER),
    settings: AppSettings = Depends(get_settings),
) -> dict[str, str]:
    """Доступ только по отдельному токену и согласованной карте ID."""
    token = settings.customer_read_token
    if token in (settings.event_token, settings.read_token, settings.tpu_sync_token):
        token = None
    value = token.get_secret_value() if token else None
    if value and (not value.isprintable() or any(char.isspace() for char in value)):
        value = None
    _require_token(credentials, value)

    try:
        registry = json.loads(settings.customer_services)
    except ValueError as error:
        raise HTTPException(503) from error
    if not isinstance(registry, dict) or any(
        not ID.fullmatch(key) or not isinstance(value, str) or not ID.fullmatch(value)
        for key, value in registry.items()
    ):
        raise HTTPException(503)
    if not registry:
        raise HTTPException(403)
    return registry


def make_summary(service_id: str, row, now: datetime) -> ServiceSummary:
    checked_at = from_utc_iso(row.checked_at) if row.checked_at else None
    if checked_at is None:
        freshness = "no_data"
    elif now - checked_at > STALE_AFTER:
        freshness = "stale"
    else:
        freshness = "fresh"
    return ServiceSummary(
        service_id=service_id, service_name=row.resource_name, resource_id=row.resource_id,
        check_type=row.check_type, active=bool(row.active),
        status=row.resulting_status or ResourceStatus.UNKNOWN,
        freshness=freshness, checked_at=checked_at,
    )


router = APIRouter(
    prefix="/api/v1/service-health/services",
    tags=["Мониторинг для заказчика"],
    route_class=CustomerRoute,
    responses={code: {"model": ErrorResponse, "description": ERRORS[code][1]} for code in (401, 403, 503)},
)


@router.get("", response_model=ServiceList, operation_id="listCustomerServices")
def list_customer_services(
    registry: dict[str, str] = Depends(customer_registry),
    engine: Engine = Depends(get_engine),
) -> ServiceList:
    now = datetime.now(timezone.utc)
    with read_transaction(engine) as conn:
        latest, _, _ = read_snapshot_rows(
            conn, now, resource_ids=tuple(registry.values()), include_statistics=False,
        )
    by_id = {row.resource_id: row for row in latest}
    return ServiceList(
        as_of=now,
        items=[make_summary(sid, by_id[rid], now) for sid, rid in registry.items() if rid in by_id],
    )


@router.get(
    "/{service_id}", response_model=ServiceDetails, operation_id="getCustomerService",
    responses={code: {"model": ErrorResponse, "description": ERRORS[code][1]} for code in (400, 404)},
)
def get_customer_service(
    service_id: str,
    window: str = "1h",
    registry: dict[str, str] = Depends(customer_registry),
    engine: Engine = Depends(get_engine),
) -> ServiceDetails:
    if window not in WINDOW_SPANS:
        raise HTTPException(400)
    resource_id = registry.get(service_id)
    if resource_id is None:
        raise HTTPException(404)

    now = datetime.now(timezone.utc)
    span = WINDOW_SPANS[window]
    with read_transaction(engine) as conn:
        latest, counts, durations = read_snapshot_rows(conn, now, resource_ids=(resource_id,))
    if not latest:
        raise HTTPException(404)

    row = latest[0]
    summary = make_summary(service_id, row, now)
    last_check = None
    if summary.checked_at is not None:
        last_check = LastCheck(
            success=bool(row.success), response_time_ms=row.response_time_ms,
            headers_ms=row.headers_ms if row.check_type == CheckType.HTTP else None,
            connect_ms=row.connect_ms if row.check_type == CheckType.TCP else None,
            http_status_code=row.http_status_code if row.check_type == CheckType.HTTP else None,
            error_kind=None if row.success else error_reason(row.error_kind),
        )

    ok, reasons = window_counts(counts, window)
    errors = sum(reasons.values())
    complete = ok + errors
    p50, p95 = latency_percentiles(row.response_time_ms for row in durations)
    return ServiceDetails(
        as_of=now, service=summary, last_check=last_check,
        probe_statistics=ProbeStatistics(
            window=window, from_=now - span, to=now, ok=ok, errors=errors,
            success_pct=round(100 * ok / complete, 2) if complete else None,
            errors_by_kind={key: value for key, value in reasons.items() if value},
            estimated_missed_checks=estimated_missed(row, span, now, complete),
        ),
        probe_latency_1h=ProbeLatency1h(sample_count=len(durations), p50_ms=p50, p95_ms=p95),
    )
