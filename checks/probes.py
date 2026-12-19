"""Единичные HTTP/TCP-проверки без работы с БД и без изменения статусов.

ТЗ: GET, проверка допустимого HTTP-кода, TCP connect, время ответа,
обработка таймаутов и сетевых ошибок, без следования редиректам.
"""
from __future__ import annotations

import asyncio
import codecs
import ssl
from email.message import Message
import time
from datetime import datetime, timezone

import httpcore
import httpx

from checks.security import NetworkPolicy, ResolutionFailure, authorize_destination
from checks.pinned_http import PinnedHTTPTransport
from shared.schemas import CheckErrorKind, CheckResultIn, CheckSnapshot, CheckType


def _matches_http_status(status: int, snapshot: CheckSnapshot) -> bool:
    return any(r.start <= status <= r.end for r in snapshot.expected_http_codes)


MAX_BODY_BYTES = 65_536
TEXT_MEDIA_TYPES = {"text/html", "text/plain", "application/json"}


async def _check_content(response: httpx.Response, snapshot: CheckSnapshot) -> CheckErrorKind | None:
    content_type = Message()
    content_type["Content-Type"] = response.headers.get("Content-Type", "")
    charset = content_type.get_param("charset")
    if (
        content_type.get_content_type() not in TEXT_MEDIA_TYPES
        or (charset is not None and (not isinstance(charset, str) or charset.casefold() not in {"utf-8", "utf8"}))
        or response.headers.get("Content-Encoding", "identity").strip().casefold() != "identity"
    ):
        return CheckErrorKind.BODY_FORMAT

    body = bytearray()
    async for chunk in response.aiter_raw():
        body.extend(chunk[: MAX_BODY_BYTES - len(body)])
        if len(body) == MAX_BODY_BYTES:
            break

    try:
        # На границе лимита последний символ UTF-8 может обрываться.
        decoder = codecs.getincrementaldecoder("utf-8")()
        page = decoder.decode(body, final=len(body) < MAX_BODY_BYTES).casefold()
    except UnicodeDecodeError:
        return CheckErrorKind.BODY_FORMAT

    if any(rule.casefold() in page for rule in snapshot.forbidden_text):
        return CheckErrorKind.CONTENT
    if snapshot.required_text is not None and snapshot.required_text.casefold() not in page:
        return CheckErrorKind.CONTENT
    return None


def _network_error_kind(error: Exception) -> CheckErrorKind:
    cause: BaseException | None = error
    is_connect_error = False
    while cause is not None:
        if isinstance(cause, ssl.SSLError):
            return CheckErrorKind.TLS
        if isinstance(cause, (ConnectionError, httpcore.ConnectError)):
            is_connect_error = True
        cause = cause.__cause__
    return CheckErrorKind.CONNECT if is_connect_error else CheckErrorKind.NETWORK


async def probe(snapshot: CheckSnapshot, policy: NetworkPolicy) -> CheckResultIn:
    """Возвращает CheckResultIn с версией, захваченной перед сетевым I/O.

    TargetNotAllowed распространяется вызывающему коду и НЕ считается падением службы.
    Отмена задачи не перехватывается. Обычные сетевые ошибки возвращают success=False.
    """
    started = time.perf_counter()
    status_code: int | None = None
    error: str | None = None
    error_kind = None
    headers_ms = None
    connect_ms = None
    success = False
    try:
        # Один общий deadline покрывает DNS + connect + HTTP headers.
        async with asyncio.timeout(snapshot.timeout_seconds):
            target = await authorize_destination(snapshot, policy)
            if snapshot.check_type == CheckType.HTTP:
                transport = PinnedHTTPTransport(
                    hostname=target.host, port=target.port, ips=target.ips
                )
                async with httpx.AsyncClient(
                    transport=transport,
                    timeout=snapshot.timeout_seconds,
                    follow_redirects=False,
                    trust_env=False,
                ) as client:
                    async with client.stream(
                        "GET", snapshot.target, headers={"Accept-Encoding": "identity"}
                    ) as resp:
                        headers_ms = round((time.perf_counter() - started) * 1000, 3)
                        status_code = resp.status_code
                        if not _matches_http_status(status_code, snapshot):
                            error_kind = CheckErrorKind.HTTP_STATUS
                            error = f"Недопустимый HTTP-код: {status_code}"
                        elif snapshot.required_text is not None or snapshot.forbidden_text:
                            error_kind = await _check_content(resp, snapshot)
                            if error_kind == CheckErrorKind.CONTENT:
                                error = "Текст страницы не соответствует правилу"
                            elif error_kind == CheckErrorKind.BODY_FORMAT:
                                error = "Неподдерживаемый формат тела ответа"
                        success = error_kind is None
            elif snapshot.check_type == CheckType.TCP:
                last_failure = None
                for ip in target.ips:
                    try:
                        reader, writer = await asyncio.open_connection(ip, target.port)
                        break
                    except OSError as exc:
                        last_failure = exc
                else:
                    raise ConnectionError("All authorised IPs refused the connection") from last_failure
                connect_ms = round((time.perf_counter() - started) * 1000, 3)
                try:
                    success = True
                finally:
                    writer.close()
                    await writer.wait_closed()
            else:
                # Не должно достигаться, тип CheckSnapshot проверяет Pydantic.
                raise ValueError("Тип проверки не реализован")
    except (TimeoutError, httpx.TimeoutException):
        error_kind = CheckErrorKind.TIMEOUT
        error = "Превышено время ожидания"
    except ResolutionFailure:
        error_kind = CheckErrorKind.DNS
        error = "Ошибка DNS"
    except (httpx.RequestError, OSError) as exc:
        error_kind = _network_error_kind(exc)
        # Не сохраняем URL, query, подробности TLS, секреты и содержимое ответа.
        error = f"Ошибка сети: {type(exc).__name__}"
    # Соединение могло открыться, но последующее закрытие/чтение завершиться
    # ошибкой. Не возвращаем противоречие success=True с error_message.
    if error is not None:
        success = False
    checked_at = datetime.now(timezone.utc)
    return CheckResultIn(
        resource_id=snapshot.resource_id,
        config_version_id=snapshot.config_version_id,
        checked_at=checked_at,
        success=success,
        response_time_ms=round((time.perf_counter() - started) * 1000, 3),
        http_status_code=status_code,
        error_message=error,
        headers_ms=headers_ms,
        connect_ms=connect_ms,
        error_kind=error_kind,
    )
