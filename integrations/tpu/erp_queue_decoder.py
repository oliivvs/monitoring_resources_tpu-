"""Проверка содержимого ErpQueue без исполнения и журналирования входных данных."""

import base64
import binascii
import json
import math
from typing import NoReturn


MAX_PAYLOAD_BYTES = 256 * 1024
MAX_JSON_DEPTH = 128
_MAX_BASE64_LENGTH = 4 * ((MAX_PAYLOAD_BYTES + 2) // 3)


class ErpQueueDecodeError(ValueError):
    """Ошибка содержимого payload. В сообщении нет входных данных."""


class UnsupportedPayloadType(ErpQueueDecodeError):
    """Неизвестный формат содержимого."""


class EmptyPayload(ErpQueueDecodeError):
    """Данные отсутствуют."""


class PayloadTooLarge(ErpQueueDecodeError):
    """Размер данных превышает лимит."""


class InvalidBase64(ErpQueueDecodeError):
    """Некорректная строка Base64."""


class InvalidPayloadEncoding(ErpQueueDecodeError):
    """Байты после декодирования не являются UTF-8."""


class InvalidPayloadJson(ErpQueueDecodeError):
    """Содержимое не является допустимым JSON."""


class InvalidPayloadShape(ErpQueueDecodeError):
    """На верхнем уровне ожидался объект или массив."""


def _unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Повторяющийся ключ JSON")
        result[key] = value
    return result


def _reject_constant(_: str) -> NoReturn:
    raise ValueError("Недопустимая числовая константа JSON")


def _finite_float(number: str) -> float:
    result = float(number)
    if not math.isfinite(result):
        raise ValueError("Число вне допустимого диапазона")
    return result


def _check_depth(value: object, depth: int = 0) -> None:
    # Предел рекурсии встроенного парсера различается между версиями Python.
    if not isinstance(value, (dict, list)):
        return
    if depth >= MAX_JSON_DEPTH:
        raise ValueError("Превышена допустимая вложенность JSON")
    children = value.values() if isinstance(value, dict) else value
    for child in children:
        _check_depth(child, depth + 1)


def parse_json(text: str) -> object:
    """Единые правила для оболочки и payload, включая запрет двух полей kontur."""
    data = json.loads(
        text,
        object_pairs_hook=_unique_fields,
        parse_constant=_reject_constant,
        parse_float=_finite_float,
    )
    _check_depth(data)
    return data


def decode_payload(payload: str, payload_type: str) -> dict | list:
    """Декодирует Base64 только для JSON, после проверки контура вызывающим кодом."""
    if payload_type not in ("json", "application/json"):
        raise UnsupportedPayloadType("Ожидается json или application/json")
    if payload is None or payload == "":
        raise EmptyPayload("Отсутствует payload")
    if not isinstance(payload, str):
        raise InvalidBase64("Ожидается строка Base64")
    if len(payload) > _MAX_BASE64_LENGTH:
        raise PayloadTooLarge("Превышен лимит размера Base64")
    if payload.isspace():
        raise EmptyPayload("Пустой payload")
    try:
        raw = base64.b64decode(payload, validate=True)
    except (binascii.Error, ValueError):
        raise InvalidBase64("Некорректный Base64") from None

    # У граничного размера и превышения на байт длина Base64 совпадает.
    if len(raw) > MAX_PAYLOAD_BYTES:
        raise PayloadTooLarge("Размер payload превышает 256 КБ")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise InvalidPayloadEncoding("Ожидается UTF-8 в payload") from None
    try:
        data = parse_json(text)
    except (ValueError, RecursionError):
        raise InvalidPayloadJson("Некорректный JSON в payload") from None
    if not isinstance(data, (dict, list)):
        raise InvalidPayloadShape("В payload ожидается объект или массив JSON")
    return data
