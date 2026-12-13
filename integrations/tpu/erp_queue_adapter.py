"""Подготовка входящего сообщения ErpQueue к передаче обработчику ТПУ."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Literal

from pydantic import ValidationError

from integrations.tpu.erp_queue_decoder import (
    InvalidPayloadJson,
    decode_payload,
    parse_json,
)
from integrations.tpu.erp_queue_models import ErpAction, ErpQueueSchema


# Лимит оболочки учитывает увеличение размера данных при кодировании Base64.
MAX_MESSAGE_BYTES = 512 * 1024
FrozenPayload = Mapping[str, object] | tuple[object, ...]


class ErpQueueMessageError(ValueError):
    """Некорректная внешняя оболочка сообщения ErpQueue."""


@dataclass(frozen=True, slots=True)
class DecodedErpQueueMessage:
    """Метаданные очереди и доступное только для чтения содержимое."""

    queue_name: str
    message_type: str
    kontur: Literal["dev", "prod"]
    action: ErpAction
    payload_type: str
    payload: FrozenPayload = field(repr=False)


def _validate_environment(message_environment: str, application_environment: str) -> None:
    from integrations.tpu.environment import validate_environment

    validate_environment(message_environment, application_environment)


def _freeze_payload(data: dict | list) -> FrozenPayload:
    def freeze(value: object) -> object:
        return _freeze_payload(value) if isinstance(value, (dict, list)) else value

    if isinstance(data, dict):
        return MappingProxyType({key: freeze(value) for key, value in data.items()})
    return tuple(freeze(value) for value in data)


@dataclass(frozen=True, slots=True)
class ErpQueueAdapter:
    environment: str

    def decode_message(self, raw: bytes) -> DecodedErpQueueMessage:
        """Проверяет оболочку и контур до декодирования, без записи в базу."""
        if not isinstance(raw, bytes) or not raw:
            raise ErpQueueMessageError("Ожидается непустая последовательность байтов")
        if len(raw) > MAX_MESSAGE_BYTES:
            raise ErpQueueMessageError("Размер сообщения превышает 512 КБ")
        try:
            envelope = parse_json(raw.decode("utf-8"))
        except (ValueError, RecursionError):
            raise ErpQueueMessageError("Ожидается внешний JSON в UTF-8") from None
        try:
            message = ErpQueueSchema.model_validate(envelope)
        except ValidationError:
            raise ErpQueueMessageError("Нарушена схема ErpQueue") from None

        _validate_environment(message.kontur, self.environment)
        data = decode_payload(message.payload, message.payload_type)
        try:
            payload = _freeze_payload(data)
        except RecursionError:
            raise InvalidPayloadJson("Слишком глубокая вложенность JSON") from None
        return DecodedErpQueueMessage(
            queue_name=message.queue_name,
            message_type=message.message_type,
            kontur=message.kontur,
            action=message.action,
            payload_type=message.payload_type,
            payload=payload,
        )
