"""Внешнее сообщение ErpQueue до проверки контура и декодирования payload."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


ErpAction = Literal["INSERT", "DELETE", "UPDATE"]
_ACTION_BY_CODE: dict[int, ErpAction] = {1: "INSERT", 2: "DELETE", 3: "UPDATE"}


class ErpQueueSchema(BaseModel):
    """Приводит коды 1, 2, 3 к именам операций, сохраняя исходные данные очереди.

    Декодер проверяет формат и содержимое payload после сверки контура.
    """

    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

    queue_name: str = Field(alias="queueName", min_length=1, pattern=r"\S")
    message_type: str = Field(alias="type", min_length=1, pattern=r"\S")
    kontur: Literal["dev", "prod"]
    action: ErpAction
    payload_type: str = Field(alias="payloadType")
    payload: str = Field(repr=False)

    @field_validator(
        "action", mode="before", json_schema_input_type=ErpAction | Literal[1, 2, 3]
    )
    @classmethod
    def normalize_action(cls, value: object) -> object:
        # В Python True и 1.0 равны 1. Кодом операции может быть только целое.
        if type(value) is int:
            return _ACTION_BY_CODE.get(value, value)
        return value
