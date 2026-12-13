"""Внешний идентификатор ресурса ТПУ."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class GuidSchema(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    guid: str = Field(min_length=1, max_length=255, pattern=r"\S")
    source_type_id: int = Field(alias="tip_istochnika_id", gt=0)
    is_primary: int = Field(ge=0, le=1)
    kontur: Literal["dev", "prod"]
