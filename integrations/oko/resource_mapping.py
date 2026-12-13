"""Сверка конфигурации первого испытания с локальным реестром ОКО."""

from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

from checks.config_loader import ResourceFile, load_config_data
from shared.schemas import CheckType


class OkoMappingError(ValueError):
    """Ошибка сверки без адресов и содержимого исходных файлов."""


class OkoService(BaseModel):
    model_config = ConfigDict(extra="forbid")

    resource_id: str = Field(min_length=1, max_length=128)
    resource_name: str = Field(pattern=r"\S", max_length=255)
    check_type: CheckType
    oko_product: str = Field(pattern=r"\S")
    oko_service: str = Field(pattern=r"\S")
    monitoring_ref: str = Field(min_length=1, max_length=200)


class OkoRegistry(BaseModel):
    model_config = ConfigDict(extra="forbid")

    resources: list[OkoService] = Field(min_length=1)


def validate_oko_resources(resources: ResourceFile, mapping_path: Path) -> None:
    """Допускаем импорт части согласованного реестра, например одного сервиса."""
    registry = OkoRegistry.model_validate(load_config_data(mapping_path))
    by_id: dict[str, OkoService] = {}
    for service in registry.resources:
        if service.resource_id != service.resource_id.strip():
            raise OkoMappingError("Уберите пробелы по краям resource_id")
        if service.monitoring_ref != service.resource_id:
            raise OkoMappingError("monitoring_ref должен точно совпадать с resource_id")
        if service.resource_id in by_id:
            raise OkoMappingError("Повторяющийся monitoring_ref в реестре ОКО")
        by_id[service.resource_id] = service

    for resource in resources.resources:
        service = by_id.get(resource.id)
        if service is None or service.check_type != resource.check_type:
            raise OkoMappingError("В реестре ОКО нет соответствующей пары ID и типа проверки")
        if "heartbeat_interval_seconds" not in resource.model_fields_set:
            raise OkoMappingError("Укажите heartbeat_interval_seconds явно для каждого ресурса")
        if not 60 <= resource.heartbeat_interval_seconds <= 90:
            raise OkoMappingError("Для первого испытания интервал HEARTBEAT должен быть 60–90 с")
        if resource.interval_seconds >= 300:
            raise OkoMappingError("Интервал проверок должен быть меньше порога ОКО в 5 минут")
