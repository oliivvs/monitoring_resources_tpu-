"""Пары «служба — ресурс» и «служба — узел» для метрик Grafana."""
from ipaddress import ip_address
from pathlib import Path
import re
from typing import Annotated

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

from checks.config_loader import load_config_data
from services.metrics_snapshot import GaugeSample

UNGROUPED = "Без группы"


def _identifier(value: str) -> str:
    # В метках допустимы только ID, без URL, параметров и адресов.
    if not re.fullmatch(r"[\w.-]{1,128}", value):
        raise ValueError("Недопустимый формат ID")
    try:
        ip_address(value)
    except ValueError:
        return value
    raise ValueError("Укажите ID вместо IP-адреса")


Identifier = Annotated[str, AfterValidator(_identifier)]


class ServiceGroup(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    service_id: Identifier
    resources: tuple[Identifier, ...] = Field(min_length=1)
    hosts: tuple[Identifier, ...] = ()


class ObservabilityRegistry(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    hosts: tuple[Identifier, ...] = ()
    services: tuple[ServiceGroup, ...]

    @model_validator(mode="after")
    def validate_pairs(self) -> "ObservabilityRegistry":
        known_hosts = set(self.hosts)
        if len(known_hosts) != len(self.hosts):
            raise ValueError("Повтор host_id в списке узлов")
        groups, assigned = set(), set()
        for group in self.services:
            if group.service_id in groups:
                raise ValueError("Повтор service_id")
            groups.add(group.service_id)
            for resource in group.resources:
                if resource in assigned:
                    raise ValueError("Ресурс может быть указан только один раз")
                assigned.add(resource)
            if not known_hosts.issuperset(group.hosts):
                raise ValueError("Неизвестный host_id")
            if len(set(group.hosts)) != len(group.hosts):
                raise ValueError("Повтор связи службы с узлом")
        return self


def mapping_samples(path: Path, resource_ids: set[str]) -> list[GaugeSample]:
    """Проверяем ссылки по тому же снимку Н3, который попадёт в выдачу."""
    registry = ObservabilityRegistry.model_validate(load_config_data(path))
    groups = {
        rid: service.service_id
        for service in registry.services
        for rid in service.resources
    }
    if not resource_ids.issuperset(groups):
        raise ValueError("Неизвестный resource_id")
    samples = [
        GaugeSample("tpu_service_resource_info", (
            ("service_id", groups.get(rid, UNGROUPED)), ("resource_id", _identifier(rid)),
        ), 1)
        for rid in sorted(resource_ids)
    ]
    # Отдельные пары, иначе сервер повторяется по числу проверок.
    samples.extend(
        GaugeSample("tpu_service_host_info", (
            ("service_id", service.service_id), ("host_id", host),
        ), 1)
        for service in registry.services
        for host in service.hosts
    )
    return samples
