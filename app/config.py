from pathlib import Path
from typing import Literal

from pydantic import AnyHttpUrl, Field, SecretStr
from pydantic_settings import BaseSettings, PydanticBaseSettingsSource, SettingsConfigDict


class AppSettings(BaseSettings):
    """Все токены читаются из окружения; никогда не выводить в логи."""
    model_config = SettingsConfigDict(
        env_prefix="MONITORING_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        hide_input_in_errors=True,
    )

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ):
        # Как и раньше, пропускаем пустые настройки в каждом источнике.
        # Пустой контур — ошибка, даже если в .env задан допустимый контур.
        def filter_empty(source: PydanticBaseSettingsSource):
            return {
                key: value
                for key, value in source().items()
                if key == "tpu_environment" or value != ""
            }

        return (
            init_settings,
            lambda: filter_empty(env_settings),
            lambda: filter_empty(dotenv_settings),
            file_secret_settings,
        )

    tpu_environment: Literal["dev", "prod"] = "dev"
    database_url: str = "sqlite:///monitoring.db"
    app_name: str = "Мониторинг ресурсов ТПУ"
    app_host: str = "127.0.0.1"
    app_port: int = Field(default=8000, ge=1, le=65535)
    app_log_level: str = Field(
        default="info", pattern=r"^(debug|info|warning|error|critical)$"
    )

    # Режим Sender не зависит от контура входящих сообщений ТПУ.
    event_mode: Literal["oko", "mock"] = "oko"
    event_post_url: AnyHttpUrl | None = Field(default=None, repr=False)
    event_token: SecretStr | None = None
    event_timeout_seconds: float = Field(default=5.0, gt=0, le=60)

    # Новые, независимые секреты для входящих интеграций.
    read_token: SecretStr | None = None
    tpu_sync_token: SecretStr | None = None

    metrics_enabled: bool = False
    metrics_token_file: Path | None = Field(default=None, repr=False)
    observability_file: Path = (
        Path(__file__).resolve().parents[1] / "config" / "observability.empty.yaml"
    )

    def sender_destination(self) -> tuple[str, SecretStr]:
        """Проверяется только при запуске Sender и перед резервированием события."""
        url = self.event_post_url
        if url is None:
            raise ValueError("Не задан MONITORING_EVENT_POST_URL")
        if self.event_mode == "mock":
            if str(url) != "http://mock-api:8001/api/v1/status/events":
                raise ValueError("MONITORING_EVENT_POST_URL не соответствует Mock API")
        elif (
            url.scheme != "https"
            or url.port != 443
            or url.path != "/api/v1/status/events"
            or url.host.rstrip(".") == "mock-api"
            or url.username is not None
            or url.password is not None
            or url.query is not None
            or url.fragment is not None
        ):
            raise ValueError(
                "MONITORING_EVENT_POST_URL должен указывать на конечный "
                "HTTPS-адрес ОКО на порту 443 с путём /api/v1/status/events"
            )

        if self.event_token is None:
            raise ValueError("Не задан MONITORING_EVENT_TOKEN")
        token = self.event_token.get_secret_value()
        if not token or not token.isascii() or not token.isprintable() or " " in token:
            raise ValueError("Некорректный MONITORING_EVENT_TOKEN")
        return str(url), self.event_token
