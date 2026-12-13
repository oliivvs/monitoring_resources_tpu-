"""Проверка окружения до обработки входящих данных ТПУ."""


class TpuEnvironmentMismatch(ValueError):
    """Данные не принадлежат текущему окружению приложения."""


def validate_environment(
    message_environment: str,
    application_environment: str,
) -> None:
    if application_environment not in ("dev", "prod"):
        raise ValueError("Окружение приложения должно быть dev или prod")
    if message_environment != application_environment:
        raise TpuEnvironmentMismatch("Окружение данных не совпадает с окружением приложения")
