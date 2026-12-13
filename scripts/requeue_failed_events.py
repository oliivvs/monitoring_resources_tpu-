"""Ручная повторная постановка FAILED в Outbox после устранения причины."""

import argparse
from datetime import datetime, timedelta
from pathlib import Path
from uuid import UUID

from sqlalchemy.exc import SQLAlchemyError

from app.database import get_engine
from db.session import make_engine, read_transaction, write_transaction
from services.events import FailedEventFilter, count_failed_events, requeue_failed_events


def parse_event_id(value: str) -> UUID:
    try:
        return UUID(value)
    except ValueError:
        # argparse с type=UUID печатает исходную строку при ошибке.
        raise argparse.ArgumentTypeError("Ожидается UUID события") from None


def parse_utc(value: str) -> datetime:
    try:
        at = datetime.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError("Ожидается время ISO 8601 в UTC") from None
    if at.utcoffset() != timedelta(0):
        raise argparse.ArgumentTypeError("Укажите время в UTC с Z или +00:00")
    return at


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Вернуть FAILED в PENDING без повторного создания события.",
        allow_abbrev=False,
    )
    parser.add_argument("--database", type=Path, help="Путь к SQLite вместо базы приложения")
    choice = parser.add_mutually_exclusive_group(required=True)
    choice.add_argument("--event-id", type=parse_event_id, help="Сразу вернуть одно событие по UUID")
    choice.add_argument("--resource-id", help="Точный ID ресурса, нужны обе границы периода")
    parser.add_argument("--from-utc", type=parse_utc, help="Начало по created_at, включительно")
    parser.add_argument("--to-utc", type=parse_utc, help="Конец по created_at, исключительно")
    parser.add_argument(
        "--confirm", action="store_true",
        help="Подтвердить операцию по ресурсу. Без флага показывается только количество.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args, unknown = parser.parse_known_args(argv)
    if unknown:
        parser.error("Неизвестные аргументы. Список параметров доступен через --help")
    scope = FailedEventFilter(args.event_id, args.resource_id, args.from_utc, args.to_utc)
    preview = args.resource_id is not None and not args.confirm
    try:
        scope.condition()
    except ValueError as exc:
        parser.error(str(exc))

    engine = None
    try:
        engine = make_engine(args.database) if args.database else get_engine()
        if not engine.url.database or not Path(engine.url.database).is_file():
            parser.error("SQLite не найдена. Проверьте путь к существующей базе")

        # При подтверждении считаем и изменяем в одной транзакции.
        transaction = read_transaction if preview else write_transaction
        with transaction(engine) as conn:
            count = count_failed_events(conn, scope)
            print(f"Выбрано FAILED: {count}", flush=True)
            if preview:
                print("Без изменений. Для возврата в очередь добавьте --confirm.")
                return 0
            updated = requeue_failed_events(conn, scope, confirm=args.confirm)
    except (OSError, SQLAlchemyError, ValueError):
        # Ошибка настроек или драйвера может содержать URL и другие секреты.
        parser.exit(1, "Не удалось выполнить операцию. Проверьте настройки и базу SQLite.\n")
    finally:
        if engine is not None:
            engine.dispose()

    print(f"Возвращено в PENDING: {updated}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
