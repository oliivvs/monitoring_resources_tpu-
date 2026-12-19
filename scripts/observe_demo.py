"""Управление приёмником ОКО и измерения П5–П6 только на локальном стенде."""
import argparse
from collections import Counter
from contextlib import closing, contextmanager
import json
import logging
from math import ceil
import os
from pathlib import Path
import re
import sqlite3
import time

import httpx
from prometheus_client.parser import text_string_to_metric_families
from sqlalchemy import event
from sqlalchemy.engine import Engine

from app.config import AppSettings
from app.routes.metrics import _metrics_secret

DATABASE = Path("/data/monitoring.db")
LOAD_IDS = {f"load-http-{n:02}" for n in range(1, 21)}
JOURNAL_LIMIT = 1024 * 1024


def receiver(action: str, settings: AppSettings) -> dict:
    if not settings.event_token:
        raise ValueError("Нет тестового токена")
    with httpx.Client(base_url="http://127.0.0.1:8001", timeout=5, trust_env=False) as client:
        response = client.request(
            "GET" if action == "history" else "POST",
            f"/control/{action}",
            headers={"Authorization": f"Bearer {settings.event_token.get_secret_value()}"},
        )
        response.raise_for_status()
        return response.json()


def _open_database(path: Path) -> sqlite3.Connection:
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    return db


def outbox(path: Path) -> dict:
    # Только технические поля. Тела событий и свободный текст ошибок не выводим.
    with closing(_open_database(path)) as db:
        db.execute("BEGIN")
        counts = dict(db.execute("""
            SELECT delivery_status, count(*) FROM outbox_events GROUP BY delivery_status
        """))
        events = db.execute("""
            SELECT event_id, status, event_type, created_at, checked_at, delivery_status,
                   attempts, delivered_at
            FROM outbox_events ORDER BY rowid DESC LIMIT 100
        """).fetchall()
        attempts = db.execute("""
            SELECT event_id, attempt_number, attempted_at, http_status_code, outcome
            FROM delivery_attempts ORDER BY id DESC LIMIT 200
        """).fetchall()
    return {
        "counts": {name: counts.get(name, 0) for name in ("PENDING", "FAILED", "SENT")},
        "events": list(map(dict, events)),
        "attempts": list(map(dict, attempts)),
    }


class CheckObserver(logging.Handler):
    """Независимое подтверждение сохранённых проверок из журнала checks.runner."""

    def __init__(self, path: Path):
        super().__init__()
        self.path = path

    def write(self, record: dict):
        # Только команда load создаёт файл на время прогона. Не создаём
        # его повторно при завершении замера. Даже после аварии размер ограничен.
        try:
            fd = os.open(self.path, os.O_WRONLY | os.O_APPEND)
            try:
                if os.fstat(fd).st_size < JOURNAL_LIMIT:
                    os.write(fd, (json.dumps(record) + "\n").encode("ascii"))
            finally:
                os.close(fd)
        except FileNotFoundError:
            pass
        except OSError:
            # Ошибка диагностики не должна прерывать запись результата проверки.
            logging.getLogger(__name__).warning("П6 не удалось записать наблюдение")

    def emit(self, record):
        message = record.getMessage()
        if message.startswith("monitoring.check outcome=APPLIED "):
            match = re.search(r" check_id=(\d+) success=", message)
            if match:
                self.write({"check_id": int(match[1])})

    def sqlite_error(self, context):
        exc = context.original_exception
        if isinstance(exc, sqlite3.Error):
            # SQLite может возвращать расширенный код, например SQLITE_BUSY_SNAPSHOT.
            code = (getattr(exc, "sqlite_errorcode", 0) or 0) & 255
            self.write({"sqlite_code": code})


def serve(path: Path):
    # Запускаем Н4 без изменений его сетевой политики и расписания.
    from scripts import demo_stand

    observer = CheckObserver(path.with_suffix(".p6.jsonl"))
    logger = logging.getLogger("checks.runner")
    level = logger.level
    logger.setLevel(logging.INFO)
    logger.addHandler(observer)
    event.listen(Engine, "handle_error", observer.sqlite_error)
    try:
        demo_stand.main()  # Те же аргументы serve --database.
    finally:
        event.remove(Engine, "handle_error", observer.sqlite_error)
        logger.removeHandler(observer)
        logger.setLevel(level)


@contextmanager
def _journal(path: Path):
    # Открываем единственный временный журнал на этом DEV-томе.
    with path.open("x+b") as stream:
        try:
            yield stream
        finally:
            path.unlink(missing_ok=True)


def _measure(client: httpx.Client, token: str, seconds: int) -> tuple[list[float], int]:
    latencies = []
    failures = 0
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        started = time.monotonic()
        try:
            response = client.get("/metrics", headers={"Authorization": f"Bearer {token}"})
            elapsed = 1000 * (time.monotonic() - started)
            if response.status_code == 200 and any(
                sample.name == "tpu_snapshot_success" and sample.value == 1
                for family in text_string_to_metric_families(response.text)
                for sample in family.samples
            ):
                latencies.append(elapsed)
            else:
                failures += 1
        except httpx.HTTPError:
            failures += 1
        time.sleep(max(0, min(started + 30, end) - time.monotonic()))
    return latencies, failures


def load(path: Path, seconds: int, no_metrics: bool, settings: AppSettings) -> dict:
    token = _metrics_secret(settings) if not no_metrics else None
    if settings.metrics_enabled == no_metrics or (not no_metrics and not token):
        raise ValueError("Проверьте режим сбора и токен метрик")
    with closing(_open_database(path)) as db:
        active = db.execute("""
            SELECT r.id, v.interval_seconds
            FROM resources r JOIN resource_states s ON r.id = s.resource_id
            JOIN resource_config_versions v ON v.id = s.config_version_id
            WHERE r.active = 1
        """)
        if dict(active) != dict.fromkeys(LOAD_IDS, 60):
            raise ValueError("П6 требует 20 ресурсов load_20 с периодом 60 секунд")

    with _journal(path.with_suffix(".p6.jsonl")) as journal:
        if no_metrics:
            latencies, failures = [], 0
            time.sleep(seconds)
        else:
            with httpx.Client(base_url="http://127.0.0.1:8000", timeout=5, trust_env=False) as client:
                latencies, failures = _measure(client, token, seconds)
        if os.fstat(journal.fileno()).st_size >= JOURNAL_LIMIT:
            raise ValueError("Превышен объём журнала П6")
        records = [json.loads(line) for line in journal]

    accepted = [r["check_id"] for r in records if "check_id" in r]
    errors = [r["sqlite_code"] for r in records if "sqlite_code" in r]
    counts = Counter()
    if accepted:
        ids = set(accepted)
        with closing(_open_database(path)) as db:
            for row in db.execute("SELECT id, resource_id FROM check_results WHERE id BETWEEN ? AND ?",
                                  (min(ids), max(ids))):
                if row["id"] in ids and row["resource_id"] in LOAD_IDS:
                    counts[row["resource_id"]] += 1
    p95 = sorted(latencies)[ceil(.95 * len(latencies)) - 1] if latencies else None
    return {
        "seconds": seconds, "metrics_enabled": not no_metrics,
        "accepted": len(accepted), "persisted": sum(counts.values()),
        "missing": len(accepted) - sum(counts.values()),
        "by_resource": {rid: counts[rid] for rid in sorted(LOAD_IDS)},
        "sqlite_errors": len(errors),
        "sqlite_locks": sum(code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED) for code in errors),
        "scrapes": len(latencies), "scrape_errors": failures, "p95_ms": p95,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("serve").add_argument("--database", type=Path, required=True)
    commands.add_parser("outbox")
    commands.add_parser("receiver").add_argument("action", choices=("accept", "fail", "history"))
    benchmark = commands.add_parser("load")
    benchmark.add_argument("--seconds", type=int, default=1800)
    benchmark.add_argument("--no-metrics", action="store_true")
    args = parser.parse_args()
    settings = AppSettings(_env_file=None)
    if settings.tpu_environment != "dev":
        parser.error("Команды доступны только в DEV")
    try:
        if args.command == "serve":
            serve(args.database)
            return
        if args.command == "receiver":
            result = receiver(args.action, settings)
        elif args.command == "outbox":
            result = outbox(DATABASE)
        else:
            if args.seconds < 1:
                parser.error("Продолжительность должна быть положительной")
            result = load(DATABASE, args.seconds, args.no_metrics, settings)
    except (httpx.HTTPError, sqlite3.Error, ValueError, OSError) as exc:
        parser.exit(1, f"Ошибка выполнения {args.command} ({type(exc).__name__})\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if args.command == "load" and (
        result["missing"] or result["sqlite_errors"] or result["scrape_errors"]
        or (args.seconds >= 120 and not all(result["by_resource"].values()))
        or (not args.no_metrics and (result["p95_ms"] is None or result["p95_ms"] > 500))
    ):
        parser.exit(1, "Критерии П6 не выполнены\n")


if __name__ == "__main__":
    main()
