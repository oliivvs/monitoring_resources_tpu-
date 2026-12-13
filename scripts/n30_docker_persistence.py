
"""N30: проверка сохранности SQLite после пересоздания контейнеров.

Запуск:
    python -m scripts.n30_docker_persistence

Для проверки создаётся отдельный Docker Compose-проект.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import sqlite3
import subprocess
import tempfile

from contextlib import closing
from pathlib import Path
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]

RESOURCE_ID = "n28-docker-heartbeat"

DATABASE = Path("/data/monitoring.db")

SERVICES = (
    "api",
    "mock-api",
    "sender",
    "heartbeat",
)


def read_snapshot(database: Path) -> dict:
    """Читает данные SQLite без возможности изменения."""

    database = Path(database)

    if not database.is_file():
        raise FileNotFoundError(
            "Тестовая SQLite не найдена"
        )

    uri = database.resolve().as_uri() + "?mode=ro"

    with closing(
        sqlite3.connect(uri, uri=True, timeout=30)
    ) as conn:

        conn.row_factory = sqlite3.Row

        conn.execute("BEGIN")

        def rows(query: str, params: tuple = ()) -> list:
            return [
                dict(row)
                for row in conn.execute(query, params)
            ]

        def one(query: str, params: tuple = ()) -> dict:
            result = rows(query, params)

            if len(result) != 1:
                raise RuntimeError(
                    "Ожидалась ровно одна запись SQLite"
                )

            return result[0]

        resource = one(
            """
            SELECT *
            FROM resources
            WHERE id = ?
            """,
            (RESOURCE_ID,),
        )

        # Не сравниваем revision и время создания
        # последнего HEARTBEAT: они могут изменяться
        # после штатного запуска worker.
        state = one(
            """
            SELECT
                resource_id,
                config_version_id,
                current_status,
                ok_count,
                fail_count,
                last_checked_at,
                status_changed_at
            FROM resource_states
            WHERE resource_id = ?
            """,
            (RESOURCE_ID,),
        )

        configurations = rows(
            """
            SELECT *
            FROM resource_config_versions
            WHERE resource_id = ?
            ORDER BY id
            """,
            (RESOURCE_ID,),
        )

        checks = rows(
            """
            SELECT *
            FROM check_results
            WHERE resource_id = ?
            ORDER BY id
            """,
            (RESOURCE_ID,),
        )

        transitions = rows(
            """
            SELECT *
            FROM status_transitions
            WHERE resource_id = ?
            ORDER BY id
            """,
            (RESOURCE_ID,),
        )

        events = {}

        # Сравниваем исходный STATUS_CHANGED
        # и первый HEARTBEAT.
        #
        # Новые HEARTBEAT после запуска контейнеров
        # являются нормальным поведением.
        for kind in ("STATUS_CHANGED", "HEARTBEAT"):

            event = one(
                """
                SELECT *
                FROM outbox_events
                WHERE resource_id = ?
                  AND event_type = ?
                ORDER BY created_at, event_id
                LIMIT 1
                """,
                (RESOURCE_ID, kind),
            )

            attempts = rows(
                """
                SELECT *
                FROM delivery_attempts
                WHERE event_id = ?
                ORDER BY attempt_number
                """,
                (event["event_id"],),
            )

            assert event["delivery_status"] == "SENT"
            assert event["attempts"] == 1

            assert len(attempts) == 1
            assert attempts[0]["http_status_code"] == 202

            payload = json.loads(
                event["payload_json"]
            )

            assert payload["event_id"] == event["event_id"]

            assert (
                payload["checked_at"]
                == state["last_checked_at"]
            )

            events[kind] = {
                "event": event,
                "attempts": attempts,
            }

        assert resource["active"] == 1
        assert state["current_status"] == "UP"

        assert len(configurations) == 1
        assert len(checks) == 1
        assert len(transitions) == 1

        integrity = conn.execute(
            "PRAGMA integrity_check"
        ).fetchone()[0]

        foreign_keys = conn.execute(
            "PRAGMA foreign_key_check"
        ).fetchall()

        assert integrity == "ok"
        assert not foreign_keys

        revision = conn.execute(
            "SELECT version_num FROM alembic_version"
        ).fetchone()[0]

        return {
            "resource": resource,
            "state": state,
            "configurations": configurations,
            "checks": checks,
            "transitions": transitions,
            "events": events,
            "revision": revision,
        }


def verify_preserved(before: dict, after: dict) -> None:
    """Проверяет неизменность сохранённых данных."""

    changed = [
        key
        for key in sorted(set(before) | set(after))
        if before.get(key) != after.get(key)
    ]

    if changed:
        raise AssertionError(
            "После пересоздания изменились данные: "
            + ", ".join(changed)
        )


def snapshot_main() -> int:
    """Выполняется внутри тестового контейнера."""

    if os.getenv("N30_E2E_ENABLED") != "true":
        raise RuntimeError(
            "Снятие снимка разрешено только для N30"
        )

    if os.getenv("MONITORING_DATABASE_URL") != (
        "sqlite:////data/monitoring.db"
    ):
        raise RuntimeError(
            "Используется неправильная база данных"
        )

    snapshot = read_snapshot(DATABASE)

    print(
        json.dumps(
            snapshot,
            ensure_ascii=False,
            sort_keys=True,
        )
    )

    return 0


def run_e2e() -> int:
    """Управляет отдельным тестовым Docker-проектом."""

    project = "tpu-n30-" + uuid4().hex[:8]

    image = f"tpu-monitoring:{project}"

    env = os.environ.copy()

    env["MONITORING_EVENT_POST_URL"] = "https://oko.example.invalid/api/v1/status/events"
    env["MONITORING_EVENT_TOKEN"] = "unused-in-mock"
    env["MONITORING_MOCK_EVENT_TOKEN"] = secrets.token_urlsafe(32)

    env["MONITORING_READ_TOKEN"] = ""
    env["MONITORING_TPU_SYNC_TOKEN"] = ""
    env["COMPOSE_PROFILES"] = ""

    with tempfile.TemporaryDirectory(
        prefix="tpu-n30-"
    ) as directory:

        temp = Path(directory)

        env_file = temp / "test.env"
        env_file.write_text("", encoding="utf-8")

        # Используем отдельный образ, чтобы не
        # перезаписывать тег основного проекта.
        overlay = temp / "compose.n30.yaml"

        overlay.write_text(
            "services:\n"
            + "".join(
                f"  {service}:\n"
                f"    image: {image}\n"
                for service in ("migrate", *SERVICES)
            ),
            encoding="utf-8",
        )

        prefix = [
            "docker",
            "compose",
            "--env-file",
            str(env_file),
            "-p",
            project,
            "-f",
            "compose.yaml",
            "-f",
            "compose.heartbeat.yaml",
            "-f",
            "compose.mock.yaml",
            "-f",
            str(overlay),
        ]

        def compose(
            *args: str,
            quiet: bool = False,
            timeout: int = 120,
        ) -> str:

            result = subprocess.run(
                [*prefix, *args],
                cwd=ROOT,
                env=env,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
            )

            if result.returncode != 0:

                print(result.stdout, flush=True)
                print(result.stderr, flush=True)

                raise RuntimeError(
                    "Ошибка Docker Compose: "
                    + " ".join(args)
                )

            if not quiet and result.stdout:
                print(
                    result.stdout.rstrip(),
                    flush=True,
                )

            return result.stdout.strip()

        def container_ids() -> dict:

            result = {}

            for service in SERVICES:
                container_id = compose(
                    "ps",
                    "-q",
                    service,
                    quiet=True,
                )

                if not container_id:
                    raise RuntimeError(
                        f"Контейнер {service} не найден"
                    )

                result[service] = container_id

            return result

        def snapshot() -> dict:

            raw = compose(
                "exec",
                "-T",
                "-e",
                "N30_E2E_ENABLED=true",
                "api",
                "python",
                "-m",
                "scripts.n30_docker_persistence",
                "--snapshot",
                quiet=True,
            )

            return json.loads(raw)

        completed = False
        image_built = False

        try:
            print(
                f"Тестовый проект: {project}",
                flush=True,
            )

            print(
                "1/6 Проверка Docker Compose",
                flush=True,
            )

            compose("config", "--quiet")

            print(
                "2/6 Сборка и запуск контейнеров",
                flush=True,
            )

            compose(
                "build",
                "migrate",
                timeout=600,
            )

            image_built = True

            compose(
                "up",
                "-d",
                "--no-build",
                *SERVICES,
                timeout=180,
            )

            print(
                "3/6 Выполнение N28",
                flush=True,
            )

            output = compose(
                "exec",
                "-T",
                "-e",
                "N28_E2E_ENABLED=true",
                "api",
                "python",
                "-m",
                "scripts.n28_docker_e2e",
                timeout=120,
            )

            assert "N28: SUCCESS" in output

            print(
                "4/6 Снимок SQLite до пересоздания",
                flush=True,
            )

            before = snapshot()

            old_containers = container_ids()

            print(
                "5/6 Пересоздание контейнеров",
                flush=True,
            )

            # ВАЖНО: здесь нет --volumes.
            # Том SQLite должен сохраниться.
            compose(
                "down",
                "--remove-orphans",
                "--timeout",
                "15",
            )

            compose(
                "up",
                "-d",
                "--no-build",
                *SERVICES,
                timeout=180,
            )

            new_containers = container_ids()

            for service in SERVICES:
                assert (
                    old_containers[service]
                    != new_containers[service]
                ), (
                    f"Контейнер {service} "
                    "не был пересоздан"
                )

            print(
                "PASS: контейнеры пересозданы",
                flush=True,
            )

            print(
                "6/6 Сравнение SQLite",
                flush=True,
            )

            after = snapshot()

            verify_preserved(before, after)

            print(
                "PASS: ресурс и конфигурация сохранены",
                flush=True,
            )

            print(
                "PASS: статус и история проверок сохранены",
                flush=True,
            )

            print(
                "PASS: STATUS_CHANGED и HEARTBEAT сохранены",
                flush=True,
            )

            print(
                "PASS: event_id, JSON и попытки доставки сохранены",
                flush=True,
            )

            print(
                "PASS: целостность SQLite подтверждена",
                flush=True,
            )

            completed = True

        except BaseException:

            print(
                "N30: ошибка, собираем диагностику",
                flush=True,
            )

            try:
                compose("ps", "-a")

                compose(
                    "logs",
                    "--no-color",
                    "--tail=100",
                )

            except Exception as exc:
                print(
                    f"Диагностика недоступна: {exc}",
                    flush=True,
                )

            raise

        finally:

            # Удаляем исключительно уникальный
            # тестовый проект N30.
            try:
                compose(
                    "down",
                    "--volumes",
                    "--remove-orphans",
                    "--timeout",
                    "15",
                )

            except Exception as exc:

                print(
                    f"Ошибка очистки проекта: {exc}",
                    flush=True,
                )

                if completed:
                    raise

            if image_built:
                subprocess.run(
                    ["docker", "image", "rm", image],
                    cwd=ROOT,
                    env=env,
                    check=False,
                )

        print("N30: SUCCESS", flush=True)

        return 0


def main() -> int:

    parser = argparse.ArgumentParser(
        description="N30 Docker SQLite persistence"
    )

    parser.add_argument(
        "--snapshot",
        action="store_true",
    )

    args = parser.parse_args()

    if args.snapshot:
        return snapshot_main()

    return run_e2e()


if __name__ == "__main__":
    raise SystemExit(main())
