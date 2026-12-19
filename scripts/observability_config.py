"""Подготовка изолированного DEV-окружения. Нужна только стандартная библиотека."""
import argparse
import base64
import json
import os
from pathlib import Path
import secrets
import time
import urllib.error
import urllib.request


def write_json(path: Path, value) -> None:
    # Prometheus file_sd наблюдает каталог. Публикуем готовый файл целиком.
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp.chmod(0o644)
    tmp.replace(path)


def targets(directory: Path, env: str) -> None:
    if env not in ("dev", "prod"):
        raise ValueError("Укажите dev или prod")
    directory.mkdir(exist_ok=True, parents=True)
    directory.chmod(0o755)  # внутри каталога 0700, доступен только через bind mount
    write_json(directory / "api.json", [{"targets": ["api:8000"], "labels": {"env": env}}])
    write_json(directory / "nodes.json", [])
    write_json(directory / "expected.yml", {"groups": [{
        "name": "tpu-expected",
        "rules": [{"record": "tpu:expected_target", "expr": "vector(1)",
                   "labels": {"env": env, "target_job": "tpu-api"}}],
    }]})


def prepare(root: Path, profile: str) -> None:
    if profile not in ("pilot", "load-on", "load-off"):
        raise ValueError("Неизвестный профиль стенда")
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    root.chmod(0o700)
    directory = root / "secrets"
    directory.mkdir(exist_ok=True, mode=0o700)
    directory.chmod(0o700)
    values = {}
    for name in ("metrics", "grafana_admin", "viewer", "read", "mock", "event", "sync"):
        path = directory / name
        if not path.exists():
            with path.open("x", encoding="ascii") as stream:
                stream.write(secrets.token_hex(32))
        # Файлы монтируются по одному разным UID, родитель 0700 остаётся на хосте.
        path.chmod(0o444 if name in ("metrics", "grafana_admin") else 0o600)
        token = path.read_text(encoding="ascii")
        if len(token) != 64 or not all(c in "0123456789abcdef" for c in token):
            raise ValueError("Неверный формат локального секрета")
        values[name] = token
    if len(set(values.values())) != len(values):
        raise ValueError("У каждого сервиса должен быть отдельный секрет")
    registry = "observability.yaml" if profile == "pilot" else "observability.empty.yaml"
    settings = {
        "MONITORING_TPU_ENVIRONMENT": "dev",
        "MONITORING_EVENT_POST_URL": "https://oko.example.invalid/api/v1/status/events",
        "MONITORING_EVENT_TOKEN": values["event"],
        "MONITORING_MOCK_EVENT_TOKEN": values["mock"],
        "MONITORING_READ_TOKEN": values["read"],
        "MONITORING_TPU_SYNC_TOKEN": values["sync"],
        "MONITORING_METRICS_ENABLED": str(profile != "load-off").lower(),
        "MONITORING_OBSERVABILITY_FILE": f"config/{registry}",
    }
    config = root / "dev.env"
    config.touch(mode=0o600)
    config.chmod(0o600)
    config.write_text("".join(f"{k}={v}\n" for k, v in settings.items()), encoding="ascii")
    targets(root / "targets", settings["MONITORING_TPU_ENVIRONMENT"])


class LocalOnly(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def ensure_viewer(root: Path) -> None:
    # Никогда не посылаем учётные данные через прокси либо перенаправления.
    client = urllib.request.build_opener(urllib.request.ProxyHandler({}), LocalOnly())
    url = "http://127.0.0.1:3000/api/"
    for _ in range(60):
        try:
            with client.open(url + "health", timeout=2) as response:
                if json.load(response).get("database") == "ok":
                    break
        except (OSError, ValueError):
            pass
        time.sleep(1)
    else:
        raise RuntimeError("Grafana не готова. Проверьте логи стенда")
    admin = (root / "secrets/grafana_admin").read_text()
    password = (root / "secrets/viewer").read_text()

    def call(route, user, secret, data=None):
        auth = base64.b64encode(f"{user}:{secret}".encode()).decode()
        request = urllib.request.Request(url + route,
            data=json.dumps(data).encode() if data else None,
            headers={"Authorization": "Basic " + auth, "Content-Type": "application/json"})
        with client.open(request, timeout=5) as response:
            return json.load(response)

    try:
        call("users/lookup?loginOrEmail=viewer", "admin", admin)
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise
        call("admin/users", "admin", admin,
             {"login": "viewer", "email": "viewer@example.invalid", "name": "ТПУ", "password": password})
    if not any(o["role"] == "Viewer" and o["orgId"] == 1 for o in call("user/orgs", "viewer", password)):
        raise RuntimeError("Не подтверждена роль Viewer")


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["prepare", "viewer"])
    parser.add_argument("profile", choices=["pilot", "load-on", "load-off"])
    args = parser.parse_args()
    root = Path(".observe") / args.profile
    if args.action == "prepare":
        prepare(root, args.profile)
    else:
        ensure_viewer(root)


if __name__ == "__main__":
    main()
