"""Подготовка изолированного DEV-окружения. Нужна только стандартная библиотека."""
import argparse
import base64
import json
import os
import re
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


def targets(directory: Path, env: str, inventory: dict | None = None) -> None:
    """Адреса остаются в закрытом file_sd. Ожидаемые ряды не содержат адресов."""
    if env not in ("dev", "prod"):
        raise ValueError("Укажите dev или prod")
    if inventory is None:
        inventory = {}
    if not isinstance(inventory, dict) or inventory.keys() - {"nodes", "apps"}:
        raise ValueError("Ожидаются списки nodes и apps")
    jobs, nodes, apps = [], [], []
    expected = []

    def expect(job, **labels):
        expected.append({"record": "tpu:expected_target", "expr": "vector(1)",
                         "labels": {"env": env, "target_job": job, **labels}})

    expect("tpu-api")
    selectors = []
    for key, label, job, entries in (
        ("nodes", "host_id", "node", nodes), ("apps", "service_id", "app", apps),
    ):
        seen = set()
        for target in inventory.get(key, []):
            identifier = target[label]
            addresses = [target["address"], *target.get("replicas", [])]
            if job == "node" and len(addresses) > 1:
                raise ValueError("Для каждого узла требуется отдельный host_id")
            if not re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}", identifier) or identifier in seen:
                raise ValueError(f"Некорректный или повторный {label}")
            if any(not re.fullmatch(r"[a-zA-Z0-9_.-]+:[1-9][0-9]{0,4}", addr)
                   or int(addr.split(":")[1]) > 65535 for addr in addresses):
                raise ValueError("Ожидается адрес узла с портом, без параметров и секретов")
            if (len(set(addresses)) != len(addresses)
                    or any(set(addresses).intersection(t["targets"]) for t in entries)):
                raise ValueError("Цель указана дважды")
            seen.add(identifier)
            entries.append({"targets": addresses, "labels": {"env": env, label: identifier}})
            expect(job, **{label: identifier})
            if job == "node":
                # Не суммируем виртуальные интерфейсы с физическими и разделы с диском.
                for field, series, suffix in (
                    ("disks", "disk_(read_bytes|written_bytes)_total", ";"),
                    ("interfaces", "network_(receive|transmit)_bytes_total", ";"),
                    ("mounts", "filesystem_(avail|size)_bytes", None),
                ):
                    choices = target[field]
                    if not isinstance(choices, list) or not choices or "lo" in choices:
                        raise ValueError(f"Нужен явный список {field} без loopback")
                    for choice in choices:
                        if not re.fullmatch(r"[a-zA-Z0-9_./-]+", choice):
                            raise ValueError(f"Некорректное имя в {field}")
                    pattern = "(" + "|".join(x.replace(".", "[.]") for x in choices) + ")"
                    match = ".*;" + pattern if suffix is None else pattern + suffix
                    safe_id = identifier.replace(".", "[.]")
                    selectors.append(f"node_{series};{safe_id};{match}")
    selectors.append("node_(cpu_seconds_total|load(1|5|15)|memory_Mem(Total|Available)_bytes);.*")
    jobs.append({
        "job_name": "node",
        "file_sd_configs": [{"files": ["/etc/prometheus/targets/nodes.json"]}],
        "metric_relabel_configs": [{
            "source_labels": ["__name__", "host_id", "device", "mountpoint"],
            "action": "keep", "regex": "|".join(selectors),
        }],
    })
    if apps:
        jobs.append({
            "job_name": "app",
            "file_sd_configs": [{"files": ["/etc/prometheus/targets/apps.json"]}],
            "metric_relabel_configs": [
                {"source_labels": ["__name__", "traffic", "code"],
                 "action": "keep", "regex": "http_requests_total;user;[1-5][0-9]{2}"},
                {"action": "labelkeep", "regex": "__name__|env|job|instance|service_id|traffic|code"},
            ],
        })
    directory.mkdir(exist_ok=True, parents=True)
    directory.chmod(0o755)  # внутри каталога 0700, доступен только через bind mount
    write_json(directory / "api.json", [{"targets": ["api:8000"], "labels": {"env": env}}])
    write_json(directory / "nodes.json", nodes)
    write_json(directory / "apps.json", apps)
    write_json(directory / "jobs.yml", {"scrape_configs": jobs})
    write_json(directory / "expected.yml", {"groups": [{"name": "tpu-expected", "rules": expected}]})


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
        "MONITORING_MOCK_CONTROL_ENABLED": "true",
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
    inventory = {"nodes": [{
        "host_id": "web-01", "address": "node-exporter:9100", "interfaces": ["eth0"],
        "disks": ["vda", "sda", "nvme0n1"], "mounts": ["/"],
    }]} if profile == "pilot" else {}
    targets(root / "targets", settings["MONITORING_TPU_ENVIRONMENT"], inventory)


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
    parser.add_argument("action", choices=["prepare", "viewer", "targets"])
    parser.add_argument("profile", choices=["pilot", "load-on", "load-off", "external"])
    parser.add_argument("--inventory", type=Path)
    args = parser.parse_args()
    root = Path(".observe") / args.profile
    if args.action == "targets":
        if args.profile != "external" or not args.inventory:
            parser.error("Для внешних узлов укажите external --inventory <закрытый JSON>")
        root.mkdir(mode=0o700, exist_ok=True, parents=True)
        targets(root / "targets", os.environ["MONITORING_TPU_ENVIRONMENT"],
                json.loads(args.inventory.read_text(encoding="utf-8")))
        return
    if args.profile == "external":
        parser.error("Это действие доступно только для DEV")
    if args.action == "prepare":
        prepare(root, args.profile)
    else:
        ensure_viewer(root)


if __name__ == "__main__":
    main()
