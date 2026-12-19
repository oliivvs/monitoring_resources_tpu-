"""Сверка действующего DEV-стенда без печати секретов или ответов приложения."""
import argparse
import base64
import json
from pathlib import Path
import time
import urllib.error
import urllib.parse
import urllib.request

from scripts.observability_config import LocalOnly

DASHBOARDS = ("tpu-overview", "tpu-service", "tpu-hosts", "tpu-monitoring")
API = "http://127.0.0.1:18080"
GRAFANA = "http://127.0.0.1:3000/api"
CLIENT = urllib.request.build_opener(urllib.request.ProxyHandler({}), LocalOnly())


def _fetch(url: str, auth="", expected=200):
    request = urllib.request.Request(url, headers={"Authorization": auth} if auth else {})
    try:
        with CLIENT.open(request, timeout=6) as response:
            code, data = response.status, response.read()
    except urllib.error.HTTPError as exc:
        code, data = exc.code, b""
    if code in (502, 503, 504) or (code == 404 and "/dashboards/uid/" in url):
        raise ConnectionError("Сервис ещё не готов")
    if code != expected:
        raise RuntimeError(f"{urllib.parse.urlsplit(url).path} — HTTP {code}, ожидался {expected}")
    return data


def fetch(url: str, auth="", expected=200):
    # После старта контейнера API, источник данных и provisioning могут ещё загружаться.
    deadline = time.monotonic() + 60
    while True:
        try:
            return _fetch(url, auth, expected)
        except OSError as exc:
            if time.monotonic() >= deadline:
                raise RuntimeError("Не удалось дождаться готовности стенда") from exc
            time.sleep(2)


def verify(profile):
    root = Path(".observe") / profile / "secrets"

    def bearer(name):
        return "Bearer " + (root / name).read_text(encoding="ascii")

    fetch(API + "/health")
    fetch(API + "/api/v1/statuses", expected=401)
    items = json.loads(fetch(API + "/api/v1/statuses", bearer("read")))["items"]
    if not items or not all(len(item) == 7 for item in items):
        raise RuntimeError("Нарушен контракт чтения статусов")
    ids = {item["resource_id"] for item in items}
    if profile == "pilot" and ids != {"portal-http", "portal-tcp"}:
        raise RuntimeError("Проверьте импорт двух тестовых ресурсов")
    if profile == "load-off":
        fetch(API + "/metrics", expected=404)
        print("OK. API работает, сбор отключён")
        return
    for key in ("read", "mock", "sync", "event"):
        fetch(API + "/metrics", bearer(key), expected=401)
    data = fetch(API + "/metrics", bearer("metrics"))
    if b"tpu_snapshot_success 1" not in data:
        raise RuntimeError("Нет успешного снимка API")
    print(f"OK. Проверены доступ, разделение токенов и статусы {len(items)} ресурсов")
    viewer = "viewer:" + (root / "viewer").read_text(encoding="ascii")
    auth = "Basic " + base64.b64encode(viewer.encode()).decode()
    for uid in DASHBOARDS:
        page = json.loads(fetch(GRAFANA + "/dashboards/uid/" + uid, auth))
        if page["meta"]["canEdit"] or not page["dashboard"]["panels"]:
            raise RuntimeError(f"Проверьте права или содержимое {uid}")
    print("OK. Viewer читает все четыре панели без прав редактирования")

    def query(expression):
        params = urllib.parse.urlencode({"query": expression})
        result = json.loads(fetch(GRAFANA + "/datasources/proxy/uid/tpu-prom/api/v1/query?" + params, auth))
        return result["data"]["result"]

    checks = {
        'up{job="tpu-api",env="dev"} == 1': 1,
        'tpu_snapshot_success{env="dev"} == 1': 1,
        'tpu_last_check_timestamp_seconds{env="dev"}': len(ids),
    }
    if profile == "pilot":
        checks.update({
            'up{job="node",host_id="web-01"} == 1': 1,
            'tpu_service_resource_info{service_id="portal"}': 2,
            'tpu_service_host_info{service_id="portal",host_id="web-01"}': 1,
            'node_memory_MemTotal_bytes{host_id="web-01"}': 1,
            'node_filesystem_avail_bytes{host_id="web-01",mountpoint="/"}': 1,
        })
    for _ in range(24):
        missing = [name for name, count in checks.items() if len(query(name)) != count]
        if not missing:
            print("OK. Prometheus получает свежие проверки и данные всех включённых целей")
            return
        time.sleep(5)
    raise RuntimeError("Не подтвердились ряды " + ", ".join(missing))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", choices=["pilot", "load-on", "load-off"])
    verify(parser.parse_args().profile)
