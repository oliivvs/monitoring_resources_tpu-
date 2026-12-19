"""А5. Пересобрать панели после правок — python -m scripts.render_dashboards.

Grafana загружает готовые JSON из Git. Для генерации не нужны сервер,
токены, база данных или доступ к адресам наблюдаемых служб.
"""

import json
from pathlib import Path


OUTPUT = Path(__file__).resolve().parents[1] / "ops/grafana/dashboards"
SOURCE = {"type": "prometheus", "uid": "tpu-prom"}
PAGES = {
    "tpu-overview": "Обзор ресурсов",
    "tpu-service": "Карточка службы",
    "tpu-hosts": "Серверы",
    "tpu-monitoring": "Работа мониторинга",
}
PERIODS = {"1h": "1 ч", "6h": "6 ч", "24h": "Сутки", "7d": "7 дней", "30d": "30 дней"}
ENV = 'env="$env"'
# В PromQL сырые строки сохраняют экранирование точек в ID, которое
# подставляет форматтер Grafana :regex. Допустимые ID ограничены в А2.
SERVICE = ENV + ',service_id=~`${service_id:regex}`,service_id!=""'
RESOURCE = ENV + ',resource_id=~`${resource_id:regex}`,resource_id!=""'
HOST = ENV + ',host_id=~`${host_id:regex}`,host_id!=""'
API = ENV + ',job="tpu-api"'
NODE = HOST + ',job="node"'
PAIRS = f'tpu_service_resource_info{{{SERVICE},resource_id=~`${{resource_id:regex}}`,resource_id!=""}}'
HOST_PAIRS = f'tpu_service_host_info{{{SERVICE},host_id!=""}} and on(env,service_id) {PAIRS}'


def live(labels):
    # Обрываем линию в паузе сбора, даже если Prometheus ещё видит
    # предыдущую точку в пределах стандартного окна поиска.
    up = f"up{{{labels}}}"
    return f"({up} == 1 and time() - timestamp({up}) <= 60)"


FRESH = (
    f"({live(API)} and on(env) tpu_snapshot_success{{{API}}} == 1 "
    f"and on(env) time() - tpu_snapshot_timestamp_seconds{{{API}}} <= 90)"
)


def selected(expr):
    return f"(({expr}) and on(env,resource_id) {PAIRS} and on(env) {FRESH})"


def node(expr):
    # Семисоединение, а не умножение на число сайтов общей машины.
    return f"(({expr}) and on(env,host_id) ({HOST_PAIRS}) and on(env,host_id) {live(NODE)})"


def metric(name, extra=""):
    return "tpu_" + name + "{" + RESOURCE + ("," + extra if extra else "") + "}"


ACTIVE = metric("resource_active")
LAST = metric("last_check_timestamp_seconds")
AGE = f'(time() - ({LAST} or {metric("config_since_seconds")}))'
STALE = f"({AGE} > 300 and {ACTIVE} == 1)"
P95 = metric("latency_seconds", 'quantile="0.95"')
ERRORS = metric("checks", 'window="1h",result="error"')
MISSED = metric("estimated_missed_checks", 'window="1h"')
STATE_MAP = {
    0: ("DOWN", "red"),
    1: ("Данные устарели", "orange"),
    2: ("До первой проверки", "blue"),
    3: ("UNKNOWN", "yellow"),
    4: ("UP", "green"),
    5: ("Отключено", "dark-gray"),
}
# У версии без проверок в Н3 тоже установлен UNKNOWN. Начало ожидания
# определяем по effective_at, не подставляя результат предыдущей версии.
SERIES = " or ".join(
    metric("resource_status", f'status="{status}"') + f" * {value}"
    for status, value in (("UP", 4), ("UNKNOWN", 3), ("DOWN", 0))
)
STATE = (
    f"(({ACTIVE} == 0) + 5 or {STALE} * 0 + 1 or ({ACTIVE} unless {LAST}) * 0 + 2 "
    f"or sum without(status) ({SERIES}))"
)


def variable(name, title, query, *, multiple=True):
    return {
        "name": name, "label": title, "type": "query", "datasource": SOURCE,
        "query": query, "refresh": 2, "sort": 1, "multi": multiple,
        "includeAll": multiple, "allValue": ".+" if multiple else None,
        "current": {"text": "All", "value": "$__all"} if multiple else {},
    }


def variables():
    return [
        variable("env", "Окружение", 'label_values(up{job="tpu-api"}, env)', multiple=False),
        variable("service_id", "Группа", f"label_values(tpu_service_resource_info{{{ENV}}}, service_id)"),
        variable("resource_id", "Ресурс", f"label_values(tpu_service_resource_info{{{SERVICE}}}, resource_id)"),
        variable("host_id", "Узел", f"query_result(group by(host_id) ({HOST_PAIRS}))")
        | {"regex": '/host_id="([^"]+)"/'},
    ]


def dashboard(uid, *rows):
    panels = []
    y = 0
    for height, *row in rows:
        x = 0
        for panel in row:
            width = panel.pop("width", 24 // len(row))
            panel["gridPos"] = {"w": width, "h": height, "x": x, "y": y}
            panel["id"] = len(panels) + 1
            panels.append(panel)
            x += width
        y += height
    links = [
        {"type": "link", "title": title, "url": f"/d/{other}/tpu",
         "includeVars": True, "keepTime": True, "targetBlank": False}
        for other, title in PAGES.items() if other != uid
    ]
    links.extend(
        {"type": "link", "title": title, "url": f"/d/{uid}/tpu?from=now-{period}&to=now",
         "includeVars": True, "keepTime": False, "targetBlank": False}
        for period, title in PERIODS.items()
    )
    return {
        "schemaVersion": 41, "uid": uid, "title": PAGES[uid], "tags": ["ТПУ"],
        "editable": False, "timezone": "Asia/Tomsk", "refresh": "30s",
        "time": {"from": "now-6h", "to": "now"}, "timepicker": {"time_options": list(PERIODS)},
        "links": links, "templating": {"list": variables()}, "panels": panels,
    }


def colors(mapping):
    return [{"type": "value", "options": {
        str(k): {"text": name, "color": color, "index": i}
        for i, (k, (name, color)) in enumerate(mapping.items())
    }}]


def field(name, **properties):
    return {
        "matcher": {"id": "byName", "options": name},
        "properties": [{"id": key.replace("__", "."), "value": value} for key, value in properties.items()],
    }


def panel(kind, title, unit, *queries, note="", overrides=(), mapping=None, no_value="—", **options):
    table = kind == "table"
    instant = table or kind in {"stat", "bargauge"}
    targets = [
        {"refId": chr(65 + i), "datasource": SOURCE, "expr": expr, "legendFormat": legend,
         "instant": instant, "range": not instant, "format": "table" if table else "time_series"}
        for i, (expr, legend) in enumerate(queries)
    ]
    defaults = {"unit": unit, "noValue": no_value, "mappings": colors(mapping) if mapping else []}
    if kind == "timeseries":
        defaults["custom"] = {"spanNulls": False, "lineWidth": 2, "fillOpacity": 7}
        options.update(legend={"showLegend": True, "displayMode": "list", "placement": "bottom"},
                       tooltip={"mode": "multi"})
    if kind == "stat":
        options.update(reduceOptions={"calcs": ["last"], "values": False}, textMode="value_and_name",
                       colorMode="value" if mapping else "none", graphMode="none")
    if kind == "bargauge":
        defaults["links"] = [{
            "title": PAGES["tpu-service"],
            "url": "/d/tpu-service/tpu?${env:queryparam}&${service_id:queryparam}"
                   "&var-resource_id=${__field.labels.resource_id:percentencode}&from=${__from}&to=${__to}",
        }]
    return {
        "type": kind, "title": title, "description": note, "datasource": SOURCE,
        "fieldConfig": {"defaults": defaults, "overrides": list(overrides)},
        "options": options, "targets": targets, "interval": "30s",
    }


def line(title, unit, *queries, **kwargs):
    return panel("timeseries", title, unit, *queries, **kwargs)


def stat(title, unit, expr, legend, **kwargs):
    return panel("stat", title, unit, (expr, legend), **kwargs)


def table(title, queries, columns, *, note="", transforms=(), sort_by=()):
    p = panel("table", title, "none", *queries, note=note, sortBy=list(sort_by),
              overrides=[field(name, displayName=label, **props) for name, label, props in columns])
    p["transformations"] = [
        *transforms,
        {"id": "filterFieldsByName", "options": {"include": {"names": [c[0] for c in columns]}}},
        {"id": "organize", "options": {"indexByName": {c[0]: i for i, c in enumerate(columns)}}},
    ]
    return p


def detail_link(destination):
    # Индексы первых двух колонок закреплены преобразованием organize.
    return {
        "title": PAGES[destination],
        "url": f"/d/{destination}/tpu?" + "${env:queryparam}&var-service_id=${__data.fields[0]:percentencode}"
               "&var-resource_id=${__data.fields[1]:percentencode}&from=${__from}&to=${__to}",
    }


def resources_table():
    ok = metric("checks", 'window="24h",result="ok"')
    total = metric("checks", 'window="24h"')
    success = f"100 * sum by(resource_id) ({selected(ok)}) / (sum by(resource_id) ({selected(total)}) > 0)"
    # Сортируем по рангу, затем удаляем служебную колонку. Пользователь
    # видит подтверждённый статус даже при замедлении и пропусках проверок.
    down = metric("resource_status", 'status="DOWN"')
    http = metric("latency_seconds", 'quantile="0.95",check_type="HTTP"')
    tcp = metric("latency_seconds", 'quantile="0.95",check_type="TCP"')
    rank = (
        f"((({down} == 1) and on(resource_id) {ACTIVE} == 1 and on(resource_id) {AGE} <= 300) * 0 "
        f"or on(resource_id) ({STALE} or on(resource_id) {MISSED} > 0) * 0 + 1 "
        f"or on(resource_id) (({http} > 2 or {tcp} > 0.5) and on(resource_id) {ACTIVE} == 1) * 0 + 2 "
        f"or on(resource_id) {ACTIVE} * 0 + 3)"
    )
    queries = [
        (f"{selected(STATE)} * on(env,resource_id) group_left(service_id) {PAIRS}", "{{resource_id}}"),
        *[(f"max by(resource_id) ({selected(expr)})", "{{resource_id}}") for expr in
          (f"time() - {LAST}", metric("http_status_code"), metric("check_duration_seconds"), P95, MISSED, rank)],
        (success, "{{resource_id}}"),
    ]
    columns = [
        ("service_id", "Группа", {"links": [detail_link("tpu-hosts")]}),
        ("resource_id", "Ресурс", {"links": [detail_link("tpu-service")]}),
        ("check_type", "Тип", {"custom__width": 78}),
        ("Value #A", "Состояние", {"mappings": colors(STATE_MAP), "custom__cellOptions": {"type": "color-text"}}),
        ("Value #B", "Возраст", {"unit": "s", "decimals": 0}),
        ("Value #C", "HTTP", {"custom__width": 78, "decimals": 0}),
        ("Value #D", "Ответ", {"unit": "s"}),
        ("Value #H", "Успех за сутки", {"unit": "percent", "noValue": "Нет проверок", "decimals": 2}),
        ("Value #E", "p95 за час", {"unit": "s"}),
        ("Value #F", "Пропуски за час", {"decimals": 0}),
    ]
    return table(
        "Проверяемые ресурсы", queries, columns,
        note="Нажмите на ресурс, чтобы открыть карточку, или на группу, чтобы увидеть серверы. Доля успехов учитывает "
             "только завершённые проверки. Пропуски оценочные. Для p95 нужно 20 успешных замеров.",
        transforms=[
            {"id": "joinByField", "options": {"byField": "resource_id", "mode": "outerTabular"}},
            {"id": "sortBy", "options": {"sort": [{"field": "Value #G", "desc": False}]}},
        ],
    )


def overview():
    slower = f"topk(10, ({selected(P95)} - {P95} offset 1d) > 0)"
    failures = f"topk(10, {selected(ERRORS)} > 0)"
    return dashboard(
        "tpu-overview",
        (4,
         stat("Ресурсов в выборке", "short", f"count({selected(ACTIVE)})", "Все"),
         stat("Подтверждённые отказы", "short", f"sum({selected(STATE)} == bool 0)", "DOWN"),
         stat("Данные устарели", "short", f"sum({selected(STATE)} == bool 1)", "Более 5 минут"),
         stat("Пропуски за час", "short", f"sum({selected(MISSED)})", "Оценка")),
        (11, resources_table()),
        (8, *[
            panel("bargauge", title, unit, (f"sort_desc({expr})", "{{resource_id}}"),
                  orientation="horizontal", displayMode="gradient", note=note,
                  reduceOptions={"calcs": ["last"], "values": False})
            for title, unit, expr, note in (
                ("Рост p95 ко вчерашнему часу", "s", slower, "Для каждого часа нужны 20 успешных замеров."),
                ("Больше всего ошибок за час", "short", failures, "Число принятых неуспешных проверок."),
            )
        ]),
    )


def traffic():
    scope = f"and on(env,service_id) {PAIRS}"
    requests = f"(tpu:requests_per_second:rate5m{{{SERVICE}}} {scope})"
    errors = f"(tpu:errors_5xx_per_second:rate5m{{{SERVICE}}} {scope})"
    return (
        7,
        stat("Данные приложения", "short", f"count({requests}) or vector(0)", "Групп с данными",
             mapping={0: ("Нет данных приложения", "dark-gray")},
             note="Показания прокси или приложения. Служебные проверки не входят в трафик."),
        line("Запросы в секунду", "reqps", (requests, "{{service_id}}")),
        line("Доля ответов 5xx", "percent", (f"100 * {errors} / ({requests} > 0)", "{{service_id}}"),
             note="При нулевом потоке доля ошибок не рассчитывается."),
    )


def service():
    p95 = selected(P95)
    comparison = [(p95, "{{resource_id}} · сейчас")]
    for period, label in (("1d", "вчера"), ("7d", "неделю назад")):
        comparison.append((f"({P95} offset {period}) and {p95}", "{{resource_id}} · " + label))
    baseline = f"({P95} offset 1d)"
    change = f"({p95} - {baseline})"
    timeline = panel(
        "state-timeline", "Подтверждённый статус", "none", (selected(STATE), "{{resource_id}}"),
        mapping=STATE_MAP, mergeValues=True, showValue="auto", rowHeight=0.85,
        legend={"showLegend": True, "displayMode": "list", "placement": "bottom"},
        note="До первого замера отсчёт идёт с начала версии. После пяти минут без проверок данные устаревают.",
    )
    timeline["fieldConfig"]["defaults"]["custom"] = {"spanNulls": False}
    return dashboard(
        "tpu-service",
        (5, timeline),
        (5,
         stat("Последняя проба", "none",
              selected(f'{metric("last_check_success")} and {ACTIVE} == 1 and {AGE} <= 300'), "{{resource_id}}",
              mapping={0: ("Ошибка", "orange"), 1: ("Успех", "green")}),
         stat("Возраст пробы", "s", selected(f"time() - {LAST}"), "{{resource_id}}"),
         stat("Изменение p95 за сутки", "s", change, "{{resource_id}}"),
         stat("Рост p95 за сутки", "percent", f"100 * {change} / ({baseline} > 0)", "{{resource_id}}")),
        (8,
         line("Время ответа по фазам", "s",
              (selected(metric("check_duration_seconds")), "{{resource_id}} · полное"),
              (selected(metric("http_headers_seconds")), "{{resource_id}} · заголовки HTTP"),
              (selected(metric("tcp_connect_seconds")), "{{resource_id}} · соединение TCP")),
         line("Медиана и p95 за час", "s",
              (selected(metric("latency_seconds", 'quantile="0.50"')), "{{resource_id}} · p50"),
              (p95, "{{resource_id}} · p95"))),
        (8,
         line("Сравнение p95 по дням", "s", *comparison,
              note="Часовые окна с 20 и более успешными замерами. Прошлые периоды показаны при наличии текущего."),
         line("Ошибки за час по причинам", "short",
              (selected(metric("check_errors", 'window="1h"')), "{{resource_id}} · {{reason}}"))),
        (7,
         line("Завершённые проверки за час", "short",
              (selected(metric("checks", 'window="1h"')), "{{resource_id}} · {{result}}")),
         line("Оценка пропущенных проверок за час", "short", (selected(MISSED), "{{resource_id}}"),
              note="Расчёт по полным интервалам активной версии. Для оценки времени простоя не применяется.")),
        traffic(),
    )


def hosts():
    # Разрешённые устройства и точки монтирования выбираются в задании
    # node. Разные диски и интерфейсы показываем отдельными линиями.
    host = "{{host_id}}"
    pairs = f'group by(env,host_id) (({HOST_PAIRS}) and on(env,host_id) tpu_service_host_info{{{HOST}}})'
    linked = f"((count({pairs}) or vector(0)) and on() {FRESH}) or vector(-1)"
    idle = f'node_cpu_seconds_total{{{NODE},mode="idle"}}'
    total = f'node_memory_MemTotal_bytes{{{NODE}}}'
    available = f'node_memory_MemAvailable_bytes{{{NODE}}}'
    free = f'node_filesystem_avail_bytes{{{NODE},mountpoint!=""}}'
    size = f'node_filesystem_size_bytes{{{NODE},mountpoint!=""}}'

    def cpu_seconds(mode):
        counter = f'node_cpu_seconds_total{{{NODE},mode="{mode}"}}'
        return node(f"sum by(env,host_id) (increase({counter}[5m]))")

    return dashboard(
        "tpu-hosts",
        (4,
         stat("Узлы выбранных служб", "short", linked, "Узлов",
              mapping={0: ("У группы нет связанных узлов в выборке", "dark-gray"),
                       -1: ("Снимок API недоступен", "orange")},
              note="Список узлов определяется группой и выбранными ресурсами. "
                   "Общий сервер учитывается один раз. Разрыв на графике означает отсутствие измерений."),
         stat("Состояние экспортёра", "none",
              f"(up{{{NODE}}} and time() - timestamp(up{{{NODE}}}) <= 60 and on(env,host_id) ({pairs})) "
              f"or on(env,host_id) (0 * ({pairs}))", host,
              mapping={0: ("Нет телеметрии", "orange"), 1: ("Доступен", "green")})),
        (8,
         line("Загрузка процессора", "percent",
              (node(f"100 * (1 - avg by(env,host_id) (rate({idle}[5m])))"), host)),
         line("Процессорное время за 5 минут", "s",
              (cpu_seconds("user"), host + " · пользователь"), (cpu_seconds("system"), host + " · ядро"))),
        (8,
         line("Средняя нагрузка", "short", *[
             (node(f"node_load{period}{{{NODE}}}"), host + f" · {period} мин")
             for period in (1, 5, 15)
         ]),
         line("Нагрузка на ядро за 5 минут", "short",
              (node(f"node_load5{{{NODE}}} / on(env,host_id) count by(env,host_id) ({idle})"), host))),
        (8,
         line("Оперативная память", "bytes",
              (node(f"{total} - {available}"), host + " · занято"), (node(available), host + " · доступно")),
         line("Занятая память", "percent", (node(f"100 * ({total} - {available}) / ({total} > 0)"), host))),
        (8,
         line("Свободное место", "bytes", (node(free), host + " · {{mountpoint}}")),
         line("Доля свободного места", "percent",
              (node(f"100 * {free} / ({size} > 0)"), host + " · {{mountpoint}}"))),
        (8,
         line("Дисковый ввод и вывод", "Bps", *[
             (node(f'rate(node_disk_{code}_bytes_total{{{NODE},device!=""}}[5m])'),
              host + " · {{device}} · " + label)
             for code, label in (("read", "чтение"), ("written", "запись"))
         ]),
         line("Сетевой трафик", "Bps", *[
             (node(f'rate(node_network_{code}_bytes_total{{{NODE},device!="lo"}}[5m])'),
              host + " · {{device}} · " + label)
             for code, label in (("receive", "приём"), ("transmit", "передача"))
         ])),
    )


def monitoring():
    snapshot_age = f"time() - tpu_snapshot_timestamp_seconds{{{API}}}"
    state = f"(tpu_snapshot_success{{{API}}} and on(env) {FRESH}) or on() vector(0)"
    targets = f'up{{{ENV},job=~"tpu-api|node|app"}}'
    queue = f'tpu_outbox_events{{{API},delivery_status=~"FAILED|PENDING"}} and on(env) {FRESH}'
    pending = f"tpu_outbox_oldest_pending_seconds{{{API}}} and on(env) {FRESH}"
    alerts = table(
        "Активные предупреждения Prometheus",
        [(f'ALERTS{{{ENV},alertstate="firing"}}', "{{alertname}}")],
        [("severity", "Уровень", {"mappings": colors({"critical": ("Критический", "red"),
                                                     "warning": ("Внимание", "orange")}),
                                  "custom__cellOptions": {"type": "color-text"}}),
         ("alertname", "Правило", {}), ("target_job", "Задание", {}), ("service_id", "Группа", {}),
         ("resource_id", "Ресурс", {}),
         ("host_id", "Сервер", {}), ("mountpoint", "Раздел", {}), ("component", "Компонент", {})],
        note="Список по всему окружению. Остальные фильтры не скрывают системные предупреждения.",
    )
    return dashboard(
        "tpu-monitoring",
        (5,
         stat("Сборщик метрик", "none", state, "API",
              mapping={0: ("Нет свежих данных", "orange"), 1: ("Снимок готов", "green")}),
         stat("Возраст снимка", "s", snapshot_age, "Последний успешный"),
         stat("Просроченные ресурсы", "short", f"sum({selected(STATE)} == bool 1)", "Более 5 минут"),
         stat("Старейшее событие в очереди", "s", pending, "PENDING")),
        (8, alerts),
        (8,
         line("Доступность целей", "none", (f"{targets} and time() - timestamp({targets}) <= 60",
              "{{job}} {{host_id}} {{service_id}}"), mapping={0: ("Нет связи", "red"), 1: ("Доступна", "green")}),
         line("Время чтения SQLite", "s", (f"tpu_snapshot_read_seconds{{{API}}}", "{{job}}"))),
        (7,
         line("События в очереди", "short", (queue, "{{delivery_status}}")),
         line("Ожидание доставки старейшего события", "s", (pending, "PENDING"))),
    )


def dashboards():
    return [overview(), service(), hosts(), monitoring()]


if __name__ == "__main__":
    OUTPUT.mkdir(parents=True, exist_ok=True)
    for board in dashboards():
        (OUTPUT / (board["uid"] + ".json")).write_text(
            json.dumps(board, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )
