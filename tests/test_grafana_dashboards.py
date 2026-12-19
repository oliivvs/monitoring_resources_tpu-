"""Проверка экспорта и запросов А5. Из корня проекта дополнительный прогон —

python tests/test_grafana_dashboards.py | docker run --rm -i --network none \
    --entrypoint /bin/promtool prom/prometheus:v3.5.1 test rules /dev/stdin
"""

import json
import re
from pathlib import Path

import yaml


FOLDER = Path(__file__).resolve().parents[1] / "ops/grafana/dashboards"
BOARDS = {path.stem: json.loads(path.read_text(encoding="utf-8")) for path in FOLDER.glob("*.json")}


def test_dashboards_match_generator():
    from scripts.render_dashboards import dashboards

    assert set(BOARDS) == {"tpu-overview", "tpu-service", "tpu-hosts", "tpu-monitoring"}
    assert {d["uid"]: d for d in dashboards()} == BOARDS


def test_navigation_and_layout():
    for uid, dashboard in BOARDS.items():
        assert "id" not in dashboard and not dashboard["editable"]
        assert dashboard["time"] == {"from": "now-6h", "to": "now"}
        assert dashboard["refresh"] == "30s" and dashboard["timezone"] == "Asia/Tomsk"
        assert [v["name"] for v in dashboard["templating"]["list"]] == [
            "env", "service_id", "resource_id", "host_id",
        ]
        assert {link["url"].split("/")[2] for link in dashboard["links"]
                if link["keepTime"] and link["includeVars"]} == set(BOARDS) - {uid}
        assert set(dashboard["timepicker"]["time_options"]) >= {"1h", "24h", "7d", "30d"}
        occupied = set()
        for panel in dashboard["panels"]:
            grid = panel["gridPos"]
            assert grid["x"] + grid["w"] <= 24
            for x in range(grid["x"], grid["x"] + grid["w"]):
                for y in range(grid["y"], grid["y"] + grid["h"]):
                    assert (x, y) not in occupied
                    occupied.add((x, y))
            assert panel["title"] and panel["fieldConfig"]["defaults"]["unit"]
            assert panel["datasource"] == {"type": "prometheus", "uid": "tpu-prom"}
            for target in panel["targets"]:
                assert target["legendFormat"] and 'env="$env"' in target["expr"]
                assert target["datasource"] == panel["datasource"]
            if panel["type"] in ("timeseries", "state-timeline"):
                assert not panel["fieldConfig"]["defaults"]["custom"]["spanNulls"]


def test_one_row_per_resource_and_links_keep_time():
    table = next(p for p in BOARDS["tpu-overview"]["panels"] if p["type"] == "table")
    join, sort, include, organize = table["transformations"]
    assert join["options"] == {"byField": "resource_id", "mode": "outerTabular"}
    assert sort["options"]["sort"] == [{"field": "Value #G", "desc": False}]
    assert organize["options"]["indexByName"]["service_id"] == 0
    assert organize["options"]["indexByName"]["resource_id"] == 1
    assert set(include["options"]["include"]["names"]) == {
        "service_id", "resource_id", "check_type",
        *("Value #" + t["refId"] for t in table["targets"] if t["refId"] != "G"),
    }
    links = [link for f in table["fieldConfig"]["overrides"] for prop in f["properties"]
             if prop["id"] == "links" for link in prop["value"]]
    assert any(link["url"].startswith("/d/tpu-service/") for link in links)
    for link in links:
        assert "from=${__from}&to=${__to}" in link["url"]
        assert "var-resource_id=" in link["url"] and "var-service_id=" in link["url"]


def test_node_lines_use_only_mapped_live_hosts():
    for panel in BOARDS["tpu-hosts"]["panels"]:
        if panel["type"] != "timeseries":
            continue
        for target in panel["targets"]:
            expr = target["expr"]
            assert 'host_id!=""' in expr and 'job="node"' in expr
            assert "and on(env,host_id)" in expr and "group_left" not in expr
            assert "tpu_service_host_info" in expr and "tpu_service_resource_info" in expr
            assert "{{host_id}}" in target["legendFormat"]


def expand(expr, **filters):
    return re.sub(r"\$\{([a-z_]+):regex\}", lambda m: filters.get(m[1], ".+"), expr.replace("$env", "dev"))


def promtool_tests():
    """Выражения берём из экспортов, а не из отдельной копии запросов."""
    expressions = {}
    for uid, board in BOARDS.items():
        for panel in board["panels"]:
            for target in panel["targets"]:
                expressions[uid, panel["id"], target["refId"]] = target["expr"]
        query = board["templating"]["list"][-1]["query"]
        expressions[uid, "hosts", "A"] = query.removeprefix("query_result(").removesuffix(")")

    def query(page, number, ref="A", **filters):
        return expand(expressions["tpu-" + page, number, ref], **filters)

    # Прогон на пустой БД проверяет синтаксис ВСЕХ запросов на настоящем Prometheus.
    syntax = [{"expr": f"({expand(expr)}) unless on() vector(1)", "eval_time": "1m", "exp_samples": []}
              for expr in expressions.values()]
    samples, cases = [], []

    def add(name, values, labels):
        samples.append({"series": f'{name}{{env="dev",{labels}}}', "values": values})

    def check(expr, expected):
        cases.append({"expr": expr, "eval_time": "1d",
                      "exp_samples": [{"labels": "{" + labels + "}", "value": value}
                                      for labels, value in expected.items()]})

    api = 'job="tpu-api"'
    add("up", "1 1", api)
    add("tpu_snapshot_success", "1 1", api)
    add("tpu_snapshot_timestamp_seconds", "0 86400", api)
    states = {}
    for rid, status, stamp, code in (("portal-http", "UP", 86390, 4), ("portal-tcp", "DOWN", 86390, 0),
                                     ("old", "UP", 86000, 1), ("unknown", "UNKNOWN", 86390, 3),
                                     ("new", "UNKNOWN", None, 2), ("disabled", "UP", 86000, 5)):
        key = f'resource_id="{rid}"'
        group = "portal" if rid.startswith("portal-") else "other"
        kind = "TCP" if rid.endswith("-tcp") else "HTTP"
        labels = f'{api},{key},check_type="{kind}"'
        states[key] = code
        add("tpu_service_resource_info", "1 1", f'{api},{key},service_id="{group}"')
        add("tpu_resource_active", "1 0" if rid == "disabled" else "1 1", labels)
        add("tpu_config_since_seconds", "0 86399" if rid == "new" else "0 0", labels)
        if stamp is not None:
            add("tpu_last_check_timestamp_seconds", f"0 {stamp}", labels)
        for value in ("UP", "DOWN", "UNKNOWN"):
            add("tpu_resource_status", f"0 {int(status == value)}", f'{labels},status="{value}"')
        if rid == "portal-http":
            add("tpu_checks", "0 20", labels + ',window="24h",result="ok"')
            add("tpu_checks", "0 2", labels + ',window="24h",result="error"')
            add("tpu_latency_seconds", "0.4 0.6", labels + ',quantile="0.95"')
        if rid == "unknown":
            add("tpu_estimated_missed_checks", "0 3", labels + ',window="1h"')

    http = 'resource_id="portal-http"'
    check("max by(resource_id) (" + query("service", 1) + ")", states)
    check("count by(resource_id) (" + query("overview", 5) + ")", dict.fromkeys(states, 1))
    ranks = dict.fromkeys(states, 3)
    ranks.update({'resource_id="portal-tcp"': 0, 'resource_id="old"': 1, 'resource_id="unknown"': 1})
    check(query("overview", 5, "G"), ranks)
    check(query("overview", 5, "H"), {http: 100 * 20 / 22})
    check("round(1000 * sum(" + query("service", 4) + "))", {"": 200})
    check("round(sum(" + query("service", 5) + "))", {"": 50})
    host = 'job="node",host_id="web-01"'
    for group in ("portal", "other"):
        add("tpu_service_host_info", "1 1", f'{api},service_id="{group}",host_id="web-01"')
    add("up", "1 1", host)
    add("node_memory_MemTotal_bytes", "16 16", host)
    add("node_memory_MemAvailable_bytes", "4 4", host)
    check("sum(" + query("hosts", 8) + ")", {"": 75})
    check("sum(" + query("hosts", 7, resource_id="portal-http") + ")", {"": 12})
    check(query("hosts", 7, service_id=""), {})
    check(query("hosts", 7, host_id=""), {})
    add("tpu:requests_per_second:rate5m", "0 30", 'service_id="portal"')
    add("tpu:errors_5xx_per_second:rate5m", "0 0.3", 'service_id="portal"')
    add("tpu:requests_per_second:rate5m", "0 0", 'service_id="other"')
    add("tpu:errors_5xx_per_second:rate5m", "0 0", 'service_id="other"')
    check("sum(" + query("service", 13, service_id="other") + ")", {"": 0})
    check("sum(" + query("service", 13, service_id="portal") + ")", {"": 30})
    check("sum(" + query("service", 14, service_id="other") + ")", {})
    check("sum(" + query("service", 14, service_id="portal") + ")", {"": 1})
    check(query("service", 12, service_id="missing"), {"": 0})
    return {"tests": [{"interval": "1m", "promql_expr_test": syntax},
                      {"interval": "1d", "input_series": samples, "promql_expr_test": cases}]}


if __name__ == "__main__":
    print(yaml.safe_dump(promtool_tests(), width=10000))
