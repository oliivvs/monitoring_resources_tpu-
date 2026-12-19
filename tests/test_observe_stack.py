import json
from pathlib import Path

import pytest
import yaml

from scripts.observability_config import prepare, targets


def test_dev_secrets_and_targets(tmp_path):
    root = tmp_path / "pilot"
    prepare(root, "pilot")
    files = {p.name: p.read_text() for p in (root / "secrets").iterdir()}
    assert len(set(files.values())) == len(files) == 7
    assert (root / "secrets").stat().st_mode & 0o077 == 0
    assert (root / "dev.env").stat().st_mode & 0o077 == 0
    assert files["metrics"] not in (root / "dev.env").read_text()
    prepare(root, "pilot")
    assert files == {p.name: p.read_text() for p in (root / "secrets").iterdir()}
    assert json.loads((root / "targets/api.json").read_text())[0]["labels"] == {"env": "dev"}
    with pytest.raises(ValueError):
        targets(root / "targets", "unknown")
    (root / "secrets/read").write_text(files["mock"])
    with pytest.raises(ValueError):
        prepare(root, "pilot")


def test_deployment_stays_internal():
    stack = yaml.safe_load(Path("compose.observability.yaml").read_text())
    prom = stack["services"]["prometheus"]
    grafana = stack["services"]["grafana"]
    assert "ports" not in prom
    assert "--storage.tsdb.retention.time=30d" in prom["command"]
    assert grafana["ports"] == ["127.0.0.1:3000:3000"]
    assert grafana["environment"]["GF_AUTH_ANONYMOUS_ENABLED"] == "false"
    assert not any("monitoring-data" in v for v in grafana["volumes"])
    assert stack["services"]["demo-scheduler"]["profiles"] == ["demo"]
    assert "prometheus" not in yaml.safe_load(Path("compose.yaml").read_text())["services"]
    config = yaml.safe_load(Path("ops/prometheus/prometheus.yml").read_text())
    assert config["global"] == dict(scrape_interval="30s", scrape_timeout="5s", evaluation_interval="30s")
    job = config["scrape_configs"][0]
    assert job["authorization"]["credentials_file"] == "/run/secrets/tpu_metrics_token"
    ds = yaml.safe_load(Path("ops/grafana/provisioning/datasources/prometheus.yaml").read_text())
    assert ds["datasources"][0]["uid"] == "tpu-prom"
    assert not ds["datasources"][0]["editable"]


def test_node_and_optional_application_are_explicit(tmp_path):
    prepare(tmp_path, "pilot")
    directory = tmp_path / "targets"
    jobs = json.loads((directory / "jobs.yml").read_text())["scrape_configs"]
    assert [job["job_name"] for job in jobs] == ["node"]
    import re
    devices = jobs[0]["metric_relabel_configs"][0]["regex"]
    assert re.fullmatch(devices, "node_network_receive_bytes_total;web-01;eth0;")
    assert not re.fullmatch(devices, "node_network_receive_bytes_total;web-01;lo;")
    assert re.fullmatch(devices, "node_filesystem_avail_bytes;web-01;overlay;/")
    assert not re.fullmatch(devices, "node_filesystem_avail_bytes;web-01;overlay;/tmp")
    app = {"service_id": "portal", "address": "app.example.invalid:9101"}
    targets(directory, "prod", {"apps": [app]})
    assert json.loads((directory / "apps.json").read_text())[0]["labels"]["env"] == "prod"
    assert "app.example.invalid" not in (directory / "expected.yml").read_text()
    for bad in ([app, app], [dict(app, address="url.invalid:1/sensitive")]):
        with pytest.raises(ValueError):
            targets(directory, "dev", {"apps": bad})
    compose = yaml.safe_load(Path("compose.observability.yaml").read_text())
    assert "ports" not in compose["services"]["node-exporter"]
    assert "volumes" not in compose["services"]["node-exporter"]
