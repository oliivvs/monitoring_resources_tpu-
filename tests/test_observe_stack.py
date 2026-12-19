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
