"""Итоговая конфигурация Sender для ОКО и локального Mock API без запуска контейнеров."""

import json
import os
import subprocess
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
OKO_URL = "https://oko.example/api/v1/status/events"
OKO_TOKEN = "test-oko-only"
MOCK_TOKEN = "test-mock-only"


@pytest.fixture(scope="module", autouse=True)
def compose_cli():
    try:
        subprocess.run(["docker", "compose", "version"], check=True, timeout=15)
    except (FileNotFoundError, subprocess.CalledProcessError):
        pytest.skip("Для проверки итоговой конфигурации нужен Docker Compose")


def render(tmp_path, *, mock=False, profile="", **variables):
    env_file = tmp_path / "sender.env"
    env_file.write_text(profile, encoding="utf-8")
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.upper().startswith(("MONITORING_", "COMPOSE_", "ORACLE_LAB_", "OKO_"))
    }
    env.update(variables)
    command = ["docker", "compose", "--env-file", str(env_file)]
    command.extend(["-f", str(ROOT / "compose.yaml")])
    command.extend(["-f", str(ROOT / "compose.heartbeat.yaml")])
    if mock:
        command.extend(["-f", str(ROOT / "compose.mock.yaml")])
    return subprocess.run(
        [*command, "config", "--format", "json"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )


def test_tpu_profile_requires_a_secret_and_passes_it_only_to_sender(tmp_path):
    template = (ROOT / "examples/oko.env.example").read_text(encoding="utf-8")
    assert "\nOKO_MONITORING_EVENT_TOKEN=\n" in template
    assert render(tmp_path, profile=template).returncode != 0

    profile = template.replace("OKO_MONITORING_EVENT_TOKEN=\n", f"OKO_MONITORING_EVENT_TOKEN={OKO_TOKEN}\n")
    result = render(tmp_path, profile=profile)
    assert result.returncode == 0, result.stderr
    services = json.loads(result.stdout)["services"]
    sender = services.pop("sender")["environment"]
    assert sender["MONITORING_EVENT_POST_URL"] == "https://oko.red.tpu.ru/api/v1/status/events"
    assert sender["MONITORING_EVENT_TOKEN"] == OKO_TOKEN
    assert "OKO_MONITORING_EVENT_TOKEN" not in sender
    assert OKO_TOKEN not in json.dumps(services)

    mock = render(tmp_path, mock=True, profile=profile, MONITORING_MOCK_EVENT_TOKEN=MOCK_TOKEN)
    assert mock.returncode == 0, mock.stderr
    assert OKO_TOKEN not in mock.stdout
    assert "oko.red.tpu.ru" not in mock.stdout


@pytest.mark.parametrize("timeout", [None, "12"])
def test_oko_sender_uses_shared_database_and_configured_destination(tmp_path, timeout):
    variables = {"MONITORING_EVENT_TIMEOUT_SECONDS": timeout} if timeout else {}
    result = render(
        tmp_path,
        MONITORING_EVENT_POST_URL=OKO_URL,
        MONITORING_EVENT_TOKEN=OKO_TOKEN,
        **variables,
    )
    assert result.returncode == 0, result.stderr
    services = json.loads(result.stdout)["services"]
    assert "mock-api" not in services
    sender = services["sender"]
    env = sender["environment"]
    assert env["MONITORING_EVENT_MODE"] == "oko"
    assert env["MONITORING_EVENT_POST_URL"] == OKO_URL
    assert env["MONITORING_EVENT_TOKEN"] == OKO_TOKEN
    assert env["MONITORING_EVENT_TIMEOUT_SECONDS"] == (timeout or "5")
    dependencies = sender["depends_on"]
    assert "mock-api" not in dependencies
    assert dependencies["migrate"]["condition"] == "service_completed_successfully"
    assert dependencies["heartbeat"]["condition"] == "service_started"
    for name, service in services.items():
        if name != "sender":
            assert OKO_TOKEN not in json.dumps(service)
    for name in ("api", "scheduler", "sender", "heartbeat"):
        service = services[name]
        database = service["environment"]["MONITORING_DATABASE_URL"]
        assert database == "sqlite:////data/monitoring.db"
        assert any(
            mount["source"] == "monitoring-data" and mount["target"] == "/data"
            for mount in service["volumes"]
        )


def test_mock_overlay_cannot_forward_oko_credentials(tmp_path):
    result = render(
        tmp_path,
        mock=True,
        MONITORING_EVENT_POST_URL=OKO_URL,
        MONITORING_EVENT_TOKEN=OKO_TOKEN,
        MONITORING_MOCK_EVENT_TOKEN=MOCK_TOKEN,
    )
    assert result.returncode == 0, result.stderr
    assert OKO_URL not in result.stdout
    assert OKO_TOKEN not in result.stdout
    services = json.loads(result.stdout)["services"]
    sender = services["sender"]
    assert sender["environment"]["MONITORING_EVENT_MODE"] == "mock"
    assert sender["environment"]["MONITORING_EVENT_POST_URL"] == (
        "http://mock-api:8001/api/v1/status/events"
    )
    assert sender["depends_on"]["mock-api"]["condition"] == "service_healthy"
    for name in ("sender", "mock-api"):
        assert services[name]["environment"]["MONITORING_EVENT_TOKEN"] == MOCK_TOKEN


@pytest.mark.parametrize(
    "key",
    ["MONITORING_EVENT_POST_URL", "MONITORING_EVENT_TOKEN", "MONITORING_MOCK_EVENT_TOKEN"],
)
@pytest.mark.parametrize("empty", [False, True], ids=["absent", "empty"])
def test_required_sender_settings(tmp_path, key, empty):
    env = {"MONITORING_EVENT_POST_URL": OKO_URL, "MONITORING_EVENT_TOKEN": OKO_TOKEN}
    if empty:
        env[key] = ""
    else:
        env.pop(key, None)
    result = render(tmp_path, mock=key == "MONITORING_MOCK_EVENT_TOKEN", **env)
    assert result.returncode != 0
    assert key in result.stderr
