"""Контур ТПУ при запуске API и обработчика Oracle."""

import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from app.config import AppSettings

ROOT = Path(__file__).resolve().parents[1]
ENVIRONMENT = "MONITORING_TPU_ENVIRONMENT"


@pytest.fixture(autouse=True)
def isolated_settings(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for key in list(os.environ):
        if key.upper().startswith("MONITORING_"):
            monkeypatch.delenv(key)


def test_default_environment_is_dev():
    assert AppSettings().tpu_environment == "dev"


@pytest.mark.parametrize("value", ["dev", "prod"])
def test_environment_overrides_dotenv(monkeypatch, value):
    other = "prod" if value == "dev" else "dev"
    Path(".env").write_text(f"{ENVIRONMENT}={other}\n", encoding="utf-8")
    assert AppSettings().tpu_environment == other
    monkeypatch.setenv(ENVIRONMENT, value)
    assert AppSettings().tpu_environment == value


@pytest.mark.parametrize("value", ["", " ", "PROD", "dev ", "stage"])
def test_invalid_environment_never_falls_back_to_dotenv(monkeypatch, value):
    Path(".env").write_text(f"{ENVIRONMENT}=prod\n", encoding="utf-8")
    monkeypatch.setenv(ENVIRONMENT, value)
    with pytest.raises(ValidationError, match="tpu_environment"):
        AppSettings()


def test_empty_environment_in_dotenv_is_invalid():
    Path(".env").write_text(f"{ENVIRONMENT}=\n", encoding="utf-8")
    with pytest.raises(ValidationError, match="tpu_environment"):
        AppSettings()


def test_other_empty_settings_are_still_ignored(monkeypatch):
    Path(".env").write_text(
        "MONITORING_APP_PORT=8080\nMONITORING_READ_TOKEN=\n", encoding="utf-8"
    )
    monkeypatch.setenv("MONITORING_APP_PORT", "")
    monkeypatch.setenv("MONITORING_TPU_SYNC_TOKEN", "")
    settings = AppSettings()
    assert settings.app_port == 8080
    assert settings.read_token is settings.tpu_sync_token is None


@pytest.mark.parametrize("value", ["", "stage"])
@pytest.mark.parametrize(
    "args", [("-c", "import app.main"), ("-m", "scripts.run_inbox_worker")],
    ids=["api", "oracle-worker"],
)
def test_bad_environment_prevents_startup(args, value, monkeypatch):
    monkeypatch.setenv("PYTHONPATH", str(ROOT))
    monkeypatch.setenv(ENVIRONMENT, value)
    result = subprocess.run(
        [sys.executable, *args], capture_output=True, text=True, timeout=30
    )
    assert result.returncode != 0
    assert "tpu_environment" in result.stderr
    assert not Path("monitoring.db").exists()


def test_compose_propagates_environment_to_both_tpu_services():
    compose = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))
    services = compose["services"]
    for service in ("api", "oracle-worker"):
        env = services[service]["environment"]
        assert env[ENVIRONMENT] == "${MONITORING_TPU_ENVIRONMENT-dev}"
        assert env["MONITORING_DATABASE_URL"] == "sqlite:////data/monitoring.db"
    assert "MONITORING_TPU_SYNC_TOKEN" in services["api"]["environment"]
    assert "MONITORING_ORACLE_ENABLED" in services["oracle-worker"]["environment"]
