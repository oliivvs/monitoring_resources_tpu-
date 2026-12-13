"""Проверки реестра выполняются до изменения SQLite, без обращения к ОКО."""

from pathlib import Path

import pytest
import yaml
from sqlalchemy import text

from checks.config_loader import load_resources
from db.session import initialize, make_engine, read_transaction
from integrations.oko.resource_mapping import OkoMappingError, validate_oko_resources
from scripts.import_resources import main
from services.config_import import import_resources_file


ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT / "examples/oko_resources.yaml"
MAPPING = ROOT / "config/oko_resource_mapping.yaml"


def write_yaml(path, data):
    path.write_text(yaml.safe_dump(data, allow_unicode=True), encoding="utf-8")
    return path


@pytest.fixture
def engine(tmp_path):
    db = make_engine(tmp_path / "test.sqlite")
    initialize(db)
    yield db
    db.dispose()


def test_import_example_and_repeat(engine):
    report = import_resources_file(engine, CONFIG, oko_mapping=MAPPING)
    assert report.count("CREATED") == 2
    with read_transaction(engine) as conn:
        rows = conn.execute(text("""
            SELECT resource_id, check_type, heartbeat_interval_seconds
            FROM resource_config_versions ORDER BY resource_id
        """)).all()
        assert rows == [("portal-http", "HTTP", 75), ("portal-tcp", "TCP", 75)]
    assert import_resources_file(engine, CONFIG, oko_mapping=MAPPING).count("UNCHANGED") == 2


@pytest.mark.parametrize("heartbeat", [60, 90])
def test_one_service_from_registry_can_be_renamed(tmp_path, heartbeat):
    resource = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))["resources"][0]
    resource.update(name="Новое имя", heartbeat_interval_seconds=heartbeat)
    path = write_yaml(tmp_path / "one.yaml", {"resources": [resource]})
    validate_oko_resources(load_resources(path), MAPPING)


@pytest.mark.parametrize(
    "changes",
    [
        {"monitoring_ref": "Portal-tcp"},
        {"monitoring_ref": "portal-tcp "},
        {"monitoring_ref": " ", "resource_id": " "},
        {"monitoring_ref": "portal-http", "resource_id": "portal-http"},
        {"check_type": "HTTP"},
        {"resource_id": "other", "monitoring_ref": "other"},
        {"oko_product": " "},
        {"oko_service": ""},
        {"token": "not-allowed"},
    ],
)
def test_invalid_second_mapping_aborts_whole_import(engine, tmp_path, changes):
    data = yaml.safe_load(MAPPING.read_text(encoding="utf-8"))
    data["resources"][1].update(changes)
    mapping = write_yaml(tmp_path / "registry.yaml", data)
    with pytest.raises(ValueError):
        import_resources_file(engine, CONFIG, oko_mapping=mapping)
    with read_transaction(engine) as conn:
        assert conn.scalar(text("SELECT count(*) FROM resources")) == 0


@pytest.mark.parametrize("heartbeat, interval", [(None, 60), (59, 60), (91, 60), (75, 300)])
def test_trial_intervals_do_not_affect_regular_import(engine, tmp_path, heartbeat, interval):
    data = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))
    resource = data["resources"][0]
    resource["interval_seconds"] = interval
    if heartbeat is None:
        del resource["heartbeat_interval_seconds"]
    else:
        resource["heartbeat_interval_seconds"] = heartbeat
    path = write_yaml(tmp_path / "resources.yaml", data)
    with pytest.raises(OkoMappingError):
        import_resources_file(engine, path, oko_mapping=MAPPING)
    assert import_resources_file(engine, path).count("CREATED") == 2


def test_cli_rejects_duplicate_yaml_key_without_exposing_values(engine, tmp_path, capsys):
    path = tmp_path / "bad.yaml"
    path.write_text("resources: []\nresources: secret-value\n", encoding="utf-8")
    args = ["--config", str(CONFIG), "--database", engine.url.database, "--oko-mapping"]
    with pytest.raises(SystemExit) as exc:
        main([*args, str(path)])
    assert exc.value.code == 1
    assert "secret-value" not in capsys.readouterr().err
    assert main([*args, str(MAPPING)]) == 0
