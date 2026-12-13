import json
import os
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from app.config import AppSettings
from integrations.tpu.environment import TpuEnvironmentMismatch, validate_environment
from integrations.tpu.erp_queue_models import ErpQueueSchema


MESSAGE = {
    "queueName": "resources",
    "type": "server",
    "kontur": "dev",
    "action": "INSERT",
    "payloadType": "application/json",
    "payload": "eyJpZCI6MX0=",
}


@pytest.mark.parametrize("kontur", ["dev", "prod"])
def test_json_aliases_and_metadata_round_trip(kontur):
    data = {**MESSAGE, "kontur": kontur}
    message = ErpQueueSchema.model_validate_json(json.dumps(data))
    assert message.queue_name == data["queueName"]
    assert message.message_type == data["type"]
    assert message.payload_type == data["payloadType"]
    assert message.model_dump(by_alias=True) == data


@pytest.mark.parametrize("application", ["dev", "prod"])
@pytest.mark.parametrize("source", ["dev", "prod"])
def test_message_environment_matches_settings(application, source):
    with patch.dict(os.environ, {"MONITORING_TPU_ENVIRONMENT": application}, clear=True):
        settings = AppSettings(_env_file=None)
    raw = json.dumps({**MESSAGE, "kontur": source}).encode("utf-8")
    message = ErpQueueSchema.model_validate_json(raw)
    assert settings.tpu_environment == application
    assert message.kontur == source
    if source == application:
        assert validate_environment(message.kontur, settings.tpu_environment) is None
    else:
        with pytest.raises(TpuEnvironmentMismatch):
            validate_environment(message.kontur, settings.tpu_environment)


@pytest.mark.parametrize("code, name", [(1, "INSERT"), (2, "DELETE"), (3, "UPDATE")])
def test_operation_codes_and_names_are_normalized(code, name):
    for action in (code, name):
        data = {**MESSAGE, "action": action}
        message = ErpQueueSchema.model_validate_json(json.dumps(data))
        assert message.action == name
        assert message.model_dump(by_alias=True) == {**data, "action": name}


@pytest.mark.parametrize("key", MESSAGE)
def test_all_fields_required(key):
    data = MESSAGE.copy()
    del data[key]
    with pytest.raises(ValidationError) as error:
        ErpQueueSchema.model_validate(data)
    assert error.value.errors()[0]["loc"] == (key,)


@pytest.mark.parametrize(
    "external, internal",
    [("queueName", "queue_name"), ("payloadType", "payload_type"), ("type", "message_type")],
)
def test_internal_names_cannot_replace_json_keys(external, internal):
    data = MESSAGE.copy()
    data[internal] = data.pop(external)
    with pytest.raises(ValidationError) as error:
        ErpQueueSchema.model_validate_json(json.dumps(data))
    assert {(item["loc"], item["type"]) for item in error.value.errors()} == {
        ((external,), "missing"),
        ((internal,), "extra_forbidden"),
    }


@pytest.mark.parametrize(
    "changes",
    [
        {"queueName": ""},
        {"queueName": " \t"},
        {"queueName": 42},
        {"type": ""},
        {"type": "\n "},
        {"type": None},
        {"payloadType": 1},
        {"payload": {"id": 1}},
        {"payload": None},
        {"kontur": "DEV"},
        {"kontur": "test"},
        {"kontur": 1},
        {"extra": "value"},
        {"queue_name": "other"},
        {"message_type": "other"},
        {"payload_type": "json"},
    ],
)
def test_invalid_fields_and_extra_keys_are_rejected(changes):
    with pytest.raises(ValidationError):
        ErpQueueSchema.model_validate({**MESSAGE, **changes})


@pytest.mark.parametrize(
    "action",
    [0, -1, 4, True, False, 1.0, "1", "UPSERT", "delete", "", None, [], {}],
)
def test_invalid_actions_are_rejected(action):
    with pytest.raises(ValidationError, match="action"):
        ErpQueueSchema.model_validate_json(json.dumps({**MESSAGE, "action": action}))


def test_payload_is_opaque_and_hidden_from_diagnostics():
    raw = "test-data-for-the-decoder"
    message = ErpQueueSchema.model_validate({**MESSAGE, "payload": raw})
    assert message.payload == raw
    assert raw not in repr(message)
    with pytest.raises(ValidationError) as error:
        ErpQueueSchema.model_validate({"payload": raw})
    assert raw not in str(error.value)
