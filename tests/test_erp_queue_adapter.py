import base64
import json
from dataclasses import FrozenInstanceError

import pytest

from app.config import AppSettings
from integrations.tpu import erp_queue_adapter as adapter
from integrations.tpu.environment import TpuEnvironmentMismatch
from integrations.tpu.erp_queue_adapter import (
    MAX_MESSAGE_BYTES,
    DecodedErpQueueMessage,
    ErpQueueAdapter,
    ErpQueueMessageError,
)
from integrations.tpu.erp_queue_decoder import (
    MAX_JSON_DEPTH,
    MAX_PAYLOAD_BYTES,
    InvalidBase64,
    InvalidPayloadJson,
    PayloadTooLarge,
    UnsupportedPayloadType,
)


def message(data=b'{"id":42}', **changes):
    envelope = {
        "queueName": "resources",
        "type": "server",
        "kontur": "dev",
        "action": 3,
        "payloadType": "application/json",
        "payload": base64.b64encode(data).decode("ascii"),
        **changes,
    }
    return json.dumps(envelope).encode("utf-8")


@pytest.mark.parametrize("kontur", ["dev", "prod"])
def test_decoded_message_keeps_metadata_and_normalizes_action(kontur, monkeypatch):
    monkeypatch.setenv("MONITORING_TPU_ENVIRONMENT", kontur)
    settings = AppSettings(_env_file=None)
    result = ErpQueueAdapter(settings.tpu_environment).decode_message(
        message(kontur=kontur)
    )
    assert isinstance(result, DecodedErpQueueMessage)
    assert result.queue_name == "resources"
    assert result.message_type == "server"
    assert result.kontur == kontur
    assert result.action == "UPDATE"
    assert result.payload_type == "application/json"
    assert result.payload == {"id": 42}


def test_nested_data_and_metadata_are_immutable():
    raw = message(b'[{"ids":[1,2]}]', action="DELETE", payloadType="json")
    result = ErpQueueAdapter("dev").decode_message(raw)
    assert result.action == "DELETE"
    assert result.payload_type == "json"
    assert result.payload[0]["ids"] == (1, 2)
    with pytest.raises(FrozenInstanceError):
        result.action = "INSERT"
    with pytest.raises(TypeError):
        result.payload[0]["ids"] = ()
    with pytest.raises(TypeError):
        result.payload[0]["ids"][0] = 3


@pytest.mark.parametrize("source, target", [("prod", "dev"), ("dev", "prod")])
def test_real_validator_rejects_cross_environment_before_base64(source, target):
    with pytest.raises(TpuEnvironmentMismatch):
        ErpQueueAdapter(target).decode_message(message(kontur=source, payload="!"))


def test_validator_receives_message_then_application_environment(monkeypatch):
    calls = []

    def allow(source, target):
        calls.append((source, target))

    monkeypatch.setattr(adapter, "_validate_environment", allow)
    result = ErpQueueAdapter("dev").decode_message(message(kontur="prod"))
    assert calls == [("prod", "dev")]
    assert result.kontur == "prod"


def test_validator_failure_stops_decoding(monkeypatch):
    def reject(source, target):
        raise TpuEnvironmentMismatch()

    monkeypatch.setattr(adapter, "_validate_environment", reject)
    monkeypatch.setattr(adapter, "decode_payload", lambda *_: pytest.fail("payload"))
    with pytest.raises(TpuEnvironmentMismatch):
        ErpQueueAdapter("dev").decode_message(message())


@pytest.mark.parametrize(
    "raw",
    [
        None,
        "",
        "{}",
        b"",
        b"\xff",
        b"{",
        b"[]",
        b"null",
        b"{}",
        message(action="UPSERT"),
        message(kontur="stage"),
        message(extra=1),
        message().replace(b'"kontur":', b'"kontur":"prod","kontur":'),
        b"[" * 5000 + b"]" * 5000,
    ],
)
def test_invalid_envelope_rejected_before_environment_check(raw, monkeypatch):
    monkeypatch.setattr(
        adapter, "_validate_environment", lambda *_: pytest.fail("kontur")
    )
    with pytest.raises(ErpQueueMessageError):
        ErpQueueAdapter("dev").decode_message(raw)


def test_message_byte_limit_before_parsing():
    raw = message().ljust(MAX_MESSAGE_BYTES)
    queue = ErpQueueAdapter("dev")
    assert queue.decode_message(raw).payload == {"id": 42}
    with pytest.raises(ErpQueueMessageError, match="512"):
        queue.decode_message(raw + b"!")


def test_maximum_payload_fits_inside_message():
    raw = b"[]".ljust(MAX_PAYLOAD_BYTES)
    queue = ErpQueueAdapter("dev")
    assert queue.decode_message(message(raw)).payload == ()
    with pytest.raises(PayloadTooLarge):
        queue.decode_message(message(raw + b" "))


def test_maximum_json_depth_can_be_frozen():
    raw = b"[" * MAX_JSON_DEPTH + b"42" + b"]" * MAX_JSON_DEPTH
    queue = ErpQueueAdapter("dev")
    value = queue.decode_message(message(raw)).payload
    for _ in range(MAX_JSON_DEPTH):
        value = value[0]
    assert value == 42
    with pytest.raises(InvalidPayloadJson):
        queue.decode_message(message(b"[" + raw + b"]"))


@pytest.mark.parametrize(
    "raw, error",
    [
        (message(payloadType="xml"), UnsupportedPayloadType),
        (message(payload="!"), InvalidBase64),
        (message(b"{"), InvalidPayloadJson),
    ],
)
def test_payload_errors_remain_distinct_from_envelope_errors(raw, error):
    with pytest.raises(error):
        ErpQueueAdapter("dev").decode_message(raw)


def test_payload_not_exposed_in_diagnostics(caplog):
    data = b'{"value":"synthetic-private-data"}'
    queue = ErpQueueAdapter("dev")
    result = queue.decode_message(message(data))
    with pytest.raises(ErpQueueMessageError) as error:
        queue.decode_message(message(data, action=10))
    for marker in ("synthetic-private-data", base64.b64encode(data).decode("ascii")):
        assert marker not in repr(result)
        assert marker not in str(error.value)
        assert marker not in caplog.text
