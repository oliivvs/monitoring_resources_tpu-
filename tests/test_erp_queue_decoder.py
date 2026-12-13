import base64
import json
import logging

import pytest

from integrations.tpu.erp_queue_decoder import (
    MAX_JSON_DEPTH,
    MAX_PAYLOAD_BYTES,
    EmptyPayload,
    ErpQueueDecodeError,
    InvalidBase64,
    InvalidPayloadEncoding,
    InvalidPayloadJson,
    InvalidPayloadShape,
    PayloadTooLarge,
    UnsupportedPayloadType,
    decode_payload,
)


def encode(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


@pytest.mark.parametrize("payload_type", ["json", "application/json"])
@pytest.mark.parametrize(
    "data", [{}, [], {"имя": "ТПУ"}, [{"ids": [1, None]}, True, 2.5]]
)
def test_json_objects_and_arrays(payload_type, data):
    raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
    assert decode_payload(encode(raw), payload_type) == data


@pytest.mark.parametrize("payload_type", ["", "xml", "text/plain"])
def test_unsupported_payload_type(payload_type):
    with pytest.raises(UnsupportedPayloadType):
        decode_payload(encode(b"{}"), payload_type)


@pytest.mark.parametrize("payload", [None, "", " \t\n"])
def test_empty_payload(payload):
    with pytest.raises(EmptyPayload):
        decode_payload(payload, "json")


@pytest.mark.parametrize(
    "payload", ["e30", "e3!0=", "e 30=", "e30=\n", "тест", b"e30=", 123]
)
def test_strict_base64(payload):
    with pytest.raises(InvalidBase64):
        decode_payload(payload, "json")


def test_oversized_input_rejected_before_base64_validation():
    with pytest.raises(PayloadTooLarge):
        decode_payload(encode(b" " * MAX_PAYLOAD_BYTES) + "!", "json")


def test_decoded_limit_counts_utf8_bytes_including_json_syntax():
    assert MAX_PAYLOAD_BYTES == 256 * 1024
    value = "я" * ((MAX_PAYLOAD_BYTES - 4) // 2)
    raw = json.dumps([value], ensure_ascii=False).encode("utf-8")
    assert len(raw) == MAX_PAYLOAD_BYTES
    assert decode_payload(encode(raw), "json") == [value]

    # Дополнительный пробел допустим в JSON и не меняет длину Base64.
    assert len(encode(raw + b" ")) == len(encode(raw))
    with pytest.raises(PayloadTooLarge):
        decode_payload(encode(raw + b" "), "json")


@pytest.mark.parametrize("raw", [b'["\xff"]', "{}".encode("utf-16")])
def test_only_utf8(raw):
    with pytest.raises(InvalidPayloadEncoding):
        decode_payload(encode(raw), "json")


@pytest.mark.parametrize(
    "raw",
    [b"{", b"[]{}", b'{"a":1,"a":2}', b"[NaN]", b"[Infinity]", b"[1e999]"],
)
def test_invalid_or_ambiguous_json(raw):
    with pytest.raises(InvalidPayloadJson):
        decode_payload(encode(raw), "json")


def test_excessive_nesting_is_a_decode_error():
    with pytest.raises(InvalidPayloadJson):
        decode_payload(encode(b"[" * 5000 + b"]" * 5000), "json")


def test_json_depth_counts_objects_and_arrays_but_not_strings():
    raw = b"[" * (MAX_JSON_DEPTH - 1) + b'{"a":"[{"}' + b"]" * (MAX_JSON_DEPTH - 1)
    assert decode_payload(encode(raw), "json") == json.loads(raw)
    with pytest.raises(InvalidPayloadJson):
        decode_payload(encode(b"[" + raw + b"]"), "json")


@pytest.mark.parametrize("raw", [b"null", b"42", b"false", b'"text"'])
def test_scalar_json_is_not_a_payload(raw):
    with pytest.raises(InvalidPayloadShape):
        decode_payload(encode(raw), "application/json")


def test_payload_is_not_disclosed_in_errors_or_logs(caplog):
    caplog.set_level(logging.DEBUG)
    marker = "synthetic-private-value"
    valid = encode(json.dumps([marker]).encode())
    invalid = encode(marker.encode())
    assert decode_payload(valid, "json") == [marker]
    with pytest.raises(ErpQueueDecodeError) as error:
        decode_payload(invalid, "json")
    assert isinstance(error.value, ValueError)
    for data in (marker, valid, invalid):
        assert data not in str(error.value)
        assert data not in caplog.text
