import asyncio
import json

import httpx
import pytest
from pydantic import ValidationError

from checks.probes import _check_content, probe
from checks.runner import check_and_store
from db.session import read_transaction, write_transaction
from shared.schemas import CheckSnapshot, ResourceConfig
from test_nikita_checks import cfg, create, engine, policy, snapshot, start_server


class Chunks(httpx.AsyncByteStream):
    def __init__(self, chunks):
        self.chunks = chunks

    async def __aiter__(self):
        for chunk in self.chunks:
            yield chunk


@pytest.mark.asyncio
@pytest.mark.parametrize(("chunks", "mime", "expected"), [
    ([b"LOGIN"], "text/html", None),
    ([b"Login data", b"base error"], "text/plain", "content"),
    ([b"No marker"], "text/plain", "content"),
    ([b"x" * 65536, b"Login"], "text/plain", "content"),
    ([b"Login" + b"x" * 65530 + b"\xd0"], "text/plain", None),
    ([b"Login"], "image/png", "body_format"),
    ([b"Login"], "text/html; charset=windows-1251", "body_format"),
    ([b"Login \xff"], "text/plain", "body_format"),
])
async def test_content_rules_on_bounded_stream(chunks, mime, expected):
    config = CheckSnapshot(
        resource_id="web", config_version_id=1, target="http://example.invalid",
        check_type="HTTP", port=None, interval_seconds=60, timeout_seconds=5,
        expected_http_codes=(), required_text="login", forbidden_text=("DATABASE ERROR",),
    )
    response = httpx.Response(200, headers={"Content-Type": mime}, stream=Chunks(chunks))
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: response)) as client:
        async with client.stream("GET", config.target) as stream:
            assert await _check_content(stream, config) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("with_rules", [False, True])
async def test_stalled_body(engine, with_rules):
    async def serve(reader, writer):
        try:
            request = await reader.readuntil(b"\r\n\r\n")
            assert b"accept-encoding: identity" in request.lower()
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 50\r\n\r\n")
            await writer.drain()
            await reader.read()
        finally:
            writer.close()
            await writer.wait_closed()

    server, port = await start_server(serve)
    async with server:
        create(engine, cfg(f"http://127.0.0.1:{port}/login"))
        check = snapshot(engine)
        if with_rules:
            check = check.model_copy(update={"required_text": "Login"})
        result = await probe(check, policy(port))
        assert result.http_status_code == 200
        assert result.headers_ms is not None
        assert result.success is not with_rules
        assert result.error_kind == ("timeout" if with_rules else None)


def add_a1_columns(engine):
    # Только временная БД теста. Миграция рабочего проекта входит в А1.
    with write_transaction(engine) as conn:
        for table, field in (
            ("resource_config_versions", "required_text TEXT"),
            ("resource_config_versions", "forbidden_text_json TEXT"),
            ("check_results", "headers_ms REAL"),
            ("check_results", "connect_ms REAL"),
            ("check_results", "error_kind TEXT"),
        ):
            conn.exec_driver_sql(f"ALTER TABLE {table} ADD COLUMN {field}")


@pytest.mark.asyncio
async def test_content_results_flow_to_status_and_outbox(engine):
    add_a1_columns(engine)
    body = b"Login"

    async def serve(reader, writer):
        try:
            await reader.readuntil(b"\r\n\r\n")
            headers = f"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {len(body)}\r\n\r\n"
            writer.write(headers.encode() + body)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server, port = await start_server(serve)
    async with server:
        config = cfg(f"http://127.0.0.1:{port}/login")
        config.required_text = "Login"
        config.forbidden_text = ["Database error"]
        version = create(engine, config)
        assert create(engine, config) == version
        assert snapshot(engine).forbidden_text == ("Database error",)
        with pytest.raises(ValueError, match="resource_id"):
            create(engine, config.model_copy(update={"required_text": "Home"}))
        for page in [b"Login"] * 2 + [b"Login Database error"] * 3 + [b"Login"] * 2:
            body = page
            await check_and_store(engine, "web", policy(port))

    with read_transaction(engine) as conn:
        rows = conn.exec_driver_sql(
            "SELECT http_status_code, error_kind, headers_ms, resulting_status FROM check_results ORDER BY id"
        ).all()
        assert [row[3] for row in rows] == ["UNKNOWN", "UP", "UP", "UP", "DOWN", "DOWN", "UP"]
        assert [row[1] for row in rows] == [None, None, "content", "content", "content", None, None]
        assert all(row[0] == 200 and row[2] >= 0 for row in rows)
        events = [json.loads(row[0]) for row in conn.exec_driver_sql("SELECT payload_json FROM outbox_events")]
        assert len(events) == 3
        assert all(len(event) == 9 and "Database error" not in str(event) for event in events)


@pytest.mark.parametrize("rules", [
    {"required_text": " "},
    {"required_text": "x" * 129},
    {"forbidden_text": []},
    {"forbidden_text": ["x"] * 9},
    {"forbidden_text": [""]},
    {"required_text": "Login", "check_type": "TCP", "target": "localhost", "port": 8085,
     "expected_http_codes": []},
])
def test_invalid_text_rules(rules):
    with pytest.raises(ValidationError):
        ResourceConfig.model_validate(cfg("http://example.invalid").model_dump() | rules)
