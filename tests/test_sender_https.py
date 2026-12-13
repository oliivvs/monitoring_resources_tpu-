"""Локальная проверка TLS и редиректов через штатный HTTP-клиент Sender."""

import os
import shutil
import socket
import ssl
import subprocess
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

import pytest
from sqlalchemy import text

from app.config import AppSettings
from db.session import initialize, make_engine, read_transaction, write_transaction
from services.resources import upsert_configuration
from services.sender import send_one_event
from services.status import apply_check_result
from shared.schemas import CheckResultIn, ResourceConfig


BASE = datetime(2026, 12, 1, tzinfo=timezone.utc)
HOST = "127.0.0.1"
PATH = "/api/v1/status/events"


@pytest.fixture(scope="module")
def certificate():
    openssl = shutil.which("openssl")
    if not openssl:
        pytest.skip("Для локального испытания TLS требуется openssl")
    with TemporaryDirectory(prefix="oko-test-") as directory:
        cert = Path(directory) / "server.crt"
        key = Path(directory) / "server.key"
        # Отдельный конфиг работает и в версиях openssl без req -addext.
        config = Path(directory) / "openssl.cnf"
        config.write_text(
            "[req]\nprompt = no\ndistinguished_name = subject\nx509_extensions = server\n"
            f"[subject]\nCN = {HOST}\n[server]\nsubjectAltName = IP:{HOST}\n"
            "basicConstraints = critical,CA:FALSE\nextendedKeyUsage = serverAuth\n",
            encoding="ascii",
        )
        subprocess.run(
            [
                openssl, "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                "-config", str(config), "-keyout", str(key), "-out", str(cert),
            ],
            check=True, capture_output=True, timeout=30,
        )
        yield cert, key


@pytest.fixture
def outbox(tmp_path):
    engine = make_engine(tmp_path / "https.sqlite")
    try:
        initialize(engine)
        with write_transaction(engine) as conn:
            version = upsert_configuration(
                conn,
                ResourceConfig(
                    id="portal-http", name="Портал", check_type="HTTP",
                    target="https://portal.example.invalid/health", up_after=1,
                ),
                now=BASE,
            )
            apply_check_result(
                conn,
                result=CheckResultIn(
                    resource_id="portal-http", config_version_id=version,
                    checked_at=BASE + timedelta(seconds=1), success=True, http_status_code=200,
                ),
            )
        yield engine
    finally:
        engine.dispose()


@pytest.mark.parametrize("reply,expected", [(202, "SENT"), (307, "FAILED")])
def test_sender_validates_tls_before_post_and_never_redirects(
    certificate, outbox, monkeypatch, reply, expected,
):
    cert, key = certificate
    for name in list(os.environ):
        if name.upper().startswith("MONITORING_") or name.upper() in {
            "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "SSL_CERT_FILE", "SSL_CERT_DIR",
        }:
            monkeypatch.delenv(name)
    monkeypatch.setenv("NO_PROXY", "*")
    settings = AppSettings(
        _env_file=None, event_post_url=f"https://{HOST}{PATH}", event_token="local-test",
    )
    received = []

    class Receiver(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            received.append((
                self.path, self.headers["Content-Type"],
                self.headers["Authorization"] == "Bearer local-test", body,
            ))
            self.send_response(reply if self.path == PATH else 200)
            if reply == 307 and self.path == PATH:
                self.send_header("Location", "/redirected")
            self.end_headers()

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    with HTTPServer((HOST, 0), Receiver) as server:
        server.socket = context.wrap_socket(server.socket, server_side=True)
        connect = socket.create_connection

        def local_connection(address, *args, **kwargs):
            # Проверяем конечный порт Sender. Только TCP-соединение переносим
            # на свободный порт loopback. TLS и проверка имени остаются штатными.
            assert address == (HOST, 443)
            return connect(server.server_address, *args, **kwargs)

        monkeypatch.setattr(socket, "create_connection", local_connection)
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            # У клиента пока нет доверия к новому самоподписанному сертификату.
            assert send_one_event(
                outbox, settings, worker_id="tls", now=BASE + timedelta(seconds=2),
            ) == "PENDING"
            assert not received

            # Доверие действует только в рамках теста, системное хранилище не меняется.
            monkeypatch.setenv("SSL_CERT_FILE", str(cert))
            assert send_one_event(
                outbox, settings, worker_id="tls", now=BASE + timedelta(seconds=4),
            ) == expected
        finally:
            server.shutdown()
            thread.join()

    with read_transaction(outbox) as conn:
        payload = conn.scalar(text("SELECT payload_json FROM outbox_events"))
        attempts = conn.execute(text("""
            SELECT http_status_code, outcome, error_message
            FROM delivery_attempts ORDER BY attempt_number
        """)).all()
    assert received == [(PATH, "application/json", True, payload.encode("utf-8"))]
    assert attempts == [
        (None, "RETRY", "ConnectError"),
        (reply, expected, None if reply == 202 else "HTTP 307"),
    ]
