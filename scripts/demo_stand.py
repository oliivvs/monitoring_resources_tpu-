"""Локальный DEV-стенд Н4 и команды для его управления."""
from __future__ import annotations

import argparse
import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

import httpx
import uvicorn
from fastapi import FastAPI
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.engine import Engine

from checks.scheduler import ResourceScheduler
from checks.security import NetworkPolicy
from db.session import make_engine


HOST = "127.0.0.1"
PORT = 8085
NORMAL_TEXT = "Вход в портал"
FORBIDDEN_TEXT = "Неполадки с базой данных Oracle"
Mode = Literal["ok", "unavailable", "slow", "content"]
MODES = ("ok", "unavailable", "slow", "content")


class ReplyMode(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Mode = "ok"
    count: int | None = Field(default=None, ge=1, le=1000)
    delay_seconds: float = Field(default=2.5, gt=0, le=10, allow_inf_nan=False)


class DemoScheduler:
    def __init__(self, engine: Engine):
        self.engine = engine
        self.lock = asyncio.Lock()
        self.scheduler: ResourceScheduler | None = None
        self.task: asyncio.Task | None = None

    @property
    def running(self) -> bool:
        return self.task is not None and not self.task.done()

    async def resume(self) -> None:
        async with self.lock:
            if self.running:
                return
            policy = NetworkPolicy(
                allowed_hosts=frozenset({HOST}),
                allowed_ports=frozenset({PORT}),
                permit_loopback_for_tests=True,
            )
            self.scheduler = ResourceScheduler(engine=self.engine, policy=policy)
            self.task = asyncio.create_task(self.scheduler.run())

    async def pause(self) -> None:
        async with self.lock:
            if self.scheduler is not None and self.task is not None:
                self.scheduler.stop()
                try:
                    await self.task
                finally:
                    self.scheduler = self.task = None


def create_app(engine: Engine) -> FastAPI:
    controller = DemoScheduler(engine)
    mode = ReplyMode()
    remaining = None
    in_flight = 0

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await controller.resume()
        try:
            yield
        finally:
            await controller.pause()

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.get("/login", response_class=PlainTextResponse)
    async def login():
        nonlocal mode, remaining, in_flight
        reply = mode
        if remaining is not None:
            remaining -= 1
            if remaining == 0:
                mode = ReplyMode()
                remaining = None

        in_flight += 1
        try:
            if reply.mode == "slow":
                await asyncio.sleep(reply.delay_seconds)
            if reply.mode == "unavailable":
                return PlainTextResponse("Портал временно недоступен", status_code=503)
            if reply.mode == "content":
                return f"{NORMAL_TEXT}\n{FORBIDDEN_TEXT}"
            return NORMAL_TEXT
        finally:
            in_flight -= 1

    @app.get("/control/status")
    async def status():
        return {
            "mode": mode.mode,
            "delay_seconds": mode.delay_seconds if mode.mode == "slow" else None,
            "remaining": remaining,
            "in_flight": in_flight,
            "scheduler_running": controller.running,
        }

    @app.post("/control/mode")
    async def set_mode(reply: ReplyMode):
        nonlocal mode, remaining
        mode, remaining = reply, reply.count
        return await status()

    @app.post("/control/pause")
    async def pause():
        await controller.pause()
        return await status()

    @app.post("/control/resume")
    async def resume():
        await controller.resume()
        return await status()

    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Стенд мониторинга ТПУ (только DEV)")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--database", type=Path, required=True)
    commands.add_parser("status")
    mode = commands.add_parser("set")
    mode.add_argument("mode", choices=MODES)
    mode.add_argument("--count", type=int)
    mode.add_argument("--delay-seconds", type=float, default=2.5)
    commands.add_parser("pause")
    commands.add_parser("resume")
    args = parser.parse_args()

    if args.command == "serve":
        if not args.database.is_file():
            parser.error("Сначала подготовьте отдельную DEV-базу миграциями")
        engine = make_engine(args.database)
        try:
            uvicorn.run(create_app(engine), host=HOST, port=PORT, access_log=False)
        finally:
            engine.dispose()
        return

    try:
        # Запросы управления остаются на loopback даже при настроенных прокси.
        with httpx.Client(base_url=f"http://{HOST}:{PORT}", trust_env=False, timeout=75) as client:
            if args.command == "status":
                response = client.get("/control/status")
            elif args.command == "set":
                reply = ReplyMode(mode=args.mode, count=args.count, delay_seconds=args.delay_seconds)
                response = client.post("/control/mode", json=reply.model_dump())
            else:
                response = client.post(f"/control/{args.command}")
            response.raise_for_status()
    except (httpx.HTTPError, ValueError) as exc:
        parser.exit(1, f"Команда стенда не выполнена: {exc}\n")
    print(json.dumps(response.json(), ensure_ascii=False))


if __name__ == "__main__":
    main()
