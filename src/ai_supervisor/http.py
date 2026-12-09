"""HTTP Supervisor: `GET /v1/fleet`, `POST /v1/dlq/replay` (Bearer key, ADR 0001 §6), `GET /healthz` (tanpa auth)."""

from __future__ import annotations

import hmac
import json

from aiohttp import web
from pydantic import ValidationError

from .actions import ActionError, Actions, ReplayRequest
from .config import SupervisorSettings
from .service import Supervisor


class SupervisorApi:
    def __init__(self, sup: Supervisor, settings: SupervisorSettings, *, actions: Actions | None = None) -> None:
        self.sup = sup
        self.actions = actions
        self._key = settings.supervisor_api_key.get_secret_value().encode()

    def app(self) -> web.Application:
        app = web.Application(middlewares=[self._auth])
        app.router.add_get("/healthz", self.healthz)
        app.router.add_get("/v1/fleet", self.fleet)
        app.router.add_post("/v1/dlq/replay", self.replay)
        return app

    @web.middleware
    async def _auth(self, request: web.Request, handler):
        if request.path != "/healthz":
            auth = request.headers.get("Authorization", "")
            supplied = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
            if not hmac.compare_digest(supplied.encode(), self._key):
                return web.json_response({"error": "unauthorized"}, status=401,
                                         headers={"WWW-Authenticate": "Bearer"})
        return await handler(request)

    async def healthz(self, request: web.Request) -> web.Response:
        return web.json_response({"status": "ok", "leader": self.sup.leader})

    async def fleet(self, request: web.Request) -> web.Response:
        return web.json_response(self.sup.fleet_view())

    async def replay(self, request: web.Request) -> web.Response:
        if self.actions is None:
            return web.json_response({"error": "aksi tidak tersedia"}, status=503)
        try:
            req = ReplayRequest.model_validate(await request.json() if request.can_read_body else {})
        except (json.JSONDecodeError, ValidationError) as exc:
            return web.json_response({"error": str(exc)[:500]}, status=400)
        try:
            return web.json_response(await self.actions.replay(req))
        except ActionError as exc:
            return web.json_response({"error": str(exc)}, status=exc.status)
