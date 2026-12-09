"""`python -m ai_supervisor`: Supervisor armada (read-only) — lihat README bagian Supervisor."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
import sys
from typing import Any

import httpx
import nats
from aiohttp import web
from nats.js.api import StorageType
from nats.js.errors import BucketNotFoundError
from pydantic import ValidationError

from ai_worker.log import setup_logging
from ai_worker.natsauth import auth_options

from . import metrics
from .actions import Actions
from .config import SupervisorSettings
from .http import SupervisorApi
from .service import GatusPush, Supervisor
from .sources import NatsFleetSource

log = logging.getLogger("ai_supervisor")


async def _bucket(js: Any, name: str, *, create: bool = False, required: bool = False) -> Any:
    try:
        return await js.key_value(name)
    except BucketNotFoundError:
        if required:
            # Tanpa registry semua rute tampak tanpa worker; keluar agar Docker mencoba lagi setelah worker membuatnya.
            raise OSError(f"bucket {name} belum ada (worker belum pernah start?)") from None
        if not create:
            log.warning("bucket belum ada, bagian ini dilewati", extra={"bucket": name})
            return None
        return await js.create_key_value(bucket=name, history=1, storage=StorageType.FILE,
                                         description="ai-supervisor")


async def serve(s: SupervisorSettings) -> int:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)
    metrics.start_metrics_server(s.metrics_port)
    nc = await asyncio.wait_for(nats.connect(servers=[u.strip() for u in s.nats_url.split(",")],
                                             name=f"ai-supervisor:{s.supervisor_id}", max_reconnect_attempts=-1,
                                             reconnect_time_wait=2,
                                             **auth_options(s.nats_user, s.nats_password, s.nats_token)),
                                s.nats_connect_timeout)
    js = nc.jetstream(timeout=s.nats_timeout)
    http = httpx.AsyncClient(timeout=s.backend_timeout)
    try:
        lease_kv = await _bucket(js, s.supervisor_bucket, create=True)
        backends_kv = await _bucket(js, s.backends_bucket, create=True) if s.write_backends else None
        source = NatsFleetSource(s, js, registry_kv=await _bucket(js, s.nats_registry_bucket, required=True),
                                 slots_kv=await _bucket(js, s.nats_slots_bucket),
                                 quota_kv=await _bucket(js, s.nats_quota_bucket), http=http)
        gatus = GatusPush(s, http) if s.gatus_url else None
        sup = Supervisor(s, source, gatus=gatus, backends_kv=backends_kv, lease_kv=lease_kv)
        runner = web.AppRunner(SupervisorApi(sup, s, actions=Actions(s, js, state_kv=lease_kv)).app(), access_log=None)
        await runner.setup()
        await web.TCPSite(runner, s.http_host, s.http_port).start()
        log.info("supervisor siap", extra={"port": s.http_port, "interval": s.supervisor_interval,
                                           "backends": sorted(source.backends), "write_backends": s.write_backends,
                                           "actions_enabled": s.supervisor_actions_enabled})
        await sup.run(stop)
        await runner.cleanup()
    finally:
        await http.aclose()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(nc.drain(), 10)
    log.info("supervisor berhenti")
    return 0


def main() -> int:
    try:
        settings = SupervisorSettings()
    except ValidationError as exc:
        print(f"konfigurasi supervisor tidak valid:\n{exc}", file=sys.stderr)
        return 2
    setup_logging(settings.log_level, worker_id=settings.supervisor_id, service="ai-supervisor")
    try:
        return asyncio.run(serve(settings))
    except (TimeoutError, OSError) as exc:
        log.error("gagal start supervisor", extra={"error": repr(exc)})
        return 1


if __name__ == "__main__":
    sys.exit(main())
