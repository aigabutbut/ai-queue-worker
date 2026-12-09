"""Siklus Supervisor: leader tunggal (KvLease, ADR 0001 §1) → snapshot → aturan → metrics, Gatus, AI_BACKENDS.

Read-only terhadap data worker. Satu-satunya tulisan: lease leader (`AI_SUPERVISOR`) dan, bila WRITE_BACKENDS,
status backend (`AI_BACKENDS`, key = backend_id, nilai `{up, since, checked_at, detail}`).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from collections import Counter
from collections.abc import Callable
from typing import Any, Protocol

import httpx

from ai_common.lease import KvLease, LeaseConflict

from . import metrics
from .config import SupervisorSettings
from .rules import Alert, RuleState, Snapshot, evaluate

log = logging.getLogger(__name__)
LEADER_KEY = "leader"


class Source(Protocol):
    async def snapshot(self) -> Snapshot: ...


class GatusPush:
    """Push status ke external endpoint Gatus (Gatus yang mengirim Telegram)."""

    def __init__(self, s: SupervisorSettings, client: httpx.AsyncClient) -> None:
        self._url = f"{(s.gatus_url or '').rstrip('/')}/api/v1/endpoints/{s.gatus_external_key}/external"
        self._token = s.gatus_token.get_secret_value() if s.gatus_token else ""
        self._client = client

    async def push(self, success: bool, error: str = "") -> bool:
        params = {"success": "true" if success else "false"}
        if error:
            params["error"] = error[:250]
        try:
            resp = await self._client.post(self._url, params=params,
                                           headers={"Authorization": f"Bearer {self._token}"})
        except httpx.HTTPError as exc:
            log.warning("push status ke Gatus gagal", extra={"error": type(exc).__name__})
            return False
        if resp.status_code != 200:
            log.warning("Gatus menolak push status", extra={"status": resp.status_code})
            return False
        return True


class Supervisor:
    def __init__(self, settings: SupervisorSettings, source: Source, *, gatus: Any = None,
                 backends_kv: Any = None, lease_kv: Any = None, clock: Callable[[], float] = time.time) -> None:
        self.s = settings
        self.source = source
        self.gatus = gatus
        self.backends_kv = backends_kv
        self.lease_kv = lease_kv
        self.clock = clock
        self.state = RuleState()
        self.leader = lease_kv is None
        self._lease: KvLease | None = None
        self._last: tuple[Snapshot, list[Alert]] | None = None
        self._prev_alert_keys: set[tuple[str, str]] = set()

    # ------------------------------------------------------------------ leader
    def _new_lease(self) -> KvLease:
        sid = self.s.supervisor_id

        def make_value(until: float) -> bytes:
            return json.dumps({"holder": sid, "lease_until": until}).encode()

        def read_expiry(raw: bytes) -> float | None:
            try:
                return float(json.loads(raw)["lease_until"])
            except (ValueError, KeyError, TypeError):
                return None

        return KvLease(self.lease_kv, LEADER_KEY, ttl=self.s.lease_seconds, make_value=make_value,
                       read_expiry=read_expiry, clock=self.clock)

    async def _hold_leadership(self) -> bool:
        if self.lease_kv is None:
            return True
        if self.leader and self._lease is not None:
            if await self._lease.renew():
                return True
            log.warning("leader lease hilang")
            self.leader = False
            return False
        lease = self._new_lease()
        try:
            await lease.acquire()
        except LeaseConflict:
            return False
        self._lease = lease
        self.leader = True
        log.info("menjadi leader Supervisor")
        return True

    async def step(self) -> bool:
        """Satu siklus: True bila instance ini leader dan sudah menjalankan tick."""
        try:
            ok = await self._hold_leadership()
        except Exception as exc:
            log.warning("gagal memeriksa leader lease", extra={"error": repr(exc)})
            ok = False
        if not ok:
            self.leader = False
            metrics.LEADER.set(0)
            return False
        metrics.LEADER.set(1)
        await self.tick()
        return True

    async def release(self) -> None:
        if self._lease is not None and self.leader:
            with contextlib.suppress(Exception):
                await self._lease.release()
        self.leader = self.lease_kv is None

    # ------------------------------------------------------------------ tick
    async def tick(self) -> list[Alert]:
        snap = await self.source.snapshot()
        alerts = evaluate(snap, self.state, self.s)
        self._last = (snap, alerts)
        self._observe(snap, alerts)
        keys = {(a.rule, a.key) for a in alerts}
        for a in alerts:
            if (a.rule, a.key) not in self._prev_alert_keys:
                log.warning("alert menyala", extra={"rule": a.rule, "key": a.key, "text": a.text})
        for rule, key in self._prev_alert_keys - keys:
            log.info("alert padam", extra={"rule": rule, "key": key})
        self._prev_alert_keys = keys
        if self.gatus is not None:
            await self.gatus.push(not alerts, "; ".join(a.text for a in alerts))
        if self.s.write_backends and self.backends_kv is not None:
            await self._write_backends(snap)
        return alerts

    async def _write_backends(self, snap: Snapshot) -> None:
        for bid, b in snap.backends.items():
            up, since = self.state.backend_since.get(bid, (b.up, snap.at))
            value = {"up": up, "since": since, "checked_at": snap.at, "detail": b.detail[:200]}
            try:
                await self.backends_kv.put(bid, json.dumps(value).encode())
            except Exception as exc:
                log.warning("gagal menulis AI_BACKENDS", extra={"backend": bid, "error": repr(exc)})

    def _observe(self, snap: Snapshot, alerts: list[Alert]) -> None:
        live = snap.live_workers()
        metrics.WORKERS.set(len(live))
        if snap.routes is not None:
            for kind in snap.routes.routes:
                metrics.ROUTE_INSTANCES.labels(kind).set(sum(1 for w in live if kind in w.routes))
        for c in snap.consumers:
            metrics.BACKLOG.labels(c.name).set(c.pending)
            metrics.ACK_PENDING.labels(c.name).set(c.ack_pending)
        if snap.dlq_messages is not None:
            metrics.DLQ.set(snap.dlq_messages)
        held = Counter(sl.backend_id for sl in snap.slots if sl.lease_until > snap.at)
        for bid in {sl.backend_id for sl in snap.slots}:
            metrics.SLOTS_HELD.labels(bid).set(held.get(bid, 0))
        for bid, b in snap.backends.items():
            metrics.BACKEND_UP.labels(bid).set(1 if b.up else 0)
        for st in snap.streams:
            if st.max_bytes > 0:
                metrics.STREAM_FILL.labels(st.name).set(st.bytes / st.max_bytes)
        per_rule = Counter(a.rule for a in alerts)
        for rule in metrics.RULES:
            metrics.ALERTS.labels(rule).set(per_rule.get(rule, 0))
        metrics.LAST_TICK.set(snap.at)

    # ------------------------------------------------------------------ view
    def fleet_view(self) -> dict[str, Any]:
        if self._last is None:
            return {"supervisor_id": self.s.supervisor_id, "leader": self.leader, "at": None, "alerts": []}
        snap, alerts = self._last
        live = snap.live_workers()
        backends = {}
        for bid, b in snap.backends.items():
            up, since = self.state.backend_since.get(bid, (b.up, snap.at))  # status setelah ambang gagal beruntun
            backends[bid] = {"up": up, "since": since, "detail": b.detail}
        routes = []
        if snap.routes is not None:
            for kind, r in snap.routes.routes.items():
                routes.append({"kind": kind, "subject": r.subject, "backend_id": r.backend_id,
                               "provider": r.provider,
                               "instances": sorted(w.worker_id for w in live if kind in w.routes)})
        return {
            "supervisor_id": self.s.supervisor_id,
            "leader": self.leader,
            "at": snap.at,
            "alerts": [{"rule": a.rule, "key": a.key, "text": a.text} for a in alerts],
            "routes": routes,
            "workers": [{"worker_id": w.worker_id, "version": w.version, "routes": w.routes,
                         "backend_id": w.backend_id, "inflight": w.inflight, "inflight_jobs": w.inflight_jobs,
                         "slots_held": w.slots_held, "live": w.lease_until > snap.at} for w in snap.workers],
            "consumers": [vars(c) for c in snap.consumers],
            "dlq_messages": snap.dlq_messages,
            "slots": [vars(sl) for sl in snap.slots],
            "backends": backends,
            "streams": [vars(st) for st in snap.streams],
            "quotas": [vars(q) for q in snap.quotas],
            "errors": snap.errors,
        }

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                await self.step()
            except Exception:
                log.exception("siklus Supervisor gagal")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), self.s.supervisor_interval)
        await self.release()
