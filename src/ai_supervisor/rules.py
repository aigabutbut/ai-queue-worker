"""Aturan alert Supervisor (murni: Snapshot + RuleState → daftar Alert). Rujukan: Prometheus alerting rules
(`for:` = kondisi harus bertahan sekian lama sebelum menyala), Kubernetes node-lifecycle (pemilik yang hilang dari
registry vs lease yang masih diperbarui)."""

from __future__ import annotations

from dataclasses import dataclass, field

from ai_worker.registry import WorkerRecord
from ai_worker.routes import RouteTable

from .config import SupervisorSettings


@dataclass
class ConsumerStat:
    name: str
    subject: str | None
    kind: str | None
    pending: int  # num_pending: belum diambil worker
    ack_pending: int  # sedang diproses
    redelivered: int


@dataclass
class StreamStat:
    name: str
    bytes: int
    max_bytes: int  # -1 = tanpa batas
    messages: int
    max_msgs: int


@dataclass
class SlotStat:
    backend_id: str
    index: int
    holder: str
    job_id: str | None
    lease_until: float


@dataclass
class BackendStat:
    backend_id: str
    up: bool
    detail: str = ""


@dataclass
class QuotaStat:
    kind: str
    used: int
    per_day: int


@dataclass
class Snapshot:
    at: float
    routes: RouteTable | None
    workers: list[WorkerRecord]
    consumers: list[ConsumerStat]
    dlq_messages: int | None
    streams: list[StreamStat]
    slots: list[SlotStat]
    backends: dict[str, BackendStat]
    quotas: list[QuotaStat]
    errors: list[str] = field(default_factory=list)  # sumber yang gagal dibaca

    def live_workers(self) -> list[WorkerRecord]:
        return [w for w in self.workers if w.lease_until > self.at]


@dataclass
class Alert:
    rule: str
    key: str
    text: str


@dataclass
class RuleState:
    """Ingatan antar-siklus (hilang saat restart: aturan berdurasi mulai menghitung ulang, aman)."""

    backlog_since: dict[str, float] = field(default_factory=dict)
    orphan_since: dict[str, float] = field(default_factory=dict)
    backend_fails: dict[str, int] = field(default_factory=dict)
    backend_since: dict[str, tuple[bool, float]] = field(default_factory=dict)  # (up, sejak)
    last_dlq: int | None = None
    dlq_alert_until: float = 0.0
    dlq_last_growth: int = 0


def evaluate(snap: Snapshot, st: RuleState, s: SupervisorSettings) -> list[Alert]:
    alerts: list[Alert] = []
    at = snap.at

    for err in snap.errors:
        alerts.append(Alert("source_error", err.split(":", 1)[0], f"gagal membaca {err}"))

    live = snap.live_workers()
    if snap.routes is not None:
        for kind in snap.routes.routes:
            if not any(kind in w.routes for w in live):
                alerts.append(Alert("route_no_instance", kind, f"rute {kind}: tidak ada worker hidup"))

    seen: set[str] = set()
    for c in snap.consumers:
        seen.add(c.name)
        if c.pending > s.backlog_threshold:
            since = st.backlog_since.setdefault(c.name, at)
            if at - since >= s.backlog_minutes * 60:
                alerts.append(Alert("backlog", c.name, f"antrean {c.kind or c.name}: {c.pending} job menunggu "
                                                      f"> {s.backlog_threshold} selama {int((at - since) // 60)} mnt"))
        else:
            st.backlog_since.pop(c.name, None)
    for name in set(st.backlog_since) - seen:
        st.backlog_since.pop(name)

    if snap.dlq_messages is not None:
        if st.last_dlq is not None and snap.dlq_messages > st.last_dlq:
            st.dlq_last_growth = snap.dlq_messages - st.last_dlq
            st.dlq_alert_until = at + s.dlq_alert_minutes * 60
        st.last_dlq = snap.dlq_messages
        if at < st.dlq_alert_until:
            alerts.append(Alert("dlq_growth", "dlq", f"DLQ bertambah +{st.dlq_last_growth} "
                                                     f"(total {snap.dlq_messages})"))

    holders = {w.worker_id for w in live}
    ghosts: set[str] = set()
    for slot in snap.slots:
        key = f"{slot.backend_id}.{slot.index}"
        if slot.lease_until > at and slot.holder not in holders:
            ghosts.add(key)
            since = st.orphan_since.setdefault(key, at)
            if at - since >= s.orphan_slot_seconds:
                alerts.append(Alert("orphan_slot", key, f"slot {key} dipegang {slot.holder} (tidak ada di registry) "
                                                         f"job={slot.job_id}"))
    for key in set(st.orphan_since) - ghosts:
        st.orphan_since.pop(key)

    for bid, b in snap.backends.items():
        st.backend_fails[bid] = 0 if b.up else st.backend_fails.get(bid, 0) + 1
        # "Down" baru setelah gagal beruntun (sama dengan alert), supaya 1 kali 503 tidak menulis down ke AI_BACKENDS.
        up = st.backend_fails[bid] < s.backend_fail_threshold
        prev = st.backend_since.get(bid)
        if prev is None or prev[0] != up:
            st.backend_since[bid] = (up, at)
        if not up:
            alerts.append(Alert("backend_down", bid, f"backend {bid} down: {b.detail}"))

    for stream in snap.streams:
        ratio = max(stream.bytes / stream.max_bytes if stream.max_bytes > 0 else 0.0,
                    stream.messages / stream.max_msgs if stream.max_msgs > 0 else 0.0)
        if ratio >= s.stream_fill_ratio:
            alerts.append(Alert("stream_fill", stream.name, f"stream {stream.name} terisi {ratio:.0%} "
                                                            "(data lama akan dibuang)"))

    for q in snap.quotas:
        if q.per_day > 0 and q.used / q.per_day >= s.quota_alert_ratio:
            alerts.append(Alert("cloud_quota", q.kind, f"kuota cloud {q.kind}: {q.used}/{q.per_day} hari ini"))
    return alerts
