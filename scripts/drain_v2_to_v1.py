"""Rollback V3 → v2.0.0: pindahkan job yang masih menunggu di subject rute (`jobs.ai.kind.<kind>`) ke subject v1.

Worker v2.0.0 menolak `schema_version: 2`, jadi pesan dari gateway V3 yang belum diproses akan masuk DLQ setelah
rollback. Skrip ini membaca pesan rute yang belum diselesaikan durable-nya (mulai dari ack floor, termasuk pesan
yang di-nak worker saat berhenti), membuang field v2 (`kind`, `task`, `input`; `schema_version` → 1), lalu:
  - job yang di KV sudah `completed`/`failed` → dilewati (tidak dijalankan dua kali),
  - job `task=embedding` → dilewati dan dibiarkan di subject rute (tidak ada padanan v1),
  - sisanya → di-publish ke subject tujuan (Msg-Id stabil per seq), lalu pesan aslinya dihapus dari stream.
Durable rute tidak disentuh (tidak ada fetch/ack/nak), sehingga skrip aman diulang.

Syarat: worker rute SUDAH dihentikan (durable tanpa pull request aktif, `num_waiting == 0`).

    # dry-run (default): hanya melaporkan, tidak mengubah apa pun
    python scripts/drain_v2_to_v1.py --url nats://<host>:4222 --kind analysis --durable ai-queue-worker-analysis
    # pindahkan sungguhan; job analisis sebaiknya kembali ke jalur berat
    python scripts/drain_v2_to_v1.py ... --target jobs.ai.heavy --apply

Keluaran: satu baris JSON per pesan + ringkasan. Exit 0 = selesai, 1 = ada yang dilewati, 2 = syarat tidak terpenuhi.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from typing import Any

import nats
from nats.errors import TimeoutError as NatsTimeout
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy
from nats.js.errors import KeyNotFoundError

V2_FIELDS = ("kind", "task", "input")
def nats_auth() -> dict:
    """Login NATS dari env: NATS_USER + NATS_PASSWORD (keduanya tidak kosong) atau NATS_TOKEN."""
    user, pw, tok = os.environ.get("NATS_USER"), os.environ.get("NATS_PASSWORD"), os.environ.get("NATS_TOKEN")
    opts = {"user": user, "password": pw} if user and pw else {}
    return {**opts, "token": tok} if tok else opts



class PreconditionError(RuntimeError):
    """Syarat drain tidak terpenuhi (worker rute masih jalan, durable salah)."""


def to_v1(raw: bytes) -> tuple[dict[str, Any] | None, str]:
    """Ubah payload job menjadi v1. Mengembalikan (payload, "ok") atau (None, alasan dilewati)."""
    try:
        data = json.loads(raw)
    except ValueError:
        return None, "bukan JSON"
    if not isinstance(data, dict) or not data.get("job_id"):
        return None, "tanpa job_id"
    if data.get("task") == "embedding" or data.get("input") is not None:
        return None, "embedding (tidak ada padanan v1)"
    out = {k: v for k, v in data.items() if k not in V2_FIELDS}
    out["schema_version"] = 1
    return out, "ok"


def emit(**fields: Any) -> None:
    print(json.dumps(fields, ensure_ascii=False), flush=True)


DONE_STATUSES = ("completed", "failed")


async def job_status(kv, job_id: str) -> str | None:
    try:
        entry = await kv.get(job_id)
    except KeyNotFoundError:
        return None
    try:
        return str(json.loads(entry.value).get("status"))
    except (ValueError, AttributeError):
        return None


async def drain(js, *, stream: str, kind: str, durable: str, subject: str, target: str, apply: bool,
                kv_bucket: str = "AI_JOB_STATE", batch: int = 50, fetch_timeout: float = 2.0) -> dict[str, int]:
    info = await js.consumer_info(stream, durable)
    if info.num_waiting:
        raise PreconditionError(f"durable {durable!r} masih punya {info.num_waiting} pull request aktif (worker "
                                "rute masih jalan?). Hentikan worker rute dulu.")
    if info.config.filter_subject not in (None, subject):
        raise PreconditionError(f"durable {durable!r} memfilter {info.config.filter_subject!r}, bukan {subject!r}")
    kv = await js.key_value(kv_bucket)
    last_seq = (await js.stream_info(stream)).state.last_seq
    first = info.ack_floor.stream_seq + 1
    counts = {"moved": 0, "would_move": 0, "skipped": 0, "already_done": 0}
    emit(event="start", kind=kind, durable=durable, subject=subject, target=target, apply=apply,
         from_seq=first, to_seq=last_seq, durable_pending=info.num_pending, durable_ack_pending=info.num_ack_pending)
    if first > last_seq:
        return counts

    # Consumer ephemeral tanpa ack: membaca saja, durable tidak berubah.
    sub = await js.pull_subscribe(subject, stream=stream, config=ConsumerConfig(
        deliver_policy=DeliverPolicy.BY_START_SEQUENCE, opt_start_seq=first, ack_policy=AckPolicy.NONE,
        inactive_threshold=30))
    try:
        done = False
        while not done:
            try:
                msgs = await sub.fetch(batch, timeout=fetch_timeout)
            except NatsTimeout:
                break
            for m in msgs:
                seq = m.metadata.sequence.stream
                if seq > last_seq:  # pesan yang datang setelah skrip mulai: bukan urusan rollback ini
                    done = True
                    break
                payload, reason = to_v1(m.data)
                if payload is None:
                    counts["skipped"] += 1
                    emit(event="skipped", seq=seq, reason=reason)
                    continue
                job_id = payload["job_id"]
                status = await job_status(kv, job_id)
                if status in DONE_STATUSES:
                    counts["already_done"] += 1
                    emit(event="already_done", seq=seq, job_id=job_id, status=status)
                    continue
                if not apply:
                    counts["would_move"] += 1
                    emit(event="would_move", seq=seq, job_id=job_id, status=status)
                    continue
                # Msg-Id stabil per seq: kalau skrip mati di antara publish dan hapus, ulangan tidak menggandakan.
                ack = await js.publish(target, json.dumps(payload).encode(),
                                       headers={"Nats-Msg-Id": f"drain-{stream}-{seq}"})
                await js.delete_msg(stream, seq)
                counts["moved"] += 1
                emit(event="moved", seq=seq, job_id=job_id, status=status, target=target, target_seq=ack.seq,
                     duplicate=bool(ack.duplicate))
            if msgs and msgs[-1].metadata.sequence.stream >= last_seq:
                break
    finally:
        await sub.unsubscribe()
    return counts


async def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--url", default=os.environ.get("NATS_URL", "nats://localhost:4222"))
    ap.add_argument("--stream", default=os.environ.get("NATS_STREAM", "AI_JOBS"))
    ap.add_argument("--kind", required=True, help="nama rute, mis. analysis")
    ap.add_argument("--durable", required=True, help="NATS_DURABLE worker rute itu")
    ap.add_argument("--subject", default=None, help="default jobs.ai.kind.<kind>")
    ap.add_argument("--target", default="jobs.ai.process", help="subject v1 tujuan (default jobs.ai.process)")
    ap.add_argument("--kv-bucket", default=os.environ.get("NATS_KV_BUCKET", "AI_JOB_STATE"))
    ap.add_argument("--apply", action="store_true", help="benar-benar memindahkan (default dry-run)")
    args = ap.parse_args()
    subject = args.subject or f"jobs.ai.kind.{args.kind}"
    if args.target.startswith("jobs.ai.kind."):
        print("--target harus subject v1 (jobs.ai.process / jobs.ai.heavy)", file=sys.stderr)
        return 2

    # Sekali jalan: gagal cepat (mis. login ditolak) daripada mencoba ulang terus.
    nc = await nats.connect(args.url, connect_timeout=10, max_reconnect_attempts=3, reconnect_time_wait=1,
                            **nats_auth())
    try:
        counts = await drain(nc.jetstream(), stream=args.stream, kind=args.kind, durable=args.durable,
                             subject=subject, target=args.target, apply=args.apply, kv_bucket=args.kv_bucket)
    except PreconditionError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    finally:
        await nc.drain()
    emit(event="summary", **counts, apply=args.apply)
    return 1 if counts["skipped"] else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
