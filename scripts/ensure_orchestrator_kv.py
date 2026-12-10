"""Buat bucket KV ai-orchestrator (V5, CONTRACTS §7) bila belum ada. Jalankan sebagai admin NATS:

    NATS_USER=aiq-admin NATS_PASSWORD=... python scripts/ensure_orchestrator_kv.py --url nats://HOST:4222

* `ORCH_RUNS`: record run, history 1, TANPA TTL (run terminal dihapus pemindai orkestrator setelah RETENTION_DAYS).
* `ORCH_LEADER`: lease leader, TTL = 3 x TTL lease (orkestrator: lease 3 x SCAN_INTERVAL_S 5 = 15 dtk → 45 dtk).

Bucket yang sudah ada tidak diubah. User `aiq-orchestrator` tidak boleh membuat bucket (pola ADR 0001 §2).
"""

from __future__ import annotations

import argparse
import asyncio
import os

import nats
from nats.js.api import KeyValueConfig
from nats.js.errors import BucketNotFoundError


def auth() -> dict:
    user, pw, tok = os.environ.get("NATS_USER"), os.environ.get("NATS_PASSWORD"), os.environ.get("NATS_TOKEN")
    if user and pw:
        return {"user": user, "password": pw}
    return {"token": tok} if tok else {}


async def ensure(js, cfg: KeyValueConfig) -> bool:
    """True bila bucket baru dibuat."""
    try:
        await js.key_value(cfg.bucket)
        return False
    except BucketNotFoundError:
        await js.create_key_value(cfg)
        return True


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default=os.environ.get("NATS_URL", "nats://localhost:4222"))
    ap.add_argument("--leader-ttl", type=float, default=45, help="TTL bucket ORCH_LEADER (detik)")
    args = ap.parse_args()
    nc = await nats.connect(args.url, **auth())
    try:
        js = nc.jetstream()
        for cfg in (KeyValueConfig(bucket="ORCH_RUNS", history=1),
                    KeyValueConfig(bucket="ORCH_LEADER", history=1, ttl=args.leader_ttl)):
            created = await ensure(js, cfg)
            c = (await js.stream_info(f"KV_{cfg.bucket}")).config
            print(f"{cfg.bucket}: {'DIBUAT' if created else 'sudah ada (tidak diubah)'}; "
                  f"history={c.max_msgs_per_subject} max_age={c.max_age}s")
    finally:
        await nc.close()


if __name__ == "__main__":
    asyncio.run(main())
