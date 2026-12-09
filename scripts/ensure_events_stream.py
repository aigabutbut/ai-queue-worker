"""Buat stream AI_EVENTS (`ai.events.>`, 7 hari / 1 GB, discard=old) bila belum ada. Jalankan sebagai admin NATS:

    NATS_USER=aiq-admin NATS_PASSWORD=... python scripts/ensure_events_stream.py --url nats://HOST:4222

Stream yang sudah ada tidak diubah. Worker/agent-runner (user aiq-worker / agent-runner) hanya boleh publish
event; mereka tidak punya izin membuat stream (ADR 0001 §2).
"""

from __future__ import annotations

import argparse
import asyncio
import os

import nats

from ai_common.events import ensure_events_stream


def auth() -> dict:
    user, pw, tok = os.environ.get("NATS_USER"), os.environ.get("NATS_PASSWORD"), os.environ.get("NATS_TOKEN")
    if user and pw:
        return {"user": user, "password": pw}
    return {"token": tok} if tok else {}


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default=os.environ.get("NATS_URL", "nats://localhost:4222"))
    ap.add_argument("--stream", default="AI_EVENTS")
    args = ap.parse_args()
    nc = await nats.connect(args.url, **auth())
    try:
        created = await ensure_events_stream(nc.jetstream(), args.stream)
        info = await nc.jetstream().stream_info(args.stream)
        c = info.config
        print(f"{args.stream}: {'DIBUAT' if created else 'sudah ada (tidak diubah)'}; subjects={c.subjects} "
              f"max_age={c.max_age}s max_bytes={c.max_bytes} discard={c.discard}")
    finally:
        await nc.close()


if __name__ == "__main__":
    asyncio.run(main())
