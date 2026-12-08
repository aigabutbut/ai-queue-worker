"""Kirim job contoh ke JetStream.

    python scripts/publish_job.py --prompt "Jelaskan NATS JetStream"
    python scripts/publish_job.py --job-id demo-1 --prompt "halo" --wait
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import uuid

import nats


def nats_auth() -> dict:
    """Login NATS dari env: NATS_USER + NATS_PASSWORD (keduanya tidak kosong) atau NATS_TOKEN."""
    user, pw, tok = os.environ.get("NATS_USER"), os.environ.get("NATS_PASSWORD"), os.environ.get("NATS_TOKEN")
    opts = {"user": user, "password": pw} if user and pw else {}
    return {**opts, "token": tok} if tok else opts


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default=os.environ.get("NATS_URL", "nats://localhost:4222"))
    ap.add_argument("--subject", default="jobs.ai.process")
    ap.add_argument("--job-id", default=None)
    ap.add_argument("--prompt", required=True)
    ap.add_argument("--system", default=None)
    ap.add_argument("--max-tokens", type=int, default=256)
    ap.add_argument("--wait", action="store_true", help="tunggu hasil di jobs.ai.completed")
    args = ap.parse_args()

    job_id = args.job_id or uuid.uuid4().hex
    payload = {"job_id": job_id, "prompt": args.prompt, "params": {"max_tokens": args.max_tokens},
               "metadata": {"source": "publish_job.py"}}
    if args.system:
        payload["system_prompt"] = args.system

    # Sekali jalan: gagal cepat (mis. login ditolak) daripada mencoba ulang terus.
    nc = await nats.connect(args.url, connect_timeout=10, max_reconnect_attempts=3, reconnect_time_wait=1,
                            **nats_auth())
    js = nc.jetstream()
    done = asyncio.Event()
    if args.wait:
        async def on_result(msg):
            data = json.loads(msg.data)
            if data.get("job_id") == job_id:
                print(json.dumps(data, indent=2, ensure_ascii=False))
                done.set()

        await nc.subscribe("jobs.ai.completed", cb=on_result)

    ack = await js.publish(args.subject, json.dumps(payload).encode(), headers={"Nats-Msg-Id": f"job-{job_id}"})
    print(f"published job_id={job_id} stream={ack.stream} seq={ack.seq}")
    if args.wait:
        await asyncio.wait_for(done.wait(), timeout=600)
    await nc.drain()


if __name__ == "__main__":
    asyncio.run(main())
