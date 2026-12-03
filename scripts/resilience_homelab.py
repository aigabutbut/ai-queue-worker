"""Uji ketahanan ai-queue-worker terhadap stack yang SEDANG BERJALAN (destruktif: me-restart container).

Dijalankan dari host Proxmox; Docker di VM dikendalikan lewat `qm guest exec <VMID>` (butuh QEMU guest
agent). Skenario:
  dup      duplikasi job_id, payload invalid → DLQ, error permanen llama.cpp (konteks) → DLQ
  conc     6 job bersamaan: batas LLM_MAX_CONCURRENCY dan max_ack_pending
  graceful restart worker (SIGTERM) saat job pendek & panjang (> SHUTDOWN_TIMEOUT) berjalan
  kill     worker di-SIGKILL saat job berjalan → redelivery + klaim ulang
  outage   llama.cpp dihentikan OUTAGE_SECONDS lalu dihidupkan → job ditunda, bukan DLQ
  tokens   max_tokens sangat kecil: tidak boleh ada job completed dengan jawaban kosong
  persist  restart NATS + worker → status/hasil di KV dan file tetap utuh

Usage:
  RT_HOST=10.0.0.5 RT_VMID=100 RT_LLAMA_CTR=llama python scripts/resilience_homelab.py   # semua (±10 menit)
  OUTAGE_SECONDS=90 python scripts/resilience_homelab.py outage

Konfigurasi lewat env:
  wajib    RT_HOST=<ip host Docker> RT_VMID=<vmid Proxmox> RT_LLAMA_CTR=<container llama.cpp>
  opsional RT_GATEWAY_KEY_FILE=/root/.ai-gateway-key RT_WORKER=ai-queue-worker-worker-1
           RT_NATS_CTR=ai-queue-worker-nats-1
  RT_LLAMA_PORT=8080 RT_METRICS_PORT=9108 RT_GATEWAY_PORT=8088 RT_NATS_PORT=4222

Catatan: Gatus/monitoring akan mengirim alert down → pulih selama uji. Semua job memakai prefix unik
`rt<angka>-` dan container selalu dinyalakan kembali di akhir (blok cleanup).
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

import nats
from nats.js.errors import KeyNotFoundError

_missing = [k for k in ("RT_HOST", "RT_VMID", "RT_LLAMA_CTR") if not os.environ.get(k)]
if _missing:
    sys.exit(f"set env {', '.join(_missing)} (lihat docstring)")
VMID = os.environ["RT_VMID"]
HOST = os.environ["RT_HOST"]
NATS_URL = f"nats://{HOST}:{os.environ.get('RT_NATS_PORT', '4222')}"
LLAMA = f"http://{HOST}:{os.environ.get('RT_LLAMA_PORT', '8080')}"
METRICS = f"http://{HOST}:{os.environ.get('RT_METRICS_PORT', '9108')}/metrics"
GATEWAY = f"http://{HOST}:{os.environ.get('RT_GATEWAY_PORT', '8088')}"
WORKER = os.environ.get("RT_WORKER", "ai-queue-worker-worker-1")
NATS_CTR = os.environ.get("RT_NATS_CTR", "ai-queue-worker-nats-1")
LLAMA_CTR = os.environ["RT_LLAMA_CTR"]
OUTAGE_SECONDS = float(os.environ.get("OUTAGE_SECONDS", "20"))
RUN = f"rt{int(time.time()) % 100000}"
with open(os.environ.get("RT_GATEWAY_KEY_FILE", "/root/.ai-gateway-key")) as _fh:
    GW_KEY = _fh.read().strip()

results: list[tuple[str, bool, str]] = []
T0 = time.monotonic()


def log(msg: str) -> None:
    print(f"[{time.monotonic() - T0:7.1f}s] {msg}", flush=True)


def check(name: str, cond: bool, detail: str = "") -> None:
    results.append((name, bool(cond), detail))
    log(("PASS " if cond else "FAIL ") + name + (f"  [{detail}]" if detail else ""))


def vm(cmd: str, timeout: int = 120) -> str:
    out = subprocess.run(["qm", "guest", "exec", VMID, "--timeout", str(timeout), "--", "sh", "-c", cmd],
                         capture_output=True, text=True, timeout=timeout + 30)
    d = json.loads(out.stdout)
    return (d.get("out-data", "") + d.get("err-data", "")).strip()


def http_get(url: str, timeout: float = 5) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except Exception as e:  # koneksi ditolak, dll.
        return 0, repr(e)


def gateway(method: str, path: str, body: dict | None = None, timeout: float = 400) -> tuple[int, dict]:
    req = urllib.request.Request(GATEWAY + path, method=method,
                                 data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json", "X-API-Key": GW_KEY})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def metric(name: str) -> float | None:
    st, body = http_get(METRICS)
    if st != 200:
        return None
    for line in body.splitlines():
        if line.startswith(name + " ") or line.startswith(name + "{"):
            return float(line.rsplit(" ", 1)[1])
    return None


def gpu() -> str:
    return vm("nvidia-smi --query-gpu=memory.used,utilization.gpu --format=csv,noheader", 20)


class Ctx:
    def __init__(self) -> None:
        self.completed: dict[str, list[dict]] = {}
        self.dlq: dict[str, list[dict]] = {}

    async def setup(self) -> None:
        self.nc = await nats.connect(NATS_URL, max_reconnect_attempts=-1, reconnect_time_wait=1)
        self.js = self.nc.jetstream()
        self.kv = await self.js.key_value("AI_JOB_STATE")

        async def on_completed(m):
            d = json.loads(m.data)
            self.completed.setdefault(d["job_id"], []).append(d)

        async def on_dlq(m):
            d = json.loads(m.data)
            self.dlq.setdefault(str(d.get("job_id")), []).append(d)

        await self.nc.subscribe("jobs.ai.completed", cb=on_completed)
        await self.nc.subscribe("jobs.ai.dlq", cb=on_dlq)

    async def publish(self, job_id: str, prompt: str, max_tokens: int = 256, msg_id: str | None = None,
                      raw: bytes | None = None) -> None:
        data = raw if raw is not None else json.dumps({
            "job_id": job_id, "prompt": prompt, "system_prompt": "Jawab dalam Bahasa Indonesia.",
            "params": {"max_tokens": max_tokens}, "metadata": {"agent": "resilience-test", "run": RUN}}).encode()
        await self.js.publish("jobs.ai.process", data, headers={"Nats-Msg-Id": msg_id or f"{job_id}-{time.time()}"})

    async def state(self, job_id: str) -> dict | None:
        try:
            return json.loads((await self.kv.get(job_id)).value)
        except KeyNotFoundError:
            return None

    async def wait_state(self, job_id: str, statuses: tuple[str, ...], timeout: float) -> dict | None:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            st = await self.state(job_id)
            if st and st["status"] in statuses:
                return st
            await asyncio.sleep(0.5)
        return await self.state(job_id)

    async def consumer(self):
        return await self.js.consumer_info("AI_JOBS", "ai-queue-worker")

    async def wait_worker_ready(self, timeout: float = 90) -> bool:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if "true" in vm(f"docker inspect -f '{{{{.State.Running}}}}' {WORKER}", 20):
                st, _ = http_get(METRICS, 3)
                if st == 200:
                    return True
            await asyncio.sleep(2)
        return False


LONG = "Tulis esai sekitar 700 kata tentang sejarah komputer, dengan beberapa paragraf."


# --------------------------------------------------------------------------- tests
async def t_duplicate_dlq(c: Ctx) -> None:
    log("== T4: duplikasi, payload invalid, error permanen (DLQ)")
    jid = f"{RUN}-dup"
    await c.publish(jid, "Sebutkan satu warna.", 512, msg_id=f"{jid}-a")
    st = await c.wait_state(jid, ("completed", "failed"), 120)
    check("T4 job pertama selesai", st and st["status"] == "completed", st and st["status"])
    calls_before = metric("ai_worker_llm_latency_seconds_count")
    await c.publish(jid, "Sebutkan satu warna.", 512, msg_id=f"{jid}-b")  # Msg-Id beda → lolos dedup JetStream
    await asyncio.sleep(4)
    st2 = await c.state(jid)
    calls_after = metric("ai_worker_llm_latency_seconds_count")
    check("T4 duplikat job_id tidak memicu inference ulang",
          st2["attempts"] == 1 and calls_after == calls_before,
          f"attempts={st2['attempts']} llm_calls {calls_before}->{calls_after}")
    code, body = await asyncio.to_thread(gateway, "POST", "/v1/jobs?wait=5", {"job_id": jid, "prompt": "x"})
    check("T4 gateway: job_id lama → hasil tersimpan", code == 200 and body["result"]["output"],
          f"HTTP {code} {body.get('status')}")

    bad = f"{RUN}-invalid"
    await c.publish(bad, "", raw=b'{"job_id": "' + bad.encode() + b'", "prompt": ""}')
    end = time.monotonic() + 30
    while time.monotonic() < end and not c.dlq.get("None"):
        await asyncio.sleep(0.5)
    check("T4 payload invalid → DLQ", bool(c.dlq.get("None")),
          (c.dlq.get("None") or [{}])[-1].get("reason", "tidak ada"))

    big = f"{RUN}-ctx-overflow"
    await c.publish(big, "kata " * 30000, 64)  # ~30k token > konteks 16384
    st = await c.wait_state(big, ("completed", "failed"), 180)
    letter = (c.dlq.get(big) or [{}])[-1]
    check("T4 error permanen dari llama.cpp (konteks terlampaui) → DLQ tanpa retry",
          st and st["status"] == "failed" and letter.get("reason") == "permanent_failure"
          and letter.get("attempts") == 1,
          f"status={st and st['status']} reason={letter.get('reason')} attempts={letter.get('attempts')} "
          f"err={(letter.get('error') or '')[:90]}")


async def t_concurrency(c: Ctx) -> None:
    log("== T3: 6 job bersamaan (WORKER_CONCURRENCY=2, LLM_MAX_CONCURRENCY=1)")
    ids = [f"{RUN}-conc-{i}" for i in range(6)]
    samples: list[tuple[float, float, int]] = []
    stop = asyncio.Event()

    async def sampler():
        while not stop.is_set():
            active = metric("ai_worker_llm_active_requests") or 0
            ci = await c.consumer()
            samples.append((time.monotonic(), active, ci.num_ack_pending))
            await asyncio.sleep(0.5)

    gpu_before = await asyncio.to_thread(gpu)
    t = asyncio.create_task(sampler())
    start = time.monotonic()
    # 1024 token: cukup untuk reasoning (gpt-oss/qwen3 thinking) + jawaban singkat.
    await asyncio.gather(*(c.publish(j, f"Jelaskan singkat konsep nomor {i} dari jaringan komputer.", 1024)
                           for i, j in enumerate(ids)))
    await asyncio.sleep(8)
    gpu_during = await asyncio.to_thread(gpu)
    sts = [await c.wait_state(j, ("completed", "failed"), 900) for j in ids]
    elapsed = time.monotonic() - start
    stop.set()
    await t
    done = sum(1 for s in sts if s and s["status"] == "completed")
    max_llm = max(s[1] for s in samples)
    max_ack = max(s[2] for s in samples)
    check("T3 semua 6 job selesai", done == 6, f"{done}/6 dalam {elapsed:.0f}s")
    check("T3 inference aktif tidak pernah > LLM_MAX_CONCURRENCY (1)", max_llm <= 1, f"max={max_llm:g}")
    check("T3 pesan in-flight tidak pernah > max_ack_pending (2)", max_ack <= 2, f"max={max_ack}")
    durs = [s["result"]["duration_ms"] for s in sts if s and s.get("result")]
    log(f"   durasi per job (ms): {durs} | GPU sebelum: {gpu_before} | saat beban: {gpu_during}")
    qsum, qcount = metric("ai_worker_queue_wait_seconds_sum"), metric("ai_worker_queue_wait_seconds_count")
    log(f"   rata-rata antre slot inference: {qsum / qcount:.1f}s (kumulatif sejak start worker)")


async def _restart_during(c: Ctx, jid: str, prompt: str, max_tokens: int) -> tuple[dict | None, str, float]:
    await c.publish(jid, prompt, max_tokens)
    await c.wait_state(jid, ("processing",), 60)
    await asyncio.sleep(3)
    t = time.monotonic()
    await asyncio.to_thread(vm, f"docker restart {WORKER}", 150)
    took = time.monotonic() - t
    st = await c.wait_state(jid, ("completed", "failed"), 300)
    logs = await asyncio.to_thread(
        vm, f"docker logs --since 6m {WORKER} 2>&1 | grep '{jid}' | grep -c 'dibatalkan (shutdown)'", 30)
    await c.wait_worker_ready()
    return st, logs.strip(), took


async def t_graceful_restart(c: Ctx) -> None:
    log("== T1a: restart worker (SIGTERM) saat job pendek berjalan (< SHUTDOWN_TIMEOUT 60s)")
    st, cancelled, took = await _restart_during(
        c, f"{RUN}-graceful-short", "Jelaskan dalam empat kalimat apa itu antrean pesan.", 400)
    check("T1a job pendek diselesaikan dulu sebelum worker berhenti",
          st and st["status"] == "completed" and cancelled == "0" and st["attempts"] == 1,
          f"status={st and st['status']} attempts={st and st['attempts']} dibatalkan={cancelled}x restart={took:.0f}s")

    log("== T1a': restart worker saat job panjang berjalan (> SHUTDOWN_TIMEOUT 60s)")
    st, cancelled, took = await _restart_during(
        c, f"{RUN}-graceful-long",
        "Tulis esai sangat panjang sekitar 2500 kata tentang sejarah komputer dari abad ke-19 sampai sekarang.",
        # > SHUTDOWN_TIMEOUT di model cepat (~30 tok/s), tetap < JOB_TIMEOUT di model lambat (~12 tok/s).
        2500)
    check("T1a' job panjang dibatalkan, dikembalikan ke antrean, lalu selesai (attempt tidak dihitung)",
          st and st["status"] == "completed" and cancelled == "1" and st["attempts"] == 1,
          f"status={st and st['status']} attempts={st and st['attempts']} dibatalkan={cancelled}x restart={took:.0f}s")


async def t_kill_restart(c: Ctx) -> None:
    log("== T1b: worker di-SIGKILL (crash) saat job berjalan")
    jid = f"{RUN}-crash"
    await c.publish(jid, LONG, 1500)
    await c.wait_state(jid, ("processing",), 60)
    await asyncio.sleep(3)
    out = await asyncio.to_thread(vm, f"docker kill -s KILL {WORKER}", 60)
    log(f"   worker di-kill ({out}); KV: {(await c.state(jid))['status']}")
    await asyncio.sleep(3)
    await asyncio.to_thread(vm, f"docker start {WORKER}", 60)
    ready = await c.wait_worker_ready()
    log(f"   worker start lagi, siap={ready}; menunggu redelivery setelah ack_wait (60s)")
    st = await c.wait_state(jid, ("completed", "failed"), 300)
    check("T1b job selesai setelah crash (redelivery + klaim ulang)", st and st["status"] == "completed",
          st and st["status"])
    check("T1b percobaan dihitung 2 (crash bukan duplikasi hasil)", st and st["attempts"] == 2,
          f"attempts={st and st['attempts']}, hasil dipublish {len(c.completed.get(jid, []))}x")


async def t_llama_outage(c: Ctx) -> None:
    log("== T2: llama.cpp dimatikan sementara lalu dihidupkan")
    jid = f"{RUN}-outage"
    out = await asyncio.to_thread(vm, f"docker stop {LLAMA_CTR}", 60)
    t_down = time.monotonic()
    log(f"   {out} dihentikan")
    await c.publish(jid, "Sebutkan ibu kota Indonesia.", 1024)
    hold = OUTAGE_SECONDS
    await asyncio.sleep(hold)
    st_mid = await c.state(jid)
    log(f"   {hold:.0f}s setelah llama mati: status={st_mid and st_mid['status']} "
        f"attempts={st_mid and st_mid['attempts']}")
    await asyncio.to_thread(vm, f"docker start {LLAMA_CTR}", 60)
    t_up = time.monotonic()
    while time.monotonic() - t_up < 180 and (await asyncio.to_thread(http_get, LLAMA + "/health"))[0] != 200:
        await asyncio.sleep(1)
    log(f"   llama siap lagi {time.monotonic() - t_up:.0f}s setelah start "
        f"(total down {time.monotonic() - t_down:.0f}s)")
    st = await c.wait_state(jid, ("completed", "failed"), 240)
    letter = (c.dlq.get(jid) or [{}])[-1]
    check("T2 job yang dikirim saat llama mati tetap selesai setelah llama pulih",
          st and st["status"] == "completed" and st["result"]["attempt"] == 1,
          f"status={st and st['status']} attempt={st and (st.get('result') or {}).get('attempt')} "
          f"dlq_reason={letter.get('reason')}")
    jid2 = f"{RUN}-after-outage"
    await c.publish(jid2, "Sebutkan satu planet.", 1024)
    st2 = await c.wait_state(jid2, ("completed", "failed"), 120)
    check("T2 job baru setelah pemulihan berjalan normal", st2 and st2["status"] == "completed", st2 and st2["status"])


async def t_persistence(c: Ctx) -> None:
    log("== T5: hasil tetap tersimpan setelah restart worker + NATS")
    done = [k for k in c.completed if k.startswith(RUN)]
    before = {j: (await c.state(j)) for j in done}
    await c.nc.drain()
    out = await asyncio.to_thread(vm, f"docker restart {NATS_CTR} && docker restart {WORKER}", 200)
    log(f"   restart: {out}")
    await asyncio.sleep(5)
    await c.setup()
    await c.wait_worker_ready()
    ok, missing = 0, []
    for j, st in before.items():
        now = await c.state(j)
        same_output = (now or {}).get("result", {}) == st.get("result", {}) if now else False
        if now and now["status"] == st["status"] and same_output:
            ok += 1
        else:
            missing.append(j)
    check("T5 status + hasil di KV identik setelah restart NATS & worker", not missing and ok == len(before),
          f"{ok}/{len(before)} cocok")
    files = await asyncio.to_thread(vm, f"docker exec {WORKER} sh -c 'ls /data/results | grep -c ^{RUN}-'", 30)
    want = sum(1 for st in before.values() if st["status"] == "completed")
    check("T5 file hasil di volume tetap ada", files.strip() == str(want), f"{files.strip()} file / {want} completed")
    one = next((j for j, st in before.items() if st["status"] == "completed"), None)
    code, body = await asyncio.to_thread(gateway, "GET", f"/v1/jobs/{one}")
    check("T5 gateway masih bisa membaca hasil lama", code == 200 and body["status"] == "completed", f"HTTP {code}")
    ci = await c.consumer()
    check("T5 consumer bersih (tidak ada pesan menggantung)", ci.num_ack_pending == 0 and ci.num_pending == 0,
          f"ack_pending={ci.num_ack_pending} pending={ci.num_pending}")


async def t_token_budget(c: Ctx) -> None:
    log("== T6: max_tokens sangat kecil (model reasoning bisa menghabiskannya sebelum menjawab)")
    outcomes = []
    for i, (prompt, tokens) in enumerate([
        ("Hitung 17 x 23 dan jelaskan langkahnya.", 8),
        ("Apa perbedaan TCP dan UDP? Jelaskan rinci.", 24),
    ]):
        jid = f"{RUN}-tokens-{i}"
        await c.publish(jid, prompt, tokens)
        st = await c.wait_state(jid, ("completed", "failed"), 600)
        out = ((st or {}).get("result") or {}).get("output")
        letter = (c.dlq.get(jid) or [{}])[-1]
        outcomes.append((tokens, st and st["status"], out, letter.get("error", "")))
        log(f"   max_tokens={tokens}: status={st and st['status']} output={out!r:.40} "
            f"dlq={letter.get('error', '')[:70]}")
    unfinished = [o for o in outcomes if o[1] not in ("completed", "failed")]
    check("T6 semua job mencapai status akhir", not unfinished, f"{len(unfinished)} belum selesai")
    bad = [o for o in outcomes if o[1] == "completed" and not (o[2] or "").strip()]
    ok_failed = all("max_tokens" in o[3] for o in outcomes if o[1] == "failed")
    check("T6 tidak ada job completed dengan jawaban kosong", not bad, f"{len(bad)} kosong")
    check("T6 job yang gagal karena token membawa pesan max_tokens yang jelas", ok_failed,
          ", ".join(f"{o[0]}→{o[1]}" for o in outcomes))


TESTS = {"dup": t_duplicate_dlq, "conc": t_concurrency, "graceful": t_graceful_restart,
         "kill": t_kill_restart, "outage": t_llama_outage, "tokens": t_token_budget, "persist": t_persistence}


async def main() -> int:
    selected = sys.argv[1:] or list(TESTS)
    log(f"run id {RUN}; tests: {selected}")
    c = Ctx()
    await c.setup()
    try:
        for name in selected:
            try:
                await TESTS[name](c)
            except Exception as exc:
                check(f"{name} error tak terduga", False, repr(exc)[:200])
    finally:
        # Pastikan semua layanan hidup kembali apa pun hasilnya.
        out = await asyncio.to_thread(vm, f"docker start {LLAMA_CTR} {NATS_CTR} {WORKER}", 60)
        log(f"cleanup: docker start -> {out.replace(chr(10), ' ')}")
        if not c.nc.is_closed:
            await c.nc.drain()
    failed = [r for r in results if not r[1]]
    log(f"SELESAI: {len(results) - len(failed)}/{len(results)} lulus")
    for n, ok, d in results:
        print(f"  {'✅' if ok else '❌'} {n}" + (f" — {d}" if d else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
