"""Fake llama.cpp (`/v1/chat/completions`, `/health`) + fake Telegram Bot API untuk uji E2E.

Perilaku dikendalikan isi prompt (pesan terakhir):
  FAIL500        -> selalu HTTP 500 (kegagalan yang dihitung sebagai percobaan)
  FAIL503        -> selalu HTTP 503 (llama.cpp dianggap tidak tersedia → job ditunda)
  EMPTYLEN       -> HTTP 200, content kosong + finish_reason=length (token habis untuk reasoning)
  SLOW:<n>       -> tidur n detik lalu sukses
  SLOWONCE:<n>   -> panggilan pertama tidur n detik, berikutnya cepat
  lainnya        -> sukses, output "echo:<prompt>"
`POST /v1/embeddings`: satu vektor per teks `input`; dimensi 8, atau <n> bila teks pertama diawali `DIM:<n>:`.
Panggilan dicatat di `calls` dengan key `EMB:<teks pertama>`.
`POST /admin/down` / `POST /admin/up` menirukan llama.cpp mati / memuat model (semua request → 503).
`GET /slots` mengembalikan list sepanjang <slots> (seperti llama.cpp `--parallel`).

`GET /stats` mengembalikan jumlah panggilan per prompt, teks alert Telegram, push Gatus yang diterima, serta
request chat yang sedang berjalan (`active`) dan maksimumnya (`max_active`; di-reset `POST /admin/reset_max`).
Jalankan: python fake_llama.py <port> [slots]
"""

from __future__ import annotations

import json
import sys
import threading
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlsplit

calls: Counter[str] = Counter()
telegram: list[str] = []
gatus: list[dict] = []
active = 0
max_active = 0
slots = 1
down = threading.Event()  # set = tirukan llama.cpp mati / memuat model (HTTP 503)
lock = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args: object) -> None:
        pass

    def _send(self, code: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except BrokenPipeError:  # klien sudah memutus (mis. job dibatalkan)
            pass

    def do_GET(self) -> None:
        if self.path == "/health":
            if down.is_set():
                return self._send(503, {"error": {"code": 503, "message": "Loading model"}})
            return self._send(200, {"status": "ok"})
        if self.path == "/stats":
            with lock:
                return self._send(200, {"calls": dict(calls), "telegram": list(telegram), "gatus": list(gatus),
                                        "active": active, "max_active": max_active})
        if self.path == "/slots":
            return self._send(200, [{"id": i, "is_processing": False} for i in range(slots)])
        return self._send(404, {})

    def do_POST(self) -> None:
        global max_active
        if self.path == "/admin/reset_max":
            with lock:
                max_active = active
            return self._send(200, {})
        if self.path.startswith("/api/v1/endpoints/"):  # Gatus external endpoint push
            url = urlsplit(self.path)
            with lock:
                gatus.append({"path": url.path, "query": dict(parse_qsl(url.query)),
                              "auth": self.headers.get("Authorization")})
            return self._send(200, {})
        if self.path in ("/admin/down", "/admin/up"):
            (down.set if self.path == "/admin/down" else down.clear)()
            return self._send(200, {"down": down.is_set()})
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path.startswith("/bot"):
            with lock:
                telegram.append(body["text"])
            return self._send(200, {"ok": True})

        if down.is_set():
            return self._send(503, {"error": {"code": 503, "message": "Loading model"}})
        self._track(1)
        try:
            if self.path == "/v1/embeddings":
                self._embed(body)
            else:
                self._chat(body)
        finally:
            self._track(-1)

    @staticmethod
    def _track(delta: int) -> None:
        global active, max_active
        with lock:
            active += delta
            max_active = max(max_active, active)

    def _embed(self, body: dict) -> None:
        texts = body["input"]
        with lock:
            calls[f"EMB:{texts[0]}"] += 1
        dim = int(texts[0].split(":")[1]) if texts[0].startswith("DIM:") else 8
        data = [{"object": "embedding", "index": i,
                 "embedding": [round((i + 1) * 0.001 * (j + 1), 6) for j in range(dim)]}
                for i in range(len(texts))]
        return self._send(200, {"object": "list", "model": body["model"], "data": data,
                                "usage": {"prompt_tokens": len(texts), "total_tokens": len(texts)}})

    def _chat(self, body: dict) -> None:
        prompt = body["messages"][-1]["content"]
        with lock:
            calls[prompt] += 1
            n = calls[prompt]
        if prompt.startswith("EMPTYLEN"):
            return self._send(200, {
                "model": body["model"],
                "choices": [{"message": {"role": "assistant", "content": "", "reasoning_content": "hmm..."},
                             "finish_reason": "length"}],
                "usage": {"completion_tokens": body.get("max_tokens", 0)},
            })
        if prompt.startswith("FAIL500"):
            return self._send(500, {"error": "internal"})
        if prompt.startswith("FAIL503"):
            return self._send(503, {"error": "loading model"})
        if prompt.startswith("SLOW:"):
            time.sleep(float(prompt.split(":")[1]))
        if prompt.startswith("SLOWONCE:") and n == 1:
            time.sleep(float(prompt.split(":")[1]))
        return self._send(200, {
            "model": body["model"],
            "choices": [{"message": {"role": "assistant", "content": f"echo:{prompt}"}, "finish_reason": "stop"}],
            "usage": {"total_tokens": 7},
        })


if __name__ == "__main__":
    if len(sys.argv) > 2:
        slots = int(sys.argv[2])
    ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
