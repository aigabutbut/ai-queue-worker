"""Fake llama.cpp (`/v1/chat/completions`, `/health`) + fake Telegram Bot API untuk uji E2E.

Perilaku dikendalikan isi prompt (pesan terakhir):
  FAIL503        -> selalu HTTP 503
  SLOW:<n>       -> tidur n detik lalu sukses
  SLOWONCE:<n>   -> panggilan pertama tidur n detik, berikutnya cepat
  lainnya        -> sukses, output "echo:<prompt>"

`GET /stats` mengembalikan jumlah panggilan per prompt, teks alert Telegram, dan push Gatus yang diterima.
Jalankan: python fake_llama.py <port>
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
            return self._send(200, {"status": "ok"})
        if self.path == "/stats":
            with lock:
                return self._send(200, {"calls": dict(calls), "telegram": list(telegram), "gatus": list(gatus)})
        return self._send(404, {})

    def do_POST(self) -> None:
        if self.path.startswith("/api/v1/endpoints/"):  # Gatus external endpoint push
            url = urlsplit(self.path)
            with lock:
                gatus.append({"path": url.path, "query": dict(parse_qsl(url.query)),
                              "auth": self.headers.get("Authorization")})
            return self._send(200, {})
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path.startswith("/bot"):
            with lock:
                telegram.append(body["text"])
            return self._send(200, {"ok": True})

        prompt = body["messages"][-1]["content"]
        with lock:
            calls[prompt] += 1
            n = calls[prompt]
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
    ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
