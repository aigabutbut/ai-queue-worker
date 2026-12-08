"""Proxy TCP kecil untuk menirukan partisi jaringan tanpa root/iptables.

`partition()` berhenti meneruskan byte ke dua arah (koneksi tetap terbuka, tanpa data), `heal()` melanjutkan;
byte yang tertahan lalu terkirim (seperti jaringan yang pulih). Berjalan di event loop tes.
"""

from __future__ import annotations

import asyncio
import contextlib

from e2e_stack import free_port


class TcpProxy:
    def __init__(self, target_port: int) -> None:
        self.target_port = target_port
        self.port = free_port()
        self._open = asyncio.Event()
        self._open.set()
        self._server: asyncio.Server | None = None
        self._writers: list[asyncio.StreamWriter] = []

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", self.port)

    def partition(self) -> None:
        self._open.clear()

    def heal(self) -> None:
        self._open.set()

    async def stop(self) -> None:
        self._open.set()
        if self._server is not None:
            self._server.close()
        for w in self._writers:
            w.close()

    async def _handle(self, client_r: asyncio.StreamReader, client_w: asyncio.StreamWriter) -> None:
        up_r, up_w = await asyncio.open_connection("127.0.0.1", self.target_port)
        self._writers += [client_w, up_w]
        await asyncio.gather(self._pipe(client_r, up_w), self._pipe(up_r, client_w), return_exceptions=True)
        for w in (client_w, up_w):
            w.close()

    async def _pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        with contextlib.suppress(ConnectionError):
            while True:
                await self._open.wait()
                data = await reader.read(65536)
                if not data:
                    return
                await self._open.wait()  # byte yang terbaca tepat saat partisi ditahan sampai heal
                writer.write(data)
                await writer.drain()
