"""Dead-letter publisher. Pemanggil hanya boleh `term()` setelah publish ini sukses (PubAck)."""

from __future__ import annotations

from .models import DeadLetter
from .sinks import JetStreamPublisher


class DeadLetterPublisher:
    def __init__(self, js: JetStreamPublisher, subject: str, timeout: float) -> None:
        self._js = js
        self._subject = subject
        self._timeout = timeout

    async def publish(self, letter: DeadLetter) -> None:
        """Melempar exception bila JetStream tidak mengonfirmasi (PubAck)."""
        msg_id = f"dlq-{letter.stream_sequence}" if letter.stream_sequence else None
        await self._js.publish(
            self._subject,
            letter.model_dump_json().encode(),
            timeout=self._timeout,
            headers={"Nats-Msg-Id": msg_id} if msg_id else None,
        )
