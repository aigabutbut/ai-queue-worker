"""Entrypoint: `python -m ai_worker`."""

from __future__ import annotations

import asyncio
import logging
import sys

from pydantic import ValidationError

from .config import Settings
from .errors import StartupError
from .log import setup_logging
from .worker import Worker


def main() -> int:
    try:
        settings = Settings()
    except ValidationError as exc:
        setup_logging("ERROR")
        logging.getLogger("ai_worker").error("konfigurasi tidak valid", extra={"errors": exc.errors(
            include_url=False, include_input=False)})
        return 2
    setup_logging(settings.log_level, service="ai-queue-worker", worker_id=settings.worker_id)
    try:
        asyncio.run(Worker(settings).run())
    except StartupError as exc:
        logging.getLogger("ai_worker").error("gagal start", extra={"error": str(exc)})
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
