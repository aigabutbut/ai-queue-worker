from __future__ import annotations

import asyncio
import sys

from pydantic import ValidationError

from ai_worker.log import setup_logging

from .config import RunnerSettings
from .runner import Runner


def main() -> int:
    try:
        settings = RunnerSettings()
    except ValidationError as exc:
        print(f"konfigurasi agent-runner tidak valid:\n{exc}", file=sys.stderr)
        return 2
    setup_logging(settings.log_level, worker_id=settings.runner_id, service="agent-runner")
    return asyncio.run(Runner(settings).run())


if __name__ == "__main__":
    sys.exit(main())
