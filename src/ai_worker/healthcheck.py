"""Docker HEALTHCHECK: sehat jika fetch loop menyentuh file alive dalam MAX_AGE detik terakhir."""

from __future__ import annotations

import os
import sys
import time

MAX_AGE = float(os.environ.get("HEALTHCHECK_MAX_AGE", "60"))


def main() -> int:
    path = os.environ.get("ALIVE_FILE", "/tmp/worker.alive")
    try:
        age = time.time() - os.path.getmtime(path)
    except OSError:
        return 1
    return 0 if age <= MAX_AGE else 1


if __name__ == "__main__":
    sys.exit(main())
