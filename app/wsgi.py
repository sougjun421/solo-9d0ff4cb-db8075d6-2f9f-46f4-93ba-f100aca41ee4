"""WSGI entrypoint used by gunicorn in the compose ``control`` service."""
from __future__ import annotations

import atexit

from . import create_app

# One application process per container: the run registry is in memory, so the
# gunicorn config must use threads (``--workers 1 --threads N``), never
# multiple worker processes.
app = create_app()

# gunicorn's shutdown does not run module-level cleanup on its own; stop the
# preflight monitor thread so a reloaded/stopped control plane exits cleanly.
atexit.register(app.extensions["preflights"].shutdown)
