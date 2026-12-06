"""FastAPI app for the ops-wall dashboard.

Serves the static frontend and pushes OpsWallState.snapshot() over a websocket
at ~4 Hz. The HTML is served with no-cache so a browser never holds a stale JS
across runs. A /healthz endpoint summarises the consumer connection for the
"empty dashboard, no reason given" case. /data-flow serves docs/data-flow.html,
which the header's "Data flow" link opens over the wall (D-075), on the presenter's wall only
(D-104): elsewhere it is not found.

`ops-wall --validate-setup` serves create_setup_app instead: static/setup.html, the setup
check alone, fed over the same websocket loop from a SetupCheckState.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections.abc import Callable
from pathlib import Path

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

from scripts.opswall.setup_check import SetupCheckState
from scripts.opswall.state import SECURITY_ROW, OpsWallState

logger = logging.getLogger("ops-wall.server")

STATIC_DIR = Path(__file__).parent / "static"
# The data-flow diagram, generated into docs/ by .scratch/data-flow/build.py. Read on
# every request, like the index, so a rebuild shows on the next open.
DATA_FLOW = Path(__file__).resolve().parents[2] / "docs" / "data-flow.html"
PUSH_INTERVAL_SEC = 0.25  # 4 Hz, matches F1 pit wall
NO_CACHE = {"Cache-Control": "no-cache, no-store, must-revalidate"}


class NoCacheStaticFiles(StaticFiles):
    """Serve assets with no-store. Workshop attendees reopen the same URL across
    runs; a stale opswall.js is confusing in a way the cost of re-sending 30 KB
    of JS isn't."""

    def is_not_modified(self, response_headers, request_headers) -> bool:
        return False

    async def get_response(self, path, scope):
        response = await super().get_response(path, scope)
        response.headers.update(NO_CACHE)
        return response


def create_app(state: OpsWallState) -> FastAPI:
    app = FastAPI(title="Ops wall")
    app.mount("/static", NoCacheStaticFiles(directory=STATIC_DIR), name="static")

    @app.get("/")
    async def index() -> HTMLResponse:
        return HTMLResponse((STATIC_DIR / "index.html").read_text(), headers=NO_CACHE)

    @app.get("/data-flow")
    async def data_flow() -> HTMLResponse:
        if not state.diagram:  # the presenter's wall's only (D-104)
            raise HTTPException(status_code=404)
        return HTMLResponse(DATA_FLOW.read_text(encoding="utf-8"), headers=NO_CACHE)

    @app.get("/healthz")
    async def healthz() -> dict:
        snap = state.snapshot()
        return {
            "status": "ok",
            "updatedAt": snap["updatedAt"],
            "connectionErrors": snap["connectionErrors"],
            # The services' rows: the "Code security incidents" row is none (D-070).
            "serviceCount": sum(1 for s in snap["services"] if s["row"] != SECURITY_ROW),
        }

    @app.websocket("/ws")
    async def ws(socket: WebSocket) -> None:
        await _push_snapshots(socket, state.snapshot)

    return app


def create_setup_app(state: SetupCheckState) -> FastAPI:
    """`ops-wall --validate-setup`: the setup check's page and its websocket, nothing else."""
    app = FastAPI(title="Ops wall · setup check")
    app.mount("/static", NoCacheStaticFiles(directory=STATIC_DIR), name="static")

    @app.get("/")
    async def index() -> HTMLResponse:
        return HTMLResponse((STATIC_DIR / "setup.html").read_text(), headers=NO_CACHE)

    @app.websocket("/ws")
    async def ws(socket: WebSocket) -> None:
        await _push_snapshots(socket, state.snapshot)

    return app


async def _push_snapshots(socket: WebSocket, snapshot: Callable[[], dict]) -> None:
    """Send `snapshot()` as JSON at PUSH_INTERVAL_SEC until the page goes away."""
    await socket.accept()
    try:
        while True:
            # default=str: Avro decoders can return datetimes/Decimals the
            # stdlib json encoder refuses; stringifying is right for a UI
            # that only reads the value as a label.
            payload = json.dumps(snapshot(), separators=(",", ":"), default=str)
            await socket.send_text(payload)
            await asyncio.sleep(PUSH_INTERVAL_SEC)
    except WebSocketDisconnect:
        pass
    except (RuntimeError, ConnectionError):
        with contextlib.suppress(Exception):
            await socket.close()
