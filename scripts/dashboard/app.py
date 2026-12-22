"""`uv run dashboard` — local live dashboard for the Self-Healing IT workshop.

Reads the attendee's topics with the Kafka + Schema Registry keys on their credential
card (``credentials.env`` or ``--creds <prefix>.env``) into an DashboardState
(``scripts/dashboard/consumer.py``), serves a FastAPI + static-JS
single-page app at http://localhost:8000 (8081 with ``--demo``), and pushes updates over a websocket at
~4 Hz. Only consumes — never touches Flink, never produces, costs nothing beyond
the Kafka egress. Missing topics are not fatal — the dashboard renders with empty
charts, and ``/healthz`` carries the reason. Stop with Ctrl-C.

The hackathon view is the default: ten topics, the inputs, the teams' decisions and the score.
``--demo`` gives the demo view, today's dashboard over the reference pipeline's intermediate tables
too: fourteen topics (D-090). Both views link to the data-flow diagram (D-125).

``--dummy`` feeds the dashboard in-process instead (``scripts/dashboard/dummy.py``): data-gen's
simulation and a fake of the reference pipeline, in the records' production format, with no Kafka
and no credential card. The page looks the same; only the terminal says the data is dummy.

``--validate-setup`` serves the setup check in place of the dashboard: one consumer reads
``hackathon_ready`` from the beginning (``scripts/dashboard/setup_check.py``), and the page shows a
waiting message until its record arrives, then the record.
"""

from __future__ import annotations

import argparse
import logging
import sys
import threading
import webbrowser
from collections.abc import Callable

import uvicorn
from fastapi import FastAPI

from scripts.common.credentials import load_card
from scripts.dashboard.consumer import start_setup_check_thread, start_threads
from scripts.dashboard.dummy import start_dummy_thread
from scripts.dashboard.feed import Feed
from scripts.dashboard.server import create_app, create_setup_app
from scripts.dashboard.setup_check import SetupCheckState
from scripts.dashboard.state import DashboardState

logger = logging.getLogger("dashboard")


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="dashboard — live Self-Healing IT dashboard")
    p.add_argument("--creds", help="Path to your <prefix>.env credential card (default: credentials.env)")
    p.add_argument("--port", type=int, help="Local port (default 8000, or 8081 with --demo)")
    p.add_argument(
        "--host", default="127.0.0.1",
        help="Bind host (default 127.0.0.1; use 0.0.0.0 to show on a second device)",
    )
    p.add_argument("--no-browser", action="store_true", help="Do not auto-open a browser")
    p.add_argument(
        "--demo",
        action="store_true",
        help="The demo view: the full dashboard over the reference pipeline's intermediate tables "
        "(default: the hackathon view, the inputs, the teams' decisions and the score)",
    )
    p.add_argument(
        "--dummy",
        action="store_true",
        help="Feed the dashboard dummy data in-process: data-gen's simulation and a fake pipeline, "
        "no Kafka and no credential card",
    )
    p.add_argument("--seed", type=int, help="With --dummy: seed the simulation, so a run can be replayed")
    p.add_argument(
        "--validate-setup",
        action="store_true",
        help="Show only the setup check: wait for the hackathon_ready record and display it",
    )
    p.add_argument("-v", "--verbose", action="store_true", help="Also log consumer debug lines")
    return p


def main() -> None:
    args = _parser().parse_args()
    if args.port is None:  # the demo view on a port of its own, so it can run beside the hackathon one
        args.port = 8081 if args.demo else 8000
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )
    if args.dummy and not args.validate_setup:
        logger.info("Dummy data: data-gen's simulation and a fake pipeline, nothing read from Kafka")
        app, stop = _dashboard(None, demo=args.demo, dummy=True, seed=args.seed)
    else:
        path, card = load_card(args.creds)
        logger.info("Using credential card: %s", path)
        app, stop = _setup_check(card) if args.validate_setup else _dashboard(card, demo=args.demo)

    url = f"http://{args.host if args.host != '0.0.0.0' else 'localhost'}:{args.port}"
    logger.info("dashboard live at %s  (Ctrl-C to stop)", url)
    if not args.no_browser:
        threading.Timer(1.0, lambda: webbrowser.open(url)).start()

    try:
        uvicorn.run(app, host=args.host, port=args.port, log_level="warning")
    except KeyboardInterrupt:
        pass
    finally:
        stop()


def _dashboard(
    card: dict[str, str] | None, demo: bool = False, dummy: bool = False, seed: int | None = None
) -> tuple[FastAPI, Callable[[], None]]:
    """The dashboard's app in its view (the demo view with `demo`, D-090), its feed started, and what
    stops the feed. The state carries the view to the consumer and the snapshot. With `dummy`, the
    feed is the in-process dummy one, which needs no card."""
    state = DashboardState(demo=demo)

    def starter(stop: threading.Event) -> list[threading.Thread]:
        if dummy:
            return start_dummy_thread(state, stop, seed=seed)
        return start_threads(state=state, card=card, stop=stop)

    feed = Feed(state, starter)
    feed.start()
    return create_app(state), feed.stop


def _setup_check(card: dict[str, str]) -> tuple[FastAPI, Callable[[], None]]:
    """`--validate-setup`: the setup check's app, its one consumer started, and what stops it."""
    state = SetupCheckState()
    stop = threading.Event()
    start_setup_check_thread(state, card, stop)
    return create_setup_app(state), stop.set


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
