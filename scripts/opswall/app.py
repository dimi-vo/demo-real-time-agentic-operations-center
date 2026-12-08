"""`uv run ops-wall` — local live dashboard for the Self-Healing IT workshop.

Reads the attendee's topics with the Kafka + Schema Registry keys on their credential
card (``credentials.env`` or ``--creds <prefix>.env``) into an OpsWallState
(``scripts/opswall/consumer.py``), serves a FastAPI + static-JS
single-page app at http://localhost:8000 (8081 with ``--demo``), and pushes updates over a websocket at
~4 Hz. Only consumes — never touches Flink, never produces, costs nothing beyond
the Kafka egress. Missing topics are not fatal — the wall renders with empty
charts, and ``/healthz`` carries the reason. Stop with Ctrl-C.

The hackathon view is the default: ten topics, the inputs, the teams' decisions and the score.
``--demo`` gives the demo view, today's wall over the reference pipeline's intermediate tables
too: fourteen topics (D-090). ``--presenter`` asks for the presenter's password and, given it,
shows the data-flow diagram in either view; a wall without it neither links to nor serves it
(D-104).

``--validate-setup`` serves the setup check in place of the wall: one consumer reads
``hackathon_ready`` from the beginning (``scripts/opswall/setup_check.py``), and the page shows a
waiting message until its record arrives, then the record.
"""

from __future__ import annotations

import argparse
import getpass
import hashlib
import hmac
import logging
import sys
import threading
import webbrowser
from collections.abc import Callable

import uvicorn
from fastapi import FastAPI

from scripts.common.credentials import load_card
from scripts.opswall.consumer import start_setup_check_thread, start_threads
from scripts.opswall.feed import Feed
from scripts.opswall.server import create_app, create_setup_app
from scripts.opswall.setup_check import SetupCheckState
from scripts.opswall.state import OpsWallState

logger = logging.getLogger("ops-wall")

# The presenter's password (D-104), as a salted PBKDF2 hash, so the repo doesn't carry it.
PRESENTER_PASSWORD_HASH = "bfdf0a3b74bdeba33073140bd179487a3fa3dd5979fcb620e97daa605e8747e9"


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="ops-wall — live Self-Healing IT dashboard")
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
        help="The demo view: the full wall over the reference pipeline's intermediate tables "
        "(default: the hackathon view, the inputs, the teams' decisions and the score)",
    )
    p.add_argument(
        "--presenter",
        action="store_true",
        help="The presenter's wall: asks for the presenter's password, then shows the Data flow "
        "diagram (its link and the / key) in either view",
    )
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
    if args.presenter and not _presenter_password_ok():
        sys.exit("ops-wall: wrong presenter password")
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )
    path, card = load_card(args.creds)
    logger.info("Using credential card: %s", path)
    app, stop = _setup_check(card) if args.validate_setup else _wall(card, demo=args.demo, diagram=args.presenter)

    url = f"http://{args.host if args.host != '0.0.0.0' else 'localhost'}:{args.port}"
    logger.info("ops-wall live at %s  (Ctrl-C to stop)", url)
    if not args.no_browser:
        threading.Timer(1.0, lambda: webbrowser.open(url)).start()

    try:
        uvicorn.run(app, host=args.host, port=args.port, log_level="warning")
    except KeyboardInterrupt:
        pass
    finally:
        stop()


def _password_hash(password: str) -> str:
    return hashlib.pbkdf2_hmac("sha256", password.encode(), b"r-taco-ops-wall", 600_000).hex()


def _presenter_password_ok() -> bool:
    """`--presenter`: asks for the password, without echo, and checks it (D-104)."""
    typed = getpass.getpass("Presenter password: ")
    return hmac.compare_digest(_password_hash(typed), PRESENTER_PASSWORD_HASH)


def _wall(card: dict[str, str], demo: bool = False, diagram: bool = False) -> tuple[FastAPI, Callable[[], None]]:
    """The wall's app in its view (the demo view with `demo`, D-090), with the data-flow link with
    `diagram` (D-104), its feed started, and what stops the feed. The state carries the view to the
    consumer and the snapshot."""
    state = OpsWallState(demo=demo, diagram=diagram)

    def starter(stop: threading.Event) -> list[threading.Thread]:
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
