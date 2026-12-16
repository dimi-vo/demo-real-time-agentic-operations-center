"""What `uv run dashboard --validate-setup` shows: the setup check, in place of the dashboard.

One consumer thread (``consumer.start_setup_check_thread``) reads ``hackathon_ready`` from the
beginning into a SetupCheckState, and the page (``static/setup.html``) shows "Waiting for the
setup check…" until the record arrives, then the record's details with its status. While the
topic doesn't exist yet, or the cluster refuses the card's keys, the reason shows under the
waiting message, as the dashboard's connection banner does. The latest record wins, as in `uv run
validate-setup`: the topic holds two only if create-statements ran its INSERT again.

The state has the two methods the shared consumer loop (``consumer._tail``) reports through,
``record_error`` and ``clear_error``, and the snapshot the server pushes over the websocket.
"""

from __future__ import annotations

import threading
import time


class SetupCheckState:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._record: dict | None = None
        self._errors: dict[str, dict] = {}  # topic -> {code, detail, ts}

    def apply_record(self, record: dict) -> None:
        """A hackathon_ready record: the latest one read replaces any before it."""
        with self._lock:
            self._record = {"status": record.get("status"), "details": record.get("details")}

    def record_error(self, topic: str, code: str, detail: str) -> None:
        with self._lock:
            self._errors[topic] = {"code": code, "detail": detail, "ts": time.time()}

    def clear_error(self, topic: str) -> None:
        with self._lock:
            self._errors.pop(topic, None)

    def snapshot(self) -> dict:
        """The page's view: the record, None while waiting for it, and why it may be late."""
        with self._lock:
            return {
                "record": dict(self._record) if self._record else None,
                "connectionErrors": {topic: dict(err) for topic, err in self._errors.items()},
            }
