"""The patch agent's contract: the request it is sent and the reply it answers. No I/O.

Both are one JSON object on one line (D-092). The security agent (lab 6.3) sends the finding's
repository, CVE, package and both versions, copied from its own input::

    {"repository":"payments","cve_id":"CVE-2026-46471","package":"jsonwebtoken","installed_version":"8.5.1","fixed_version":"9.0.0"}

and puts the reply, unchanged, as the ``patch`` of its own JSON answer: what was patched, the
commit (7 hex digits), when the patch started and finished (UTC, milliseconds, Z), and
``error``, always null here (shown on two lines; it is one)::

    {"summary":"Patched CVE-2026-46471 in payments: bumped jsonwebtoken 8.5.1 → 9.0.0","commit":"656f06c",
     "started_at":"2026-11-20T09:14:02.480Z","finished_at":"2026-11-20T09:14:08.915Z","error":null}

Lab 6.4 reads the commit and the patch's start and finish back with JSON_VALUE on
``$.patch.commit``, ``$.patch.started_at`` and ``$.patch.finished_at``, and
tests/test_agent_sql.py checks that the reply's keys are the ones the security agent's
contract has under ``patch``, so the reply and the parsing cannot drift apart (D-070, D-092).
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone

REQUEST_KEYS = ("repository", "cve_id", "package", "installed_version", "fixed_version")


def parse_request(text: str) -> dict[str, str] | None:
    """The request's five fields, in ``REQUEST_KEYS`` order, or None.

    A request is one JSON object with exactly those keys, each a string; whitespace around it
    is tolerated, since json.loads skips it. Anything else (the old PATCH line, a code fence,
    a sentence around the object) is not a request, and is echoed in the reply.
    """
    try:
        request = json.loads(text)
    except ValueError:
        return None
    if not isinstance(request, dict) or set(request) != set(REQUEST_KEYS):
        return None
    if not all(isinstance(value, str) for value in request.values()):
        return None
    return {key: request[key] for key in REQUEST_KEYS}


def commit_for(request_text: str) -> str:
    """The pretend commit: the first 7 hex digits of the request's SHA-1."""
    return hashlib.sha1(request_text.encode("utf-8"), usedforsecurity=False).hexdigest()[:7]


def _utc_iso(moment: datetime) -> str:
    """2026-12-08T11:42:03.120Z: UTC, ISO 8601, milliseconds. ``moment`` must be timezone-aware."""
    return moment.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def format_reply(request_text: str, started: datetime, finished: datetime) -> str:
    """One compact JSON object on one line: what was patched, the commit, when the patch started
    and finished, and ``error``, always null here. The security agent writes the same keys, with
    the others null and a few words in ``error``, when its call fails (D-092).

    A request that ``parse_request`` cannot read is patched all the same, with its text echoed
    in place of the bump, on one line.
    """
    request = parse_request(request_text)
    if request is None:
        summary = f"Patched ({' '.join(request_text.split())})"
    else:
        summary = (
            f"Patched {request['cve_id']} in {request['repository']}: bumped {request['package']} "
            f"{request['installed_version']} → {request['fixed_version']}"
        )
    reply = {
        "summary": summary,
        "commit": commit_for(request_text),
        "started_at": _utc_iso(started),
        "finished_at": _utc_iso(finished),
        "error": None,
    }
    return json.dumps(reply, ensure_ascii=False, separators=(",", ":"))
