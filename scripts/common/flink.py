"""A thin Flink SQL statement API over the Confluent Cloud REST endpoint.

Used to: check the tables and the model exist at deploy time (`SHOW TABLES`,
`SHOW MODELS`), delete statements and drop the agents in `reset` and `reset-all`, and create the
platform's statements by name in `create-statements` (D-121), which alone uses the retrying calls.
"""

from __future__ import annotations

import time

import requests

TERMINAL_PHASES = {"COMPLETED", "FAILED", "STOPPED"}
RUNNING = "RUNNING"

# Waits before each retry of a connection error, a 5xx or a 429; then the last answer stands.
RETRY_DELAYS = (1, 2, 4)


class FlinkAPIError(RuntimeError):
    """An HTTP answer the retrying calls don't expect: any 4xx but 404 and a create's 409, or a
    5xx/429 that outlasted the retries."""

    def __init__(self, method: str, url: str, status: int, body: str):
        super().__init__(f"HTTP {status} on {method} {url}: {body[:600]}")
        self.status = status


def send(method: str, url: str, auth: tuple[str, str], **kwargs) -> requests.Response:
    """One request, retried after a connection error, a 5xx or a 429 (RETRY_DELAYS); the last
    answer is returned whatever it is, and the last connection error raised."""
    for delay in (*RETRY_DELAYS, None):
        try:
            resp = requests.request(method, url, auth=auth, timeout=30, **kwargs)
        except (requests.ConnectionError, requests.Timeout):
            if delay is None:
                raise
            time.sleep(delay)
            continue
        if delay is not None and (resp.status_code >= 500 or resp.status_code == 429):
            time.sleep(delay)
            continue
        return resp
    raise AssertionError("unreachable")


class FlinkSession:
    """Submit statements and read their status against one developer's compute pool."""

    def __init__(self, card: dict[str, str]):
        try:
            self.rest = card["AIOPS_FLINK_REST_ENDPOINT"].rstrip("/")
            self.org = card["AIOPS_ORGANIZATION_ID"]
            self.env = card["AIOPS_ENVIRONMENT_ID"]
            self.pool = card["AIOPS_COMPUTE_POOL_ID"]
            self.catalog = card["AIOPS_CATALOG"]
            self.database = card["AIOPS_DATABASE"]
            self.auth = (card["AIOPS_FLINK_API_KEY"], card["AIOPS_FLINK_API_SECRET"])
        except KeyError as e:
            raise SystemExit(f"Credential card is missing {e}.") from e
        self.base = f"{self.rest}/sql/v1/organizations/{self.org}/environments/{self.env}/statements"
        self._seq = 0

    def _name(self, label: str = "aiops") -> str:
        self._seq += 1
        return f"{label}-{int(time.time() * 1000) % 10**9}-{self._seq}"

    def submit(self, sql: str, label: str = "aiops") -> str:
        name = self._name(label)
        body = {
            "name": name,
            "spec": {
                "statement": sql,
                "compute_pool_id": self.pool,
                "properties": {"sql.current-catalog": self.catalog, "sql.current-database": self.database},
            },
        }
        r = requests.post(self.base, json=body, auth=self.auth, timeout=30)
        if r.status_code >= 400:
            raise RuntimeError(f"submit failed ({r.status_code}): {r.text[:600]}")
        return name

    def wait(self, name: str, timeout: int = 180) -> dict:
        deadline = time.time() + timeout
        st: dict = {}
        while time.time() < deadline:
            st = requests.get(f"{self.base}/{name}", auth=self.auth, timeout=30).json()
            if st.get("status", {}).get("phase") in TERMINAL_PHASES | {RUNNING}:
                return st
            time.sleep(2)
        return st

    def results(self, name: str, max_rows: int = 50, timeout: int = 60, idle_pages: int = 6):
        url = f"{self.base}/{name}/results"
        seen, empty = 0, 0
        deadline = time.time() + timeout
        while seen < max_rows and time.time() < deadline:
            page = requests.get(url, auth=self.auth, timeout=30).json()
            data = (page.get("results") or {}).get("data") or []
            if data:
                empty = 0
                for item in data:
                    yield item.get("row")
                    seen += 1
                    if seen >= max_rows:
                        return
            else:
                empty += 1
                if seen > 0 and empty >= idle_pages:
                    return
            nxt = (page.get("metadata") or {}).get("next")
            if not nxt:
                return
            url = nxt
            time.sleep(0.5 if data else 1.0)

    def list_statements(self) -> list[dict]:
        out: list[dict] = []
        url = f"{self.base}?page_size=100"
        while url:
            page = requests.get(url, auth=self.auth, timeout=30).json()
            out.extend(page.get("data") or [])
            url = (page.get("metadata") or {}).get("next") or ""
        return out

    def stop(self, name: str) -> None:
        try:
            requests.delete(f"{self.base}/{name}", auth=self.auth, timeout=30)
        except requests.RequestException:
            pass

    @classmethod
    def for_environment(
        cls, *, rest: str, org: str, env: str, pool: str, catalog: str, database: str, key: str, secret: str
    ) -> FlinkSession:
        """A session from resolved resources and a key, for callers without a credential card."""
        return cls(
            {
                "AIOPS_FLINK_REST_ENDPOINT": rest,
                "AIOPS_ORGANIZATION_ID": org,
                "AIOPS_ENVIRONMENT_ID": env,
                "AIOPS_COMPUTE_POOL_ID": pool,
                "AIOPS_CATALOG": catalog,
                "AIOPS_DATABASE": database,
                "AIOPS_FLINK_API_KEY": key,
                "AIOPS_FLINK_API_SECRET": secret,
            }
        )

    def _send(self, method: str, url: str, **kwargs) -> requests.Response:
        return send(method, url, self.auth, **kwargs)

    def get(self, name: str) -> dict | None:
        """The statement named `name`, or None if there is none (404)."""
        url = f"{self.base}/{name}"
        resp = self._send("GET", url)
        if resp.status_code == 404:
            return None
        if resp.status_code >= 400:
            raise FlinkAPIError("GET", url, resp.status_code, resp.text)
        return resp.json()

    def create(self, name: str, sql: str) -> bool:
        """Create the statement `name` running `sql` on the session's pool, with its catalog and
        database. False if the name is taken (409): an earlier attempt may have gone through."""
        body = {
            "name": name,
            "spec": {
                "statement": sql,
                "compute_pool_id": self.pool,
                "properties": {"sql.current-catalog": self.catalog, "sql.current-database": self.database},
            },
        }
        resp = self._send("POST", self.base, json=body)
        if resp.status_code == 409:
            return False
        if resp.status_code >= 400:
            raise FlinkAPIError("POST", self.base, resp.status_code, resp.text)
        return True

    def delete(self, name: str) -> None:
        """Delete the statement `name`; one already gone (404) is fine."""
        url = f"{self.base}/{name}"
        resp = self._send("DELETE", url)
        if resp.status_code >= 400 and resp.status_code != 404:
            raise FlinkAPIError("DELETE", url, resp.status_code, resp.text)

    def exceptions(self, name: str) -> list[dict]:
        """The statement's exceptions, newest first as the API gives them; [] if it has none or
        the call fails, since they only explain a failure already being reported."""
        try:
            resp = self._send("GET", f"{self.base}/{name}/exceptions")
        except requests.RequestException:
            return []
        if resp.status_code >= 400:
            return []
        return list((resp.json() or {}).get("data") or [])


def model_exists(session: FlinkSession, model_name: str) -> bool:
    """True if `SHOW MODELS` lists `model_name`."""
    name = session.submit("SHOW MODELS;", label="aiops-check")
    status = session.wait(name, timeout=60)
    found = False
    if status.get("status", {}).get("phase") in {RUNNING, "COMPLETED"}:
        for row in session.results(name, max_rows=200, timeout=30):
            if row and model_name in [str(c) for c in row]:
                found = True
                break
    session.stop(name)
    return found


def list_tables(session: FlinkSession) -> set[str]:
    """Every table name `SHOW TABLES` returns in the session's catalog.database.

    Raises RuntimeError if the statement submit fails or never reaches RUNNING/COMPLETED
    — the caller is expected to catch and surface the error rather than treat it as
    "no tables exist" (D-020).
    """
    name = session.submit("SHOW TABLES;", label="aiops-check")
    status = session.wait(name, timeout=60)
    phase = status.get("status", {}).get("phase")
    if phase not in {RUNNING, "COMPLETED"}:
        session.stop(name)
        raise RuntimeError(f"SHOW TABLES did not reach RUNNING/COMPLETED (phase={phase}).")
    tables: set[str] = set()
    for row in session.results(name, max_rows=500, timeout=30):
        if row:
            tables.add(str(row[0]))
    session.stop(name)
    return tables


def still_running(session: FlinkSession, names: list[str]) -> list[str]:
    """The statements in `names` that are still listed and not in a terminal phase.

    A statement that is no longer listed (deleted) or has reached a terminal phase counts as gone."""
    wanted = set(names)
    running = []
    for st in session.list_statements():
        name = st.get("name", "")
        if name in wanted and st.get("status", {}).get("phase", "") not in TERMINAL_PHASES:
            running.append(name)
    return running


def wait_until_gone(session: FlinkSession, names: list[str], timeout: float = 60, interval: float = 2) -> list[str]:
    """Poll until none of `names` is running any more; returns those still running at the timeout."""
    deadline = time.time() + timeout
    remaining = still_running(session, names)
    while remaining and time.time() < deadline:
        time.sleep(interval)
        remaining = still_running(session, remaining)
    return remaining
