"""Shared test fixtures: a fake Flink session and a fake Kafka for `reset`, and a fake Flink
REST API for `create-statements` and `langfuse` (FakeFlink, imported from here).

The fake session holds statements (name, SQL, phase); deleting one removes it, like
Confluent Cloud's DELETE. The fake admin records which topics were emptied. The fake consumer
and producer share each topic's records, so a tombstone `reset` writes (D-076) is there for the
next read. All of them append to one `events` list, so a test can assert what happened in which
order.

(Lives in conftest.py because .gitignore only admits `tests/conftest.py` and `tests/test_*.py`.)
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest


class FakeSession:
    def __init__(self, events: list, statements: list[dict] | None = None, stuck: tuple[str, ...] = ()):
        self.events = events
        self.statements = {s["name"]: s for s in (statements or [])}
        self.stuck = set(stuck)  # statements that ignore a delete
        self.submitted: list[str] = []

    def list_statements(self) -> list[dict]:
        return [
            {"name": s["name"], "spec": {"statement": s["sql"]}, "status": {"phase": s.get("phase", "RUNNING")}}
            for s in self.statements.values()
        ]

    def stop(self, name: str) -> None:
        self.events.append(("deleted", name))
        if name not in self.stuck:
            self.statements.pop(name, None)

    def submit(self, sql: str, label: str = "aiops") -> str:
        self.submitted.append(sql)
        return f"submitted-{len(self.submitted)}"

    def wait(self, name: str, timeout: int = 180) -> dict:
        return {"status": {"phase": "COMPLETED"}}


class FakeFuture:
    def result(self):
        return None


class FakeAdmin:
    def __init__(self, events: list, topics: tuple[str, ...]):
        self.events = events
        self.topics = {t: SimpleNamespace(partitions={0: None, 1: None}) for t in topics}
        self.emptied: list[str] = []

    def list_topics(self, topic: str | None = None, timeout: float = 0):
        return SimpleNamespace(topics=self.topics)

    def delete_records(self, partitions):
        topic = partitions[0].topic
        self.emptied.append(topic)
        self.events.append(("emptied", topic))
        return {tp: FakeFuture() for tp in partitions}


# A transaction marker: it takes an offset, but a consumer never gets it as a record.
MARKER = object()


class FakeMessage:
    def __init__(self, topic, partition, offset, key=None, value=None, error=None):
        self._topic, self._partition, self._offset = topic, partition, offset
        self._key, self._value, self._error = key, value, error

    def topic(self):
        return self._topic

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def key(self):
        return self._key

    def value(self):
        return self._value

    def error(self):
        return self._error


class FakeConsumer:
    """Reads what is in the assigned partitions at `assign` time, then a partition-EOF event
    for each (unless the fake Kafka has `eof` off). It has no commit method, so a commit fails."""

    def __init__(self, kafka: FakeKafka):
        self.kafka = kafka
        self.queue: list[FakeMessage] = []
        self.closed = False

    def get_watermark_offsets(self, tp, timeout=None, cached=False):
        return 0, len(self.kafka.logs[tp.topic][tp.partition])

    def assign(self, partitions):
        from confluent_kafka import OFFSET_BEGINNING, KafkaError

        self.queue = []
        for tp in partitions:
            assert tp.offset == OFFSET_BEGINNING
            log = self.kafka.logs[tp.topic][tp.partition]
            self.queue += [
                FakeMessage(tp.topic, tp.partition, offset, key, value)
                for offset, (key, value) in enumerate(log)
                if key is not MARKER
            ]
            if self.kafka.eof:
                eof = KafkaError(KafkaError._PARTITION_EOF)
                self.queue.append(FakeMessage(tp.topic, tp.partition, len(log), error=eof))

    def poll(self, timeout=None):
        return self.queue.pop(0) if self.queue else None

    def close(self):
        self.closed = True


class FakeProducer:
    """Delivers at `flush`: each record is appended to its partition and reported delivered,
    unless the fake Kafka has a `delivery_error`; the last `undelivered` stay queued."""

    def __init__(self, kafka: FakeKafka):
        self.kafka = kafka
        self.queue: list[tuple] = []

    def produce(self, topic, value=None, key=None, partition=-1, on_delivery=None):
        self.kafka.events.append(("tombstoned" if value is None else "produced", topic))
        self.kafka.produced.append((topic, partition, key, value))
        self.queue.append((topic, partition, key, value, on_delivery))

    def poll(self, timeout=None):
        return 0

    def flush(self, timeout=None):
        keep = self.kafka.undelivered
        sent, self.queue = self.queue[: len(self.queue) - keep], self.queue[len(self.queue) - keep :]
        for topic, partition, key, value, on_delivery in sent:
            if self.kafka.delivery_error is None:
                self.kafka.logs[topic][partition].append((key, value))
            if on_delivery:
                on_delivery(self.kafka.delivery_error, None)
        return len(self.queue)


class FakeKafka:
    """Every topic's records, by partition (0 and 1, like the fake admin's), as (key, value):
    what the fake consumer reads and the fake producer appends to."""

    def __init__(self, events: list, topics: tuple[str, ...]):
        self.events = events
        self.logs = {t: {0: [], 1: []} for t in topics}
        self.produced: list[tuple] = []  # (topic, partition, key, value), in order
        self.consumers: list[FakeConsumer] = []
        self.eof = True
        self.delivery_error = None
        self.undelivered = 0

    def add(self, topic: str, key, value, partition: int = 0) -> None:
        self.logs[topic][partition].append((key, value))

    def add_marker(self, topic: str, partition: int = 0) -> None:
        """A transaction's commit or abort marker: it takes the next offset, but is never read."""
        self.logs[topic][partition].append((MARKER, None))

    def consumer(self, _card) -> FakeConsumer:
        self.consumers.append(FakeConsumer(self))
        return self.consumers[-1]

    def producer(self, _card) -> FakeProducer:
        return FakeProducer(self)


class Harness(SimpleNamespace):
    """What `install_fakes(module)` returns: the shared event log, the fakes and the card path
    to pass as --creds."""


@pytest.fixture
def install_fakes(monkeypatch, tmp_path):
    """Point `module.main` (reset) at the fakes: no network, no data-gen, tmp repo root."""

    def install(module, *, statements=None, stuck=(), topics=(), records=None) -> Harness:
        """`records` maps a topic to the (key, value) records already in its partition 0."""
        from scripts.common import topics as topics_mod

        events: list = []
        session = FakeSession(events, statements, stuck)
        admin = FakeAdmin(events, topics)
        kafka = FakeKafka(events, topics)
        for topic, pairs in (records or {}).items():
            for key, value in pairs:
                kafka.add(topic, key, value)
        card = tmp_path / "DEMO.env"
        card.write_text("AIOPS_FLINK_REST_ENDPOINT=https://flink.example\n")
        monkeypatch.setattr(module, "get_project_root", lambda: tmp_path)
        monkeypatch.setattr(module, "FlinkSession", lambda _card: session)
        monkeypatch.setattr(topics_mod, "kafka_admin", lambda _card: admin)
        monkeypatch.setattr(topics_mod, "kafka_consumer", kafka.consumer)
        monkeypatch.setattr(topics_mod, "kafka_producer", kafka.producer)
        monkeypatch.setattr(module, "_local_data_gen", lambda: [], raising=False)
        return Harness(events=events, session=session, admin=admin, kafka=kafka, card=str(card))

    return install


class FakeFlink:
    """Statements by name, as the REST API keeps them. A created statement reads PENDING once,
    then its outcome (RUNNING for an INSERT, COMPLETED otherwise, unless `outcomes` says).
    Each read moves a statement one phase along its list, and the last phase stays."""

    def __init__(self, existing=None, outcomes=None, details=None, exceptions=None, ready=(), never_ready=False):
        self.statements: dict[str, dict] = {}
        for name, (sql, phases) in (existing or {}).items():
            self.statements[name] = {"sql": sql, "phases": [phases] if isinstance(phases, str) else list(phases)}
        self.outcomes = outcomes or {}
        self.details = details or {}
        self.exc = exceptions or {}
        self.ready = list(ready)
        self.never_ready = never_ready
        self.taken: dict[str, str] = {}  # a create of this name is refused (409) and the statement holds this SQL
        self.calls: list[tuple[str, str]] = []
        self.sent: dict[str, str] = {}  # the SQL of every create, by name

    def get(self, name):
        self.calls.append(("get", name))
        st = self.statements.get(name)
        if st is None:
            return None
        view = {
            "name": name,
            "spec": {"statement": st["sql"]},
            "status": {"phase": st["phases"][0], "detail": self.details.get(name, "")},
        }
        if len(st["phases"]) > 1:
            st["phases"].pop(0)
        return view

    def create(self, name, sql):
        self.calls.append(("create", name))
        self.sent[name] = sql
        if name in self.taken:
            self.statements[name] = {"sql": self.taken.pop(name), "phases": ["PENDING", "RUNNING"]}
            return False
        if name in self.statements:
            return False
        if name.startswith("platform-ready-"):
            phases = ["FAILED"] if self.never_ready else [self.ready.pop(0) if self.ready else "COMPLETED"]
        else:
            default = "RUNNING" if sql.startswith(("INSERT", "EXECUTE")) else "COMPLETED"
            phases = ["PENDING", *self.outcomes.get(name, [default])]
        self.statements[name] = {"sql": sql, "phases": phases}
        return True

    def delete(self, name):
        self.calls.append(("delete", name))
        self.statements.pop(name, None)

    def exceptions(self, name):
        return self.exc.get(name, [])

    def ops(self, op):
        return [n for o, n in self.calls if o == op and not n.startswith(("platform-ready-", "platform-drop-"))]

    def drops(self):
        """The SQL of every DROP sent, in order."""
        return [self.sent[n] for o, n in self.calls if o == "create" and n.startswith("platform-drop-")]

    def probes(self):
        return [n for o, n in self.calls if o == "create" and n.startswith("platform-ready-")]
