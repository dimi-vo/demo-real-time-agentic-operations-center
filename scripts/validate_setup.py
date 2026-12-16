"""`uv run validate-setup`: read the setup check's record and print it.

The platform team's `uv run create-statements` creates `hackathon_ready` and writes one record
into it (sql/hackathon_ready.sql, sql/insert_hackathon_ready.sql). Reading that record back with
the keys on your credential card (``credentials.env``, or ``--creds <prefix>.env``) proves what
every other command needs: the card, the Kafka key, the Schema Registry key and the network path
to the cluster.

It reads the topic from the beginning to its end, then prints the latest record as one JSON line
and exits 0. When it can't (no card, keys refused, the topic missing or empty, a status other
than OK) it prints why on one line and exits 1. It never waits for a record to arrive, never
touches Flink and never produces. `uv run dashboard --validate-setup` shows the same record in the
browser.
"""

from __future__ import annotations

import argparse
import json
import sys

from confluent_kafka import KafkaException
from confluent_kafka.schema_registry.error import SchemaRegistryError

from scripts.common.credentials import load_card
from scripts.common.topic_reader import TopicNotFound, read_topic
from scripts.common.topics import HACKATHON_READY_TOPIC, READY_STATUS

ASK_PLATFORM = "ask your platform team to run `uv run create-statements`"
# The topic holds one record (two if create-statements ever ran the INSERT again), so the read
# takes a few seconds; these only bound a cluster that stops answering halfway.
READ_SECONDS = 60.0
IDLE_SECONDS = 15.0


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Check your setup: read the hackathon_ready topic and print its record")
    p.add_argument("--creds", help="Path to your <prefix>.env credential card (default: credentials.env)")
    return p


def verdict(records: list[dict]) -> tuple[int, str]:
    """The exit code and the line to print for what the topic holds: the latest record as JSON on
    success, or why the check failed."""
    if not records:
        return 1, f"✗ {HACKATHON_READY_TOPIC} is empty: its INSERT hasn't written the record; {ASK_PLATFORM}."
    latest = records[-1]
    line = json.dumps({"status": latest.get("status"), "details": latest.get("details")}, separators=(",", ":"))
    if latest.get("status") != READY_STATUS:
        return 1, f"✗ {HACKATHON_READY_TOPIC} holds {line}, not status {READY_STATUS}."
    return 0, line


def main(argv: list[str] | None = None) -> None:
    args = _parser().parse_args(argv)
    path, card = load_card(args.creds)
    try:
        records = read_topic(
            card, HACKATHON_READY_TOPIC, max_seconds=READ_SECONDS, idle_seconds=IDLE_SECONDS, quiet=True
        )
    except TopicNotFound:
        raise SystemExit(f"✗ {HACKATHON_READY_TOPIC} doesn't exist in this cluster: {ASK_PLATFORM}.") from None
    except KafkaException as exc:
        raise SystemExit(
            f"✗ Kafka refused the read or didn't answer ({exc}). "
            f"Check AIOPS_KAFKA_BOOTSTRAP and the Kafka key on {path}."
        ) from None
    except SchemaRegistryError as exc:
        raise SystemExit(
            f"✗ Schema Registry refused the read ({exc}). Check the Schema Registry key on {path}."
        ) from None
    code, line = verdict(records)
    if code:
        raise SystemExit(line)
    print(line)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
