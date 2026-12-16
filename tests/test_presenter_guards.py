"""Live `data-gen` runs only with `--presenter`, in every environment (D-079, D-127): a second
generator would double every source topic. The refusal exits nonzero before the card is loaded
or any Kafka client is built, in two lines: why, and what to do instead. `data-gen --dry-run`
never connects to Kafka, so it is never refused.

Live data-gen gets a fake KafkaSink, DecisionFeed and real-time loop. Nothing here reaches the
network.
"""

from __future__ import annotations

import re
from types import SimpleNamespace

import pytest

import datagen.cli as data_gen
from datagen.sinks import DryRunSink

CARD = "AIOPS_FLINK_REST_ENDPOINT=https://flink.example\n"


def write_card(root, name: str, text: str) -> str:
    path = root / name
    path.write_text(text)
    return str(path)


def flag_help(help_text: str, flag: str) -> str:
    """The help text of one flag, out of `--help`'s output flattened to one line."""
    flat = " ".join(help_text.split())
    match = re.search(rf"(?:^| ){re.escape(flag)} (.*?)(?= --[a-z]|$)", flat)
    assert match, f"{flag} is not in the help"
    return match.group(1)


@pytest.fixture
def data_gen_run(monkeypatch, tmp_path):
    """Run `data-gen` with tmp_path as the repo root. Returns what it built: each KafkaSink and
    DecisionFeed by the card it got, and the sink of each run of the real-time loop."""
    import datagen.kafka_io
    import scripts.common.paths
    from datagen import decisions

    seen = SimpleNamespace(sinks=[], feeds=[], runs=[])

    def sink(card):
        seen.sinks.append(card)
        return "the kafka sink"

    def feed(card):
        seen.feeds.append(card)
        return "the decision feed"

    monkeypatch.setattr(datagen.kafka_io, "KafkaSink", sink)
    monkeypatch.setattr(decisions, "DecisionFeed", feed)
    monkeypatch.setattr(scripts.common.paths, "get_project_root", lambda: tmp_path)
    monkeypatch.setattr(data_gen, "run_realtime", lambda sim, sink, **kw: seen.runs.append(sink))
    monkeypatch.setattr(data_gen, "run_simulate", lambda sim, minutes: seen.runs.append("simulated"))

    def go(*argv: str) -> SimpleNamespace:
        data_gen.main(list(argv))
        return seen

    go.seen = seen  # for a refusal, which returns nothing
    return go


def test_live_data_gen_refuses_without_presenter_before_any_kafka_client(data_gen_run, monkeypatch, tmp_path):
    import scripts.common.credentials

    monkeypatch.setattr(scripts.common.credentials, "load_card", lambda *a: pytest.fail("refused before the card"))
    with pytest.raises(SystemExit) as exit_:
        data_gen_run("--creds", write_card(tmp_path, "DEMO.env", CARD))
    message = exit_.value.code
    assert isinstance(message, str) and len(message.splitlines()) == 2
    assert data_gen_run.seen.sinks == [] and data_gen_run.seen.feeds == [] and data_gen_run.seen.runs == []
    assert "a second live data-gen would double every source topic" in message
    assert "The presenter runs the only generator; if that is you, add --presenter." in message


def test_live_data_gen_goes_ahead_with_presenter(data_gen_run, tmp_path):
    seen = data_gen_run("--creds", write_card(tmp_path, "DEMO.env", CARD), "--presenter")
    assert seen.runs == ["the kafka sink"] and len(seen.feeds) == 1


@pytest.mark.parametrize("argv", [["--dry-run"], ["--dry-run", "--simulate", "1"]])
def test_dry_run_is_never_refused(data_gen_run, argv):
    seen = data_gen_run(*argv)
    assert len(seen.runs) == 1 and seen.sinks == [] and seen.feeds == []
    assert seen.runs[0] == "simulated" or isinstance(seen.runs[0], DryRunSink)


def test_data_gen_help_shows_presenter(capsys):
    with pytest.raises(SystemExit) as exit_:
        data_gen.main(["--help"])
    assert exit_.value.code == 0
    text = flag_help(capsys.readouterr().out, "--presenter")
    assert "presenter" in text and "refuses without it" in text
