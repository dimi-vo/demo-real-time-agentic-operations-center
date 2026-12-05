"""The guards of a shared environment (D-079, spec decision 18).

With `AIOPS_SHARED_ENV=1` in the active card, the three commands that damage every team's work
refuse: live `ops-sim` and `reset-all` without `--presenter`, and `reset` without `--use-case`,
`--topics` or `--prefix` (there is no `--presenter` escape for it, and those three need none,
D-090). Each refusal exits nonzero before any Confluent or Kafka call, in two lines: why, and
what to do instead. `ops-sim --dry-run` needs no card, so it
is never guarded. A per-developer card changes nothing, and `--presenter` is accepted and
ignored there.

The cards are real files read by the real `resolve_card`, so `--creds` and credentials.env's
pointer behave as they do for real. `reset` and `reset-all` run against the fakes in
tests/conftest.py (`install_fakes`), with every client they build logged; live ops-sim gets a
fake KafkaSink, DecisionFeed and real-time loop. Nothing here reaches the network.
"""

from __future__ import annotations

import re
from types import SimpleNamespace

import pytest

import opsgen.cli as ops_sim
from opsgen.sinks import DryRunSink
from opsgen.state import state_path
from scripts import reset, reset_all
from scripts.common.topics import INTERMEDIATE_TOPICS, OUTPUT_TOPICS, PROGRESS_TOPIC, SOURCE_TOPICS

ALL_TOPICS = (*SOURCE_TOPICS, *OUTPUT_TOPICS, PROGRESS_TOPIC)
USE_CASES = ("web-gateway", "payments", "checkout", "code-security")
PER_DEVELOPER = "AIOPS_FLINK_REST_ENDPOINT=https://flink.example\n"
SHARED = PER_DEVELOPER + "AIOPS_SHARED_ENV=1\n"
# What issue 03's helper reads as per-developer: no line, `0`, or an empty value.
PER_DEVELOPER_CARDS = [PER_DEVELOPER, PER_DEVELOPER + "AIOPS_SHARED_ENV=0\n", PER_DEVELOPER + "AIOPS_SHARED_ENV=\n"]


def write_card(root, name: str, text: str) -> str:
    path = root / name
    path.write_text(text)
    return str(path)


def make_default(root, name: str) -> None:
    """Point credentials.env at `name`, the card every command uses without --creds."""
    (root / "credentials.env").write_text(f"AIOPS_CARD={name}\n")


def refusal(call) -> str:
    """Run a command that must refuse; return its message. `sys.exit(message)` exits with status
    1 and prints the message on stderr."""
    with pytest.raises(SystemExit) as exit_:
        call()
    message = exit_.value.code
    assert isinstance(message, str), f"exited with {message!r}, not a refusal"
    assert "shared environment" in message
    assert len(message.splitlines()) <= 2
    return " ".join(message.split())


def flag_help(help_text: str, flag: str) -> str:
    """The help text of one flag, out of `--help`'s output flattened to one line."""
    flat = " ".join(help_text.split())
    match = re.search(rf"(?:^| ){re.escape(flag)} (.*?)(?= --[a-z]|$)", flat)
    assert match, f"{flag} is not in the help"
    return match.group(1)


# --- live ops-sim --------------------------------------------------------------------------


@pytest.fixture
def ops_sim_run(monkeypatch, tmp_path):
    """Run `ops-sim` with tmp_path as the repo root. Returns what it built: each KafkaSink and
    DecisionFeed by the card it got, and the sink of each run of the real-time loop."""
    import opsgen.kafka_io
    import scripts.common.paths
    from opsgen import decisions

    seen = SimpleNamespace(sinks=[], feeds=[], runs=[])

    def sink(card):
        seen.sinks.append(card)
        return "the kafka sink"

    def feed(card):
        seen.feeds.append(card)
        return "the decision feed"

    monkeypatch.setattr(opsgen.kafka_io, "KafkaSink", sink)
    monkeypatch.setattr(decisions, "DecisionFeed", feed)
    monkeypatch.setattr(scripts.common.paths, "get_project_root", lambda: tmp_path)
    monkeypatch.setattr(ops_sim, "run_realtime", lambda sim, sink, **kw: seen.runs.append(sink))
    monkeypatch.setattr(ops_sim, "run_simulate", lambda sim, minutes: seen.runs.append("simulated"))

    def go(*argv: str) -> SimpleNamespace:
        ops_sim.main(list(argv))
        return seen

    go.seen = seen  # for a refusal, which returns nothing
    return go


def test_live_ops_sim_refuses_with_a_shared_card_before_any_kafka_client(ops_sim_run, tmp_path):
    message = refusal(lambda: ops_sim_run("--creds", write_card(tmp_path, "SHARED.env", SHARED)))
    assert ops_sim_run.seen.sinks == [] and ops_sim_run.seen.feeds == [] and ops_sim_run.seen.runs == []
    # Why: a second generator doubles the sources. Instead: the presenter runs it.
    assert "a second live ops-sim would double every team's source topics" in message
    assert "The presenter runs the only generator; if that is you, add --presenter." in message


def test_live_ops_sim_goes_ahead_with_presenter_on_a_shared_card(ops_sim_run, tmp_path):
    seen = ops_sim_run("--creds", write_card(tmp_path, "SHARED.env", SHARED), "--presenter")
    assert seen.runs == ["the kafka sink"]
    assert [card["AIOPS_SHARED_ENV"] for card in seen.sinks + seen.feeds] == ["1", "1"]


@pytest.mark.parametrize(
    "argv", [["--dry-run"], ["--dry-run", "--creds", "SHARED.env"], ["--dry-run", "--simulate", "1"]]
)
def test_dry_run_is_never_guarded(ops_sim_run, tmp_path, argv):
    # --dry-run needs no card: it prints to stdout and never connects to Kafka.
    write_card(tmp_path, "SHARED.env", SHARED)
    make_default(tmp_path, "SHARED.env")
    argv = [str(tmp_path / a) if a == "SHARED.env" else a for a in argv]
    seen = ops_sim_run(*argv)
    assert len(seen.runs) == 1 and seen.sinks == [] and seen.feeds == []
    assert seen.runs[0] == "simulated" or isinstance(seen.runs[0], DryRunSink)


@pytest.mark.parametrize("presenter", [[], ["--presenter"]])
@pytest.mark.parametrize("text", PER_DEVELOPER_CARDS)
def test_live_ops_sim_on_a_per_developer_card_is_as_before_with_or_without_presenter(
    ops_sim_run, tmp_path, text, presenter
):
    seen = ops_sim_run("--creds", write_card(tmp_path, "DEMO.env", text), *presenter)
    assert seen.runs == ["the kafka sink"] and len(seen.feeds) == 1


def test_the_ops_sim_guard_reads_the_active_card(ops_sim_run, tmp_path):
    shared = write_card(tmp_path, "SHARED.env", SHARED)
    mine = write_card(tmp_path, "DEMO.env", PER_DEVELOPER)
    # The default card is shared: refused without --creds, and --creds to a per-developer card wins.
    make_default(tmp_path, "SHARED.env")
    refusal(lambda: ops_sim_run())
    assert ops_sim_run("--creds", mine).runs == ["the kafka sink"]
    # The default card is per-developer: --creds to the shared card is refused all the same.
    make_default(tmp_path, "DEMO.env")
    refusal(lambda: ops_sim_run("--creds", shared))
    assert len(ops_sim_run().runs) == 2


def test_ops_sim_help_shows_presenter_as_a_shared_environment_flag(capsys):
    with pytest.raises(SystemExit) as exit_:
        ops_sim.main(["--help"])
    assert exit_.value.code == 0
    text = flag_help(capsys.readouterr().out, "--presenter")
    assert "shared environment" in text and "AIOPS_SHARED_ENV=1" in text
    assert "per-developer" in text  # where it is ignored


# --- reset-all and reset ----------------------------------------------------------------------


@pytest.fixture
def fakes(install_fakes, monkeypatch):
    """`install_fakes(module)` over all seventeen topics, with every client the command builds
    logged in `h.clients`: a FlinkSession, a Kafka admin, consumer or producer. A refusal leaves
    it empty."""
    from scripts.common import topics as topics_mod

    def install(module, **kwargs):
        h = install_fakes(module, topics=ALL_TOPICS, **kwargs)
        h.clients = []

        def logged(kind, make):
            def build(card):
                h.clients.append(kind)
                return make(card)

            return build

        monkeypatch.setattr(module, "FlinkSession", logged("flink", lambda _card: h.session))
        for name in ("kafka_admin", "kafka_consumer", "kafka_producer"):
            monkeypatch.setattr(topics_mod, name, logged(name, getattr(topics_mod, name)))
        return h

    monkeypatch.setattr(reset, "WAIT_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(reset, "POLL_SECONDS", 0.01)
    return install


def test_reset_all_refuses_with_a_shared_card_and_touches_nothing(fakes, tmp_path):
    h = fakes(reset_all, statements=[{"name": "insert-progress", "sql": "INSERT INTO `progress` SELECT 1"}])
    state = state_path(tmp_path)
    state.parent.mkdir(parents=True, exist_ok=True)
    state.write_text('{"incident_counter": 7}')
    message = refusal(lambda: reset_all.main(["--creds", write_card(tmp_path, "SHARED.env", SHARED)]))
    assert h.clients == [] and h.events == [] and h.session.submitted == []
    assert "insert-progress" in h.session.statements
    assert state.read_text() == '{"incident_counter": 7}'  # the generator's state stays too
    # Why: every team's statements and topics. Instead: the scoped reset, or the presenter.
    assert "every team's statements" in message and "17 topics" in message
    assert "uv run reset --use-case <web-gateway|payments|checkout|code-security>" in message
    assert "--presenter" in message


def test_reset_all_goes_ahead_with_presenter_on_a_shared_card(fakes, tmp_path):
    h = fakes(reset_all)
    reset_all.main(["--creds", write_card(tmp_path, "SHARED.env", SHARED), "--presenter"])
    assert sorted(h.admin.emptied) == sorted(ALL_TOPICS)
    assert len(h.session.submitted) == 8  # the six agents, the tool and the connection (D-085, D-089)


# Lab 6.2's connection as a team creates it: a CREATE that has COMPLETED.
LAB_CONNECTION = {
    "name": "create-patch-agent-connection",
    "sql": "CREATE CONNECTION `patch_agent_connection`\nWITH ('type' = 'a2a', 'endpoint' = 'https://x.example');",
    "phase": "COMPLETED",
}


def test_reset_all_presenter_on_a_shared_card_drops_the_connection_too(fakes, tmp_path, capsys):
    # The teams create lab 6.2's connection in a shared environment as anywhere else (D-085).
    h = fakes(reset_all, statements=[LAB_CONNECTION])
    reset_all.main(["--creds", write_card(tmp_path, "SHARED.env", SHARED), "--presenter"])
    assert h.session.submitted[-1] == "DROP CONNECTION IF EXISTS `patch_agent_connection`;"
    out = capsys.readouterr().out
    assert "kept" not in out
    assert "6.2 (the patch agent's connection and tool)" in " ".join(out.split())


@pytest.mark.parametrize("presenter", [[], ["--presenter"]])
@pytest.mark.parametrize("text", PER_DEVELOPER_CARDS)
def test_reset_all_on_a_per_developer_card_still_drops_the_connection(fakes, tmp_path, capsys, text, presenter):
    h = fakes(reset_all, statements=[LAB_CONNECTION])
    reset_all.main(["--creds", write_card(tmp_path, "DEMO.env", text), *presenter])
    assert len(h.session.submitted) == 8
    assert h.session.submitted[-1] == "DROP CONNECTION IF EXISTS `patch_agent_connection`;"
    out = capsys.readouterr().out
    assert "kept" not in out
    assert "6.2 (the patch agent's connection and tool)" in " ".join(out.split())


def test_reset_all_keeps_its_local_ops_sim_check_apart_from_the_shared_guard(fakes, monkeypatch, tmp_path, capsys):
    h = fakes(reset_all)
    shared = write_card(tmp_path, "SHARED.env", SHARED)
    # --force overrides the local ops-sim check only: the shared guard still refuses.
    refusal(lambda: reset_all.main(["--creds", shared, "--force"]))
    assert h.clients == []
    # --presenter gets past the shared guard only: a local ops-sim still stops it, as before.
    monkeypatch.setattr(reset_all, "_local_ops_sim", lambda: ["123  uv run ops-sim"])
    with pytest.raises(SystemExit) as exit_:
        reset_all.main(["--creds", shared, "--presenter"])
    assert exit_.value.code == 1 and "Stop `uv run ops-sim`" in capsys.readouterr().out
    assert h.clients == []
    reset_all.main(["--creds", shared, "--presenter", "--force"])
    assert sorted(h.admin.emptied) == sorted(ALL_TOPICS)


@pytest.mark.parametrize("presenter", [[], ["--presenter"]])
@pytest.mark.parametrize("text", PER_DEVELOPER_CARDS)
def test_reset_all_on_a_per_developer_card_is_as_before_with_or_without_presenter(fakes, tmp_path, text, presenter):
    h = fakes(reset_all)
    reset_all.main(["--creds", write_card(tmp_path, "DEMO.env", text), *presenter])
    assert sorted(h.admin.emptied) == sorted(ALL_TOPICS)


def test_the_reset_all_guard_reads_the_active_card(fakes, tmp_path):
    h = fakes(reset_all)
    shared = write_card(tmp_path, "SHARED.env", SHARED)
    mine = write_card(tmp_path, "DEMO.env", PER_DEVELOPER)
    make_default(tmp_path, "SHARED.env")
    refusal(lambda: reset_all.main([]))
    reset_all.main(["--creds", mine])
    make_default(tmp_path, "DEMO.env")
    refusal(lambda: reset_all.main(["--creds", shared]))
    reset_all.main([])
    assert h.clients.count("flink") == 2


def test_reset_all_help_shows_presenter_as_a_shared_environment_flag(capsys):
    with pytest.raises(SystemExit) as exit_:
        reset_all.main(["--help"])
    assert exit_.value.code == 0
    text = flag_help(capsys.readouterr().out, "--presenter")
    assert "shared environment" in text and "AIOPS_SHARED_ENV=1" in text
    assert "per-developer" in text


def test_reset_without_use_case_refuses_with_a_shared_card_and_names_the_four(fakes, tmp_path):
    h = fakes(reset, statements=[{"name": "insert-health", "sql": "INSERT INTO `service_health` SELECT 1"}])
    message = refusal(lambda: reset.main(["--creds", write_card(tmp_path, "SHARED.env", SHARED)]))
    assert h.clients == [] and h.events == [] and h.session.submitted == []
    assert "every team's" in message
    assert "uv run reset --use-case <web-gateway|payments|checkout|code-security>" in message
    assert "--presenter" not in message  # no escape for a plain reset


def test_reset_has_no_presenter_escape(fakes, tmp_path, capsys):
    h = fakes(reset)
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--creds", write_card(tmp_path, "SHARED.env", SHARED), "--presenter"])
    assert exit_.value.code == 2  # argparse: no such flag
    assert "--presenter" in capsys.readouterr().err
    assert h.clients == []


SCOPED_STATEMENTS = [
    {"name": "p1-lane", "sql": "INSERT INTO `ticket_verdicts` SELECT 1"},
    {"name": "router", "sql": "EXECUTE STATEMENT SET BEGIN INSERT INTO `ticket_triage` SELECT 1; END;"},
    {"name": "insert-health", "sql": "INSERT INTO `service_health` SELECT 1"},
]


def test_reset_with_a_use_case_goes_ahead_on_a_shared_card(fakes, tmp_path):
    # D-090: it only tombstones checkout's decisions; every statement and topic stays.
    h = fakes(reset, statements=SCOPED_STATEMENTS, records={"checkout_decisions": [(b"k", b"decision")]})
    reset.main(["--creds", write_card(tmp_path, "SHARED.env", SHARED), "--use-case", "checkout"])
    assert set(h.session.statements) == {"p1-lane", "router", "insert-health"}
    assert h.admin.emptied == [] and "flink" not in h.clients
    assert h.kafka.produced == [("checkout_decisions", 0, b"k", None)]


@pytest.mark.parametrize("args", [["--topics", "ticket_triage"], ["--prefix", "ticket_t"]])
def test_reset_with_topics_or_prefix_goes_ahead_on_a_shared_card_without_presenter(fakes, tmp_path, args):
    h = fakes(reset, statements=SCOPED_STATEMENTS)
    reset.main(["--creds", write_card(tmp_path, "SHARED.env", SHARED), *args])
    assert h.admin.emptied == ["ticket_triage"]
    assert set(h.session.statements) == {"p1-lane", "router", "insert-health"} and "flink" not in h.clients


def test_the_reset_refusal_names_the_scoped_options_too(fakes, tmp_path):
    fakes(reset)
    message = refusal(lambda: reset.main(["--creds", write_card(tmp_path, "SHARED.env", SHARED)]))
    assert "`--topics a,b,c` or `--prefix <p>` for your own topics" in message


@pytest.mark.parametrize("text", PER_DEVELOPER_CARDS)
def test_a_plain_reset_on_a_per_developer_card_is_as_before(fakes, tmp_path, text):
    h = fakes(reset, statements=[{"name": "insert-health", "sql": "INSERT INTO `service_health` SELECT 1"}])
    reset.main(["--creds", write_card(tmp_path, "DEMO.env", text)])
    assert ("deleted", "insert-health") in h.events
    assert sorted(h.admin.emptied) == sorted(INTERMEDIATE_TOPICS)


def test_the_reset_guard_reads_the_active_card(fakes, tmp_path):
    h = fakes(reset)
    shared = write_card(tmp_path, "SHARED.env", SHARED)
    mine = write_card(tmp_path, "DEMO.env", PER_DEVELOPER)
    make_default(tmp_path, "SHARED.env")
    refusal(lambda: reset.main([]))
    reset.main(["--creds", mine])
    make_default(tmp_path, "DEMO.env")
    refusal(lambda: reset.main(["--creds", shared]))
    reset.main([])
    assert h.clients.count("flink") == 2
