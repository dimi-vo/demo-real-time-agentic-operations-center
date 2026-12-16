"""D-110: Ctrl-C stops the real-time loop between ticks, never inside one, and the sink's close
sends what is still queued. A second Ctrl-C stops at once. The signal is a real SIGINT, sent to
this process from inside a tick."""

import os
import signal
import time

import pytest

from datagen.driver import run_realtime
from datagen.engine import Config
from datagen.simulation import Simulation


class InterruptingSink:
    """Records what the loop asks of it, and sends itself `times` SIGINTs from inside the
    metrics of tick number `on_tick`."""

    def __init__(self, on_tick: int, times: int) -> None:
        self.calls: list[str] = []
        self.on_tick, self.times = on_tick, times

    def emit_metrics(self, records) -> None:
        self.calls.append("metrics")
        if self.calls.count("metrics") == self.on_tick:
            for _ in range(self.times):
                os.kill(os.getpid(), signal.SIGINT)

    def emit_logs(self, records) -> None:
        self.calls.append("logs")

    def flush(self) -> None:
        self.calls.append("flush")

    def close(self) -> None:
        self.calls.append("close")

    def __getattr__(self, name: str):
        # emit_deployments, emit_event, emit_incident, emit_tickets, emit_findings
        if not name.startswith("emit_"):
            raise AttributeError(name)
        return lambda *args: self.calls.append(name.removeprefix("emit_"))


def _run(sink: InterruptingSink) -> list[str]:
    # A start in the past: the ticks run back to back, with no sleep between them.
    sim = Simulation(7, start=time.time() - 100, config=Config(no_incidents=True))
    run_realtime(sim, sink)
    return sink.calls[sink.calls.index("flush") + 1 :]  # the ticks, after the bootstrap's flush


def test_ctrl_c_finishes_the_tick_then_closes_the_sink():
    calls = _run(InterruptingSink(on_tick=2, times=1))
    second_tick = calls[calls.index("flush") + 1 :]
    assert second_tick == ["metrics", "logs", "flush", "close"]
    assert calls.count("metrics") == 2


def test_a_second_ctrl_c_stops_mid_tick_and_still_closes_the_sink():
    calls = _run(InterruptingSink(on_tick=2, times=2))
    second_tick = calls[calls.index("flush") + 1 :]
    assert second_tick == ["metrics", "close"]


def test_ctrl_c_handling_is_undone_afterwards():
    before = signal.getsignal(signal.SIGINT)
    _run(InterruptingSink(on_tick=1, times=1))
    assert signal.getsignal(signal.SIGINT) is before
    with pytest.raises(KeyboardInterrupt):
        os.kill(os.getpid(), signal.SIGINT)
        time.sleep(1)
