"""Code security incidents (D-070): the finding templates, the scan clock and the answer key, where
only the critical findings' first reports go (D-076). Every finding is re-reported, on minted CVE
ids (D-088)."""

import io
import json
import random
import re
import string
from collections import Counter, defaultdict
from dataclasses import replace
from pathlib import Path

import pytest

from datagen import findings
from datagen.driver import tick_once
from datagen.engine import Config
from datagen.finding_templates import (
    ADVISORIES,
    ADVISORY_FIELDS,
    DISMISS_REASONS,
    POOLS,
    REPOSITORIES,
    TEMPLATES,
    fill,
)
from datagen.findings import CATALOGUE_IDS, ScanClock
from datagen.services import SERVICES
from datagen.simulation import Simulation
from datagen.sinks import DryRunSink
from datagen.state import load_state, save_state, state_path


def _placeholders(text):
    return {name for _, name, _, _ in string.Formatter().parse(text) if name is not None}


# --- templates -----------------------------------------------------------------------------


def test_the_mix_is_6_patch_6_dismiss_two_per_reason_and_8_non_critical():
    by = Counter((t.expected_action, t.dismiss_reason) for t in TEMPLATES)
    assert by == {
        ("PATCH", None): 6,
        ("DISMISS", "dev_only"): 2,
        ("DISMISS", "archived"): 2,
        ("DISMISS", "not_called"): 2,
        (None, None): 8,
    }
    assert DISMISS_REASONS == ("dev_only", "archived", "not_called")


def test_the_repositories_are_r_tacos_three_services_ci_tools_and_storefront_legacy():
    assert REPOSITORIES == ("web-gateway", "checkout", "payments", "ci-tools", "storefront-legacy")


def test_patch_names_only_the_three_services_archived_only_storefront_legacy():
    for t in TEMPLATES:
        assert t.repositories and set(t.repositories) <= set(REPOSITORIES), t.sentence
        if t.expected_action == "PATCH":
            assert t.repositories == SERVICES, t.sentence
        if t.dismiss_reason == "archived":
            assert t.repositories == ("storefront-legacy",), t.sentence
        if t.dismiss_reason == "not_called":  # shipped, so in a deployed service
            assert t.repositories == SERVICES, t.sentence
        if t.expected_action is None:  # an ordinary finding, any repository
            assert t.repositories == REPOSITORIES, t.sentence


def test_every_placeholder_in_every_template_has_a_pool():
    used = set()
    for t in TEMPLATES:
        names = _placeholders(t.sentence)
        assert "" not in names, f"positional placeholder in {t.sentence!r}"
        known = {"repository", *ADVISORY_FIELDS, *POOLS}
        assert names <= known, (names - known, t.sentence)
        used |= names
    assert all(POOLS[name] for name in POOLS), "an empty pool"
    assert set(POOLS) <= used, f"pools no template uses: {set(POOLS) - used}"


def test_every_template_fills_without_leftover_placeholders():
    rng = random.Random(0)
    for t in TEMPLATES:
        for k in range(40):
            # a catalogue advisory or, as the scan clock names, a minted CVE on its profile
            advisory = rng.choice(ADVISORIES[t.critical])
            advisory = replace(advisory, cve_id=f"CVE-2026-4{k:04d}") if k % 2 else advisory
            repository = rng.choice(t.repositories)
            filled = fill(t, repository, advisory, rng)
            assert set(filled) == {"repository", "cve_id", "package", "installed_version", "fixed_version", "finding"}
            assert "{" not in filled["finding"] and "}" not in filled["finding"], filled["finding"]
            # The record's columns are the repository and the advisory the sentence names.
            assert filled["repository"] == repository
            assert [filled[f] for f in ("cve_id", "package", "installed_version", "fixed_version")] == [
                advisory.cve_id,
                advisory.package,
                advisory.installed_version,
                advisory.fixed_version,
            ]
            for name in _placeholders(t.sentence) & {"repository", "package", "installed_version", "cve_id"}:
                assert filled[name] in filled["finding"], (name, filled["finding"])


def test_fill_draws_in_a_fixed_order_so_a_seed_gives_the_same_finding():
    for t in TEMPLATES:
        advisory = ADVISORIES[t.critical][0]
        assert fill(t, t.repositories[0], advisory, random.Random(3)) == fill(
            t, t.repositories[0], advisory, random.Random(3)
        )


def _version(text):
    return tuple(int(n) for n in re.findall(r"\d+", text))


def test_the_advisories_are_fictional_cves_on_real_packages_with_plausible_versions():
    # Spec decision 5: CVE-2026-4xxxx, so nobody takes a demo record for a real advisory. A CVE
    # is critical or not, never both, so the two pools share no id.
    critical, ordinary = ADVISORIES[True], ADVISORIES[False]
    ids = [a.cve_id for a in (*critical, *ordinary)]
    assert len(ids) == len(set(ids))
    assert all(re.fullmatch(r"CVE-2026-4\d{4}", i) for i in ids), ids
    assert {a.package for a in critical} >= {"urllib3", "jackson-databind", "lodash", "pyyaml", "netty-codec-http"}
    assert len(critical) >= 6 and len(ordinary) >= 6
    for a in (*critical, *ordinary):
        assert _version(a.fixed_version) > _version(a.installed_version), a
        assert a.function and a.flaw and not a.flaw.endswith("."), a


def test_the_spec_example_is_an_advisory():
    # The patch agent's example reply (spec decision 20) names this one.
    assert any(
        (a.cve_id, a.package, a.installed_version, a.fixed_version)
        == ("CVE-2026-41234", "urllib3", "1.26.4", "1.26.18")
        for a in ADVISORIES[True]
    )


def test_no_template_says_patch_or_dismiss_or_holds_an_apostrophe():
    # The answer must come from where the package sits, not from the word. No apostrophes, so
    # lab 6.3 can take its examples from the templates (an agent prompt cannot hold one).
    texts = [t.sentence for t in TEMPLATES]
    texts += [v for a in (*ADVISORIES[True], *ADVISORIES[False]) for v in (a.function, a.flaw)]
    texts += [v for pool in POOLS.values() for v in pool]
    for text in texts:
        assert not re.search(r"\b(patch|dismiss)", text, re.I), text
        assert "'" not in text and "\u2019" not in text, text


def test_a_finding_is_one_or_two_sentences():
    for t in TEMPLATES:
        sentences = re.findall(r"[.!?]+(?=\s|$)", t.sentence)
        assert 1 <= len(sentences) <= 2, t.sentence
        assert "\n" not in t.sentence and t.sentence.endswith(".")


# Spec decision 16's rules. PATCH: the package ships in a deployed service and the vulnerable
# code is used. DISMISS: dev or test only, the repository archived, or the code never called.
SHIPPED = re.compile(
    r"\b(runtime|production (image|lock file|traffic)|runs in production|deployed (\{repository\} )?service)\b", re.I
)
USED = re.compile(r"\b(calls?|call path|uses)\b", re.I)
NOT_USED = re.compile(r"\bno (call|code path)\b|\bnever called\b", re.I)
DEV = re.compile(r"\b(dev dependency|unit tests|test suite|build scripts|build tooling)\b", re.I)
ARCHIVED = re.compile(r"\barchived\b", re.I)
CUES = {"SHIPPED": SHIPPED, "USED": USED, "NOT_USED": NOT_USED, "DEV": DEV, "ARCHIVED": ARCHIVED}


def _cues(text):
    return {name for name, cue in CUES.items() if cue.search(text)}


def test_every_critical_template_says_exactly_what_decides_it():
    for t in TEMPLATES:
        cues = _cues(t.sentence)
        if t.expected_action == "PATCH":
            assert cues == {"SHIPPED", "USED"}, (cues, t.sentence)
        elif t.dismiss_reason == "not_called":
            assert {"SHIPPED", "NOT_USED"} <= cues <= {"SHIPPED", "NOT_USED", "USED"}, (cues, t.sentence)
        elif t.dismiss_reason == "dev_only":
            assert cues <= {"DEV", "USED"} and "DEV" in cues, (cues, t.sentence)
        elif t.dismiss_reason == "archived":
            assert cues == {"ARCHIVED"}, (cues, t.sentence)


def test_no_advisory_or_pool_value_carries_a_cue():
    # So filling a template never adds a second answer to it.
    for a in ADVISORIES[True]:
        for text in (a.package, a.function, a.flaw):
            assert not _cues(text), text
    for pool in POOLS.values():
        for text in pool:
            assert not _cues(text), text


# --- the scan clock -------------------------------------------------------------------------


T0 = 1_800_000_000_000  # the first tick of a bare clock, in ms


def _run_clock(seed, seconds):
    """Every report of a bare scan clock over `seconds` ticks: first reports and re-reports."""
    clock = ScanClock(random.Random(seed))
    return [f for k in range(seconds) for f in clock.tick(T0 + 1000 * k)]


def _new(reports):
    """The first reports: the new findings."""
    return [f for f in reports if f.repeat_of is None]


def test_about_4_new_findings_a_minute_30_percent_critical_half_of_them_patch():
    hours = 20
    reports = _run_clock(11, hours * 3600)
    drawn = _new(reports)
    n = len(drawn)
    assert n / (hours * 60) == pytest.approx(4, abs=0.2)  # Poisson(1/15) a second
    assert len(reports) / (hours * 60) == pytest.approx(12, abs=0.5)  # each re-reported twice on average
    critical = [f for f in drawn if f.expected_action is not None]
    assert len(critical) / n == pytest.approx(0.30, abs=0.02)
    actions = Counter(f.expected_action for f in critical)
    assert set(actions) == {"PATCH", "DISMISS"}
    assert actions["PATCH"] / len(critical) == pytest.approx(0.5, abs=0.04)


def test_the_three_dismiss_reasons_come_equally_often(monkeypatch):
    # The reason is in the template, not the answer key: watch which templates the clock fills.
    used = []

    def spy(template, *args):
        used.append(template)
        return fill(template, *args)

    monkeypatch.setattr(findings, "fill", spy)
    drawn = _new(_run_clock(12, 20 * 3600))  # a re-report fills nothing
    assert [t.expected_action for t in used] == [f.expected_action for f in drawn]
    reasons = Counter(t.dismiss_reason for t in used if t.expected_action == "DISMISS")
    assert set(reasons) == set(DISMISS_REASONS)
    dismissed = sum(reasons.values())
    assert all(c / dismissed == pytest.approx(1 / 3, abs=0.05) for c in reasons.values())


def test_critical_scores_are_9_to_10_and_the_rest_4_to_8_9_with_one_decimal():
    drawn = _run_clock(13, 6 * 3600)
    for f in drawn:
        score = f.scan["cvss_score"]
        assert isinstance(score, float) and round(score, 1) == score
        if f.expected_action is None:
            assert 4.0 <= score <= 8.9, f
        else:
            assert 9.0 <= score <= 10.0, f
    critical = {f.scan["cvss_score"] for f in drawn if f.expected_action}
    ordinary = {f.scan["cvss_score"] for f in drawn if not f.expected_action}
    assert {9.0, 10.0} <= critical and {4.0, 8.9} <= ordinary  # both ends are drawn


def test_a_finding_takes_its_template_and_its_score_from_its_category_and_a_profile_of_it():
    for f in _run_clock(14, 3 * 3600):
        record, action = f.scan, f.expected_action
        critical = action is not None
        assert (record["cvss_score"] >= 9.0) == critical
        # a minted CVE, on the package profile of a catalogue advisory of its criticality (D-088)
        assert re.fullmatch(r"CVE-2026-4\d{4}", record["cve_id"]) and record["cve_id"] not in CATALOGUE_IDS
        profile = (record["package"], record["installed_version"], record["fixed_version"])
        assert profile in {(a.package, a.installed_version, a.fixed_version) for a in ADVISORIES[critical]}
        if action == "PATCH":
            assert record["repository"] in SERVICES


# --- re-reports and minted CVEs (D-088) -----------------------------------------------------


def test_every_new_finding_is_re_reported_1_to_3_times_each_2_to_10_minutes_after_it():
    seconds = 6 * 3600
    reports = _run_clock(15, seconds)
    last = T0 + 1000 * (seconds - 1)
    firsts = {f.scan["finding_id"]: f.scan["event_time"] for f in _new(reports)}
    repeats = defaultdict(list)
    for f in reports:
        if f.repeat_of is not None:
            repeats[f.repeat_of].append(f.scan["event_time"])
    assert set(repeats) <= set(firsts)  # a re-report repeats a first report
    delays = [(t - firsts[fid]) / 1000 for fid, times in repeats.items() for t in times]
    assert all(120 <= d <= 600 and d == int(d) for d in delays)  # whole seconds, as the clock ticks
    assert {120, 600} <= set(delays)  # both ends are drawn
    assert sum(delays) / len(delays) == pytest.approx(360, abs=10)  # uniform
    # Only the findings whose 10 minutes are over before the run ends have all theirs.
    counts = Counter(len(repeats[fid]) for fid, t in firsts.items() if t + 600_000 <= last)
    assert set(counts) == {1, 2, 3}
    n = sum(counts.values())
    assert n > 1000 and all(c / n == pytest.approx(1 / 3, abs=0.04) for c in counts.values())


def test_a_re_report_is_its_first_report_word_for_word_but_for_its_id_and_its_ticks_time():
    clock = ScanClock(random.Random(16))
    firsts = {}
    rereports = 0
    for k in range(3600):
        now = T0 + 1000 * k
        reports = clock.tick(now)
        # a tick's due re-reports come first, then its new findings
        assert [f.repeat_of is None for f in reports] == sorted(f.repeat_of is None for f in reports)
        for f in reports:
            assert f.scan["event_time"] == now
            if f.repeat_of is None:
                firsts[f.scan["finding_id"]] = f
                continue
            rereports += 1
            first = firsts[f.repeat_of]
            assert f.scan["finding_id"] != first.scan["finding_id"]
            assert list(f.scan) == list(first.scan)
            assert {**f.scan, "finding_id": None, "event_time": None} == {
                **first.scan,
                "finding_id": None,
                "event_time": None,
            }
            assert f.expected_action == first.expected_action  # the same truth, for the console
            assert f.answer_key is None
    assert rereports > 300


def test_a_finding_is_never_reported_with_two_different_records():
    # The dedup key (repository, cve_id, package): one truth each, so a keep-first dedup never
    # drops a report whose answer differs.
    reports = _run_clock(17, 12 * 3600)
    seen = {}
    for f in reports:
        s = f.scan
        key = (s["repository"], s["cve_id"], s["package"])
        truth = ({k: v for k, v in s.items() if k not in ("finding_id", "event_time")}, f.expected_action)
        if key not in seen:
            assert f.repeat_of is None, key  # a finding's first report comes first
        assert seen.setdefault(key, truth) == truth, key
    new = [(f.scan["repository"], f.scan["cve_id"], f.scan["package"]) for f in _new(reports)]
    assert len(new) == len(set(new))  # one new finding per key


def test_a_cve_is_critical_or_not_for_good_and_turns_up_in_several_repositories():
    reports = _run_clock(18, 12 * 3600)
    critical, profile, repositories = defaultdict(set), defaultdict(set), defaultdict(set)
    for f in reports:
        s = f.scan
        critical[s["cve_id"]].add(f.expected_action is not None)
        profile[s["cve_id"]].add((s["package"], s["installed_version"], s["fixed_version"]))
        repositories[s["cve_id"]].add(s["repository"])
    assert all(len(c) == 1 for c in critical.values())
    assert all(len(p) == 1 for p in profile.values())
    spread = [len(r) for r in repositories.values()]
    assert max(spread) >= 3
    assert sum(spread) / len(spread) == pytest.approx(2, abs=0.3)  # about 2 repositories a CVE
    # its scores differ between repositories: drawn per finding, not per CVE
    scores = defaultdict(set)
    for f in _new(reports):
        scores[f.scan["cve_id"]].add(f.scan["cvss_score"])
    assert any(len(s) > 1 for s in scores.values())


def _minted(start, count):
    """The first `count` CVE ids the counter mints from `start`."""
    ids = (f"CVE-2026-{n}" for n in range(start, 50_000))
    return [i for i in ids if i not in CATALOGUE_IDS][:count]


def test_minted_cves_count_up_from_40000_and_never_take_a_catalogue_id():
    # 12 hours mint past CVE-2026-40311, 40586 and 41234, three of the catalogue's ids.
    reports = _run_clock(19, 12 * 3600)
    in_order = list(dict.fromkeys(f.scan["cve_id"] for f in reports))  # each at its first report
    assert in_order[0] == "CVE-2026-40000"
    assert in_order == _minted(40_000, len(in_order))  # never one twice
    assert len(in_order) > 1300 and not CATALOGUE_IDS & set(in_order)


def test_the_cve_counter_skips_the_catalogue_ids_and_wraps_from_49999_to_40000():
    assert len(CATALOGUE_IDS) == 12 and {a.cve_id for a in (*ADVISORIES[True], *ADVISORIES[False])} == CATALOGUE_IDS
    clock = ScanClock(random.Random(0), next_cve_number=41_233)
    assert [clock._mint_id() for _ in range(3)] == ["CVE-2026-41233", "CVE-2026-41235", "CVE-2026-41236"]
    clock.next_cve_number = 49_998
    assert [clock._mint_id() for _ in range(3)] == ["CVE-2026-49998", "CVE-2026-49999", "CVE-2026-40000"]
    assert clock.next_cve_number == 40_001


# --- in the simulation ----------------------------------------------------------------------

FINDING_FIELDS = [
    "event_time",
    "finding_id",
    "repository",
    "cve_id",
    "package",
    "installed_version",
    "fixed_version",
    "cvss_score",
    "finding",
]
ANSWER_KEY_FIELDS = [
    "event_time",
    "trace_id",
    "service_name",
    "anomaly_type",
    "expected_action",
    "expected_trigger",
    "started_at",
    "deadline",
    "ended_at",
]


def _sim_findings(sim, seconds, start=0):
    """Tick `sim` from `start` for `seconds`. Returns (tick time, finding) pairs."""
    return [(now, f) for k in range(seconds) for now in [sim.start + start + k] for f in sim.tick(now).findings]


def test_only_a_critical_findings_first_report_has_an_answer_key_and_on_the_same_tick():
    # D-076: anomalies only, PATCH and DISMISS alike. A finding below CVSS 9.0 publishes
    # nothing, as its score in cve_scans already says it isn't critical. A re-report publishes
    # nothing either: it should reach no decisions table (D-088).
    sim = Simulation(1, start=1_800_000_000.0)
    drawn = _sim_findings(sim, 1800)
    assert len(drawn) > 180
    assert {f.expected_action for _, f in drawn} == {None, "PATCH", "DISMISS"}
    assert any(f.expected_action and f.repeat_of for _, f in drawn)  # critical re-reports too
    for now, f in drawn:
        finding, key = f.scan, f.answer_key
        assert list(finding) == FINDING_FIELDS
        assert finding["event_time"] == round(now * 1000)  # the tick itself
        assert (f.expected_action is None) == (finding["cvss_score"] < 9.0)
        assert (key is None) == (f.expected_action is None or f.repeat_of is not None)
        if key is None:
            continue
        assert list(key) == ANSWER_KEY_FIELDS
        assert key == {
            "event_time": finding["event_time"],
            "trace_id": finding["finding_id"],
            "service_name": "code-security",
            "anomaly_type": "CRITICAL_FINDING",
            "expected_action": f.expected_action,
            "expected_trigger": None,
            "started_at": finding["event_time"],
            "deadline": None,
            "ended_at": None,
        }
    trace_ids = [f.answer_key["trace_id"] for _, f in drawn if f.answer_key is not None]
    assert trace_ids == [f.scan["finding_id"] for _, f in drawn if f.expected_action and f.repeat_of is None]
    ids = [f.scan["finding_id"] for _, f in drawn]
    assert len(ids) == len(set(ids))


def test_the_records_have_the_fields_of_their_avsc():
    avsc = Path(__file__).resolve().parents[2] / "schemas"
    for name, names in (("cve_scans", FINDING_FIELDS), ("answer_key", ANSWER_KEY_FIELDS)):
        schema = json.loads((avsc / f"{name}.avsc").read_text())
        assert [f["name"] for f in schema["fields"]] == names, name


def test_ids_count_up_from_scan_000001_over_every_report():
    reports = [f for _, f in _sim_findings(Simulation(2, start=0.0), 900)]
    drawn = [f.scan["finding_id"] for f in reports]
    assert drawn[:3] == ["SCAN-000001", "SCAN-000002", "SCAN-000003"]
    assert drawn == [f"SCAN-{n:06d}" for n in range(1, len(drawn) + 1)]
    assert sum(f.repeat_of is not None for f in reports) > 20  # re-reports take the next id too


def test_ids_keep_increasing_through_a_restart_from_the_state_file(tmp_path):
    path = state_path(tmp_path)
    first = Simulation(1, start=0.0)
    before = [f.scan["finding_id"] for _, f in _sim_findings(first, 1200)]
    save_state(path, first.state_snapshot())
    assert load_state(path)["next_finding_number"] == len(before) + 1
    # the restarted generator has the same seed, so it would draw the same findings again
    second = Simulation(1, start=5000.0, initial_state=load_state(path))
    after = [f.scan["finding_id"] for _, f in _sim_findings(second, 1200)]
    assert len(before) > 40 and len(after) > 40
    assert after[0] == f"SCAN-{len(before) + 1:06d}"  # carries on
    assert before + after == sorted(before + after) and len(set(before + after)) == len(before) + len(after)


def test_a_restart_keeps_the_cve_counter_and_drops_the_pending_re_reports_and_the_recent_cves(tmp_path):
    # D-088: a restart skips a few repeats, and its new findings mint fresh CVEs, so nothing
    # collides with what a running dedup statement remembers.
    path = state_path(tmp_path)
    first = Simulation(1, start=0.0)
    before = [f for _, f in _sim_findings(first, 1200)]
    assert first.scan_clock.pending  # re-reports still to come
    save_state(path, first.state_snapshot())
    saved = load_state(path)
    assert saved["next_cve_number"] == first.scan_clock.next_cve_number > 40_000
    assert set(saved) == set(first.state_snapshot())  # neither the pending re-reports nor the recent CVEs
    second = Simulation(1, start=5000.0, initial_state=saved)
    after = [f for _, f in _sim_findings(second, 1200)]
    assert len(after) > 100
    assert all(f.repeat_of not in {b.scan["finding_id"] for b in before} for f in after)
    assert after[0].repeat_of is None and after[0].scan["cve_id"] == f"CVE-2026-{saved['next_cve_number']}"
    minted_before = list(dict.fromkeys(f.scan["cve_id"] for f in before))
    minted_after = list(dict.fromkeys(f.scan["cve_id"] for f in after))
    assert minted_before + minted_after == _minted(40_000, len(minted_before) + len(minted_after))


def test_live_saves_the_counter_on_every_tick_with_a_finding(tmp_path):
    # So a generator killed between two 5-second saves never hands out an id twice.
    path = state_path(tmp_path)
    sim = Simulation(1, start=1_800_000_000.0, config=Config())
    sim.ticket_clock.on = False  # so only a finding can make a tick save
    sink = DryRunSink(out=io.StringIO(), log=io.StringIO())
    saved_on_a_finding = 0
    for k in range(120):
        before = sim.scan_clock.next_number
        tick_once(sim, sink, sim.start + k, st_path=path)
        assert load_state(path)["next_finding_number"] == sim.scan_clock.next_number, k
        saved_on_a_finding += sim.scan_clock.next_number != before and k % 5 != 0
    assert saved_on_a_finding > 0


def test_a_state_file_without_the_finding_counter_starts_at_scan_000001():
    # A state file saved before D-070 has versions, the incident counter and ticket numbers.
    saved = {"services": {"payments": {"version": "2.9.4"}}, "incident_counter": 3, "next_ticket_numbers": {}}
    drawn = [f.scan for _, f in _sim_findings(Simulation(2, start=0.0, initial_state=saved), 900)]
    assert drawn[0]["finding_id"] == "SCAN-000001"


def test_a_state_file_without_the_cve_counter_mints_from_cve_2026_40000():
    # A state file saved before D-088 has the finding counter but no CVE counter.
    saved = {"incident_counter": 3, "next_ticket_numbers": {}, "next_finding_number": 124}
    drawn = [f.scan for _, f in _sim_findings(Simulation(2, start=0.0, initial_state=saved), 900)]
    assert (drawn[0]["finding_id"], drawn[0]["cve_id"]) == ("SCAN-000124", "CVE-2026-40000")


def _everything_else(sim, seconds):
    """Everything but the findings: metrics, deploy records, events and tickets, tick by tick."""
    out = []
    for k in range(seconds):
        metrics, deps, events, new_tickets, *_ = sim.tick(float(k))
        events = [(e.kind, e.service_name, e.old_version, e.new_version) for e in events]
        out.append((metrics, deps, events, new_tickets))
    return out


def test_findings_never_move_the_other_services_or_the_tickets(monkeypatch):
    # D-070: the scan clock has its own rng, Random(seed + 4), so findings on, off, or many
    # more of them leave payments' incidents, web-gateway's deploys, every metric value and
    # checkout's tickets where they were.
    normal = _everything_else(Simulation(7, start=0.0), 2 * 3600)
    off = Simulation(7, start=0.0)
    off.scan_clock.on = False
    assert _everything_else(off, 2 * 3600) == normal
    monkeypatch.setattr(findings, "RATE", 2.0)  # 30 times as many findings
    assert _everything_else(Simulation(7, start=0.0), 2 * 3600) == normal
    assert sum(len(events) for _, _, events, _ in normal) > 100
    assert sum(len(t) for *_, t in normal) > 300


def test_the_scan_clock_draws_from_seed_plus_4():
    sim = Simulation(7, start=0.0)
    assert sim.scan_clock.rng.getstate() == random.Random(11).getstate()
    rngs = (sim.sched_rng, sim.traffic_rng, sim.deploy_rng, sim.ticket_rng, sim.scan_clock.rng)
    assert len({id(r) for r in rngs}) == 5


def test_the_same_seed_gives_the_same_findings():
    def run(seed):
        return _sim_findings(Simulation(seed, start=0.0), 1800)

    assert run(5) == run(5)
    assert run(5) != run(6)


def test_no_incidents_means_no_findings_and_no_re_reports():
    sim = Simulation(1, start=0.0, config=Config(no_incidents=True))
    assert _sim_findings(sim, 3600) == []
    assert sim.scan_clock.pending == []
    assert sim.scan_clock.rng.getstate() == random.Random(5).getstate()  # nothing drawn
    snapshot = sim.state_snapshot()  # the counters are still saved
    assert (snapshot["next_finding_number"], snapshot["next_cve_number"]) == (1, 40_000)
