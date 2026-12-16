"""The scan clock: CVE scan reports for R-Taco's repositories and their answer key (D-070, D-088).

A finding is one CVE in one package in one repository. A scanner reports it, then reports it
again on later scans, word for word: the same repository, CVE, package, versions, score and
sentence, with a new id. Each report is a `cve_scans` record.

New findings: each 1-second tick draws Poisson(1/15) of them, about 4 a minute, from the first
tick on. For each one, in this order:
- whether it is critical: 30 %;
- for a critical one, its expected action, `PATCH` or `DISMISS` with equal odds, and for a
  `DISMISS` its reason, one of the three with equal odds;
- a template of that category, and a repository the template allows
  (`datagen/finding_templates.py`);
- its CVE: with probability 1/2 one of the last 3 CVEs minted for its criticality that its
  repository has not reported yet, chosen uniformly; otherwise, or when none is left, a newly
  minted one on a package profile of its criticality, chosen uniformly;
- the template's other placeholders;
- its CVSS score, one decimal: 9.0 to 10.0 when critical, else 4.0 to 8.9;
- how many times it is re-reported, 1, 2 or 3 with equal odds, and when: each re-report 120 to
  600 s after the first report, uniform, in whole seconds.

So about 12 reports a minute: 4 new findings and 8 re-reports. About 1.2 new findings a minute
are critical, 0.6 of them `PATCH` (a call to the patch agent). A tick reports the re-reports
due on it first, then its new findings.

Minted CVE ids are `CVE-2026-40000` on, from a counter that skips the 12 ids of the catalogue
(`ADVISORIES`, which lab 6.3's examples name) and wraps from 49999 to 40000, about 80 hours of
running. A minted CVE takes a catalogue advisory's package, versions, function and flaw: its
profile. A CVE is critical or not for good, and turns up in about 2 repositories, each with its
own finding. One repository never reports a CVE as two findings.

The clock draws from its own generator, `Random(seed + 4)`, and nothing else draws from it, so
findings never move another service's schedule or checkout's tickets for a seed. Report ids are
`SCAN-000001`, `SCAN-000002`, ..., one counter over first reports and re-reports alike. That
counter and the CVE counter are in the generator state file (D-046), so a restart never reuses
an id. The pending re-reports and the recent CVEs are not: a restart drops them.

A critical finding's first report also gets an `answer_key` record on the same tick
(`CRITICAL_FINDING`, with PATCH or DISMISS, under the service name `code-security`), which the
agents never read (D-076). A re-report gets none: it should reach no decisions table. An
ordinary finding gets none either, as its score in `cve_scans` already shows. The clock still
keeps every report's expected action, for data-gen's console line and its `--simulate` counts.
"""

from __future__ import annotations

import bisect
import random
from dataclasses import dataclass, field, replace
from typing import NamedTuple

from datagen.distributions import poisson
from datagen.finding_templates import (
    ADVISORIES,
    DISMISS,
    DISMISS_REASONS,
    PATCH,
    TEMPLATES,
    Advisory,
    FindingTemplate,
    fill,
)
from datagen.groundtruth import answer_key_record

RATE = 1 / 15  # new findings a second, the Poisson mean of each tick
CRITICAL_SHARE = 0.30
PATCH_SHARE = 0.5  # of the critical ones; the rest are DISMISS
CRITICAL_SCORES = (90, 100)  # tenths, both ends included: CVSS 9.0 to 10.0
ORDINARY_SCORES = (40, 89)  # CVSS 4.0 to 8.9
REREPORTS = (1, 2, 3)  # how many times a finding is re-reported, equally likely
REREPORT_DELAYS = (120, 600)  # seconds after the first report, both ends included
REUSE_SHARE = 0.5  # of new findings, those that try a recent CVE before minting one
RECENT_CVES = 3  # the minted CVEs of a criticality a new finding may reuse
FIRST_NUMBER = 1  # the number of the first report on a fresh start
ID_FORMAT = "SCAN-{:06d}"
FIRST_CVE_NUMBER = 40000  # the first minted CVE on a fresh start, and where the counter wraps to
LAST_CVE_NUMBER = 49999
CVE_FORMAT = "CVE-2026-{:05d}"
CATALOGUE_IDS = frozenset(a.cve_id for advisories in ADVISORIES.values() for a in advisories)  # never minted
# A finding's service_name and anomaly_type in answer_key (D-076). code-security is not an R-Taco
# service: it is the key the code security use case is scored under.
SERVICE = "code-security"
ANOMALY_TYPE = "CRITICAL_FINDING"


class NewFinding(NamedTuple):
    """One report as the simulator draws it: its scan, the `cve_scans` record, what its finding
    calls for, and the id of the first report it repeats. The truth stays here, never read back
    from a published record, because only a critical finding's first report publishes it
    (D-076)."""

    scan: dict
    expected_action: str | None  # PATCH | DISMISS for a critical finding, None for an ordinary one
    repeat_of: str | None = None  # the first report's finding_id for a re-report, None for a first report

    @property
    def answer_key(self) -> dict | None:
        """Its `answer_key` record, on the report's own tick: a critical finding's expected
        action, keyed by its first report's id. None for a re-report and for an ordinary
        finding, which publish nothing."""
        if self.expected_action is None or self.repeat_of is not None:
            return None
        return answer_key_record(
            event_time=self.scan["event_time"],
            trace_id=self.scan["finding_id"],
            service_name=SERVICE,
            anomaly_type=ANOMALY_TYPE,
            expected_action=self.expected_action,
            started_at=self.scan["event_time"],
        )


def _by_category() -> dict[tuple[str | None, str | None], tuple[FindingTemplate, ...]]:
    out: dict[tuple[str | None, str | None], list[FindingTemplate]] = {}
    for t in TEMPLATES:
        out.setdefault((t.expected_action, t.dismiss_reason), []).append(t)
    return {k: tuple(v) for k, v in out.items()}


TEMPLATES_BY_CATEGORY = _by_category()


@dataclass
class ScanClock:
    """When reports arrive, and what they are. `tick(event_time_ms)` returns the reports on that
    tick: the re-reports due, then the new findings. `next_number` is the next report id's
    number and `next_cve_number` the next minted CVE's; `on` is False with `--no-incidents`, and
    the clock then produces nothing and draws nothing.

    `pending` holds the re-reports to come, as (due time in ms, first report), by due time;
    `recent` the last RECENT_CVES CVEs minted per criticality, each with the repositories that
    have reported it. Neither is saved."""

    rng: random.Random
    next_number: int = FIRST_NUMBER
    next_cve_number: int = FIRST_CVE_NUMBER
    on: bool = True
    pending: list[tuple[int, NewFinding]] = field(default_factory=list, repr=False)
    recent: dict[bool, list[tuple[Advisory, set[str]]]] = field(
        default_factory=lambda: {True: [], False: []}, repr=False
    )

    def tick(self, event_time_ms: int) -> list[NewFinding]:
        if not self.on:
            return []
        due = bisect.bisect_right(self.pending, event_time_ms, key=lambda p: p[0])
        reports = [self._rereport(first, event_time_ms) for _, first in self.pending[:due]]
        del self.pending[:due]
        reports += [self._finding(event_time_ms) for _ in range(poisson(RATE, self.rng))]
        return reports

    def _next_id(self) -> str:
        finding_id = ID_FORMAT.format(self.next_number)
        self.next_number += 1
        return finding_id

    def _rereport(self, first: NewFinding, event_time_ms: int) -> NewFinding:
        """The first report again, word for word, with the next id and this tick's time."""
        scan = {**first.scan, "event_time": event_time_ms, "finding_id": self._next_id()}
        return NewFinding(scan, first.expected_action, first.scan["finding_id"])

    def _finding(self, event_time_ms: int) -> NewFinding:
        rng = self.rng
        action = reason = None
        if rng.random() < CRITICAL_SHARE:
            action = PATCH if rng.random() < PATCH_SHARE else DISMISS
            reason = rng.choice(DISMISS_REASONS) if action == DISMISS else None
        template = rng.choice(TEMPLATES_BY_CATEGORY[(action, reason)])
        repository = rng.choice(template.repositories)
        filled = fill(template, repository, self._cve(template.critical, repository), rng)
        score = rng.randint(*(CRITICAL_SCORES if template.critical else ORDINARY_SCORES)) / 10
        scan = {
            "event_time": event_time_ms,
            "finding_id": self._next_id(),
            "repository": filled["repository"],
            "cve_id": filled["cve_id"],
            "package": filled["package"],
            "installed_version": filled["installed_version"],
            "fixed_version": filled["fixed_version"],
            "cvss_score": score,
            "finding": filled["finding"],
        }
        new = NewFinding(scan, action)
        for _ in range(rng.choice(REREPORTS)):
            due = event_time_ms + 1000 * rng.randint(*REREPORT_DELAYS)
            bisect.insort(self.pending, (due, new), key=lambda p: p[0])  # after any due on the same tick
        return new

    def _cve(self, critical: bool, repository: str) -> Advisory:
        """The CVE a new finding in `repository` names: a recent one of its criticality that the
        repository has not reported, with probability REUSE_SHARE and if there is one, else a
        newly minted one."""
        rng = self.rng
        recent = self.recent[critical]
        if rng.random() < REUSE_SHARE and (unreported := [m for m in recent if repository not in m[1]]):
            advisory, repositories = rng.choice(unreported)
            repositories.add(repository)
            return advisory
        advisory = replace(rng.choice(ADVISORIES[critical]), cve_id=self._mint_id())
        recent.append((advisory, {repository}))
        del recent[:-RECENT_CVES]
        return advisory

    def _mint_id(self) -> str:
        """The next CVE id off the counter, skipping the catalogue's, wrapping after the last."""
        while True:
            number = self.next_cve_number
            self.next_cve_number = FIRST_CVE_NUMBER if number >= LAST_CVE_NUMBER else number + 1
            if (cve_id := CVE_FORMAT.format(number)) not in CATALOGUE_IDS:
                return cve_id
