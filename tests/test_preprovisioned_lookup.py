"""The environment-name sanitizer, the pure environment-choice logic, and shared detection.

SANITIZER_EXAMPLES must stay identical to the examples in
platform-team/per-developer/tests/naming.tftest.hcl (the HCL twin). If you change one, change both."""

import pytest

from scripts.preprovisioned import lookup
from scripts.preprovisioned.lookup import (
    CLUSTER_NAME,
    POOL_NAME,
    TEAM_POOL_NAME,
    Choice,
    Environment,
    NoEnvironmentError,
    UnknownEnvironmentError,
    choose_environment,
    find_resources,
    sanitize_local_part,
)

# (email, expected stem). Keep in step with naming.tftest.hcl.
SANITIZER_EXAMPLES = [
    ("John.Doe@example.com", "John-Doe"),
    ("jane_smith@example.com", "jane_smith"),
    ("weird++name@example.com", "weird-name"),
]


@pytest.mark.parametrize(("email", "stem"), SANITIZER_EXAMPLES)
def test_sanitize_local_part(email, stem):
    assert sanitize_local_part(email) == stem


def test_sanitize_truncates_to_40():
    email = "a.very.long.local.part.that.exceeds.forty.characters.indeed@example.com"
    assert len(sanitize_local_part(email)) <= 40


def test_sanitize_case_preserved():
    assert sanitize_local_part("MixedCase@x.com") == "MixedCase"


def test_sanitize_rejects_empty():
    with pytest.raises(ValueError):
        sanitize_local_part("+++@example.com")


def test_choose_single_environment():
    env = Environment("env-1", "jane-doe-7f3a_env")
    assert choose_environment([env], "jane.doe@x.com").env == env


def test_choose_by_name_among_several():
    envs = [
        Environment("env-1", "someone-else-0000_env"),
        Environment("env-2", "jane-doe-7f3a_env"),
        Environment("env-3", "another-1111_env"),
    ]
    choice = choose_environment(envs, "jane.doe@example.com")
    assert choice.env == envs[1]


def test_choose_ambiguous_returns_candidates():
    envs = [Environment("env-1", "alpha_env"), Environment("env-2", "beta_env")]
    choice = choose_environment(envs, "nomatch@example.com")
    assert choice.env is None
    assert len(choice.candidates) == 2


def test_choose_none_raises():
    with pytest.raises(NoEnvironmentError):
        choose_environment([], "jane.doe@x.com")


# --- --environment: the environment the caller names (spec decision 12) ----------------
#
# The presenter is an OrganizationAdmin and sees every environment, their own demo one included,
# so the pattern can pick the wrong one. A name or an ID beats both shortcuts and never prompts.

SEVERAL = [
    Environment("env-1", "someone-else-0000_env"),
    Environment("env-2", "jane-doe-7f3a_env"),  # what the email's pattern picks
    Environment("env-3", "aiops-workshop"),
]


def test_wanted_id_picks_that_environment():
    choice = choose_environment(SEVERAL, "jane.doe@example.com", wanted="env-3")
    assert choice == Choice(env=SEVERAL[2])


def test_wanted_exact_name_picks_that_environment():
    choice = choose_environment(SEVERAL, "jane.doe@example.com", wanted="aiops-workshop")
    assert choice == Choice(env=SEVERAL[2])


def test_wanted_beats_the_email_pattern():
    choice = choose_environment(SEVERAL, "jane.doe@example.com", wanted="someone-else-0000_env")
    assert choice.env == SEVERAL[0]


def test_wanted_name_picks_the_only_environment_too():
    only = Environment("env-9", "aiops-workshop")
    assert choose_environment([only], "jane.doe@example.com", wanted="aiops-workshop").env == only


def test_wanted_beats_the_single_environment_shortcut():
    # One visible environment that isn't the one asked for: stop, don't take it anyway.
    only = Environment("env-2", "jane-doe-7f3a_env")
    with pytest.raises(UnknownEnvironmentError) as raised:
        choose_environment([only], "jane.doe@example.com", wanted="aiops-workshop")
    assert "jane-doe-7f3a_env (env-2)" in str(raised.value)


def test_an_id_match_beats_a_name_match():
    envs = [Environment("env-1", "env-2"), Environment("env-2", "aiops-workshop")]
    assert choose_environment(envs, "x@example.com", wanted="env-2").env == envs[1]


def test_no_match_exits_non_zero_and_lists_what_is_visible():
    with pytest.raises(UnknownEnvironmentError) as raised:
        choose_environment(SEVERAL, "jane.doe@example.com", wanted="nope")
    assert isinstance(raised.value, SystemExit) and raised.value.code  # non-zero
    message = str(raised.value)
    assert "'nope'" in message
    for env in SEVERAL:
        assert f"{env.name} ({env.id})" in message


def test_the_name_must_match_exactly():
    with pytest.raises(UnknownEnvironmentError):
        choose_environment(SEVERAL, "jane.doe@example.com", wanted="AIOPS-workshop")


def test_an_ambiguous_name_exits_and_asks_for_the_id():
    envs = [*SEVERAL, Environment("env-4", "aiops-workshop")]
    with pytest.raises(UnknownEnvironmentError) as raised:
        choose_environment(envs, "jane.doe@example.com", wanted="aiops-workshop")
    message = str(raised.value)
    assert "aiops-workshop (env-3)" in message and "aiops-workshop (env-4)" in message
    assert "ID" in message


def test_no_visible_environment_still_says_so_when_one_is_wanted():
    with pytest.raises(NoEnvironmentError):
        choose_environment([], "jane.doe@x.com", wanted="env-1")


# --- shared detection: team pools beside the platform pool (spec decision 13) ------------

ORG_CRN = "crn://confluent.cloud/organization=org-1/environment=env-1"


def _fake_environment(monkeypatch, pool_names: list[str]) -> None:
    """Point `find_resources` at a fake REST API: the cluster, these pools, one registry."""
    data = {
        "/cmk/v2/clusters": [
            {
                "id": "lkc-1",
                "spec": {"display_name": CLUSTER_NAME, "cloud": "AWS", "region": "us-east-1"},
                "metadata": {"resource_name": f"{ORG_CRN}/cloud-cluster=lkc-1"},
            }
        ],
        "/fcpm/v2/compute-pools": [
            {"id": f"lfcp-{i}", "spec": {"display_name": name}, "metadata": {"resource_name": ORG_CRN}}
            for i, name in enumerate(pool_names)
        ],
        "/srcm/v3/clusters": [{"id": "lsrc-1", "spec": {"http_endpoint": "https://psrc-1"}}],
        "/fcpm/v2/regions": [{"http_endpoint": "https://flink.us-east-1.aws.confluent.cloud"}],
    }
    monkeypatch.setattr(lookup, "_get_list", lambda _key, _secret, path, _params: data[path])


ENV = Environment("env-1", "aiops-workshop")


def test_only_the_platform_pool_is_not_shared(monkeypatch):
    _fake_environment(monkeypatch, [POOL_NAME])
    found = find_resources("k", "s", ENV)
    assert found.shared is False
    assert found.compute_pool_id == "lfcp-0"


@pytest.mark.parametrize(
    "other",
    [
        "default",
        "jane-pool",
        "R-TACO-DEMO-CLUSTER",
        "R-TACO-DEMO--pool",  # no team name
        "R-TACO-DEMO-pool-old",
        "OTHER-DEMO-red-pool",
        "r-taco-demo-red-pool",
    ],
)
def test_unrelated_pool_names_are_not_shared(monkeypatch, other):
    _fake_environment(monkeypatch, [POOL_NAME, other])
    assert find_resources("k", "s", ENV).shared is False


def test_one_team_pool_is_shared(monkeypatch):
    _fake_environment(monkeypatch, [POOL_NAME, "R-TACO-DEMO-red-pool"])
    assert find_resources("k", "s", ENV).shared is True


def test_several_team_pools_are_shared_and_the_card_keeps_the_platform_pool(monkeypatch):
    # Decision 14: the platform pool stays the card's, whichever order the API lists them in.
    _fake_environment(monkeypatch, ["R-TACO-DEMO-red-pool", "R-TACO-DEMO-blue-pool", POOL_NAME])
    found = find_resources("k", "s", ENV)
    assert found.shared is True
    assert found.compute_pool_id == "lfcp-2"


def test_the_team_pool_pattern_does_not_match_the_platform_pool():
    assert not TEAM_POOL_NAME.match(POOL_NAME)
    assert TEAM_POOL_NAME.match("R-TACO-DEMO-team-a-pool")
