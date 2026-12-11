"""The pure environment-choice logic, and finding the platform pool among the team pools."""

import pytest

from scripts.preprovisioned import lookup
from scripts.preprovisioned.lookup import (
    CLUSTER_NAME,
    POOL_NAME,
    Choice,
    Environment,
    NoEnvironmentError,
    UnknownEnvironmentError,
    choose_environment,
    find_resources,
)


def test_choose_single_environment():
    env = Environment("env-1", "aiops-workshop")
    assert choose_environment([env]).env == env


def test_several_environments_are_candidates_sorted_by_name():
    # No name is anyone's: whoever sees several picks one, or names it with --environment.
    envs = [
        Environment("env-1", "someone-else-0000_env"),
        Environment("env-2", "jane-doe-7f3a_env"),
        Environment("env-3", "Another-1111_env"),
    ]
    choice = choose_environment(envs)
    assert choice.env is None
    assert choice.candidates == (envs[2], envs[1], envs[0])


def test_choose_none_raises():
    with pytest.raises(NoEnvironmentError):
        choose_environment([])


# --- --environment: the environment the caller names (spec decision 12) ----------------
#
# The presenter is an OrganizationAdmin and sees every environment. A name or an ID beats the
# single-environment shortcut and never prompts.

SEVERAL = [
    Environment("env-1", "someone-else-0000_env"),
    Environment("env-2", "jane-doe-7f3a_env"),
    Environment("env-3", "aiops-workshop"),
]


def test_wanted_id_picks_that_environment():
    choice = choose_environment(SEVERAL, wanted="env-3")
    assert choice == Choice(env=SEVERAL[2])


def test_wanted_exact_name_picks_that_environment():
    choice = choose_environment(SEVERAL, wanted="aiops-workshop")
    assert choice == Choice(env=SEVERAL[2])


def test_wanted_name_picks_the_only_environment_too():
    only = Environment("env-9", "aiops-workshop")
    assert choose_environment([only], wanted="aiops-workshop").env == only


def test_wanted_beats_the_single_environment_shortcut():
    # One visible environment that isn't the one asked for: stop, don't take it anyway.
    only = Environment("env-2", "jane-doe-7f3a_env")
    with pytest.raises(UnknownEnvironmentError) as raised:
        choose_environment([only], wanted="aiops-workshop")
    assert "jane-doe-7f3a_env (env-2)" in str(raised.value)


def test_an_id_match_beats_a_name_match():
    envs = [Environment("env-1", "env-2"), Environment("env-2", "aiops-workshop")]
    assert choose_environment(envs, wanted="env-2").env == envs[1]


def test_no_match_exits_non_zero_and_lists_what_is_visible():
    with pytest.raises(UnknownEnvironmentError) as raised:
        choose_environment(SEVERAL, wanted="nope")
    assert isinstance(raised.value, SystemExit) and raised.value.code  # non-zero
    message = str(raised.value)
    assert "'nope'" in message
    for env in SEVERAL:
        assert f"{env.name} ({env.id})" in message


def test_the_name_must_match_exactly():
    with pytest.raises(UnknownEnvironmentError):
        choose_environment(SEVERAL, wanted="AIOPS-workshop")


def test_an_ambiguous_name_exits_and_asks_for_the_id():
    envs = [*SEVERAL, Environment("env-4", "aiops-workshop")]
    with pytest.raises(UnknownEnvironmentError) as raised:
        choose_environment(envs, wanted="aiops-workshop")
    message = str(raised.value)
    assert "aiops-workshop (env-3)" in message and "aiops-workshop (env-4)" in message
    assert "ID" in message


def test_no_visible_environment_still_says_so_when_one_is_wanted():
    with pytest.raises(NoEnvironmentError):
        choose_environment([], wanted="env-1")


# --- the platform pool: the card's, whatever pools sit beside it -----------------------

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


def test_only_the_platform_pool(monkeypatch):
    _fake_environment(monkeypatch, [POOL_NAME])
    assert find_resources("k", "s", ENV).compute_pool_id == "lfcp-0"


def test_team_pools_beside_it_leave_the_card_with_the_platform_pool(monkeypatch):
    # Decision 14: the platform pool stays the card's, whichever order the API lists them in.
    _fake_environment(monkeypatch, ["red-pool", "blue-pool", POOL_NAME])
    assert find_resources("k", "s", ENV).compute_pool_id == "lfcp-2"
