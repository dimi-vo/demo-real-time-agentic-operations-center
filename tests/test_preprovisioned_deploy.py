"""`uv run deploy` end to end against a fake Confluent Cloud: `--environment`, the existing-card
check, `--demo`, and what a shared card changes (spec decisions 12-15; D-123).

The fakes stand in at the seams `provision` already has: the `keys` functions, the `lookup`
fetchers (`find_resources` itself runs, over a fake `_get_list`), the readiness check and
`subprocess.Popen`. Every real HTTP request, every `subprocess.run` and every
`input()` fails the test, so nothing here can reach Confluent Cloud or the confluent CLI, or
ask the developer anything.
"""

from __future__ import annotations

import argparse
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests
from dotenv import dotenv_values

import deploy as deploy_cli
from scripts.common import deployment_meta as meta
from scripts.preprovisioned import keys, lookup, provision

ORG_CRN = "crn://confluent.cloud/organization=org-1"
EMAIL = "jane.doe@example.com"
MINE = lookup.Environment("env-2", "jane-doe-7f3a_env")  # the presenter's demo environment
SHARED = lookup.Environment("env-3", "aiops-workshop")
OTHER = lookup.Environment("env-1", "someone-else-0000_env")
TEAM_POOLS = ("red-pool", "blue-pool")
OPS_SIM_HINT = "  uv run ops-sim"
PRESENTER_HINT = "the presenter runs the generator"


def _args(environment: str | None = None, demo: bool = False) -> argparse.Namespace:
    return argparse.Namespace(environment=environment, demo=demo)


@pytest.fixture
def cloud(monkeypatch, tmp_path):
    """A fake organization: the environments the key sees, the pools in each, and a log of
    what the deploy did (keys minted and deleted, processes started)."""
    fake = SimpleNamespace(
        root=tmp_path,
        envs=[OTHER, MINE, SHARED],
        pools={OTHER.id: (), MINE.id: (), SHARED.id: TEAM_POOLS},
        ready=True,
        minted=[],
        deleted=[],
        popen=[],
    )

    def no_network(*_args, **_kwargs):
        raise AssertionError("the test tried to reach the network")

    def no_cli(*_args, **_kwargs):
        raise AssertionError("the test tried to run a command")

    monkeypatch.setattr(requests.sessions.Session, "request", no_network)
    monkeypatch.setattr(subprocess, "run", no_cli)

    def mint_global_key(previous=""):
        fake.minted.append("GKEY")
        return "GKEY", "GSEC"

    def create_api_key(auth, owner_id, resource_id, environment_id, display_name):
        key = "KKEY" if resource_id.startswith("lkc-") else "SKEY"
        fake.minted.append(key)
        return key, key.replace("KEY", "SEC")

    def get_list(_key, _secret, path, params):
        if path == "/fcpm/v2/regions":
            return [{"http_endpoint": "https://flink.us-east-1.aws.confluent.cloud"}]
        env_id = params["environment"]
        crn = f"{ORG_CRN}/environment={env_id}"
        return {
            "/cmk/v2/clusters": [
                {
                    "id": f"lkc-{env_id}",
                    "spec": {"display_name": lookup.CLUSTER_NAME, "cloud": "AWS", "region": "us-east-1"},
                    "metadata": {"resource_name": crn},
                }
            ],
            "/fcpm/v2/compute-pools": [
                {"id": f"lfcp-{i}", "spec": {"display_name": name}, "metadata": {"resource_name": crn}}
                for i, name in enumerate((lookup.POOL_NAME, *fake.pools[env_id]))
            ],
            "/srcm/v3/clusters": [{"id": f"lsrc-{env_id}", "spec": {"http_endpoint": "https://psrc"}}],
        }[path]

    def never_input(prompt=""):
        raise AssertionError(f"the deploy asked: {prompt}")

    monkeypatch.setattr(provision, "confluent_logged_in", lambda: True)
    monkeypatch.setattr(keys, "mint_global_key", mint_global_key)
    monkeypatch.setattr(keys, "create_api_key", create_api_key)
    monkeypatch.setattr(keys, "key_exists", lambda auth, key_id: True)
    monkeypatch.setattr(keys, "wait_until", lambda check, timeout=None: True)
    monkeypatch.setattr(keys, "delete_api_key", lambda auth, key_id: fake.deleted.append(key_id) or "deleted")
    monkeypatch.setattr(lookup, "resolve_user_id", lambda key, secret: "u-1")
    monkeypatch.setattr(lookup, "user_email", lambda key, secret, user_id: EMAIL)
    monkeypatch.setattr(lookup, "visible_environments", lambda key, secret: list(fake.envs))
    monkeypatch.setattr(lookup, "_get_list", get_list)
    monkeypatch.setattr(provision, "_verify_ready", lambda root, card_path: fake.ready)
    monkeypatch.setattr("builtins.input", never_input)
    monkeypatch.setattr(subprocess, "Popen", lambda cmd, **kwargs: fake.popen.append(cmd))
    return fake


def _card(root: Path) -> dict[str, str]:
    return {k: v or "" for k, v in dotenv_values(root / meta.load_meta(root)[meta.KEY_CARD]).items()}


# --- --demo: the presenter's demo card -------------------------------------------------


def test_a_demo_deploy_suggests_the_generator_but_never_offers_to_start_it(cloud, capsys):
    cloud.envs = [MINE]  # the only one the key sees: used without asking
    provision.deploy(_args(demo=True), cloud.root)
    out = capsys.readouterr().out
    card = _card(cloud.root)
    assert card["AIOPS_ENVIRONMENT_ID"] == MINE.id
    assert "AIOPS_SHARED_ENV" not in card
    assert "Shared:   no (--demo)" in out
    assert OPS_SIM_HINT in out
    assert PRESENTER_HINT not in out
    assert cloud.popen == []  # and `never_input` would have failed it had it asked


def test_demo_beats_team_pools(cloud):
    # D-123: the pools are never looked at, so a demo card stays one wherever it points.
    provision.deploy(_args(environment=SHARED.id, demo=True), cloud.root)
    assert "AIOPS_SHARED_ENV" not in _card(cloud.root)


# --- shared, the default: no generator (decision 15) ------------------------------------


def test_a_shared_deploy_writes_the_line_and_never_starts_the_generator(cloud, capsys):
    provision.deploy(_args(environment=SHARED.name), cloud.root)
    out = capsys.readouterr().out
    card = _card(cloud.root)
    assert card["AIOPS_ENVIRONMENT_ID"] == SHARED.id
    assert card["AIOPS_SHARED_ENV"] == "1"
    assert card["AIOPS_COMPUTE_POOL_ID"] == "lfcp-0"  # the platform pool (decision 14)
    assert cloud.popen == []
    assert "ops-sim" not in out
    assert "Shared:   yes" in out
    assert PRESENTER_HINT in out
    assert "your team's, <team>-pool" in out


def test_without_demo_the_card_is_shared_even_with_no_team_pools(cloud):
    # Forgetting --demo fails safe: the presenter gets the guards (D-123).
    provision.deploy(_args(environment=MINE.id), cloud.root)
    assert _card(cloud.root)["AIOPS_SHARED_ENV"] == "1"


def test_a_reused_shared_card_never_starts_the_generator_either(cloud, capsys):
    provision.deploy(_args(environment=SHARED.id), cloud.root)
    capsys.readouterr()
    minted = list(cloud.minted)
    provision.deploy(_args(), cloud.root)  # a re-run: reuses the card, mints nothing
    out = capsys.readouterr().out
    assert "Reusing" in out
    assert cloud.minted == minted
    assert cloud.popen == []
    assert "ops-sim" not in out


def test_a_reused_card_keeps_its_value_whatever_demo_says(cloud, capsys):
    # Decision 5: switching is `uv run destroy`, then deploy; no check, no warning.
    provision.deploy(_args(environment=SHARED.id), cloud.root)
    capsys.readouterr()
    provision.deploy(_args(demo=True), cloud.root)
    out = capsys.readouterr().out
    assert "Reusing" in out
    assert _card(cloud.root)["AIOPS_SHARED_ENV"] == "1"
    assert "Shared:   yes" in out


# --- --environment (decision 12) ---------------------------------------------------------


def test_environment_by_id_picks_it_without_asking(cloud):
    cloud.pools[OTHER.id] = ()
    provision.deploy(_args(environment=OTHER.id), cloud.root)
    assert _card(cloud.root)["AIOPS_ENVIRONMENT_ID"] == OTHER.id
    assert meta.load_meta(cloud.root)[meta.KEY_ENVIRONMENT_ID] == OTHER.id


def test_an_unknown_environment_stops_and_deletes_the_key_it_minted(cloud):
    with pytest.raises(SystemExit) as raised:
        provision.deploy(_args(environment="nope"), cloud.root)
    assert raised.value.code
    assert f"{SHARED.name} ({SHARED.id})" in str(raised.value)
    assert cloud.deleted == ["GKEY"]  # the roll-back: no Global-key slot burnt
    assert meta.recorded_key_ids(cloud.root) == {}


# --- the existing card -------------------------------------------------------------------


def test_several_environments_ask_which_one(cloud, monkeypatch, capsys):
    asked = []
    monkeypatch.setattr("builtins.input", lambda prompt="": asked.append(prompt) or "1")
    provision.deploy(_args(), cloud.root)
    assert asked == ["Which environment? (1-3): "]
    assert _card(cloud.root)["AIOPS_ENVIRONMENT_ID"] == SHARED.id  # first by name: aiops-workshop


def test_a_card_for_another_environment_stops_with_the_destroy_hint(cloud, capsys):
    provision.deploy(_args(environment=MINE.id), cloud.root)
    capsys.readouterr()
    minted = list(cloud.minted)
    with pytest.raises(SystemExit) as raised:
        provision.deploy(_args(environment=SHARED.name), cloud.root)
    message = capsys.readouterr().out
    assert raised.value.code
    assert f"your card points at {MINE.name} ({MINE.id})" in message
    assert "run `uv run destroy` first" in message
    assert cloud.minted == minted  # stopped before minting anything
    assert cloud.deleted == []
    assert _card(cloud.root)["AIOPS_ENVIRONMENT_ID"] == MINE.id


@pytest.mark.parametrize("wanted", [MINE.id, MINE.name])
def test_a_card_for_the_same_environment_is_reused(cloud, capsys, wanted):
    provision.deploy(_args(environment=MINE.id), cloud.root)
    minted = list(cloud.minted)
    provision.deploy(_args(environment=wanted), cloud.root)
    assert "Reusing" in capsys.readouterr().out
    assert cloud.minted == minted


# --- the flag ----------------------------------------------------------------------------


def test_deploy_help_shows_environment_and_demo(capsys):
    with pytest.raises(SystemExit) as raised:
        deploy_cli.main(["--help"])
    assert raised.value.code == 0
    out = capsys.readouterr().out
    assert "--environment" in out
    assert "--demo" in out


def test_deploy_passes_environment_and_demo_through(monkeypatch):
    seen = []
    monkeypatch.setattr(deploy_cli.provision, "deploy", lambda args, root: seen.append(args))
    deploy_cli.main(["--environment", "aiops-workshop", "--demo"])
    deploy_cli.main([])
    assert [(a.environment, a.demo) for a in seen] == [("aiops-workshop", True), (None, False)]
