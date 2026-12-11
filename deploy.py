"""`uv run deploy` — the developer's one deploy command for the Self-Healing IT workshop.

The platform team built the environment; this mints the developer's keys and writes the
credential card. `--environment` names the environment for whoever sees several: the presenter, an
OrganizationAdmin, sees every one. The card is for a shared environment unless `--demo` says it
is the presenter's demo one (D-123), so forgetting the flag leaves the guards on.
"""

from __future__ import annotations

import argparse

from scripts.common.paths import get_project_root
from scripts.preprovisioned import provision


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Deploy the Self-Healing IT workshop: mint your keys and write your credential card"
    )
    parser.add_argument(
        "--environment",
        metavar="NAME_OR_ID",
        help="Use this environment (its ID, or its exact name) instead of finding yours: for when your key "
        "sees several. Never prompts.",
    )
    parser.add_argument(
        "--demo",
        action="store_true",
        help="The presenter's demo environment: no shared-environment guards.",
    )
    args = parser.parse_args(argv)

    provision.deploy(args, get_project_root())


if __name__ == "__main__":
    main()
