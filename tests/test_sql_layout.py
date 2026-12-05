"""Each use-case folder under sql/ holds exactly the statements that complete its use case, one
statement per file, named `NN_<action>_<name>.sql` so that sorting by name gives the order to run
them (D-091). Lab numbers stay in the files' header comments, not in their names. The decision
tables are steps too: Terraform also creates them up front, and IF NOT EXISTS makes running them
again harmless. The platform's own files (source_*.sql, sink_progress.sql, insert_progress.sql and
the setup check's two) stay in sql/ itself.

So in each folder: the files are numbered 01 to N with no gap, each holds one statement whose kind
its action names, and every table, agent, tool or connection a statement uses is the platform's
(the root files' tables and Terraform's model) or created by an earlier file of the same folder.
"""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / "sql"
USE_CASES = ("web-gateway", "payments", "checkout", "code-security")

_NAME = re.compile(r"(\d\d)_(create_table|insert|create_agent|create_connection|create_tool)_([a-z0-9_]+)\.sql")
# What a file of each action starts with, after its comments.
_KIND = {
    "create_table": r"CREATE TABLE IF NOT EXISTS `(\w+)`",
    "insert": r"(?:INSERT INTO|EXECUTE STATEMENT SET\s+BEGIN\s+INSERT INTO) `(\w+)`",
    "create_agent": r"CREATE AGENT `(\w+)`",
    "create_connection": r"CREATE CONNECTION `(\w+)`",
    "create_tool": r"CREATE TOOL `(\w+)`",
}
_CREATES = re.compile(r"\bCREATE (?:TABLE IF NOT EXISTS|AGENT|TOOL|CONNECTION) `(\w+)`")
# The tables, model, tool and connection a statement uses, by the clause that names them.
_USES = re.compile(r"\b(?:INSERT INTO|FROM|JOIN|USING MODEL|USING TOOLS|USING CONNECTION) `(\w+)`")
_AGENT = re.compile(r"\bAI_RUN_AGENT\(\s*'(\w+)'")
STATEMENTS_TF = ROOT / "terraform/modules/workshop_stack/statements.tf"


def _without_comments(path: Path) -> str:
    return re.sub(r"^\s*--.*$", "", path.read_text(), flags=re.MULTILINE)


def _code(path: Path) -> str:
    """The file without its comment lines and with every string literal emptied, so neither a
    comment nor a prompt can look like SQL."""
    return re.sub(r"'(?:[^']|'')*'", "''", _without_comments(path)).strip()


def _uses(path: Path) -> set[str]:
    """Every table, model, tool, connection and agent the file's statement names."""
    return set(_USES.findall(_code(path))) | set(_AGENT.findall(_without_comments(path)))


def _files(use_case: str) -> list[Path]:
    return sorted((SQL / use_case).glob("*.sql"))


def _platform_objects() -> set[str]:
    """The tables the root sql/ files create (the sources, answer_key, progress and the setup
    check's) and the model, which only Terraform creates, under its catalog and database."""
    tables = {name for path in SQL.glob("*.sql") for name in _CREATES.findall(_code(path))}
    models = re.findall(r"CREATE MODEL IF NOT EXISTS (?:`[^`]+`\.)*`(\w+)`", STATEMENTS_TF.read_text())
    return tables | set(models)


@pytest.mark.parametrize("use_case", USE_CASES)
def test_the_files_are_numbered_steps_named_after_what_they_do(use_case):
    names = [path.name for path in _files(use_case)]
    matches = [_NAME.fullmatch(name) for name in names]
    assert all(matches), [name for name, m in zip(names, matches, strict=True) if not m]
    assert [int(m.group(1)) for m in matches] == list(range(1, len(names) + 1)), names


@pytest.mark.parametrize("use_case", USE_CASES)
def test_each_file_holds_one_statement_of_the_kind_its_name_says(use_case):
    for path in _files(use_case):
        _, action, name = _NAME.fullmatch(path.name).groups()
        code = _code(path)
        kind = re.match(_KIND[action], code)
        assert kind, f"{path.name} does not start with {_KIND[action]}"
        if action != "insert":
            assert kind.group(1) == name, path.name
        # One statement: one semicolon, at the end, or a statement set's INSERTs and its END.
        if code.startswith("EXECUTE STATEMENT SET"):
            assert re.fullmatch(r"EXECUTE STATEMENT SET\s+BEGIN\s+(?:INSERT INTO [^;]+;\s*)+END;", code), path.name
        else:
            assert code.count(";") == 1 and code.endswith(";"), path.name


@pytest.mark.parametrize("use_case", USE_CASES)
def test_each_statement_uses_only_the_platforms_objects_and_what_earlier_steps_created(use_case):
    known = _platform_objects()
    assert {"support_tickets", "cve_scans", "llm_textgen_model"} <= known
    for path in _files(use_case):
        used = _uses(path)
        assert used <= known, f"{path.name} uses {sorted(used - known)} before any step creates it"
        known |= set(_CREATES.findall(_code(path)))
