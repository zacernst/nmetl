"""The console script's command surface is pinned.

`[project.scripts]` points at one click group, and for a long time it pointed
at a group that was missing two commands the READMEs advertised
(``security-check`` and ``show-config``) while a second, fuller group sat
unreachable in ``nmetl.cli``. Nothing failed, because no test asserted what the
entry point actually exposes. These tests do.

They read the entry point out of ``packages/nmetl/pyproject.toml`` rather than
importing a group by name, so pointing ``[project.scripts]`` somewhere else
fails here instead of shipping.
"""

from __future__ import annotations

import importlib
import tomllib
from pathlib import Path

import click
import pytest
from click.testing import CliRunner

#: Every command the `nmetl` executable must expose.
EXPECTED_COMMANDS = frozenset(
    {
        "compat-check",
        "config",
        "format-query",
        "functions",
        "health",
        "health-server",
        "list-queries",
        "metrics",
        "parse",
        "query",
        "repl",
        "run",
        "schema",
        "security-check",
        "show-config",
        "validate",
    }
)

#: Options `nmetl query` must keep. The ad-hoc query command shipped these
#: before the entry point moved to the modular group; dropping or renaming one
#: breaks anyone scripting against it.
EXPECTED_QUERY_OPTIONS = frozenset(
    {
        "--entity",
        "--explain",
        "--format",
        "--id-col",
        "--no-header",
        "--output",
        "--profile",
        "--rel",
        "--timeout",
        "--verbose",
    }
)

#: Formats `nmetl query --format` must accept.
EXPECTED_QUERY_FORMATS = frozenset(
    {"csv", "parquet", "json", "jsonl", "markdown", "table", "dot"}
)

PYPROJECT = Path(__file__).resolve().parents[1] / "pyproject.toml"


def load_entry_point_group() -> click.Group:
    """Resolve the ``nmetl`` console script to its click group."""
    spec = tomllib.loads(PYPROJECT.read_text())["project"]["scripts"]["nmetl"]
    module_path, _, attr = spec.partition(":")
    group = getattr(importlib.import_module(module_path), attr)
    assert isinstance(group, click.Group), f"{spec} is not a click.Group"
    return group


@pytest.fixture(scope="module")
def group() -> click.Group:
    return load_entry_point_group()


def test_entry_point_exposes_exactly_the_expected_commands(
    group: click.Group,
) -> None:
    actual = set(group.list_commands(click.Context(group)))
    assert actual == set(EXPECTED_COMMANDS), (
        f"missing: {sorted(EXPECTED_COMMANDS - actual)}; "
        f"unexpected: {sorted(actual - EXPECTED_COMMANDS)}"
    )


@pytest.mark.parametrize("name", sorted(EXPECTED_COMMANDS))
def test_each_command_resolves_and_has_help(
    group: click.Group, name: str
) -> None:
    """A registered name that cannot even render --help is not reachable."""
    result = CliRunner().invoke(group, [name, "--help"])
    assert result.exit_code == 0, result.output


def test_group_carries_version_and_logging_options(group: click.Group) -> None:
    opts = {opt for param in group.params for opt in param.opts}
    assert {"--version", "--verbose", "--debug"} <= opts


def test_help_text_is_the_full_one(group: click.Group) -> None:
    """The shipped help carries a workflow walkthrough; a terser group docstring
    was a regression when the entry point moved."""
    out = CliRunner().invoke(group, ["--help"]).output
    assert "Node-to-node Managed ETL" in out
    assert "Typical workflow" in out


def test_query_keeps_its_shipped_options(group: click.Group) -> None:
    query = group.get_command(click.Context(group), "query")
    assert query is not None
    opts = {opt for param in query.params for opt in param.opts}
    missing = EXPECTED_QUERY_OPTIONS - opts
    assert not missing, f"nmetl query lost: {sorted(missing)}"


def test_query_keeps_its_shipped_output_formats(group: click.Group) -> None:
    query = group.get_command(click.Context(group), "query")
    assert query is not None
    fmt = next(p for p in query.params if p.name == "fmt")
    assert set(fmt.type.choices) == set(EXPECTED_QUERY_FORMATS)
