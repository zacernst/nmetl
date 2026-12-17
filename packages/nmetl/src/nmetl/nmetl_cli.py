"""Command-line interface for the nmetl ETL pipeline runner.

nmetl is the command-line entry point for running PyCypher-based ETL
pipelines defined in a YAML configuration file.  It loads data sources,
executes Cypher queries, and writes results to configured output sinks.

Example usage::

    # Run a pipeline from a config file
    nmetl run pipeline.yaml

    # Validate a config file without running
    nmetl validate pipeline.yaml

    # List all queries defined in the config
    nmetl list-queries pipeline.yaml

    # Dry-run: show what would be executed
    nmetl run pipeline.yaml --dry-run
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any, NoReturn

import click
import yaml
from lark.exceptions import LarkError, ParseError, UnexpectedInput
from pydantic import ValidationError

from pycypher.exceptions import (
    CypherSyntaxError,
    FunctionArgumentError,
    GraphTypeNotFoundError,
    IncompatibleOperatorError,
    InvalidCastError,
    MissingParameterError,
    QueryMemoryBudgetError,
    QueryTimeoutError,
    UnsupportedFunctionError,
    VariableNotFoundError,
    VariableTypeMismatchError,
    WrongCypherTypeError,
)

# Import DuckDB exceptions for proper error handling
try:
    import duckdb  # noqa: F401  # required for _duckdb internal module
    from _duckdb import IOException as DuckDBIOException
except ImportError:
    # Handle case where DuckDB is not available
    DuckDBIOException = None  # ty: ignore[invalid-assignment]  # fallback when duckdb unavailable

if TYPE_CHECKING:
    pass


# ---------------------------------------------------------------------------
# Shared error-handling helpers
# ---------------------------------------------------------------------------


class _ErrorPolicyTracker:
    """Tracks whether any query has failed under warn/skip policy.

    Used by the ``run`` command to apply the ``--on-error`` policy
    consistently across query loading, execution, and output phases.

    Args:
        policy: One of ``"fail"``, ``"warn"``, or ``"skip"``.

    """

    def __init__(self, policy: str) -> None:
        self.policy = policy
        self.failed = False

    def handle(self, message: str) -> bool:
        """Apply the error policy and return True if the caller should skip.

        Under ``fail`` policy this calls :func:`sys.exit`.  Under ``warn``
        it prints a warning and sets ``self.failed``.  Under ``skip`` it
        silently sets ``self.failed``.

        Args:
            message: The error message to display.

        Returns:
            ``True`` if the caller should ``continue`` to the next item.

        """
        if self.policy == "fail":
            click.echo(f"Error: {message}", err=True)
            sys.exit(1)
        if self.policy == "warn":
            click.echo(f"Warning: {message}", err=True)
        self.failed = True
        return True


# Exception types caught during query execution

# Shared PyCypher-specific exception labels.
# Order matters: more specific (subclass) entries must come before their
# base classes so that _match_error_label() finds the best match first.

# Built-in exception fallback labels for pipeline query execution.

# Built-in exception fallback labels for ad-hoc query execution.

# Composed label lists used by _match_error_label().
# ---------------------------------------------------------------------------
# Shared CLI helpers
# ---------------------------------------------------------------------------
# These used to be defined here *and* in nmetl.cli.common, independently. Six
# of the nine pairs had drifted -- most visibly the ad-hoc error labels, where
# nine of ten entries disagreed. cli.common is now the single definition and
# this module imports it.
#
# The private aliases are kept because this module's own commands, the test
# suite, and nmetl.cli.* all reference them by these names; they are one
# binding each, not a second implementation.
from nmetl.cli.common import (  # noqa: E402
    ADHOC_BUILTIN_LABELS as _ADHOC_BUILTIN_LABELS,
    ADHOC_QUERY_ERRORS as _ADHOC_QUERY_ERRORS,
    PIPELINE_BUILTIN_LABELS as _PIPELINE_BUILTIN_LABELS,
    PYCYPHER_ERROR_LABELS as _PYCYPHER_ERROR_LABELS,
    QUERY_EXEC_ERRORS as _QUERY_EXEC_ERRORS,
    cli_error as _cli_error,
    eager_validate_uri as _eager_validate_uri,
    format_validation_errors as _format_validation_errors,
    get_adhoc_error_label as _get_adhoc_error_label,
    load_config as _load_config,
    load_data_source as _load_data_source,
    match_error_label as _match_error_label,
    parse_entity_arg as _parse_entity_arg,
    parse_rel_arg as _parse_rel_arg,
    translate_duckdb_error as _translate_duckdb_error,
)


_QUERY_ERROR_LABELS: list[tuple[type[BaseException], str]] = (
    _PYCYPHER_ERROR_LABELS + _PIPELINE_BUILTIN_LABELS
)
_ADHOC_QUERY_LABELS: list[tuple[type[BaseException], str]] = (
    _PYCYPHER_ERROR_LABELS + _ADHOC_BUILTIN_LABELS
)


def _get_error_label(exc: BaseException) -> str:
    """Return a user-friendly label for a pipeline query execution exception."""
    return _match_error_label(exc, _QUERY_ERROR_LABELS, "error")


# Exception types caught during output writing
_OUTPUT_ERRORS: tuple[type[BaseException], ...] = (
    PermissionError,
    FileNotFoundError,
    ValueError,
    OSError,
    TypeError,
    UnicodeError,
    ImportError,
    MemoryError,
    AttributeError,
)

# Labels for each output exception type
_OUTPUT_ERROR_LABELS: dict[type[BaseException], str] = {
    PermissionError: "permission denied",
    FileNotFoundError: "output directory not found",
    ValueError: "invalid output format",
    OSError: "file system error writing to",
    TypeError: "data serialization error writing to",
    UnicodeError: "data serialization error writing to",
    ImportError: "data serialization error writing to",
    MemoryError: "data serialization error writing to",
    AttributeError: "data serialization error writing to",
}

# Exception types caught during ad-hoc query execution (query sub-command)


# ---------------------------------------------------------------------------
# Argument-parsing helpers for `nmetl query`
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Top-level CLI group
# ---------------------------------------------------------------------------


@click.group()
@click.version_option(package_name="nmetl")
@click.option(
    "-v",
    "--verbose",
    is_flag=True,
    help="Enable INFO-level logging.",
)
@click.option(
    "--debug",
    is_flag=True,
    help="Enable DEBUG-level logging (implies --verbose).",
)
def cli(*, verbose: bool, debug: bool) -> None:
    r"""Nmetl — Node-to-node Managed ETL pipeline runner.

    Run PyCypher-based ETL pipelines defined in a YAML configuration file.
    Data flows from one or more source files or databases through Cypher
    queries, with results written to configured output sinks.

    Typical workflow:

    \b
    1. Write a pipeline config file (YAML)
    2. nmetl validate pipeline.yaml   — check for errors
    3. nmetl run pipeline.yaml        — execute the pipeline

    For ad-hoc queries without a config file:

    \b
    nmetl query 'MATCH (p:Person) RETURN p.name' --entity Person=people.csv

    Explore available Cypher functions and syntax:

    \b
    nmetl functions -v              — list all functions with descriptions
    nmetl parse --validate "..."    — check a query for errors
    """
    import logging

    from shared.logger import LOGGER

    if debug:
        LOGGER.setLevel(logging.DEBUG)
    elif verbose:
        LOGGER.setLevel(logging.INFO)


def _dry_run_validate(
    cfg: Any,
    queries: list[Any],
    config_path: Path,
    *,
    verbose: bool = False,
) -> None:
    """Backward-compatible wrapper — delegates to :mod:`nmetl.cli.pipeline`."""
    from nmetl.cli.pipeline import dry_run_validate

    dry_run_validate(cfg, queries, config_path, verbose=verbose)


# ---------------------------------------------------------------------------
# run sub-command
# ---------------------------------------------------------------------------


@cli.command()
@click.argument("config", type=click.Path(exists=True, path_type=Path))
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help=(
        "Parse and validate the config and list queries in dependency order, "
        "but do not load any data or execute any queries."
    ),
)
@click.option(
    "--query-id",
    "query_ids",
    multiple=True,
    metavar="ID",
    help=(
        "Run only the queries with these IDs.  May be repeated to select "
        "multiple queries.  Defaults to all queries in the config."
    ),
)
@click.option(
    "--output-dir",
    type=click.Path(file_okay=False, path_type=Path),
    default=None,
    help=(
        "Override the output directory for all sinks.  Relative paths in "
        "the config file are resolved from this directory instead of the "
        "directory containing the config file."
    ),
)
@click.option(
    "--on-error",
    type=click.Choice(["fail", "warn", "skip"], case_sensitive=False),
    default=None,
    help=(
        "Override the error-handling policy defined in the config.  "
        "'fail' aborts immediately, 'warn' logs and continues, "
        "'skip' silently continues."
    ),
)
@click.option(
    "--verbose",
    "-v",
    is_flag=True,
    default=False,
    help="Enable verbose logging output.",
)
def run(
    config: Path,
    dry_run: bool,
    query_ids: tuple[str, ...],
    output_dir: Path | None,
    on_error: str | None,
    verbose: bool,
) -> None:
    r"""Run the ETL pipeline defined in CONFIG.

    CONFIG is the path to a YAML pipeline configuration file.  The file
    defines data sources, Cypher queries, and output sinks.  All Cypher
    queries are executed in dependency order (inferred from the entity types
    each query reads and writes).

    \b
    Examples:
      nmetl run pipeline.yaml                — run full pipeline
      nmetl run pipeline.yaml --dry-run      — preview execution plan
      nmetl run pipeline.yaml --query-id q1  — run only query "q1"
      nmetl run pipeline.yaml --on-error warn — continue on failures

    Exit codes:

    \b
      0  All queries completed successfully.
      1  One or more queries failed (with --on-error=fail, the default).
      2  Configuration error (invalid YAML or schema violation).
    """
    from nmetl.cli.pipeline import run_impl

    run_impl(config, dry_run, query_ids, output_dir, on_error, verbose)


# ---------------------------------------------------------------------------
# validate sub-command
# ---------------------------------------------------------------------------


@cli.command()
@click.argument("config", type=click.Path(path_type=Path))
@click.option(
    "--verbose",
    "-v",
    is_flag=True,
    default=False,
    help="Show a detailed breakdown of every source, query, and output.",
)
def validate(config: Path, verbose: bool) -> None:
    r"""Validate the pipeline config file at CONFIG.

    Loads and parses the YAML, then validates every field against the
    PipelineConfig schema.  Reports any errors found and exits with a
    non-zero status code if validation fails.

    This command does NOT load any data sources or execute any queries.

    \b
    Examples:
      nmetl validate pipeline.yaml             — check config is valid
      nmetl validate pipeline.yaml --verbose   — show full config summary

    Exit codes:

    \b
      0  Config is valid.
      1  Config contains schema or validation errors.
    """
    from nmetl.cli.pipeline import validate_impl

    validate_impl(config, verbose)


# ---------------------------------------------------------------------------
# list-queries sub-command
# ---------------------------------------------------------------------------


@cli.command("list-queries")
@click.argument("config", type=click.Path(exists=True, path_type=Path))
@click.option(
    "--deps",
    is_flag=True,
    default=False,
    help="Show dependency analysis and execution order.",
)
def list_queries(config: Path, *, deps: bool) -> None:
    r"""List all queries defined in the CONFIG file.

    Prints one line per query with its ID and an optional description.

    \b
    Examples:
      nmetl list-queries pipeline.yaml
      nmetl list-queries pipeline.yaml --deps

    CONFIG is the path to a YAML pipeline configuration file.
    """
    from nmetl.cli.pipeline import list_queries_impl

    list_queries_impl(config, deps=deps)


# ---------------------------------------------------------------------------
# functions sub-command
# ---------------------------------------------------------------------------


@cli.command("functions")
@click.option(
    "--agg",
    "show_agg",
    is_flag=True,
    default=False,
    help="Show aggregation functions only.",
)
@click.option(
    "--scalar",
    "show_scalar",
    is_flag=True,
    default=False,
    help="Show scalar functions only.",
)
@click.option(
    "--verbose",
    "-v",
    is_flag=True,
    default=False,
    help="Show descriptions and examples for each function.",
)
@click.option(
    "--json",
    "as_json",
    is_flag=True,
    default=False,
    help="Output function list as JSON (for scripting and IDE integration).",
)
def functions(
    *,
    show_agg: bool,
    show_scalar: bool,
    verbose: bool,
    as_json: bool,
) -> None:
    r"""List all available Cypher functions.

    Shows registered scalar functions and aggregation functions that can
    be used in MATCH, WHERE, WITH, and RETURN clauses.

    \b
    Examples:
      nmetl functions              — list all functions
      nmetl functions --scalar     — scalar functions only
      nmetl functions --agg        — aggregation functions only
      nmetl functions -v           — include descriptions and examples
      nmetl functions --json       — machine-readable JSON output
    """
    from nmetl.cli.schema import functions_impl

    functions_impl(
        show_agg=show_agg,
        show_scalar=show_scalar,
        verbose=verbose,
        as_json=as_json,
    )


# ---------------------------------------------------------------------------
# parse sub-command
# ---------------------------------------------------------------------------


@cli.command("parse")
@click.argument("cypher_query")
@click.option(
    "--json",
    "as_json",
    is_flag=True,
    default=False,
    help="Output the AST as formatted JSON.",
)
@click.option(
    "--validate",
    "run_validation",
    is_flag=True,
    default=False,
    help="Run semantic validation and report any errors.",
)
def parse(cypher_query: str, *, as_json: bool, run_validation: bool) -> None:
    r"""Parse a Cypher query and display its AST structure.

    Useful for debugging complex queries, inspecting how PyCypher interprets
    your Cypher syntax, and validating queries before execution.

    \b
    Examples:
      nmetl parse "MATCH (n:Person) RETURN n.name"
      nmetl parse --json "MATCH (n) WHERE n.age > 30 RETURN n"
      nmetl parse --validate "MATCH (n:Person) RETURN m"
    """
    from nmetl.cli.query import parse_impl

    parse_impl(cypher_query, as_json=as_json, run_validation=run_validation)


# ---------------------------------------------------------------------------
# query sub-command
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Query sub-command (extracted to _cli_query.py for maintainability)
# ---------------------------------------------------------------------------

from nmetl._cli_query import (  # noqa: E402  # avoiding circular import via _cli_query
    register as _register_query_command,
)

_register_query_command(cli)


# ---------------------------------------------------------------------------
# schema sub-command
# ---------------------------------------------------------------------------


@cli.command("schema")
@click.option(
    "--entity",
    "entity_specs",
    multiple=True,
    metavar="LABEL=PATH[:ID_COL]",
    help=("Entity data source.  Same format as ``nmetl query --entity``."),
)
@click.option(
    "--rel",
    "rel_specs",
    multiple=True,
    metavar="TYPE=PATH:SRC_COL:TGT_COL",
    help=("Relationship data source.  Same format as ``nmetl query --rel``."),
)
@click.option(
    "--id-col",
    "default_id_col",
    default=None,
    metavar="COL",
    help="Default ID column name for entity sources that do not specify one.",
)
@click.option(
    "--format",
    "fmt",
    type=click.Choice(["table", "dot", "json"], case_sensitive=False),
    default="table",
    help="Output format: 'table' (default), 'dot' (Graphviz), or 'json'.",
)
@click.option(
    "--output",
    "output_path",
    type=click.Path(path_type=Path),
    default=None,
    help="Write output to a file instead of stdout.",
)
def schema(
    entity_specs: tuple[str, ...],
    rel_specs: tuple[str, ...],
    default_id_col: str | None,
    fmt: str,
    output_path: Path | None,
) -> None:
    r"""Inspect the graph schema from data sources.

    Shows all entity types, relationship types, and their properties.
    Useful for understanding the shape of your data before writing queries.

    \b
    Examples:
      nmetl schema --entity Person=people.csv --rel KNOWS=knows.csv:from:to
      nmetl schema --entity Person=people.csv --format dot | dot -Tpng > schema.png
      nmetl schema --entity Person=people.csv --format json
    """
    from nmetl.cli.schema import schema_impl

    schema_impl(entity_specs, rel_specs, default_id_col, fmt, output_path)


# ---------------------------------------------------------------------------
# metrics sub-command
# ---------------------------------------------------------------------------


@cli.command("metrics")
@click.option(
    "--json",
    "as_json",
    is_flag=True,
    default=False,
    help="Output metrics as JSON for programmatic consumption.",
)
@click.option(
    "--diagnostic",
    is_flag=True,
    default=False,
    help="Show detailed diagnostic report with recommendations.",
)
def metrics(*, as_json: bool, diagnostic: bool) -> None:
    r"""Show current query execution metrics.

    Displays a snapshot of the in-process query metrics collector,
    including timing percentiles, error rates, cache statistics,
    and health status.

    \b
    Examples:
      nmetl metrics                — summary view
      nmetl metrics --diagnostic   — detailed report with recommendations
      nmetl metrics --json         — machine-readable output
    """
    from nmetl.cli.system import metrics_impl

    metrics_impl(as_json=as_json, diagnostic=diagnostic)


# ---------------------------------------------------------------------------
# config sub-command
# ---------------------------------------------------------------------------


@cli.command("config")
@click.option(
    "--json",
    "as_json",
    is_flag=True,
    default=False,
    help="Output configuration as JSON.",
)
def config_cmd(*, as_json: bool) -> None:
    r"""Show all configuration settings and their current values.

    Lists every environment variable that pycypher reads, its current
    value (or default), and a brief description.

    \b
    Examples:
      nmetl config              — table view
      nmetl config --json       — machine-readable output
      PYCYPHER_QUERY_TIMEOUT_S=30 nmetl config  — verify override
    """
    from nmetl.cli.system import config_impl

    config_impl(as_json=as_json)


# ---------------------------------------------------------------------------
# health sub-command
# ---------------------------------------------------------------------------


@cli.command("health")
@click.option(
    "--json",
    "as_json",
    is_flag=True,
    default=False,
    help="Output health report as JSON.",
)
@click.option(
    "--verbose",
    "-v",
    "verbose_health",
    is_flag=True,
    default=False,
    help="Include system resource details.",
)
def health(*, as_json: bool, verbose_health: bool) -> None:
    r"""Run health checks and report operational status.

    Combines metrics health classification with system resource checks
    (memory, CPU) into a single operational health report.  Exit code 0
    means healthy, 1 means degraded, 2 means unhealthy.

    \b
    Examples:
      nmetl health            — quick health check
      nmetl health --json     — machine-readable health report
      nmetl health -v         — include system resource details
    """
    from nmetl.cli.system import health_impl

    health_impl(as_json=as_json, verbose_health=verbose_health)


# ---------------------------------------------------------------------------
# health-server sub-command
# ---------------------------------------------------------------------------


@cli.command("health-server")
@click.option(
    "--port",
    default=8079,
    type=int,
    help="Port to listen on (default: 8079).",
)
@click.option(
    "--bind",
    default="127.0.0.1",
    help="Address to bind to (default: 127.0.0.1).",
)
def health_server(*, port: int, bind: str) -> None:
    r"""Start a lightweight HTTP health check endpoint.

    Serves health status at /health and /ready for container orchestrators
    (Docker, Kubernetes).  Uses only stdlib http.server — no external
    dependencies.

    \b
    Endpoints:
      GET /health   — liveness probe (returns 200/503)
      GET /ready    — readiness probe (returns 200/503)
      GET /metrics  — Prometheus text format (if queries recorded)

    \b
    Examples:
      nmetl health-server                — start on 127.0.0.1:8079
      nmetl health-server --port 9090    — custom port
      nmetl health-server --bind 0.0.0.0 — listen on all interfaces
    """
    from nmetl.cli.system import health_server_impl

    health_server_impl(port=port, bind=bind)


# ---------------------------------------------------------------------------
# format-query sub-command
# ---------------------------------------------------------------------------


@cli.command("format-query")
@click.argument("query_text")
@click.option(
    "--check",
    is_flag=True,
    default=False,
    help="Check formatting without modifying.  Exits 1 if changes needed.",
)
@click.option(
    "--lint",
    is_flag=True,
    default=False,
    help="Show lint warnings (lowercase keywords, trailing whitespace).",
)
def format_query_cmd(
    query_text: str,
    *,
    check: bool,
    lint: bool,
) -> None:
    r"""Format a Cypher query with consistent style.

    Uppercases keywords, places clauses on separate lines, and normalizes
    whitespace.  Use --check in CI to verify formatting without changes.

    \b
    Examples:
      nmetl format-query "match (n:Person) where n.age > 30 return n.name"
      nmetl format-query --check "MATCH (n) RETURN n"
      nmetl format-query --lint "match (n) return n"
    """
    from nmetl.cli.query import format_query_impl

    format_query_impl(query_text, check=check, lint=lint)


# ---------------------------------------------------------------------------
# repl sub-command
# ---------------------------------------------------------------------------


@cli.command("repl")
@click.option(
    "--entity",
    "entity_specs",
    multiple=True,
    metavar="SPEC",
    help=(
        "Entity source in the form 'Label=path/to/file.csv' or "
        "'Label=path/to/file.csv:id_col'.  May be repeated."
    ),
)
@click.option(
    "--rel",
    "rel_specs",
    multiple=True,
    metavar="SPEC",
    help=(
        "Relationship source in the form 'REL=path.csv:src_col:tgt_col'.  "
        "May be repeated."
    ),
)
@click.option(
    "--id-col",
    "default_id_col",
    default=None,
    metavar="COL",
    help="Default ID column name for entity sources.",
)
def repl(
    entity_specs: tuple[str, ...],
    rel_specs: tuple[str, ...],
    default_id_col: str | None,
) -> None:
    r"""Start an interactive Cypher query REPL.

    Provides a readline-enabled interactive shell for exploring graph
    data with Cypher queries.  Supports query history, schema inspection,
    EXPLAIN/PROFILE prefixes, and dot-commands.

    \b
    Examples:
      nmetl repl --entity Person=people.csv
      nmetl repl --entity Person=people.csv --rel KNOWS=knows.csv:from_id:to_id
      nmetl repl --entity Person=people.csv:id --id-col id

    \b
    Inside the REPL:
      MATCH (p:Person) RETURN p.name;
      EXPLAIN MATCH (p:Person) RETURN p.name
      .schema     — show loaded entity types
      .help       — show all commands
    """
    from nmetl.cli.interactive import repl_impl

    repl_impl(entity_specs, rel_specs, default_id_col)


# ---------------------------------------------------------------------------
# compat-check sub-command
# ---------------------------------------------------------------------------


@cli.command("compat-check")
@click.option(
    "--snapshot",
    type=click.Path(path_type=Path),
    default=None,
    help="Save API surface snapshot to a JSON file.",
)
@click.option(
    "--diff",
    "diff_path",
    type=click.Path(exists=True, path_type=Path),
    default=None,
    help="Compare current API against a saved snapshot and report changes.",
)
@click.option(
    "--neo4j",
    "neo4j_feature",
    type=str,
    default=None,
    help="Check PyCypher compatibility for a Neo4j Cypher feature.",
)
@click.option(
    "--neo4j-all",
    is_flag=True,
    default=False,
    help="List all Neo4j Cypher compatibility notes.",
)
def compat_check(
    *,
    snapshot: Path | None,
    diff_path: Path | None,
    neo4j_feature: str | None,
    neo4j_all: bool,
) -> None:
    r"""Check API compatibility and migration status.

    Capture the current PyCypher public API surface as a snapshot,
    compare against a previous snapshot to detect breaking changes,
    or check Neo4j Cypher feature compatibility.

    \b
    Examples:
      nmetl compat-check --snapshot api_v0.0.19.json
      nmetl compat-check --diff api_v0.0.18.json
      nmetl compat-check --neo4j "LOAD CSV"
      nmetl compat-check --neo4j-all
    """
    from nmetl.cli.utility import compat_check_impl

    compat_check_impl(
        snapshot=snapshot,
        diff_path=diff_path,
        neo4j_feature=neo4j_feature,
        neo4j_all=neo4j_all,
    )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main() -> None:
    """Entry point for the nmetl command-line tool."""
    cli()


if __name__ == "__main__":
    main()


# ---------------------------------------------------------------------------
# Modular CLI Alternative
# ---------------------------------------------------------------------------
#
# A modular version of this CLI is available at:
#   nmetl.cli.main
#
# This provides the same functionality with improved maintainability:
# - Common utilities extracted to nmetl.cli.common
# - Pipeline commands in nmetl.cli.pipeline
# - Query commands in nmetl.cli.query
# - Schema commands in nmetl.cli.schema
# - System commands in nmetl.cli.system
# - Interactive commands in nmetl.cli.interactive
# - Utility commands in nmetl.cli.utility
#
# Run with: python -m nmetl.cli.main
# ---------------------------------------------------------------------------
