"""Modular CLI entry point for nmetl."""

from __future__ import annotations

import difflib

import click

from nmetl._cli_query import register as register_adhoc_query

from .interactive import repl
from .pipeline import list_queries, run, validate
from .query import format_query, parse
from .schema import functions, schema
from .security import security_check
from .system import config, health, health_server, metrics, show_config
from .utility import compat_check


class SuggestingGroup(click.Group):
    """Click group that suggests close matches for mistyped commands."""

    def resolve_command(
        self, ctx: click.Context, args: list[str]
    ) -> tuple[str | None, click.Command | None, list[str]]:
        try:
            return super().resolve_command(ctx, args)
        except click.UsageError as exc:
            cmd_name = args[0] if args else ""
            matches = difflib.get_close_matches(
                cmd_name, self.list_commands(ctx), n=3, cutoff=0.6
            )
            if matches:
                suggestion = ", ".join(f"'{m}'" for m in matches)
                raise click.UsageError(
                    f"No such command '{cmd_name}'. Did you mean: {suggestion}?"
                ) from exc
            raise


@click.group(cls=SuggestingGroup)
@click.version_option(package_name="nmetl")
@click.option(
    "--verbose",
    "-v",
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


# Register pipeline commands
cli.add_command(run)
cli.add_command(validate)
cli.add_command(list_queries)

# Register query processing commands.
#
# `query` comes from nmetl._cli_query rather than nmetl.cli.query: that is the
# implementation the console script has always shipped, and it is the richer
# of the two — it carries --id-col, --no-header, --rel and --timeout, and its
# --format accepts parquet, jsonl, markdown and dot alongside csv/json/table,
# with the renderers to back them. Registering it here keeps the shipped
# interface byte-for-byte while the entry point moves to this group. It still
# imports helpers from nmetl.nmetl_cli at call time, so that module remains
# load-bearing for this one command; collapsing it into nmetl.cli.common is
# the remaining step of the refactor and is deliberately not done here.
cli.add_command(parse)
register_adhoc_query(cli)
cli.add_command(format_query)

# Register schema and metadata commands
cli.add_command(functions)
cli.add_command(schema)

# Register system monitoring commands
cli.add_command(metrics)
cli.add_command(config)
cli.add_command(health)
cli.add_command(health_server)
cli.add_command(show_config)

# Register interactive commands
cli.add_command(repl)

# Register security commands
cli.add_command(security_check)

# Register utility commands
cli.add_command(compat_check)


if __name__ == "__main__":
    cli()
