"""The CLI's shared helpers must have exactly one definition.

``nmetl.cli.common`` and ``nmetl.nmetl_cli`` each defined their own copy of
the error-label tables, the matcher, the data-source loader, the argument
parsers and the config loader -- fifteen names, nine of them defined twice and
independently. Six of those pairs had drifted, most visibly the ad-hoc query
labels, where nine of ten entries disagreed. Both copies were reachable: the
shipped ``nmetl`` group takes its pipeline labels from ``cli.common`` and its
ad-hoc labels from ``nmetl_cli``, so the same ``OSError`` was already being
described two different ways depending on the subcommand.

``cli.common`` is now the single definition and ``nmetl_cli`` imports it under
its old private names. These tests are about it staying that way, and about
the one real bug the reconciliation exposed.
"""

from __future__ import annotations

import pytest
from nmetl import nmetl_cli
from nmetl.cli import common

#: Private name in ``nmetl_cli`` -> public name in ``cli.common``.
SHARED_HELPERS = {
    "_ADHOC_BUILTIN_LABELS": "ADHOC_BUILTIN_LABELS",
    "_ADHOC_QUERY_ERRORS": "ADHOC_QUERY_ERRORS",
    "_PIPELINE_BUILTIN_LABELS": "PIPELINE_BUILTIN_LABELS",
    "_PYCYPHER_ERROR_LABELS": "PYCYPHER_ERROR_LABELS",
    "_QUERY_EXEC_ERRORS": "QUERY_EXEC_ERRORS",
    "_cli_error": "cli_error",
    "_eager_validate_uri": "eager_validate_uri",
    "_format_validation_errors": "format_validation_errors",
    "_get_adhoc_error_label": "get_adhoc_error_label",
    "_load_config": "load_config",
    "_load_data_source": "load_data_source",
    "_match_error_label": "match_error_label",
    "_parse_entity_arg": "parse_entity_arg",
    "_parse_rel_arg": "parse_rel_arg",
    "_translate_duckdb_error": "translate_duckdb_error",
}

LABEL_TABLES = ["PIPELINE_BUILTIN_LABELS", "ADHOC_BUILTIN_LABELS"]


@pytest.mark.parametrize(("private", "public"), SHARED_HELPERS.items())
def test_nmetl_cli_name_is_the_common_object(
    private: str, public: str
) -> None:
    """Identity, not equality: a second definition would compare unequal.

    This is the check that fails if someone re-adds a local definition in
    ``nmetl_cli`` -- which is how the two copies came to differ. A name that
    merely *behaves* the same today is exactly what drifted before.
    """
    assert hasattr(nmetl_cli, private), (
        f"nmetl_cli.{private} is gone. Its own commands, this package's "
        f"cli.* modules and the test suite all reference that name; keep the "
        f"alias even when the definition moves."
    )
    assert getattr(nmetl_cli, private) is getattr(common, public), (
        f"nmetl_cli.{private} is no longer cli.common.{public}. If it has "
        f"been given its own definition again, the two will drift the way "
        f"the error labels did."
    )


@pytest.mark.parametrize("table_name", LABEL_TABLES)
def test_every_label_entry_is_reachable(table_name: str) -> None:
    """No entry may be shadowed by an earlier, broader one.

    ``match_error_label`` returns the first entry whose type matches, so an
    entry placed after one of its own base classes can never be returned.
    ``RecursionError`` subclasses ``RuntimeError`` and sat below it in both
    tables: "query too complex" and the pipeline's "system error" for a
    recursion failure were both dead letters, and a recursion error was
    reported as "query failed" / "execution error" instead.
    """
    table = getattr(common, table_name)
    unreachable = [
        (later.__name__, earlier.__name__)
        for index, (later, _) in enumerate(table)
        for earlier, _ in table[:index]
        if issubclass(later, earlier)
    ]
    assert not unreachable, (
        f"{table_name} entries shadowed by an earlier, broader entry: "
        f"{unreachable}. Move each subclass above its base class, or the "
        f"label can never be returned."
    )


@pytest.mark.parametrize("table_name", LABEL_TABLES)
def test_each_label_entry_actually_comes_back(table_name: str) -> None:
    """Reachability, checked by asking rather than by reasoning."""
    table = getattr(common, table_name)
    for exc_type, label in table:
        try:
            exc = exc_type("x")
        except TypeError:  # pragma: no cover - all current entries construct
            pytest.skip(f"{exc_type.__name__} needs arguments")
        assert common.match_error_label(exc, table) == label, (
            f"{table_name}: {exc_type.__name__} does not yield {label!r}."
        )


def test_the_two_defaults_are_preserved() -> None:
    """The only behavioural difference between the old copies.

    ``nmetl_cli``'s matcher took the fallback as an argument and its ad-hoc
    caller passed "query execution failed"; ``cli.common``'s hard-coded
    "system error". Both callers still get what they got before, which is why
    the merged ``match_error_label`` takes ``default`` rather than picking one.
    """

    class _Unmatched(BaseException):
        pass

    unmatched = _Unmatched()
    assert common.get_adhoc_error_label(unmatched) == "query execution failed"
    assert common.get_pipeline_error_label(unmatched) == "system error"


def test_pycypher_errors_outrank_builtin_entries() -> None:
    """PyCypher exceptions subclass the built-ins they would be matched as.

    ``VariableNotFoundError`` is a ``ValueError``, so in plain table order it
    would be labelled "semantic error in query". The matcher checks
    PyCypher's own table first so it gets "variable error" instead; this pins
    that precedence, which is the reason the two tables are consulted in that
    order rather than concatenated arbitrarily.
    """
    from pycypher.exceptions import VariableNotFoundError

    exc = VariableNotFoundError("x", available_variables=["y"])
    assert isinstance(exc, ValueError)

    builtin_label = dict(common.ADHOC_BUILTIN_LABELS)[ValueError]
    label = common.match_error_label(exc, common.ADHOC_BUILTIN_LABELS)

    assert label == "variable error"
    assert label != builtin_label
